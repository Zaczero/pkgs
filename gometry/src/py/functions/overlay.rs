//! Planar set-overlay free functions and the `OverlayOp` dispatch enum.
//!
//! One `OverlayOp` (Intersection/Union/Difference/SymmetricDifference) carries
//! `#[pymethods]` (in the crate root), the array methods, and these free
//! functions all share a single overlay contract. Reached from the crate root
//! via `pub use overlay::*`.

use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;

use crate::boundary::input::{GridOrigin, OverlaySpacing};
pub(crate) use crate::geometry::OverlayOp;
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::publication::PublicationRows;
use crate::geometry::storage::packed_columns::PackedColumns;
use crate::geometry::storage::{ShapeRow, ValidityMask};
use crate::py::errors::note_geometry_type_got;
use crate::py::metric::parse_metric;
use crate::{
    CoordinateAxes, GeometryKind, PyGeometry, PyGeometryArray, Shape, SimplifyMethod, Space, Typed,
    exact_geometry, exact_geometry_array, geometry,
};

mod coverage_metric;
use coverage_metric::CoverageMetricPlan;

fn simple_feature_shape(row: ShapeRow<'_>, operation: &str) -> crate::error::Result<Shape> {
    geometry::GeometryErrorKind::reject_curves(row.extended_kind(), operation)?;
    row.with_shape(Clone::clone)
}

fn pooled_shapes(
    values: &Bound<'_, PyAny>,
    operation: &str,
    keep_missing: bool,
) -> PyResult<(Space, Vec<Shape>, Option<ValidityMask>)> {
    if let Some(geometry) = exact_geometry(values) {
        return Ok((
            geometry.frame.clone(),
            vec![simple_feature_shape(
                geometry.shape.shape().into(),
                operation,
            )?],
            None,
        ));
    }
    let owned;
    let array = if let Some(array) = exact_geometry_array(values) {
        array
    } else {
        owned = PyGeometryArray::new(values, None)?;
        &owned
    };
    let rows = array.row_operation();
    let shapes = if keep_missing {
        rows.rows_with_missing(|| {
            Shape::typed_empty(GeometryKind::GeometryCollection, CoordinateAxes::XY)
        })
        .map(|row| match row {
            crate::array::ArrayRow::Missing { value, .. } => Ok(value),
            crate::array::ArrayRow::Present(row) => simple_feature_shape(row.row(), operation),
        })
        .collect::<crate::error::Result<Vec<_>>>()?
    } else {
        rows.present_rows()
            .map(|row| simple_feature_shape(row.row(), operation))
            .collect::<crate::error::Result<Vec<_>>>()?
    };
    let missing = if keep_missing {
        array.missing().cloned()
    } else {
        None
    };
    Ok((array.frame.clone(), shapes, missing))
}

/// The shared tail of the all-input overlays (`union_all`, `intersection_all`,
/// `symmetric_difference_all`): collect the input shapes under one shared frame
/// and assemble them with the selected operation (GIL released). Aggregates are always lenient
/// (missing rows skipped; SQL/pandas semantics). Geographic frames pass their
/// native topology frame so seam crossing and pole equivalence match binary
/// overlay.
fn apply_overlay_all(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    operation: OverlayOp,
    grid: Option<PlanarGrid>,
) -> PyResult<Typed> {
    if let Some(grid) = grid {
        return apply_grid_all(py, values, operation, grid);
    }
    let (metadata, shapes, _) = pooled_shapes(values, operation.aggregate_name(), false)?;
    operation.require_aggregate_operand(shapes.len())?;
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(&metadata, &mut metric_scratch)?;
    let metric_access = || {
        metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic overlay source ordinates require the operation's CRS metric",
            )
        })
    };
    let shape = match domain {
        crate::geometry::TopologyDomain::Cartesian => py.detach(move || {
            crate::geometry::overlay_all_with_metric(
                &shapes,
                domain,
                operation,
                crate::geometry::Strictness::Lenient,
                &metric_access,
            )
        })?,
        crate::geometry::TopologyDomain::Chart(frame) => {
            let output_frame = metadata.clone();
            py.detach(move || {
                crate::geometry::overlay_all_geographic_with_metric_and_frame(
                    &shapes,
                    frame,
                    &output_frame,
                    operation,
                    crate::geometry::Strictness::Lenient,
                    &metric_access,
                )
            })?
        },
        crate::geometry::TopologyDomain::Spherical(_) => py.detach(move || {
            crate::geometry::overlay_all_with_metric(
                &shapes,
                domain,
                operation,
                crate::geometry::Strictness::Lenient,
                &metric_access,
            )
        })?,
    };
    drop(metric_scratch);
    Ok(Typed(PyGeometry::with_frame(shape, metadata)))
}

/// Hold the admitted topology and lazy ordinate metric through one native invocation.
pub(crate) fn with_grid<T>(
    frame: &Space,
    grid: PlanarGrid,
    operation: OverlayOp,
    execute: impl FnOnce(geometry::GridInvocation<'_, '_, crate::crs::GeodesicMetric>) -> T,
) -> crate::error::Result<T> {
    let mut scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(frame, &mut scratch)?;
    let access = || {
        metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic overlay source ordinates require the operation's CRS metric",
            )
        })
    };
    let context = geometry::SourceArcContext::new(domain, Some(&access));
    Ok(execute(geometry::GridInvocation::new(
        grid, context, operation,
    )))
}

fn apply_grid_all(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    operation: OverlayOp,
    grid: PlanarGrid,
) -> PyResult<Typed> {
    let name = operation.aggregate_name();
    if let Some(value) = exact_geometry(values) {
        value.reject_curves(name)?;
        let frame = value.frame.clone();
        let row = geometry::storage::ShapeRow::from(value.shape.shape());
        let shape = py.detach(|| {
            with_grid(&frame, grid, operation, |mut invocation| {
                invocation
                    .select(&[row], operation)?
                    .finish(name, |_| geometry::PrecisionAddress::Scalar)
            })
        })??;
        return Ok(Typed(PyGeometry::with_frame(shape, frame)));
    }
    let array = if let Some(array) = exact_geometry_array(values) {
        array.clone()
    } else {
        PyGeometryArray::new(values, None)?
    };
    let frame = array.frame.clone();
    let rows = array.row_owner();
    let shape = py.detach(|| {
        with_grid(&frame, grid, operation, |mut invocation| {
            invocation
                .aggregate(rows, operation)?
                .finish(name, |_| geometry::PrecisionAddress::Scalar)
        })
    })??;
    Ok(Typed(PyGeometry::with_frame(shape, frame)))
}

fn apply_named_overlay(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    operation: OverlayOp,
    grid: Option<PlanarGrid>,
) -> PyResult<Py<PyAny>> {
    fn column(input: crate::broadcast::GeometryInput<'_>) -> GridColumn<'_> {
        match input {
            One(value) => GridColumn::Scalar(ShapeRow::from(value.shape.shape())),
            Many(array) => GridColumn::Array(array.row_owner()),
        }
    }

    use geometry::GridColumn;

    use crate::broadcast::GeometryInput::{Many, One};
    let Some(grid) = grid else {
        return crate::dispatch::dispatch_overlay(py, left, right, operation);
    };
    let left = crate::normalize_geometry_batch(py, left)?;
    let right = crate::normalize_geometry_batch(py, right)?;
    let admitted = crate::dispatch::admit_binary(&left, &right, operation.name())?;
    let frame = admitted.frame;
    if let (One(left), One(right)) = (admitted.left, admitted.right) {
        let rows = [
            ShapeRow::from(left.shape.shape()),
            ShapeRow::from(right.shape.shape()),
        ];
        let shape = py.detach(|| {
            with_grid(&frame, grid, operation, |mut invocation| {
                invocation
                    .select(&rows, operation)?
                    .finish(operation.name(), |_| geometry::PrecisionAddress::Scalar)
            })
        })??;
        return Ok(Typed(PyGeometry::with_frame(shape, frame))
            .into_pyobject(py)?
            .unbind());
    }
    let left = column(admitted.left);
    let right = column(admitted.right);
    let output = py.detach(|| -> crate::error::BatchResult<_> {
        let shapes = with_grid(&frame, grid, operation, |mut invocation| {
            invocation.binary(left, right, operation)
        })??
        .finish(operation.name(), geometry::PrecisionAddress::Row)?;
        let mut output = PublicationRows::with_capacity(shapes.len());
        for (index, shape) in shapes.into_iter().enumerate() {
            match shape {
                Some(shape) => output.try_push(shape.into()),
                None => output.try_push_missing(),
            }
            .map_err(|error| crate::error::BatchError::from((index, error)))?;
        }
        Ok(output.finish(frame)?)
    })?;
    Ok(output.into_pyobject(py)?.into_any().unbind())
}

/// The `&`/`|`/`-`/`^` operator entry shared by the `Geometry` and
/// `GeometryArray` dunders: the overlay broadcast with the fixed ordinate
/// behavior, returning `NotImplemented` for foreign operands so Python's
/// binary-operator protocol stays intact.
pub(crate) fn overlay_operator(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    op: OverlayOp,
) -> PyResult<Py<PyAny>> {
    if exact_geometry(right).is_none() && exact_geometry_array(right).is_none() {
        return Ok(py.NotImplemented());
    }
    crate::dispatch::dispatch_overlay(py, left, right, op)
}

/// Compute the set-theoretic intersection of ``left`` and ``right``.
///
/// Planar uses straight coordinate segments. Chart and Spherical use their
/// native geographic topology: periodic longitude/latitude segments and
/// minor great-circle arcs, respectively.
///
/// With a positive grid size, each present pair is reconstructed jointly on
/// one lattice before selecting the result. Snapping either input separately
/// or snapping the completed result is not equivalent.
/// Only XY is quantized; Z and M, when present, follow source-ordinate
/// rules. Output retains its Space, including the coordinate epoch, but no
/// grid policy. Later grid-free operations may produce off-grid coordinates.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and batch operands broadcast pairwise; batch lengths must match.
///     Operands must have compatible Space (CRS, model, and coordinate epoch).
/// grid_size : float or pair of float, default 0.0
///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
///     sets independent X and Y spacings, both strictly positive. Spacings
///     must be finite and are in Space coordinate units, not physical distances.
/// origin : pair of float, default (0.0, 0.0)
///     Finite X and Y offsets of the lattice in the same coordinate units.
///     The origin does not affect grid-free results.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     One result per input pair; missing rows remain missing.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If either operand has coordinates outside its geographic CRS domain.
/// GeometryError
///     If the requested lattice cannot represent a required coordinate or edge
///     (``code='precision_incompatible'``). For batched operands, ``row`` is the
///     failing zero-based logical row.
///     Also raised if operand models are incompatible.
/// ResourceLimitError
///     If geographic grid reconstruction exceeds its work limit.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> left, right = gm.box(0, 0, 2, 2), gm.box(1, 1, 3, 3)
/// >>> gm.intersection(left, right).to_wkt()
/// 'POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))'
#[pyfunction(signature = (left, right, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "(left, right, *, grid_size=0.0, origin=(0.0, 0.0))")]
pub(crate) fn intersection(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    grid_size: OverlaySpacing,
    origin: GridOrigin,
) -> PyResult<Py<PyAny>> {
    apply_named_overlay(
        py,
        left,
        right,
        OverlayOp::Intersection,
        grid_size.lattice(origin),
    )
}

/// Compute the set-theoretic union of ``left`` and ``right``.
///
/// Planar uses straight coordinate segments. Chart and Spherical use their
/// native geographic topology: periodic longitude/latitude segments and
/// minor great-circle arcs, respectively.
///
/// With a positive grid size, each present pair is reconstructed jointly on
/// one lattice before selecting the result. Snapping either input separately
/// or snapping the completed result is not equivalent.
/// Only XY is quantized; Z and M, when present, follow source-ordinate
/// rules. Output retains its Space, including the coordinate epoch, but no
/// grid policy. Later grid-free operations may produce off-grid coordinates.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and batch operands broadcast pairwise; batch lengths must match.
///     Operands must have compatible Space (CRS, model, and coordinate epoch).
/// grid_size : float or pair of float, default 0.0
///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
///     sets independent X and Y spacings, both strictly positive. Spacings
///     must be finite and are in Space coordinate units, not physical distances.
/// origin : pair of float, default (0.0, 0.0)
///     Finite X and Y offsets of the lattice in the same coordinate units.
///     The origin does not affect grid-free results.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     One result per input pair; missing rows remain missing.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If either operand has coordinates outside its geographic CRS domain.
/// GeometryError
///     If the requested lattice cannot represent a required coordinate or edge
///     (``code='precision_incompatible'``). For batched operands, ``row`` is the
///     failing zero-based logical row.
///     Also raised if operand models are incompatible.
/// ResourceLimitError
///     If geographic grid reconstruction exceeds its work limit.
///
/// See Also
/// --------
/// union_all : Union of many geometries at once.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> merged = gm.union(gm.box(0, 0, 1, 2), gm.box(1, 0, 2, 2))
/// >>> gm.equals(merged, gm.box(0, 0, 2, 2))
/// True
#[pyfunction(signature = (left, right, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "(left, right, *, grid_size=0.0, origin=(0.0, 0.0))")]
pub(crate) fn union(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    grid_size: OverlaySpacing,
    origin: GridOrigin,
) -> PyResult<Py<PyAny>> {
    apply_named_overlay(py, left, right, OverlayOp::Union, grid_size.lattice(origin))
}

/// Compute the set-theoretic difference ``left - right``.
///
/// Planar uses straight coordinate segments. Chart and Spherical use their
/// native geographic topology: periodic longitude/latitude segments and
/// minor great-circle arcs, respectively.
///
/// With a positive grid size, each present pair is reconstructed jointly on
/// one lattice before selecting the result. Snapping either input separately
/// or snapping the completed result is not equivalent.
/// Only XY is quantized; Z and M, when present, follow source-ordinate
/// rules. Output retains its Space, including the coordinate epoch, but no
/// grid policy. Later grid-free operations may produce off-grid coordinates.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Geometry to subtract from (``left``) and geometry subtracted
///     (``right``). Scalar and batch operands broadcast pairwise; batch
///     lengths must match. Operands must have compatible Space (CRS, model, and coordinate epoch).
/// grid_size : float or pair of float, default 0.0
///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
///     sets independent X and Y spacings, both strictly positive. Spacings
///     must be finite and are in Space coordinate units, not physical distances.
/// origin : pair of float, default (0.0, 0.0)
///     Finite X and Y offsets of the lattice in the same coordinate units.
///     The origin does not affect grid-free results.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     One result per input pair; missing rows remain missing.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If either operand has coordinates outside its geographic CRS domain.
/// GeometryError
///     If the requested lattice cannot represent a required coordinate or edge
///     (``code='precision_incompatible'``). For batched operands, ``row`` is the
///     failing zero-based logical row.
///     Also raised if operand models are incompatible.
/// ResourceLimitError
///     If geographic grid reconstruction exceeds its work limit.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> left, right = gm.box(0, 0, 2, 1), gm.box(1, 0, 2, 1)
/// >>> gm.difference(left, right).to_wkt()
/// 'POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))'
#[pyfunction(signature = (left, right, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "(left, right, *, grid_size=0.0, origin=(0.0, 0.0))")]
pub(crate) fn difference(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    grid_size: OverlaySpacing,
    origin: GridOrigin,
) -> PyResult<Py<PyAny>> {
    apply_named_overlay(
        py,
        left,
        right,
        OverlayOp::Difference,
        grid_size.lattice(origin),
    )
}

/// Compute the set-theoretic symmetric difference of ``left`` and
/// ``right``.
///
/// Planar uses straight coordinate segments. Chart and Spherical use their
/// native geographic topology: periodic longitude/latitude segments and
/// minor great-circle arcs, respectively.
///
/// With a positive grid size, each present pair is reconstructed jointly on
/// one lattice before selecting the result. Snapping either input separately
/// or snapping the completed result is not equivalent.
/// Only XY is quantized; Z and M, when present, follow source-ordinate
/// rules. Output retains its Space, including the coordinate epoch, but no
/// grid policy. Later grid-free operations may produce off-grid coordinates.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and batch operands broadcast pairwise; batch lengths must match.
///     Operands must have compatible Space (CRS, model, and coordinate epoch).
/// grid_size : float or pair of float, default 0.0
///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
///     sets independent X and Y spacings, both strictly positive. Spacings
///     must be finite and are in Space coordinate units, not physical distances.
/// origin : pair of float, default (0.0, 0.0)
///     Finite X and Y offsets of the lattice in the same coordinate units.
///     The origin does not affect grid-free results.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     One result per input pair; missing rows remain missing.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If either operand has coordinates outside its geographic CRS domain.
/// GeometryError
///     If the requested lattice cannot represent a required coordinate or edge
///     (``code='precision_incompatible'``). For batched operands, ``row`` is the
///     failing zero-based logical row.
///     Also raised if operand models are incompatible.
/// ResourceLimitError
///     If geographic grid reconstruction exceeds its work limit.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> left, right = gm.box(0, 0, 2, 1), gm.box(1, 0, 3, 1)
/// >>> gm.symmetric_difference(left, right).area
/// 2.0
#[pyfunction(signature = (left, right, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "(left, right, *, grid_size=0.0, origin=(0.0, 0.0))")]
pub(crate) fn symmetric_difference(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    grid_size: OverlaySpacing,
    origin: GridOrigin,
) -> PyResult<Py<PyAny>> {
    apply_named_overlay(
        py,
        left,
        right,
        OverlayOp::SymmetricDifference,
        grid_size.lattice(origin),
    )
}

/// Union of many geometries into one.
///
/// Planar uses straight coordinate segments. Chart and Spherical use their
/// native geographic topology: periodic longitude/latitude segments and
/// minor great-circle arcs, respectively.
///
/// With a positive grid size, all present members are reconstructed jointly
/// on one lattice before selecting the result, not in a pairwise fold.
/// Only XY is quantized; Z and M, when present, follow source-ordinate
/// rules. Output retains its Space, including the coordinate epoch, but no
/// grid policy. Later grid-free operations may produce off-grid coordinates.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry or None
///     One geometry or geometries to union. Missing rows are skipped.
///     Present inputs must have compatible Space (CRS, model, and coordinate epoch).
/// grid_size : float or pair of float, default 0.0
///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
///     sets independent X and Y spacings, both strictly positive. Spacings
///     must be finite and are in Space coordinate units, not physical distances.
/// origin : pair of float, default (0.0, 0.0)
///     Finite X and Y offsets of the lattice in the same coordinate units.
///     The origin does not affect grid-free results.
///
/// Returns
/// -------
/// Geometry
///     A single geometry that is the union of all inputs.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If there are no present inputs or an input has coordinates outside its geographic CRS
///     domain.
/// GeometryError
///     If the requested lattice cannot represent a required coordinate or edge
///     (``code='precision_incompatible'``).
///     Also raised if operand models are incompatible.
/// ResourceLimitError
///     If geographic grid reconstruction exceeds its work limit.
///
/// See Also
/// --------
/// coverage_union_all : Faster dissolve for a valid polygonal coverage.
/// intersection_all : Common region shared by many geometries.
/// polygonize_all : Build polygons from pooled linework.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> panes = [gm.box(0, 0, 2, 2), gm.box(1, 1, 3, 3)]
/// >>> gm.union_all(panes).to_wkt()
/// 'POLYGON ((0 0, 2 0, 2 1, 3 1, 3 3, 1 3, 1 2, 0 2, 0 0))'
#[pyfunction(signature = (values, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "(values, *, grid_size=0.0, origin=(0.0, 0.0))")]
pub(crate) fn union_all(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    grid_size: OverlaySpacing,
    origin: GridOrigin,
) -> PyResult<Typed> {
    if let Some(grid) = grid_size.lattice(origin) {
        return apply_grid_all(py, values, OverlayOp::Union, grid);
    }
    // Packed points union to their multipoint without assembling a graph.
    if let Some(array) = exact_geometry_array(values)
        && let Some(multipoint) = array.packed_points_as_multipoint()?
    {
        let domain = crate::geometry::topology_domain(&array.frame)?;
        let shape = py.detach(move || {
            Shape::union_all_topo(&[multipoint], domain, crate::geometry::Strictness::Lenient)
        })?;
        return Ok(Typed(PyGeometry::with_frame(shape, array.frame.clone())));
    }
    apply_overlay_all(py, values, OverlayOp::Union, None)
}

/// Union a polygonal *coverage* into one geometry by dissolving shared edges.
///
/// A fast specialization of ``union_all`` for a **valid
/// coverage** — polygons that tile a region edge-to-edge with no overlaps and
/// no T-junctions (see ``coverage_is_valid``). It
/// cancels the interior edges shared between adjacent polygons rather than
/// general noding and classification. On overlapping or badly-noded input it
/// raises before the specialized dissolve runs; use
/// `union_all` there.
///
/// In a geographic CRS, rows whose raw bounds are unsound at the periodic seam,
/// a pole, or a non-canonical longitude are dissolved in the exact geographic
/// topology and drawn as admitted chart-safe pieces. Canonical seam-free and
/// pole-free rows retain the direct path. The result preserves the shared CRS
/// and coordinate epoch; polygon order and cyclic ring starts are unspecified.
/// Spherical rows use their great-circle boundaries and selected interiors.
/// Empty or all-missing input produces an empty Polygon with the input Space.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry
///     One polygonal row or multiple rows of a valid coverage. Missing array
///     rows are skipped.
///
/// Returns
/// -------
/// Geometry
///     A single `Polygon`/`MultiPolygon` covering the merged area.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If the rows are not a valid coverage, or coordinates
///     are outside their geographic CRS domain.
///
/// See Also
/// --------
/// union_all : General multi-geometry union (handles overlaps).
/// coverage_is_valid : Whether the rows form a valid polygonal coverage.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> tiles = gm.GeometryArray([gm.box(0, 0, 1, 1), gm.box(1, 0, 2, 1)])
/// >>> merged = gm.coverage_union_all(tiles)
/// >>> (merged.geometry_type, round(merged.area, 6))
/// ('Polygon', 2.0)
#[pyfunction]
pub(crate) fn coverage_union_all(py: Python<'_>, values: &Bound<'_, PyAny>) -> PyResult<Typed> {
    if let Some(array) = exact_geometry_array(values)
        && let Some(PackedColumns::Polygons(columns)) = array.packed_columns()
        && columns.coords().axes() == CoordinateAxes::XY
        && array.frame.model() == geometry::space::GeometryModel::Planar
    {
        let shape = py.detach(|| geometry::coverage_union_packed_xy(&columns))?;
        return Ok(Typed(PyGeometry::with_frame(shape, array.frame.clone())));
    }
    let (metadata, shapes, _) = pooled_shapes(values, "coverage_union_all", false)?;
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(&metadata, &mut metric_scratch)?;
    let metric_access = move || {
        metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic coverage_union_all source ordinates require the operation's CRS metric",
            )
        })
    };
    let non_polygonal = first_non_polygonal_kind(&shapes);
    let shape = py
        .detach(move || {
            let context = crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
            crate::geometry::coverage_union_topo(&shapes, &context)
        })
        .map_err(|err| note_coverage_got(err.into(), non_polygonal))?;
    drop(metric_scratch);
    Ok(Typed(PyGeometry::with_frame(shape, metadata)))
}

/// Build polygons from pooled linework, optionally returning full diagnostics.
///
/// All input geometries' edges are pooled into one linework graph, so a ring can
/// close across inputs. `diagnostics=False` returns the enclosed polygons;
/// `diagnostics=True` returns those same polygons together with cut edges,
/// dangles, and invalid rings grouped by source row. Missing source rows are
/// `None` groups; present rows with no diagnostic linework are empty groups.
///
/// For geographic input, polygon faces and diagnostic lines use the same
/// classification, so an edge of a returned face is not also reported as an
/// invalid ring.
///
/// `GeometryArray.polygonize()` instead preserves one result group per input
/// row, so use this function when different rows' edges should close together.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry-like values
///     One geometry or linework values to node and polygonize together. Array
///     and iterable inputs may contain ``None`` rows; they are omitted from the
///     pooled linework.
/// diagnostics : bool
///     Return a `PolygonizeResult` containing the pooled polygons and
///     source-row `ListArray` for cut edges, dangles, and invalid rings.
///
/// Returns
/// -------
/// GeometryArray or PolygonizeResult
///     With the default ``False``, the polygons enclosed by the pooled
///     linework. With ``True``, the same polygons plus the leftover-linework
///     diagnostics.
///
/// See Also
/// --------
/// Geometry.polygonize : Polygonize one geometry's own linework.
/// GeometryArray.polygonize : Polygonize each array row independently.
/// union_all : Union of many geometries into one.
/// intersection_all : Common region shared by many geometries.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> edges = [
/// ...     gm.LineString([(0, 0), (1, 0)]),
/// ...     gm.LineString([(1, 0), (1, 1)]),
/// ...     gm.LineString([(1, 1), (0, 0)]),
/// ... ]
/// >>> gm.polygonize_all(edges).to_wkt()
/// ['POLYGON ((0 0, 1 0, 1 1, 0 0))']
/// >>> result = gm.polygonize_all(edges, diagnostics=True)
/// >>> result.polygons.to_wkt()
/// ['POLYGON ((0 0, 1 0, 1 1, 0 0))']
#[pyfunction]
#[pyo3(
    signature = (values, *, diagnostics = false),
    text_signature = "(values, *, diagnostics=False)"
)]
pub(crate) fn polygonize_all(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    diagnostics: bool,
) -> PyResult<Py<PyAny>> {
    let (metadata, shapes, missing) = pooled_shapes(values, "polygonize_all", diagnostics)?;
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(&metadata, &mut metric_scratch)?;

    if diagnostics {
        let q_polygon_product = matches!(domain, crate::geometry::TopologyDomain::Chart(_));
        let full = py.detach(move || {
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic polygonize_all source ordinates require the operation's CRS metric",
                    )
                })
            };
            let context = crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
            if q_polygon_product {
                crate::geometry::exact_geographic_polygonize_full_from_shapes(
                    &shapes,
                    false,
                    &context,
                )
            } else {
                Shape::polygonize_full_all_with_context(&shapes, false, &context)
            }
        })?;
        drop(metric_scratch);
        crate::py_polygonize_full(py, full, &metadata, missing.as_ref())
    } else {
        let output_frame = metadata.clone();
        if domain.is_geographic() {
            let polygons = py.detach(move || {
                let metric_access = || {
                    metric.geographic_chart_metric()?.ok_or_else(|| {
                        crate::crs::CrsError::invalid(
                            "geographic polygonize_all source ordinates require the operation's CRS metric",
                        )
                    })
                };
                let context =
                    crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
                let mut rows = PublicationRows::with_producer_drawing_capacity(0);
                Shape::append_polygonize_rows(
                    &shapes,
                    false,
                    &context,
                    &output_frame,
                    None,
                    &mut rows,
                )?;
                rows.finish(output_frame)
            })?;
            drop(metric_scratch);
            return polygons.into_py_any(py);
        }
        let polygons = py.detach(move || {
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic polygonize_all source ordinates require the operation's CRS metric",
                    )
                })
            };
            Shape::polygonize_all_with_publication_frame(
                &shapes,
                false,
                &crate::geometry::SourceArcContext::new(domain, Some(&metric_access)),
                output_frame,
            )
        })?;
        drop(metric_scratch);
        PyGeometryArray::from_shapes(polygons, metadata)?.into_py_any(py)
    }
}

/// Common intersection of many geometries.
///
/// Planar uses straight coordinate segments. Chart and Spherical use their
/// native geographic topology: periodic longitude/latitude segments and
/// minor great-circle arcs, respectively.
///
/// With a positive grid size, all present members are reconstructed jointly
/// on one lattice before selecting the result, not in a pairwise fold.
/// Only XY is quantized; Z and M, when present, follow source-ordinate
/// rules. Output retains its Space, including the coordinate epoch, but no
/// grid policy. Later grid-free operations may produce off-grid coordinates.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry or None
///     One geometry or geometries to intersect. Missing rows are skipped.
///     Present inputs must have compatible Space (CRS, model, and coordinate epoch).
/// grid_size : float or pair of float, default 0.0
///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
///     sets independent X and Y spacings, both strictly positive. Spacings
///     must be finite and are in Space coordinate units, not physical distances.
/// origin : pair of float, default (0.0, 0.0)
///     Finite X and Y offsets of the lattice in the same coordinate units.
///     The origin does not affect grid-free results.
///
/// Returns
/// -------
/// Geometry
///     A single geometry that is the intersection of all inputs.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If there are no present inputs or an input has coordinates outside its geographic CRS
///     domain.
/// GeometryError
///     If the requested lattice cannot represent a required coordinate or edge
///     (``code='precision_incompatible'``).
///     Also raised if operand models are incompatible.
/// ResourceLimitError
///     If geographic grid reconstruction exceeds its work limit.
///
/// See Also
/// --------
/// union_all : Union of many geometries into one.
/// polygonize_all : Build polygons from pooled linework.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> panes = [gm.box(0, 0, 3, 3), gm.box(1, 1, 4, 4), gm.box(2, 2, 5, 5)]
/// >>> gm.intersection_all(panes).to_wkt()
/// 'POLYGON ((2 2, 3 2, 3 3, 2 3, 2 2))'
#[pyfunction(signature = (values, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "(values, *, grid_size=0.0, origin=(0.0, 0.0))")]
pub(crate) fn intersection_all(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    grid_size: OverlaySpacing,
    origin: GridOrigin,
) -> PyResult<Typed> {
    apply_overlay_all(
        py,
        values,
        OverlayOp::Intersection,
        grid_size.lattice(origin),
    )
}

/// Symmetric difference of many geometries.
///
/// The result is the set covered by an odd number of inputs.
///
/// Planar uses straight coordinate segments. Chart and Spherical use their
/// native geographic topology: periodic longitude/latitude segments and
/// minor great-circle arcs, respectively.
///
/// With a positive grid size, all present members are reconstructed jointly
/// on one lattice before selecting the result, not in a pairwise fold.
/// Only XY is quantized; Z and M, when present, follow source-ordinate
/// rules. Output retains its Space, including the coordinate epoch, but no
/// grid policy. Later grid-free operations may produce off-grid coordinates.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry or None
///     One geometry or geometries to combine. Missing rows are skipped.
///     Present inputs must have compatible Space (CRS, model, and coordinate epoch).
/// grid_size : float or pair of float, default 0.0
///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
///     sets independent X and Y spacings, both strictly positive. Spacings
///     must be finite and are in Space coordinate units, not physical distances.
/// origin : pair of float, default (0.0, 0.0)
///     Finite X and Y offsets of the lattice in the same coordinate units.
///     The origin does not affect grid-free results.
///
/// Returns
/// -------
/// Geometry
///     A single geometry covered by an odd number of inputs.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// InvalidGeometryError
///     If there are no present inputs or an input has coordinates outside its geographic CRS
///     domain.
/// GeometryError
///     If the requested lattice cannot represent a required coordinate or edge
///     (``code='precision_incompatible'``).
///     Also raised if operand models are incompatible.
/// ResourceLimitError
///     If geographic grid reconstruction exceeds its work limit.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> panes = [gm.box(0, 0, 2, 2), gm.box(0, 0, 2, 2), gm.box(1, 1, 3, 3)]
/// >>> remainder = gm.symmetric_difference_all(panes)  # the duplicate cancels
/// >>> gm.equals(remainder, panes[-1])
/// True
#[pyfunction(signature = (values, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "(values, *, grid_size=0.0, origin=(0.0, 0.0))")]
pub(crate) fn symmetric_difference_all(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    grid_size: OverlaySpacing,
    origin: GridOrigin,
) -> PyResult<Typed> {
    apply_overlay_all(
        py,
        values,
        OverlayOp::SymmetricDifference,
        grid_size.lattice(origin),
    )
}

/// Test whether geometries form a valid polygonal coverage.
///
/// A polygonal coverage (parcels, admin boundaries) is a set of polygons
/// with no interior overlaps whose shared
/// boundaries use vector-identical linework. Distinct from the DGGS cell
/// `Coverage` classes.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry
///     One coverage row or multiple rows (`Polygon` or `MultiPolygon` each).
///
/// gap_width : float, default 0.0
///     Finite non-negative unmatched-boundary proximity threshold; zero disables
///     proximity checks. Units follow ``metric`` and ``unit``.
/// metric : {'cartesian'}, Sphere, or None, default None
///     Measurement model for proximity checks. The default uses physical
///     measurement in meters for a geographic CRS, including planar values,
///     native linear units for a projected CRS, and raw units without a CRS.
///     ``'cartesian'`` requires a planar Space. ``Sphere`` selects spherical
///     measurement without changing geometry or its CRS.
/// unit : {'meters'} or None, default None
///     Request meters instead of projected native units. Requires a compatible
///     CRS; angular Cartesian coordinates cannot be converted to meters.
///
/// Returns
/// -------
/// bool
///     ``True`` when all present rows are individually valid and have no overlap,
///     mismatched interface, or requested proximity violation. Empty and
///     all-missing inputs are valid. A Full/Full overlap is invalid even though
///     no boundary linework exists to report.
///     An unresolved requested proximity comparison returns ``False``.
///
/// Raises
/// ------
/// GeometryTypeError
///     If a row is not a `Polygon` or `MultiPolygon`.
/// GeometryError
///     If ``gap_width`` is negative or non-finite.
/// CRSMismatchError
///     If the rows' CRS or coordinate-epoch metadata differ.
///
/// See Also
/// --------
/// coverage_invalid_edges : The offending linework itself.
/// coverage_clean : Rebuild an exact coverage from a near-coverage.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> grid = gm.GeometryArray([
/// ...     gm.Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]),
/// ...     gm.Polygon([(1, 0), (2, 0), (2, 1), (1, 1)]),
/// ... ])
/// >>> gm.coverage_is_valid(grid)
/// True
/// >>> gm.coverage_is_valid(gm.GeometryArray([
/// ...     gm.Polygon([(0, 0), (1.1, 0), (1.1, 1), (0, 1)]),
/// ...     gm.Polygon([(1, 0), (2, 0), (2, 1), (1, 1)]),
/// ... ]))
/// False
#[pyfunction]
#[pyo3(signature = (values, *, gap_width = 0.0, metric = None, unit = None))]
pub(crate) fn coverage_is_valid(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    gap_width: f64,
    metric: Option<&Bound<'_, PyAny>>,
    unit: Option<crate::DistanceUnit>,
) -> PyResult<bool> {
    let selection = parse_metric(metric)?;
    let (shapes, metadata, _) = coverage_values(values)?;
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, source_metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(&metadata, &mut metric_scratch)?;
    let non_polygonal = first_non_polygonal_kind(&shapes);
    py.detach(move || {
        let measure =
            CoverageMetricPlan::new(&metadata, selection, unit, source_metric.runtime_state())?;
        geometry::coverage_is_valid_with_domain(
            &shapes,
            domain,
            Some((gap_width, &|| measure.get())),
        )
    })
    .map_err(|err| note_coverage_got(err.into(), non_polygonal))
}

/// Per-row invalid coverage boundary linework.
///
/// Each output row merges the row's boundary segments that violate the
/// coverage contract (overlaps, T-joins, slivers, and — with ``gap_width``
/// — narrow gaps); rows that are clean come back as ``LINESTRING EMPTY``.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry
///     One coverage row or multiple rows (`Polygon` or `MultiPolygon` each).
///
/// gap_width : float, default 0.0
///     Finite non-negative unmatched-boundary proximity threshold; zero disables
///     proximity checks. Units follow ``metric`` and ``unit``.
/// metric : {'cartesian'}, Sphere, or None, default None
///     Measurement model for proximity checks. The default uses physical meters
///     for geographic CRSs, native linear units for projected CRSs, and raw
///     units without a CRS. ``'cartesian'`` requires a planar Space.
///     ``Sphere`` changes measurement without changing geometry or its CRS.
/// unit : {'meters'} or None, default None
///     Request meters instead of projected native units. Requires a compatible
///     CRS; angular Cartesian coordinates cannot be converted to meters.
///
/// Returns
/// -------
/// GeometryArray
///     One `LineString`/`MultiLineString` per present input row, retaining row
///     order, missing slots, Space, and available row-scoped Z/M ordinates.
///     Full/Full overlap has no fabricated diagnostic boundary.
///
/// Raises
/// ------
/// GeometryTypeError
///     If a row is not a `Polygon` or `MultiPolygon`.
/// GeometryError
///     If ``gap_width`` is negative or non-finite.
/// CRSMismatchError
///     If the rows' CRS or coordinate-epoch metadata differ.
///
/// See Also
/// --------
/// coverage_is_valid : The boolean verdict.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> len(gm.coverage_invalid_edges(
/// ...     [gm.box(0, 0, 1, 1), gm.box(0.5, 0, 1.5, 1)]))
/// 2
#[pyfunction]
#[pyo3(signature = (values, *, gap_width = 0.0, metric = None, unit = None))]
pub(crate) fn coverage_invalid_edges(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    gap_width: f64,
    metric: Option<&Bound<'_, PyAny>>,
    unit: Option<crate::DistanceUnit>,
) -> PyResult<PyGeometryArray> {
    let selection = parse_metric(metric)?;
    let (shapes, metadata, source) = coverage_values(values)?;
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, source_metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(&metadata, &mut metric_scratch)?;
    let non_polygonal = first_non_polygonal_kind(&shapes);
    let result = match domain {
        geometry::TopologyDomain::Cartesian => {
            let edges = py
                .detach(|| {
                    let measure = CoverageMetricPlan::new(
                        &metadata,
                        selection,
                        unit,
                        source_metric.runtime_state(),
                    )?;
                    geometry::coverage_invalid_edges_measured(
                        &shapes,
                        gap_width,
                        domain,
                        &|| measure.get(),
                        &geometry::SourceArcContext::cartesian(),
                    )
                })
                .map_err(|err| note_coverage_got(err.into(), non_polygonal))?;
            let result = PyGeometryArray::from_shapes(edges, metadata)?;
            match source {
                None => result,
                Some(array) => array.scatter_present_result(result)?,
            }
        },
        geometry::TopologyDomain::Chart(frame) => {
            let missing = source.as_ref().and_then(|array| array.missing().cloned());
            let finished = py
                .detach(move || {
                    let measure = CoverageMetricPlan::new(
                        &metadata,
                        selection,
                        unit,
                        source_metric.runtime_state(),
                    )?;
                    geometry::coverage_invalid_edges_geographic_finished(
                        &shapes,
                        frame,
                        gap_width,
                        "coverage_invalid_edges",
                        metadata.clone(),
                        missing,
                        &|| measure.get(),
                    )
                })
                .map_err(|err| note_coverage_got(err.into(), non_polygonal))?;
            PyGeometryArray::from_finished(finished)?
        },
        geometry::TopologyDomain::Spherical(_) => {
            let edges = py.detach(|| {
                let measure = CoverageMetricPlan::new(
                    &metadata,
                    selection,
                    unit,
                    source_metric.runtime_state(),
                )?;
                let access = || {
                    source_metric.geographic_chart_metric()?.ok_or_else(|| {
                        crate::crs::CrsError::invalid(
                            "spherical diagnostic ordinates require the original CRS metric",
                        )
                    })
                };
                geometry::coverage_invalid_edges_measured(
                    &shapes,
                    gap_width,
                    domain,
                    &|| measure.get(),
                    &geometry::SourceArcContext::new(domain, Some(&access)),
                )
            })?;
            let result = PyGeometryArray::from_shapes(edges, metadata)?;
            match source {
                None => result,
                Some(array) => array.scatter_present_result(result)?,
            }
        },
    };
    Ok(result)
}

/// Simplify a VALID polygonal coverage's boundaries, preserving its
/// topology.
///
/// Shared boundaries are simplified once and reused by both neighbors. A
/// model-native topology guard preserves contacts, containment and selected
/// polygon interiors across all rows. Conservative retention can keep extra
/// vertices. Input must be a valid coverage; invalid rows raise. For a
/// near-coverage that needs overlap or gap repair, use ``coverage_clean`` first.
/// Retained sites resolve qualified Z/M from their original recipient row;
/// metric selection changes neither stored Space nor CRS.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry
///     One coverage row or multiple rows (`Polygon` or `MultiPolygon` each).
/// tolerance : float
///     Finite non-negative distance scale in the selected metric's units.
///     Defaults are meters for geographic CRSs, native linear units for
///     projected CRSs, and raw coordinate units without a CRS.
/// method : {'vw', 'dp'}, default 'vw'
///     Importance criterion: ``'vw'`` is area-based (Visvalingam-Whyatt),
///     ``'dp'`` is distance-based (Douglas-Peucker). Both run under the same
///     topology guard. DP checks each complete original source window,
///     including detail removed earlier. VW compares the selected-surface
///     deviation area with ``tolerance**2 / 2``; it does not promise a maximum
///     displacement. Planar geographic curves retain literal sheet
///     multiplicity; Chart and Spherical curves retain their native branches.
/// simplify_boundary : bool, default True
///     Also simplify exterior (unshared) boundaries; ``False`` pins them
///     and simplifies only the shared interfaces.
/// metric : {'cartesian'} or Sphere or None, default None
///     Select measurement without reinterpreting geometry. Geographic CRSs
///     use their ellipsoid by default; ``Sphere`` selects a measuring sphere.
///     ``'cartesian'`` is available only in planar Space.
/// unit : {'meters'} or None, default None
///     Use the resolved metric's tolerance scale by default. ``'meters'``
///     requires a CRS and converts projected linear units to meters.
///
/// Returns
/// -------
/// GeometryArray
///     One simplified `Polygon`/`MultiPolygon` per input row.
///
/// Raises
/// ------
/// GeometryTypeError
///     If a row is not a `Polygon` or `MultiPolygon`.
/// GeometryError
///     If ``tolerance`` is negative or non-finite.
/// CRSMismatchError
///     If the rows' CRS or coordinate-epoch metadata differ.
/// CRSError
///     If the metric cannot be resolved for the rows' Space and CRS.
/// InvalidGeometryError
///     If the rows are not a valid polygonal coverage.
///
/// See Also
/// --------
/// Geometry.simplify : Per-geometry simplify (not coverage-topology-preserving).
/// coverage_is_valid : Whether the rows form a valid polygonal coverage.
/// coverage_clean : Rebuild a near-coverage before simplification.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> left = gm.Polygon([(0, 0), (1, 0), (1.05, 0.5), (1, 1), (0, 1)])
/// >>> right = gm.Polygon([(1, 0), (2, 0), (2, 1), (1, 1), (1.05, 0.5)])
/// >>> out = gm.coverage_simplify([left, right], 0.5)
/// >>> out.to_wkt()[0]
/// 'POLYGON ((1 0, 1 1, 0 1, 0 0, 1 0))'
#[pyfunction]
#[pyo3(
    signature = (values, tolerance, *, method = SimplifyMethod::Vw, simplify_boundary = true, metric = None, unit = None),
    text_signature = "(values, tolerance, *, method='vw', simplify_boundary=True, metric=None, unit=None)"
)]
pub(crate) fn coverage_simplify(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    tolerance: f64,
    method: SimplifyMethod,
    simplify_boundary: bool,
    metric: Option<&Bound<'_, PyAny>>,
    unit: Option<crate::DistanceUnit>,
) -> PyResult<PyGeometryArray> {
    let (shapes, metadata, source) = coverage_values(values)?;
    let selection = parse_metric(metric)?;
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::Metric {
        op: crate::dispatch::MetricOp::Simplify,
        unit,
        selection,
    }
    .resolve_topology_ctx(&metadata, &mut metric_scratch)?;
    let non_polygonal = first_non_polygonal_kind(&shapes);
    let source_crs = metadata.crs_str();
    let rows = py
        .detach(move || {
            let selected = metric.require_resolved(crate::dispatch::MetricOp::Simplify)?;
            let metric_access = || {
                metric.source_chart_metric(source_crs)?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic coverage simplification requires the operation's CRS metric",
                    )
                })
            };
            geometry::coverage_simplify_with_context(
                &shapes,
                tolerance,
                method,
                simplify_boundary,
                selected,
                &geometry::SourceArcContext::new(domain, Some(&metric_access)),
            )
        })
        .map_err(|err| note_coverage_got(err.into(), non_polygonal))?;
    let result = PyGeometryArray::from_shapes(rows, metadata)?;
    Ok(match source {
        None => result,
        Some(array) => array.scatter_present_result(result)?,
    })
}

/// Clean a near-coverage into a polygonal coverage.
///
/// Optionally snaps vertices, nodes every boundary, then assigns each face
/// of the arrangement to one row. Overlaps are assigned first. Each complete
/// connected uncovered region whose boundary-clearance width is at most
/// ``gap_width`` then merges into its remaining neighbor with the longest
/// shared border. A narrow crack opening into a wider chamber is left whole.
/// All score ties choose the lowest original row. Shared interfaces use the
/// same noded geometry; original row order, missingness, and Space survive.
///
/// Geographic gaps have no exempt exterior or largest component. A nearly Full
/// coverage's only narrow gap can be filled. The unbounded planar exterior is
/// never filled; all-empty inputs have no recipient and remain empty.
///
/// Parameters
/// ----------
/// values : Geometry, GeometryArray, or iterable of Geometry
///     One coverage row or multiple rows (`Polygon` or `MultiPolygon` each).
/// grid_size : float, default 0.0
///     Finite non-negative vertex snapping grid in coordinate space:
///     geographic CRSs use native angular units, projected CRSs use native
///     linear units, and CRS-free inputs use raw coordinate units. ``0``
///     preserves input coordinates and disables snapping. Unlike
///     ``snap_to_grid(grid_size=...)``, this operation accepts zero.
///
/// gap_width : float, default 0.0
///     Finite non-negative whole-gap diameter threshold; zero disables filling.
///     Diameter is twice the maximum distance to the gap's own model boundary.
///     Units follow ``metric`` and ``unit``. An unresolved numerical comparison
///     leaves the complete component unfilled.
/// overlap_rule : str, default 'longest_border'
///     Which row keeps a region covered more than once:
///     ``'longest_border'``, ``'max_area'``, ``'min_area'``, or
///     ``'min_index'``. Area and border ranks use the selected measurement model
///     over original row regions and complete retained curves. This choice does
///     not select the recipient of a filled gap.
/// metric : {'cartesian'}, Sphere, or None, default None
///     The default uses physical meters and square meters for geographic CRSs,
///     including planar values, native linear units for projected CRSs, and raw
///     units without a CRS. ``'cartesian'`` requires a planar Space.
///     ``Sphere`` changes measurement without changing geometry, CRS, or the
///     original source law used to carry ordinates. Planar longitude/latitude
///     gaps measure their own boundary images, not a unique physical footprint.
/// unit : {'meters'} or None, default None
///     Request meters instead of projected native units. Requires a compatible
///     CRS; angular Cartesian coordinates cannot be converted to meters.
///
/// Returns
/// -------
/// GeometryArray
///     One cleaned `Polygon`/`MultiPolygon` per input row.
///
/// Raises
/// ------
/// GeometryTypeError
///     If a row is not a `Polygon` or `MultiPolygon`.
/// GeometryError
///     If ``grid_size`` or ``gap_width`` is negative or non-finite.
/// InvalidGeometryError
///     If an input row is individually invalid, or an explicitly requested
///     snap-repair cannot produce a valid grid-aligned result. Repair invalid
///     individual rows before cleaning the coverage.
/// CRSMismatchError
///     If the rows' CRS or coordinate-epoch metadata differ.
///
/// Notes
/// -----
/// Z is averaged over eligible original records belonging to the recipient row.
/// M is dropped on material measure conflict. An unavailable axis is dropped
/// only for that row; another row's records neither supply nor erase its values.
///
/// See Also
/// --------
/// coverage_is_valid : Test whether a polygonal coverage is already valid.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> rows = [gm.box(0, 0, 1.2, 1), gm.box(1, 0, 2, 1)]
/// >>> gm.coverage_is_valid(rows)
/// False
/// >>> cleaned = gm.coverage_clean(rows)
/// >>> gm.coverage_is_valid(cleaned)
/// True
#[pyfunction]
#[pyo3(
    signature = (values, *, grid_size = 0.0, gap_width = 0.0, overlap_rule = geometry::CoverageOverlapRule::LongestBorder, metric = None, unit = None),
    text_signature = "(values, *, grid_size=0.0, gap_width=0.0, overlap_rule='longest_border', metric=None, unit=None)"
)]
pub(crate) fn coverage_clean(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    grid_size: f64,
    gap_width: f64,
    overlap_rule: geometry::CoverageOverlapRule,
    metric: Option<&Bound<'_, PyAny>>,
    unit: Option<crate::DistanceUnit>,
) -> PyResult<PyGeometryArray> {
    let selection = parse_metric(metric)?;
    let (shapes, metadata, source) = coverage_values(values)?;
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(&metadata, &mut metric_scratch)?;
    let non_polygonal = first_non_polygonal_kind(&shapes);
    let output_frame = metadata.clone();
    let measurement_frame = metadata.clone();
    let output = py
        .detach(move || {
            let measurement = CoverageMetricPlan::new(
                &measurement_frame,
                selection,
                unit,
                metric.runtime_state(),
            )?;
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic coverage_clean source ordinates require the operation's CRS metric",
                    )
                })
            };
            geometry::coverage_clean_output(
                &shapes,
                grid_size,
                gap_width,
                overlap_rule,
                &|| measurement.get(),
                &crate::geometry::SourceArcContext::new(domain, Some(&metric_access)),
                output_frame,
            )
        })
        .map_err(|err| note_coverage_got(err.into(), non_polygonal))?;
    let result = match output {
        geometry::CoverageCleanOutput::Shapes(rows) => {
            PyGeometryArray::from_shapes(rows, metadata)?
        },
        geometry::CoverageCleanOutput::Finished(finished) => {
            PyGeometryArray::from_finished(*finished)?
        },
    };
    Ok(match source {
        None => result,
        Some(array) => array.scatter_present_result(result)?,
    })
}

fn first_non_polygonal_kind(shapes: &[Shape]) -> Option<&'static str> {
    shapes.iter().find_map(|shape| match shape {
        Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::Empty(GeometryKind::Polygon | GeometryKind::MultiPolygon, ..) => None,
        other @ (Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)
        | Shape::Extended(_)) => Some(other.geometry_type()),
    })
}

fn note_coverage_got(err: PyErr, got: Option<&'static str>) -> PyErr {
    match got {
        Some(kind) => note_geometry_type_got(err, kind),
        None => err,
    }
}

/// Resolve a coverage `values` argument for scatter-producing operations: the
/// rows' shapes, strict shared frame metadata, and the admitted source array
/// needed to restore missing logical rows after native work.
fn coverage_values(
    values: &Bound<'_, PyAny>,
) -> PyResult<(Vec<Shape>, Space, Option<PyGeometryArray>)> {
    if let Some(array) = exact_geometry_array(values) {
        return Ok((
            array.present_shapes()?,
            array.frame.clone(),
            Some(array.clone()),
        ));
    }
    if let Some(geometry) = exact_geometry(values) {
        return Ok((
            vec![geometry.shape.shape().clone()],
            geometry.frame.clone(),
            None,
        ));
    }
    let array = PyGeometryArray::new(values, None)?;
    Ok((array.present_shapes()?, array.frame.clone(), Some(array)))
}
