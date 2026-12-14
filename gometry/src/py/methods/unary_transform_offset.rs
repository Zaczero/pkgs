use numpy::{PyArrayDescrMethods as _, PyUntypedArray, PyUntypedArrayMethods as _};
use pyo3::exceptions::PyTypeError;
use pyo3::types::PyAnyMethods as _;

use crate::boundary::coordinates::measure_shape;
use crate::dispatch::{MetricOp, kernels};
use crate::geometry::storage::GeometryArrayStorage;
use crate::geometry::{DEFAULT_MITER_LIMIT, OffsetMode, Shape};
use crate::py::errors;
use crate::py::errors::{
    GeometryError, note_array_geometry_type_got, note_scalar_geometry_type_got,
};
use crate::py::list_array::ListArray;
use crate::py::methods::unary_transform_methods::{
    Bound, BufferCapStyle, BufferJoinStyle, BufferSide, DefaultedF64Input, DistanceUnit, F64Param,
    GridOrigin, NavigationPath, PyAny, PyGeometry, PyGeometryArray, PyResult, Python,
    SimplifyMethod, SmoothMethod, parse_snap_grid, pymethods, validate_buffer_miter_limit,
    validate_densify_fraction, validate_max_segment_length,
};
use crate::py::metric::parse_metric;

macro_rules! doc_remove_empty_parts {
    ($result:literal) => {
        concat!(
            r"Return the geometry with empty multipart and collection members removed.

Prunes recursively without changing retained coordinates, member order,
container types, or Space. A geometry whose members are all removed becomes
an empty geometry of the original type and axes. In a nonempty mixed-axis
collection, aggregate axes may change if only removed members declared them.
For arrays, missing rows and row order are preserved.

Returns
-------
",
            $result,
            r"
    The cleaned geometry or array.

Raises
------
GeometryTypeError
    If a nonempty SQL/MM curve or surface is encountered."
        )
    };
}

fn parse_constructive_tolerance(
    value: Option<&Bound<'_, PyAny>>,
    operation: &'static str,
) -> PyResult<Option<f64>> {
    let tolerance = if let Some(value) = value {
        Some(crate::f64_scalar_named("tolerance", value)?.ok_or_else(|| {
            errors::parameter_error(
                format!("{operation} tolerance must be a scalar"),
                "tolerance",
            )
        })?)
    } else {
        None
    };
    if let Some(value) = tolerance
        && (!value.is_finite() || value < 0.0)
    {
        return Err(errors::float_parameter_error(
            format!("{operation} tolerance must be finite and non-negative"),
            "tolerance",
            value,
        ));
    }
    Ok(tolerance)
}

/// A mask is a column over stored coordinates, not a row index or a scalar
/// broadcast. In particular, even an empty NumPy input must have bool dtype.
fn parse_fixed_vertices(value: &Bound<'_, PyAny>, expected: usize) -> PyResult<Vec<bool>> {
    let bad_type = || PyTypeError::new_err("fixed_vertices must be a one-dimensional boolean mask");
    let bad_length = |got| {
        errors::parameter_error(
            format!("fixed_vertices length {got} does not match coordinate count {expected}"),
            "fixed_vertices",
        )
    };
    if let Ok(array) = value.cast::<PyUntypedArray>() {
        if array.ndim() != 1 || array.dtype().kind() != b'b' {
            return Err(bad_type());
        }
        if numpy::PyUntypedArrayMethods::len(array) != expected {
            return Err(bad_length(numpy::PyUntypedArrayMethods::len(array)));
        }
        // Use the same noncanonical-byte-safe copy as row indexing.
        return match crate::array::numpy_fancy_index(value, "fixed_vertices", "fixed_vertices")? {
            Some(crate::array::NumpyFancyIndex::Mask(mask)) => Ok(mask),
            _ => Err(bad_type()),
        };
    }
    crate::collect_py_iter_exact(
        value,
        expected,
        |item| item.extract::<bool>().map_err(|_| bad_type()),
        bad_length,
    )
}

fn validate_segmentize_options(
    fraction: bool,
    path: Option<NavigationPath>,
    selection: crate::crs::MetricSelection,
    unit: Option<DistanceUnit>,
) -> PyResult<()> {
    if fraction && unit.is_some() {
        return Err(GeometryError::new_err(
            "segmentize fraction= subdivides by a share of each segment and has no unit; \
             pass max_length= to use unit=",
        ));
    }
    if path.is_some() && selection == crate::crs::MetricSelection::Cartesian {
        return Err(GeometryError::new_err(
            "explicit routes require a physical metric",
        ));
    }
    Ok(())
}

#[pymethods]
impl PyGeometry {
    #[doc = doc_buffer!(scalar)]
    #[pyo3(
        signature = (distance, *, cap_style = BufferCapStyle::Round, join_style = BufferJoinStyle::Round, tolerance = None, miter_limit = DEFAULT_MITER_LIMIT, side = BufferSide::Both, metric = None, unit = None),
        text_signature = "($self, distance, *, cap_style='round', join_style='round', tolerance=None, miter_limit=5.0, side='both', metric=None, unit=None)"
    )]
    pub fn buffer(
        &self,
        py: Python<'_>,
        distance: &Bound<'_, PyAny>,
        cap_style: BufferCapStyle,
        join_style: BufferJoinStyle,
        tolerance: Option<&Bound<'_, PyAny>>,
        miter_limit: f64,
        side: BufferSide,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<crate::Typed> {
        let distance = F64Param::parse_raw(distance, "distance", unary_len!(scalar))?;
        distance.ensure_finite("distance")?;
        let tolerance = parse_constructive_tolerance(tolerance, "buffer")?;
        let miter_limit = validate_buffer_miter_limit(miter_limit)?;
        crate::dispatch::unary_scalar_shape_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::Buffer),
            unit,
            parse_metric(metric)?,
            move |data, ctx| {
                kernels::unary_buffer(
                    data,
                    ctx,
                    &distance,
                    cap_style,
                    join_style,
                    tolerance,
                    miter_limit,
                    side,
                )
            },
        )
        .map_err(|err| note_scalar_geometry_type_got(err, self))
    }

    #[doc = doc_offset_curve!(scalar)]
    #[pyo3(
        signature = (distance, *, join_style = BufferJoinStyle::Round, tolerance = None, miter_limit = DEFAULT_MITER_LIMIT, mode = OffsetMode::Clean, metric = None, unit = None),
        text_signature = "($self, distance, *, join_style='round', tolerance=None, miter_limit=5.0, mode='clean', metric=None, unit=None)"
    )]
    pub fn offset_curve(
        &self,
        py: Python<'_>,
        distance: &Bound<'_, PyAny>,
        join_style: BufferJoinStyle,
        tolerance: Option<&Bound<'_, PyAny>>,
        miter_limit: f64,
        mode: OffsetMode,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<crate::Typed> {
        let distance = F64Param::parse_raw(distance, "distance", unary_len!(scalar))?;
        distance.ensure_finite("distance")?;
        let tolerance = parse_constructive_tolerance(tolerance, "offset_curve")?;
        let miter_limit = validate_buffer_miter_limit(miter_limit)?;
        crate::dispatch::unary_scalar_shape_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::OffsetCurve),
            unit,
            parse_metric(metric)?,
            move |data, ctx| {
                kernels::unary_offset_curve(
                    data,
                    ctx,
                    &distance,
                    join_style,
                    tolerance,
                    miter_limit,
                    mode,
                )
            },
        )
        .map_err(|err| note_scalar_geometry_type_got(err, self))
    }

    #[doc = doc_simplify!(scalar)]
    #[pyo3(
        signature = (tolerance, *, method = SimplifyMethod::Vw, preserve_topology = true, metric = None, unit = None),
        text_signature = "($self, tolerance, *, method='vw', preserve_topology=True, metric=None, unit=None)"
    )]
    pub fn simplify(
        &self,
        py: Python<'_>,
        tolerance: &Bound<'_, PyAny>,
        method: SimplifyMethod,
        preserve_topology: bool,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<crate::DistanceUnit>,
    ) -> PyResult<crate::Typed> {
        let tolerance = F64Param::parse_raw(tolerance, "tolerance", unary_len!(scalar))?;
        tolerance.require_non_negative("tolerance")?;
        crate::dispatch::unary_scalar_shape_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::Simplify),
            unit,
            parse_metric(metric)?,
            move |data, ctx| {
                kernels::unary_simplify(data, ctx, &tolerance, method, preserve_topology)
            },
        )
    }

    #[doc = doc_round_corners!(scalar)]
    #[pyo3(signature = (max_displacement, *, tolerance = None, fixed_vertices = None))]
    pub fn round_corners(
        &self,
        py: Python<'_>,
        max_displacement: &Bound<'_, PyAny>,
        tolerance: Option<&Bound<'_, PyAny>>,
        fixed_vertices: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<crate::Typed> {
        let limit = F64Param::parse_raw(max_displacement, "max_displacement", unary_len!(scalar))?;
        limit.require_non_negative("max_displacement")?;
        let tolerance = parse_constructive_tolerance(tolerance, "round_corners")?;
        let vertices = fixed_vertices
            .map(|value| {
                parse_fixed_vertices(
                    value,
                    measure_shape(py, self.shape.shape())?.len_for_python()?,
                )
            })
            .transpose()?;
        let mut fixed = vertices.as_deref();
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::RoundCorners,
            None,
            default,
            move |data, ctx| {
                let mut budget =
                    crate::geometry::ExpansionBudget::new("round_corners", "tolerance");
                data.shape().round_corners_budgeted(
                    limit.get(ctx.lane.row()),
                    tolerance,
                    &mut fixed,
                    &mut budget,
                )
            }
        )
    }

    #[doc = doc_smooth!(scalar)]
    #[pyo3(
        signature = (*, tolerance = None, method = SmoothMethod::Chaikin, keep_endpoints = true),
        text_signature = "($self, *, tolerance=None, method='chaikin', keep_endpoints=True)"
    )]
    pub fn smooth(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        method: SmoothMethod,
        keep_endpoints: bool,
    ) -> PyResult<crate::Typed> {
        let tolerance = parse_constructive_tolerance(tolerance, "smooth")?;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Smooth,
            None,
            default,
            move |data, ctx| {
                kernels::unary_smooth(data, ctx, tolerance, method, keep_endpoints)
            }
        )
    }

    #[doc = doc_snap_to_grid!(scalar)]
    #[pyo3(
        signature = (grid_size, *, origin = GridOrigin::DEFAULT, repair = false),
        text_signature = "($self, grid_size, *, origin=(0.0, 0.0), repair=False)"
    )]
    pub fn snap_to_grid(
        &self,
        py: Python<'_>,
        grid_size: &Bound<'_, PyAny>,
        origin: GridOrigin,
        repair: bool,
    ) -> PyResult<crate::Typed> {
        let grid = parse_snap_grid(grid_size, origin)?;
        let op = if repair {
            crate::dispatch::Operation::Repair
        } else {
            crate::dispatch::Operation::SnapToGrid
        };
        unary_spine_shapes!(scalar, py, self, op, None, default, move |data, ctx| {
            kernels::unary_snap_to_grid(data, ctx, grid, repair)
        })
    }

    #[doc = doc_remove_repeated_points!(scalar)]
    #[pyo3(
        signature = (*, tolerance = DefaultedF64Input::Default(0.0), metric = None, unit = None),
        text_signature = "($self, *, tolerance=0.0, metric=None, unit=None)"
    )]
    pub fn remove_repeated_points(
        &self,
        py: Python<'_>,
        tolerance: DefaultedF64Input,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<crate::Typed> {
        let tolerance = tolerance.resolve_raw(py, "tolerance", unary_len!(scalar))?;
        tolerance.require_non_negative("tolerance")?;
        crate::dispatch::unary_scalar_shape_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::RemoveRepeatedPoints),
            unit,
            parse_metric(metric)?,
            move |data, ctx| kernels::unary_remove_repeated_points(data, ctx, &tolerance),
        )
    }

    #[doc = doc_remove_empty_parts!("Geometry")]
    pub fn remove_empty_parts(&self, py: Python<'_>) -> PyResult<crate::Typed> {
        let replacement = py.detach(|| self.shape.shape().remove_empty_parts())?;
        Ok(crate::Typed(replacement.map_or_else(
            || self.clone(),
            |shape| self.with_shape(shape),
        )))
    }

    #[doc = doc_segmentize!(scalar)]
    #[pyo3(
        signature = (max_length = None, /, *, fraction = None, path = None, metric = None, unit = None),
        text_signature = "($self, max_length=None, /, *, fraction=None, path=None, metric=None, unit=None)"
    )]
    pub fn segmentize(
        &self,
        py: Python<'_>,
        max_length: Option<&Bound<'_, PyAny>>,
        fraction: Option<&Bound<'_, PyAny>>,
        path: Option<NavigationPath>,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<crate::Typed> {
        let selection = parse_metric(metric)?;
        validate_segmentize_options(fraction.is_some(), path, selection, unit)?;
        match (max_length, fraction) {
            (Some(max_length), None) => {
                let max_length = F64Param::parse(max_length, "max_length", unary_len!(scalar))?;
                max_length.try_validate(|value| validate_max_segment_length(value).map(|_| ()))?;
                crate::dispatch::unary_scalar_shape_with_metric(
                    py,
                    self,
                    crate::dispatch::Operation::Metric(MetricOp::Segmentize),
                    unit,
                    selection,
                    move |data, ctx| kernels::unary_segmentize(data, ctx, &max_length, path),
                )
            },
            (None, Some(fraction)) => {
                let fraction = F64Param::parse_raw(fraction, "fraction", unary_len!(scalar))?;
                fraction.try_validate(|value| validate_densify_fraction(value).map(|_| ()))?;
                crate::dispatch::unary_scalar_shape_with_metric(
                    py,
                    self,
                    crate::dispatch::Operation::Metric(MetricOp::Segmentize),
                    None,
                    selection,
                    move |data, ctx| kernels::unary_densify(data, ctx, &fraction, path),
                )
            },
            _ => Err(GeometryError::new_err(
                "segmentize requires exactly one of max_length or fraction",
            )),
        }
    }

    #[doc = doc_subdivide!(scalar)]
    #[pyo3(signature = (*, max_vertices = 256))]
    pub fn subdivide(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = crate::strict_i64)] max_vertices: i64,
    ) -> PyResult<PyGeometryArray> {
        self.reject_curves("subdivide")?;
        self.subdivide_parts(py, max_vertices)
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_buffer!(array)]
    #[pyo3(
        signature = (distance, *, cap_style = BufferCapStyle::Round, join_style = BufferJoinStyle::Round, tolerance = None, miter_limit = DEFAULT_MITER_LIMIT, side = BufferSide::Both, metric = None, unit = None),
        text_signature = "($self, distance, *, cap_style='round', join_style='round', tolerance=None, miter_limit=5.0, side='both', metric=None, unit=None)"
    )]
    pub fn buffer(
        &self,
        py: Python<'_>,
        distance: &Bound<'_, PyAny>,
        cap_style: BufferCapStyle,
        join_style: BufferJoinStyle,
        tolerance: Option<&Bound<'_, PyAny>>,
        miter_limit: f64,
        side: BufferSide,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Self> {
        let distance = F64Param::parse_raw(distance, "distance", unary_len!(array, self))?;
        distance.ensure_finite("distance")?;
        let tolerance = parse_constructive_tolerance(tolerance, "buffer")?;
        let selection = parse_metric(metric)?;
        let miter_limit = validate_buffer_miter_limit(miter_limit)?;
        if let Some(result) = self
            .buffer_points_unary_packed(py, &distance, tolerance, side, selection, unit)
            .map_err(|err| note_array_geometry_type_got(err, self))?
        {
            return Ok(result);
        }
        crate::dispatch::unary_array_shapes_budgeted(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::Buffer),
            unit,
            selection,
            "tolerance",
            move |data, ctx, budget| {
                kernels::unary_buffer_budgeted(
                    data,
                    ctx,
                    &distance,
                    cap_style,
                    join_style,
                    tolerance,
                    miter_limit,
                    side,
                    budget,
                )
            },
        )
        .map_err(|err| note_array_geometry_type_got(err, self))
    }

    #[doc = doc_offset_curve!(array)]
    #[pyo3(
        signature = (distance, *, join_style = BufferJoinStyle::Round, tolerance = None, miter_limit = DEFAULT_MITER_LIMIT, mode = OffsetMode::Clean, metric = None, unit = None),
        text_signature = "($self, distance, *, join_style='round', tolerance=None, miter_limit=5.0, mode='clean', metric=None, unit=None)"
    )]
    pub fn offset_curve(
        &self,
        py: Python<'_>,
        distance: &Bound<'_, PyAny>,
        join_style: BufferJoinStyle,
        tolerance: Option<&Bound<'_, PyAny>>,
        miter_limit: f64,
        mode: OffsetMode,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Self> {
        let distance = F64Param::parse_raw(distance, "distance", unary_len!(array, self))?;
        distance.ensure_finite("distance")?;
        let tolerance = parse_constructive_tolerance(tolerance, "offset_curve")?;
        let miter_limit = validate_buffer_miter_limit(miter_limit)?;
        crate::dispatch::unary_array_shapes_budgeted(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::OffsetCurve),
            unit,
            parse_metric(metric)?,
            "tolerance",
            move |data, ctx, budget| {
                kernels::unary_offset_curve_budgeted(
                    data,
                    ctx,
                    &distance,
                    join_style,
                    tolerance,
                    miter_limit,
                    mode,
                    budget,
                )
            },
        )
        .map_err(|err| note_array_geometry_type_got(err, self))
    }

    #[doc = doc_simplify!(array)]
    #[pyo3(
        signature = (tolerance, *, method = SimplifyMethod::Vw, preserve_topology = true, metric = None, unit = None),
        text_signature = "($self, tolerance, *, method='vw', preserve_topology=True, metric=None, unit=None)"
    )]
    pub fn simplify(
        &self,
        py: Python<'_>,
        tolerance: &Bound<'_, PyAny>,
        method: SimplifyMethod,
        preserve_topology: bool,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<crate::DistanceUnit>,
    ) -> PyResult<Self> {
        let tolerance = F64Param::parse_raw(tolerance, "tolerance", unary_len!(array, self))?;
        tolerance.require_non_negative("tolerance")?;
        crate::dispatch::unary_array_shapes_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::Simplify),
            unit,
            parse_metric(metric)?,
            Some(&crate::dispatch::PackedUnary::Simplify {
                tolerance: tolerance.clone(),
                method,
                preserve_topology,
            }),
            move |data, ctx| {
                kernels::unary_simplify(data, ctx, &tolerance, method, preserve_topology)
            },
        )
    }

    #[doc = doc_round_corners!(array)]
    #[pyo3(signature = (max_displacement, *, tolerance = None, fixed_vertices = None))]
    pub fn round_corners(
        &self,
        py: Python<'_>,
        max_displacement: &Bound<'_, PyAny>,
        tolerance: Option<&Bound<'_, PyAny>>,
        fixed_vertices: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let limit = F64Param::parse_raw(
            max_displacement,
            "max_displacement",
            unary_len!(array, self),
        )?;
        limit.require_non_negative("max_displacement")?;
        let tolerance = parse_constructive_tolerance(tolerance, "round_corners")?;
        let vertices = fixed_vertices
            .map(|value| parse_fixed_vertices(value, self.coordinate_view().len_for_python(py)?))
            .transpose()?;
        let mut fixed = vertices.as_deref();
        crate::dispatch::unary_array_shapes_budgeted(
            py,
            self,
            crate::dispatch::Operation::RoundCorners,
            None,
            crate::crs::MetricSelection::Default,
            "tolerance",
            move |data, ctx, budget| {
                data.shape().round_corners_budgeted(
                    limit.get(ctx.lane.row()),
                    tolerance,
                    &mut fixed,
                    budget,
                )
            },
        )
    }

    #[doc = doc_smooth!(array)]
    #[pyo3(
        signature = (*, tolerance = None, method = SmoothMethod::Chaikin, keep_endpoints = true),
        text_signature = "($self, *, tolerance=None, method='chaikin', keep_endpoints=True)"
    )]
    pub fn smooth(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        method: SmoothMethod,
        keep_endpoints: bool,
    ) -> PyResult<Self> {
        let tolerance = parse_constructive_tolerance(tolerance, "smooth")?;
        crate::dispatch::unary_array_shapes_budgeted(
            py,
            self,
            crate::dispatch::Operation::Smooth,
            None,
            crate::crs::MetricSelection::Default,
            "tolerance",
            move |data, ctx, budget| {
                kernels::unary_smooth_budgeted(data, ctx, tolerance, method, keep_endpoints, budget)
            },
        )
    }

    #[doc = doc_snap_to_grid!(array)]
    #[pyo3(
        signature = (grid_size, *, origin = GridOrigin::DEFAULT, repair = false),
        text_signature = "($self, grid_size, *, origin=(0.0, 0.0), repair=False)"
    )]
    pub fn snap_to_grid(
        &self,
        py: Python<'_>,
        grid_size: &Bound<'_, PyAny>,
        origin: GridOrigin,
        repair: bool,
    ) -> PyResult<Self> {
        let grid = parse_snap_grid(grid_size, origin)?;
        let op = if repair {
            crate::dispatch::Operation::Repair
        } else {
            crate::dispatch::Operation::SnapToGrid
        };
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            op,
            None,
            crate::dispatch::PackedUnary::SnapToGrid(grid),
            move |data, ctx| { kernels::unary_snap_to_grid(data, ctx, grid, repair) }
        )
    }

    #[doc = doc_remove_repeated_points!(array)]
    #[pyo3(
        signature = (*, tolerance = DefaultedF64Input::Default(0.0), metric = None, unit = None),
        text_signature = "($self, *, tolerance=0.0, metric=None, unit=None)"
    )]
    pub fn remove_repeated_points(
        &self,
        py: Python<'_>,
        tolerance: DefaultedF64Input,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Self> {
        let tolerance = tolerance.resolve_raw(py, "tolerance", unary_len!(array, self))?;
        tolerance.require_non_negative("tolerance")?;
        crate::dispatch::unary_array_shapes_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::RemoveRepeatedPoints),
            unit,
            parse_metric(metric)?,
            Some(&crate::dispatch::PackedUnary::RemoveRepeatedPoints {
                tolerance: tolerance.clone(),
            }),
            move |data, ctx| kernels::unary_remove_repeated_points(data, ctx, &tolerance),
        )
    }

    #[doc = doc_remove_empty_parts!("GeometryArray")]
    pub fn remove_empty_parts(&self, py: Python<'_>) -> PyResult<Self> {
        // Packed rows are atomic: no members can be removed.
        if matches!(self.storage(), GeometryArrayStorage::Packed(_)) {
            return Ok(self.clone());
        }
        self.map_shapes_shared_detached(py, Shape::remove_empty_parts)
    }

    #[doc = doc_segmentize!(array)]
    #[pyo3(
        signature = (max_length = None, /, *, fraction = None, path = None, metric = None, unit = None),
        text_signature = "($self, max_length=None, /, *, fraction=None, path=None, metric=None, unit=None)"
    )]
    pub fn segmentize(
        &self,
        py: Python<'_>,
        max_length: Option<&Bound<'_, PyAny>>,
        fraction: Option<&Bound<'_, PyAny>>,
        path: Option<NavigationPath>,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Self> {
        let selection = parse_metric(metric)?;
        validate_segmentize_options(fraction.is_some(), path, selection, unit)?;
        match (max_length, fraction) {
            (Some(max_length), None) => {
                let max_length =
                    F64Param::parse(max_length, "max_length", unary_len!(array, self))?;
                max_length.try_validate(|value| validate_max_segment_length(value).map(|_| ()))?;
                crate::dispatch::unary_array_shapes_with_metric(
                    py,
                    self,
                    crate::dispatch::Operation::Metric(MetricOp::Segmentize),
                    unit,
                    selection,
                    Some(&crate::dispatch::PackedUnary::Segmentize {
                        max_segment_length: max_length.clone(),
                        path,
                    }),
                    move |data, ctx| kernels::unary_segmentize(data, ctx, &max_length, path),
                )
            },
            (None, Some(fraction)) => {
                let fraction = F64Param::parse_raw(fraction, "fraction", unary_len!(array, self))?;
                fraction.try_validate(|value| validate_densify_fraction(value).map(|_| ()))?;
                crate::dispatch::unary_array_shapes_with_metric(
                    py,
                    self,
                    crate::dispatch::Operation::Metric(MetricOp::Segmentize),
                    None,
                    selection,
                    Some(&crate::dispatch::PackedUnary::Densify {
                        fraction: fraction.clone(),
                        path,
                    }),
                    move |data, ctx| kernels::unary_densify(data, ctx, &fraction, path),
                )
            },
            _ => Err(GeometryError::new_err(
                "segmentize requires exactly one of max_length or fraction",
            )),
        }
    }

    #[doc = doc_subdivide!(array)]
    #[pyo3(signature = (*, max_vertices = 256))]
    pub fn subdivide(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = crate::strict_i64)] max_vertices: i64,
    ) -> PyResult<ListArray> {
        self.reject_curves("subdivide")?;
        self.subdivide_rows(py, max_vertices)
    }
}
