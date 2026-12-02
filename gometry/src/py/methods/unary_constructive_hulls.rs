use crate::dispatch::{MetricOp, kernels};
use crate::py::circles::CircleOutput;
use crate::py::errors::{note_array_geometry_type_got, note_scalar_geometry_type_got};
use crate::py::methods::unary_constructive_methods::{
    Bound, DefaultedF64Input, DistanceUnit, F64Param, Py, PyAny, PyErr, PyGeometry,
    PyGeometryArray, PyResult, Python, pymethods,
};
use crate::py::metric::parse_metric;

unary_shape_method!(
    centroid,
    (Metric Centroid),
    doc_centroid,
    kernels::unary_centroid,
    metric_shape
);
unary_shape_method!(
    point_on_surface,
    PointOnSurface,
    doc_point_on_surface,
    kernels::unary_point_on_surface,
    synthesized
);
unary_shape_method!(
    convex_hull,
    ConvexHull,
    doc_convex_hull,
    kernels::unary_convex_hull,
    kernels::unary_convex_hull_array,
    synthesized
);
unary_shape_method!(
    polylabel,
    (Metric Polylabel),
    doc_polylabel,
    kernels::unary_polylabel,
    tolerance_unit
);
unary_shape_method!(
    minimum_width,
    (Metric MinimumWidth),
    doc_minimum_width,
    kernels::unary_minimum_width,
    f64_cartesian
);
unary_shape_method!(
    boundary,
    Boundary,
    doc_boundary,
    kernels::unary_boundary,
    kernels::unary_boundary_array,
    synthesized
);
#[pymethods]
impl PyGeometry {
    #[doc = doc_minimum_clearance!(scalar)]
    #[pyo3(signature = (*, unit = None, metric = None))]
    pub fn minimum_clearance(
        &self,
        py: Python<'_>,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<f64> {
        crate::dispatch::unary_scalar_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MinimumClearance),
            unit,
            parse_metric(metric)?,
            kernels::unary_minimum_clearance,
        )
    }

    #[doc = doc_minimum_clearance_line!(scalar)]
    #[pyo3(signature = (*, unit = None, metric = None))]
    pub fn minimum_clearance_line(
        &self,
        py: Python<'_>,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<crate::Typed> {
        crate::dispatch::unary_scalar_shape_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MinimumClearanceLine),
            unit,
            parse_metric(metric)?,
            kernels::unary_minimum_clearance_line,
        )
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_minimum_clearance!(array)]
    #[pyo3(signature = (*, unit = None, metric = None))]
    pub fn minimum_clearance(
        &self,
        py: Python<'_>,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        crate::dispatch::unary_array_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MinimumClearance),
            unit,
            parse_metric(metric)?,
            None,
            kernels::unary_minimum_clearance,
        )
    }

    #[doc = doc_minimum_clearance_line!(array)]
    #[pyo3(signature = (*, unit = None, metric = None))]
    pub fn minimum_clearance_line(
        &self,
        py: Python<'_>,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        crate::dispatch::unary_array_shapes_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MinimumClearanceLine),
            unit,
            parse_metric(metric)?,
            None,
            kernels::unary_minimum_clearance_line_array,
        )
    }
}

fn parse_envelope_tolerance(
    value: Option<&Bound<'_, PyAny>>,
    row_count: usize,
) -> PyResult<Option<F64Param>> {
    let tolerance = value
        .map(|value| F64Param::parse_raw(value, "tolerance", row_count))
        .transpose()?;
    if let Some(tolerance) = &tolerance {
        tolerance.try_validate(|value| {
            crate::NonNegative::try_new("tolerance", value)
                .map(|_| ())
                .map_err(PyErr::from)
        })?;
    }
    Ok(tolerance)
}

fn parse_circle_tolerance(value: Option<&Bound<'_, PyAny>>) -> PyResult<Option<f64>> {
    value
        .map(|value| {
            let value = crate::f64_scalar_named("tolerance", value)?.ok_or_else(|| {
                PyErr::from(crate::geometry::GeometryErrorKind::message(
                    "circle tolerance must be a scalar",
                ))
            })?;
            crate::NonNegative::try_new("tolerance", value)
                .map(crate::NonNegative::get)
                .map_err(PyErr::from)
        })
        .transpose()
}

#[pymethods]
impl PyGeometry {
    #[doc = doc_envelope!(scalar)]
    #[pyo3(signature = (*, tolerance = None, unit = None))]
    pub fn envelope(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<crate::Typed> {
        let tolerance = parse_envelope_tolerance(tolerance, 1)?;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Envelope,
            unit,
            default,
            move |data, ctx| kernels::unary_envelope(data, ctx, tolerance.as_ref())
        )
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_envelope!(array)]
    #[pyo3(signature = (*, tolerance = None, unit = None))]
    pub fn envelope(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Self> {
        let tolerance = parse_envelope_tolerance(tolerance, self.len())?;
        unary_spine_shapes!(
            array,
            py,
            self,
            crate::dispatch::Operation::Envelope,
            unit,
            synthesized,
            move |data, ctx| kernels::unary_envelope(data, ctx, tolerance.as_ref())
        )
    }
}

#[pymethods]
impl PyGeometry {
    #[doc = doc_concave_hull!(scalar)]
    #[pyo3(
        signature = (*, concavity = DefaultedF64Input::Default(2.0), length_threshold = DefaultedF64Input::Default(0.0), metric = None, unit = None, allow_holes = false),
        text_signature = "($self, *, concavity=2.0, length_threshold=0.0, metric=None, unit=None, allow_holes=False)"
    )]
    pub fn concave_hull(
        &self,
        py: Python<'_>,
        concavity: DefaultedF64Input,
        length_threshold: DefaultedF64Input,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
        allow_holes: bool,
    ) -> PyResult<crate::Typed> {
        let concavity = concavity.resolve_raw(py, "concavity", unary_len!(scalar))?;
        concavity.require_non_negative("concavity")?;
        let length_threshold =
            length_threshold.resolve_raw(py, "length_threshold", unary_len!(scalar))?;
        length_threshold.require_non_negative("length_threshold")?;
        let metric = parse_metric(metric)?;
        unary_spine_shapes_with_metric!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::ConcaveHull),
            unit,
            metric,
            move |data, ctx| {
                kernels::unary_concave_hull(data, ctx, &concavity, &length_threshold, allow_holes)
            }
        )
    }
    #[doc = doc_maximum_inscribed_circle!(scalar)]
    #[pyo3(
        signature = (*, tolerance = None, metric = None, unit = None),
        text_signature = "($self, *, tolerance=None, metric=None, unit=None)"
    )]
    pub fn maximum_inscribed_circle(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Py<PyAny>> {
        let tolerance = parse_circle_tolerance(tolerance)?;
        let (circle, context) = crate::dispatch::unary_circle_scalar(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MaximumInscribedCircle),
            unit,
            parse_metric(metric)?,
            move |data, ctx| kernels::unary_circle(data, ctx, tolerance, true),
        )
        .map_err(|err| note_scalar_geometry_type_got(err, self))?;
        circle.into_py(py, &context)
    }
    #[doc = doc_minimum_bounding_circle!(scalar)]
    #[pyo3(signature = (*, tolerance = None, metric = None, unit = None))]
    pub fn minimum_bounding_circle(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Py<PyAny>> {
        let tolerance = parse_circle_tolerance(tolerance)?;
        let (circle, context) = crate::dispatch::unary_circle_scalar(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MinimumBoundingCircle),
            unit,
            parse_metric(metric)?,
            move |data, ctx| kernels::unary_circle(data, ctx, tolerance, false),
        )?;
        circle.into_py(py, &context)
    }
    #[doc = doc_minimum_rotated_rectangle!(scalar)]
    pub fn minimum_rotated_rectangle(&self, py: Python<'_>) -> PyResult<crate::Typed> {
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::MinimumRotatedRectangle,
            None,
            default,
            kernels::unary_minimum_rotated_rectangle
        )
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_concave_hull!(array)]
    #[pyo3(
        signature = (*, concavity = DefaultedF64Input::Default(2.0), length_threshold = DefaultedF64Input::Default(0.0), metric = None, unit = None, allow_holes = false),
        text_signature = "($self, *, concavity=2.0, length_threshold=0.0, metric=None, unit=None, allow_holes=False)"
    )]
    pub fn concave_hull(
        &self,
        py: Python<'_>,
        concavity: DefaultedF64Input,
        length_threshold: DefaultedF64Input,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
        allow_holes: bool,
    ) -> PyResult<Self> {
        let concavity = concavity.resolve_raw(py, "concavity", unary_len!(array, self))?;
        concavity.require_non_negative("concavity")?;
        let length_threshold =
            length_threshold.resolve_raw(py, "length_threshold", unary_len!(array, self))?;
        length_threshold.require_non_negative("length_threshold")?;
        let metric = parse_metric(metric)?;
        unary_spine_shapes_with_metric!(
            array,
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::ConcaveHull),
            unit,
            metric,
            move |data, ctx| {
                kernels::unary_concave_hull(data, ctx, &concavity, &length_threshold, allow_holes)
            }
        )
    }
    #[doc = doc_maximum_inscribed_circle!(array)]
    #[pyo3(
        signature = (*, tolerance = None, metric = None, unit = None),
        text_signature = "($self, *, tolerance=None, metric=None, unit=None)"
    )]
    pub fn maximum_inscribed_circle(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Py<PyAny>> {
        let tolerance = parse_circle_tolerance(tolerance)?;
        let (circles, context) = crate::dispatch::unary_circle_array(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MaximumInscribedCircle),
            unit,
            parse_metric(metric)?,
            move |data, ctx| kernels::unary_circle(data, ctx, tolerance, true),
        )
        .map_err(|err| note_array_geometry_type_got(err, self))?;
        CircleOutput::bulk_into_py(circles, py, context)
    }
    #[doc = doc_minimum_bounding_circle!(array)]
    #[pyo3(signature = (*, tolerance = None, metric = None, unit = None))]
    pub fn minimum_bounding_circle(
        &self,
        py: Python<'_>,
        tolerance: Option<&Bound<'_, PyAny>>,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Py<PyAny>> {
        let tolerance = parse_circle_tolerance(tolerance)?;
        let (circles, context) = crate::dispatch::unary_circle_array(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::MinimumBoundingCircle),
            unit,
            parse_metric(metric)?,
            move |data, ctx| kernels::unary_circle(data, ctx, tolerance, false),
        )?;
        CircleOutput::bulk_into_py(circles, py, context)
    }
    #[doc = doc_minimum_rotated_rectangle!(array)]
    pub fn minimum_rotated_rectangle(&self, py: Python<'_>) -> PyResult<Self> {
        unary_spine_shapes!(
            array,
            py,
            self,
            crate::dispatch::Operation::MinimumRotatedRectangle,
            None,
            default,
            kernels::unary_minimum_rotated_rectangle_array
        )
    }
}
