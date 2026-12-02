use crate::dispatch::kernels;
use crate::geometry::circular_arc::Linearization;
use crate::py::methods::unary_transform_methods::{
    Bound, DefaultedF64Input, GeometryArrayStorage, OriginSpec, PyAny, PyGeometry, PyGeometryArray,
    PyResult, Python, angle_radians, finite_f64_required, parse_affine_matrix, pymethods,
};
use crate::py::support::parse_precision;

unary_shape_method!(reverse, Reverse, doc_reverse, kernels::unary_reverse);
unary_shape_method!(swap_xy, SwapXy, doc_swap_xy, kernels::unary_swap_xy);

#[pymethods]
impl PyGeometry {
    #[doc = doc_normalize!(scalar)]
    pub fn normalize(&self, py: Python<'_>) -> PyResult<crate::Typed> {
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Normalize,
            None,
            default,
            kernels::unary_normalize
        )
    }

    #[doc = doc_orient_polygons!(scalar)]
    #[pyo3(signature = (*, ccw = true))]
    pub fn orient_polygons(&self, py: Python<'_>, ccw: bool) -> PyResult<crate::Typed> {
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::OrientPolygons,
            None,
            default,
            move |data, ctx| kernels::unary_orient_polygons(data, ctx, ccw)
        )
    }

    #[doc = doc_quantize!(scalar)]
    pub fn quantize(&self, py: Python<'_>, precision: &Bound<'_, PyAny>) -> PyResult<crate::Typed> {
        let precision = parse_precision(precision)?;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Quantize,
            None,
            default,
            move |data, ctx| kernels::unary_quantize(data, ctx, precision)
        )
    }

    #[doc = doc_affine_transform!(scalar)]
    pub fn affine_transform(
        &self,
        py: Python<'_>,
        matrix: &Bound<'_, PyAny>,
    ) -> PyResult<crate::Typed> {
        let matrix = parse_affine_matrix(matrix)?;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::AffineTransform,
            None,
            default,
            move |data, ctx| kernels::unary_affine_transform(data, ctx, &matrix)
        )
    }

    #[doc = doc_translate!(scalar)]
    pub fn translate(
        &self,
        py: Python<'_>,
        x_offset: &Bound<'_, PyAny>,
        y_offset: &Bound<'_, PyAny>,
    ) -> PyResult<crate::Typed> {
        let xoff = finite_f64_required("x_offset", x_offset)?;
        let yoff = finite_f64_required("y_offset", y_offset)?;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Translate,
            None,
            default,
            move |data, ctx| kernels::unary_translate(data, ctx, xoff, yoff)
        )
    }

    #[doc = doc_rotate!(scalar)]
    #[pyo3(
        signature = (angle, *, origin = OriginSpec::Centroid, radians = false),
        text_signature = "($self, angle, *, origin='centroid', radians=False)"
    )]
    pub fn rotate(
        &self,
        py: Python<'_>,
        angle: &Bound<'_, PyAny>,
        origin: OriginSpec,
        radians: bool,
    ) -> PyResult<crate::Typed> {
        let angle = angle_radians("angle", angle, radians)?;
        let spec = origin;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Rotate,
            None,
            default,
            move |data, ctx| kernels::unary_rotate(data, ctx, angle, spec)
        )
    }

    #[doc = doc_scale!(scalar)]
    #[pyo3(
        signature = (x_factor, y_factor = None, *, origin = OriginSpec::Centroid),
        text_signature = "($self, x_factor, y_factor=None, *, origin='centroid')"
    )]
    pub fn scale(
        &self,
        py: Python<'_>,
        x_factor: &Bound<'_, PyAny>,
        y_factor: Option<&Bound<'_, PyAny>>,
        origin: OriginSpec,
    ) -> PyResult<crate::Typed> {
        let xfact = finite_f64_required("x_factor", x_factor)?;
        let yfact = match y_factor {
            Some(y_factor) => finite_f64_required("y_factor", y_factor)?,
            None => xfact,
        };
        let spec = origin;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Scale,
            None,
            default,
            move |data, ctx| kernels::unary_scale(data, ctx, xfact, yfact, spec)
        )
    }

    #[doc = doc_skew!(scalar)]
    #[pyo3(
        signature = (x_angle = DefaultedF64Input::Default(0.0), y_angle = DefaultedF64Input::Default(0.0), *, origin = OriginSpec::Centroid, radians = false),
        text_signature = "($self, x_angle=0.0, y_angle=0.0, *, origin='centroid', radians=False)"
    )]
    pub fn skew(
        &self,
        py: Python<'_>,
        x_angle: DefaultedF64Input,
        y_angle: DefaultedF64Input,
        origin: OriginSpec,
        radians: bool,
    ) -> PyResult<crate::Typed> {
        let xs = if radians {
            x_angle.resolve_scalar(py, "x_angle")?
        } else {
            x_angle.resolve_scalar(py, "x_angle")?.to_radians()
        };
        let ys = if radians {
            y_angle.resolve_scalar(py, "y_angle")?
        } else {
            y_angle.resolve_scalar(py, "y_angle")?.to_radians()
        };
        let spec = origin;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Skew,
            None,
            default,
            move |data, ctx| kernels::unary_skew(data, ctx, xs, ys, spec)
        )
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_normalize!(array)]
    pub fn normalize(&self, py: Python<'_>) -> PyResult<Self> {
        if !matches!(self.storage(), GeometryArrayStorage::Mixed(_)) {
            return self.normalize_unary_packed(py);
        }
        unary_spine_shapes!(
            array,
            py,
            self,
            crate::dispatch::Operation::Normalize,
            None,
            default,
            kernels::unary_normalize
        )
    }

    #[doc = doc_orient_polygons!(array)]
    #[pyo3(signature = (*, ccw = true))]
    pub fn orient_polygons(&self, py: Python<'_>, ccw: bool) -> PyResult<Self> {
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            crate::dispatch::Operation::OrientPolygons,
            None,
            crate::dispatch::PackedUnary::OrientPolygons { ccw },
            move |data, ctx| kernels::unary_orient_polygons(data, ctx, ccw)
        )
    }

    #[doc = doc_quantize!(array)]
    pub fn quantize(&self, py: Python<'_>, precision: &Bound<'_, PyAny>) -> PyResult<Self> {
        let precision = parse_precision(precision)?;
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            crate::dispatch::Operation::Quantize,
            None,
            crate::dispatch::PackedUnary::Quantize { precision },
            move |data, ctx| kernels::unary_quantize(data, ctx, precision)
        )
    }

    #[doc = doc_affine_transform!(array)]
    pub fn affine_transform(&self, py: Python<'_>, matrix: &Bound<'_, PyAny>) -> PyResult<Self> {
        let matrix = parse_affine_matrix(matrix)?;
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            crate::dispatch::Operation::AffineTransform,
            None,
            crate::dispatch::PackedUnary::Affine { matrix },
            move |data, ctx| kernels::unary_affine_transform(data, ctx, &matrix)
        )
    }

    #[doc = doc_translate!(array)]
    pub fn translate(
        &self,
        py: Python<'_>,
        x_offset: &Bound<'_, PyAny>,
        y_offset: &Bound<'_, PyAny>,
    ) -> PyResult<Self> {
        let xoff = finite_f64_required("x_offset", x_offset)?;
        let yoff = finite_f64_required("y_offset", y_offset)?;
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            crate::dispatch::Operation::Translate,
            None,
            crate::dispatch::PackedUnary::Affine {
                matrix: [1.0, 0.0, 0.0, 1.0, xoff, yoff],
            },
            move |data, ctx| kernels::unary_translate(data, ctx, xoff, yoff)
        )
    }

    #[doc = doc_rotate!(array)]
    #[pyo3(
        signature = (angle, *, origin = OriginSpec::Centroid, radians = false),
        text_signature = "($self, angle, *, origin='centroid', radians=False)"
    )]
    pub fn rotate(
        &self,
        py: Python<'_>,
        angle: &Bound<'_, PyAny>,
        origin: OriginSpec,
        radians: bool,
    ) -> PyResult<Self> {
        let angle = angle_radians("angle", angle, radians)?;
        let spec = origin;
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            crate::dispatch::Operation::Rotate,
            None,
            crate::dispatch::PackedUnary::Rotate {
                origin: spec,
                angle_radians: angle,
            },
            move |data, ctx| kernels::unary_rotate(data, ctx, angle, spec)
        )
    }

    #[doc = doc_scale!(array)]
    #[pyo3(
        signature = (x_factor, y_factor = None, *, origin = OriginSpec::Centroid),
        text_signature = "($self, x_factor, y_factor=None, *, origin='centroid')"
    )]
    pub fn scale(
        &self,
        py: Python<'_>,
        x_factor: &Bound<'_, PyAny>,
        y_factor: Option<&Bound<'_, PyAny>>,
        origin: OriginSpec,
    ) -> PyResult<Self> {
        let xfact = finite_f64_required("x_factor", x_factor)?;
        let yfact = match y_factor {
            Some(y_factor) => finite_f64_required("y_factor", y_factor)?,
            None => xfact,
        };
        let spec = origin;
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            crate::dispatch::Operation::Scale,
            None,
            crate::dispatch::PackedUnary::Scale {
                origin: spec,
                xfact,
                yfact,
            },
            move |data, ctx| kernels::unary_scale(data, ctx, xfact, yfact, spec)
        )
    }

    #[doc = doc_skew!(array)]
    #[pyo3(
        signature = (x_angle = DefaultedF64Input::Default(0.0), y_angle = DefaultedF64Input::Default(0.0), *, origin = OriginSpec::Centroid, radians = false),
        text_signature = "($self, x_angle=0.0, y_angle=0.0, *, origin='centroid', radians=False)"
    )]
    pub fn skew(
        &self,
        py: Python<'_>,
        x_angle: DefaultedF64Input,
        y_angle: DefaultedF64Input,
        origin: OriginSpec,
        radians: bool,
    ) -> PyResult<Self> {
        let xs = if radians {
            x_angle.resolve_scalar(py, "x_angle")?
        } else {
            x_angle.resolve_scalar(py, "x_angle")?.to_radians()
        };
        let ys = if radians {
            y_angle.resolve_scalar(py, "y_angle")?
        } else {
            y_angle.resolve_scalar(py, "y_angle")?.to_radians()
        };
        let spec = origin;
        let tan_x = xs.tan();
        let tan_y = ys.tan();
        unary_spine_shapes_extras!(
            array,
            py,
            self,
            crate::dispatch::Operation::Skew,
            None,
            crate::dispatch::PackedUnary::Skew {
                origin: spec,
                tan_x,
                tan_y,
            },
            move |data, ctx| { kernels::unary_skew(data, ctx, xs, ys, spec) }
        )
    }
}

/// The arc discretization selected by `linearize`'s keyword arguments.
fn linearization(
    quadrant_segments: Option<i64>,
    max_deviation: Option<f64>,
) -> PyResult<Linearization> {
    match (quadrant_segments, max_deviation) {
        (Some(_), Some(_)) => Err(crate::GeometryError::new_err(
            "pass quadrant_segments or max_deviation, not both",
        )),
        (Some(segments), None) => u32::try_from(segments)
            .ok()
            .filter(|segments| *segments >= 1)
            .map(Linearization::QuadrantSegments)
            .ok_or_else(|| {
                crate::GeometryError::new_err(format!(
                    "quadrant_segments must be a positive integer, got {segments}"
                ))
            }),
        (None, Some(deviation)) if deviation.is_finite() && deviation > 0.0 => {
            Ok(Linearization::MaxDeviation(deviation))
        },
        (None, Some(deviation)) => Err(crate::GeometryError::new_err(format!(
            "max_deviation must be a positive finite distance, got {deviation}"
        ))),
        (None, None) => Ok(Linearization::DEFAULT),
    }
}

#[pymethods]
impl PyGeometry {
    #[doc = doc_linearize!(scalar)]
    #[pyo3(signature = (*, quadrant_segments = None, max_deviation = None))]
    pub fn linearize(
        &self,
        py: Python<'_>,
        quadrant_segments: Option<i64>,
        max_deviation: Option<f64>,
    ) -> PyResult<crate::Typed> {
        let policy = linearization(quadrant_segments, max_deviation)?;
        unary_spine_shapes!(
            scalar,
            py,
            self,
            crate::dispatch::Operation::Linearize,
            None,
            default,
            move |data, _ctx| kernels::unary_linearize(data, policy)
        )
    }
}

#[pymethods]
impl PyGeometryArray {
    #[doc = doc_linearize!(array)]
    #[pyo3(signature = (*, quadrant_segments = None, max_deviation = None))]
    pub fn linearize(
        &self,
        py: Python<'_>,
        quadrant_segments: Option<i64>,
        max_deviation: Option<f64>,
    ) -> PyResult<Self> {
        let policy = linearization(quadrant_segments, max_deviation)?;
        unary_spine_shapes!(
            array,
            py,
            self,
            crate::dispatch::Operation::Linearize,
            None,
            default,
            move |data, _ctx| kernels::unary_linearize(data, policy)
        )
    }
}
