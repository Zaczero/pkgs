//! Python boundary for the shared measurement-surface selection.

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyString};

use crate::crs::{MetricSelection, SphereRadius};
use crate::py::errors::GeometryError;

/// Spherical measuring surface with an optional radius in metres.
///
/// Parameters
/// ----------
/// radius : float or None, default None
///     A positive, finite radius in metres. When omitted or ``None``,
///     the operation uses the geographic CRS's authalic radius.
///
/// Notes
/// -----
/// This changes measurement, not the geometry's stored coordinates or model.
#[pyclass(name = "Sphere", module = "gometry", frozen, immutable_type)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct PySphere {
    radius: Option<SphereRadius>,
}

impl PySphere {
    /// Publish a sphere whose radius was resolved by the owning operation.
    pub(crate) const fn resolved(radius: SphereRadius) -> Self {
        Self {
            radius: Some(radius),
        }
    }
}

#[pymethods]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "PyO3 methods borrow the live Python object; their receivers do not extract a Rust value"
)]
impl PySphere {
    /// Select a spherical measuring surface.
    ///
    /// Parameters
    /// ----------
    /// radius : float or None, default None
    ///     Positive finite radius in metres. Omission uses the CRS authalic radius.
    ///
    /// Returns
    /// -------
    /// Sphere
    ///     A spherical metric with the specified radius policy.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If the explicit radius is not positive and finite.
    #[new]
    #[pyo3(signature = (radius=None))]
    fn new(radius: Option<f64>) -> PyResult<Self> {
        let radius = radius
            .map(|value| {
                SphereRadius::new(value).ok_or_else(|| {
                    GeometryError::new_err(
                        "Sphere radius must be a positive finite number of metres",
                    )
                })
            })
            .transpose()?;
        Ok(Self { radius })
    }

    /// The radius specified on this measuring surface.
    ///
    /// Returns
    /// -------
    /// float or None
    ///     The explicit radius in metres, or ``None`` to use the CRS
    ///     authalic radius at the point of measurement.
    #[getter]
    fn radius(&self) -> Option<f64> {
        self.radius.map(SphereRadius::get)
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> Py<PyAny> {
        let Ok(other) = other.cast::<Self>() else {
            return py.NotImplemented();
        };
        PyBool::new(py, self.radius == other.get().radius)
            .to_owned()
            .unbind()
            .into()
    }

    fn __hash__(&self) -> u64 {
        crate::collections::python_hash(&self.radius().map(f64::to_bits))
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let radius = self.radius().into_pyobject(py)?.repr()?;
        Ok(format!("Sphere(radius={radius})"))
    }

    const fn __copy__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    const fn __deepcopy__<'py>(
        slf: PyRef<'py, Self>,
        _memo: &Bound<'py, PyAny>,
    ) -> PyRef<'py, Self> {
        slf
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok((py.get_type::<Self>(), (self.radius(),))
            .into_pyobject(py)?
            .unbind()
            .into())
    }
}

/// Parse the public `metric` vocabulary once before detached execution.
pub(crate) fn parse_metric(value: Option<&Bound<'_, PyAny>>) -> PyResult<MetricSelection> {
    let Some(value) = value else {
        return Ok(MetricSelection::Default);
    };
    if value.is_none() {
        return Ok(MetricSelection::Default);
    }
    if let Ok(sphere) = value.cast::<PySphere>() {
        return Ok(MetricSelection::Sphere(sphere.get().radius));
    }
    if let Ok(name) = value.cast::<PyString>() {
        return match name.to_str()? {
            "cartesian" => Ok(MetricSelection::Cartesian),
            _ => Err(pyo3::exceptions::PyValueError::new_err(
                "metric must be None, 'cartesian', or Sphere",
            )),
        };
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "metric must be None, 'cartesian', or Sphere",
    ))
}

/// Parse a metric selector for a measurement defined only in a coordinate plane.
pub(crate) fn parse_cartesian_metric(value: Option<&str>) -> PyResult<MetricSelection> {
    match value {
        None => Ok(MetricSelection::Default),
        Some("cartesian") => Ok(MetricSelection::Cartesian),
        Some(_) => Err(pyo3::exceptions::PyValueError::new_err(
            "metric must be None or 'cartesian'",
        )),
    }
}
