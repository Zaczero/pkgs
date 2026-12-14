//! Python's immutable view of native geometry interpretation.
//!
//! CRS parsing and epoch admission reuse their existing owners; this boundary
//! adds model admission without changing coordinate-operation policy. Owning
//! restoration retains stored interpretation without repeating that admission.

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyType};

use crate::geometry::space::{GeometryModel, Space, SpaceRequest, WireConvention};
use crate::py::crs::PyCrs;
use crate::py::errors::GeometryError;
use crate::{Frame, coordinate_epoch_option, parse_crs};

/// Coordinate reference frame and geometric interpretation.
///
/// Notes
/// -----
/// Space is immutable interpretation metadata. Constructing or replacing it
/// does not transform coordinates. Equality and hashing use retained CRS
/// identity, model and epoch, rather than operational CRS compatibility.
#[pyclass(name = "Space", module = "gometry", frozen, immutable_type)]
#[derive(Clone, Debug)]
pub struct PySpace {
    pub(crate) value: Space,
}

impl From<Option<&PySpace>> for SpaceRequest {
    fn from(space: Option<&PySpace>) -> Self {
        Self::from(space.map(|space| &space.value))
    }
}

/// Unlike a WKT/WKB convention, an interior choice never implies a CRS or model.
pub(crate) fn parse_interior(value: Option<&str>) -> PyResult<Option<WireConvention>> {
    match value {
        None => Ok(None),
        Some("left") => Ok(Some(WireConvention::Left)),
        Some("smaller") => Ok(Some(WireConvention::Smaller)),
        Some(_) => Err(GeometryError::new_err(
            "interior must be 'left' or 'smaller'",
        )),
    }
}

/// Selection is a one-time interpretation of coordinate-only regions. A
/// geographic source already has selected sides, even after reversal.
pub(crate) fn selects_smaller_interior(
    source: &Space,
    target: &Space,
    interior: Option<&str>,
) -> PyResult<bool> {
    let Some(choice) = parse_interior(interior)? else {
        return Ok(false);
    };
    if source.model() != GeometryModel::Planar || target.model() == GeometryModel::Planar {
        return Err(GeometryError::new_err(
            "interior requires a Planar source and a Chart or Spherical target",
        ));
    }
    Ok(choice == WireConvention::Smaller)
}

pub(crate) fn parse_model(name: &str) -> PyResult<GeometryModel> {
    match name {
        "planar" => Ok(GeometryModel::Planar),
        "chart" => Ok(GeometryModel::Chart),
        "spherical" => Ok(GeometryModel::Spherical),
        _ => Err(GeometryError::new_err(
            "model must be 'planar', 'chart', or 'spherical'",
        )),
    }
}

#[pymethods]
impl PySpace {
    /// Construct the immutable interpretation to assign to coordinates.
    ///
    /// Parameters
    /// ----------
    /// crs : CRS-like or None, default None
    ///     The reference frame. Omission means unreferenced coordinates.
    /// model : {"planar", "chart", "spherical"}, default "planar"
    ///     Straight coordinate segments, periodic longitude/latitude segments,
    ///     or minor great-circle arcs. Chart and Spherical require a geographic CRS.
    /// epoch : numeric scalar, 0-D numeric array, or None, default None
    ///     Finite coordinate epoch in decimal years, when the CRS admits one.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the CRS cannot be resolved, does not admit the requested model
    ///     or epoch, or is missing when a coordinate epoch is supplied.
    /// GeometryError
    ///     If the coordinate epoch is not finite or ``model`` is not one of
    ///     the supported names.
    #[new]
    #[pyo3(signature = (*, crs=None, model="planar", epoch=None))]
    fn new(
        py: Python<'_>,
        crs: Option<&Bound<'_, PyAny>>,
        model: &str,
        epoch: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let definition = parse_crs(crs)?;
        let epoch = coordinate_epoch_option("epoch", epoch)?;
        let model = parse_model(model)?;
        let value = if definition.is_none() && epoch.is_none() && model == GeometryModel::Planar {
            Space::new(Frame::None, GeometryModel::Planar)?
        } else {
            py.detach(|| Space::new(Frame::new(definition, epoch)?, model))?
        };
        Ok(Self { value })
    }

    /// Coordinate reference system associated with this Space, or ``None`` if unreferenced.
    #[getter]
    fn crs(&self) -> Option<PyCrs> {
        self.value.frame().crs_owned().map(PyCrs::from_definition)
    }

    /// Edge and point-domain model: ``'planar'``, ``'chart'``, or ``'spherical'``.
    #[getter]
    const fn model(&self) -> &'static str {
        self.value.model().name()
    }

    /// Coordinate epoch in decimal years, or ``None`` when unset.
    #[getter]
    const fn epoch(&self) -> Option<f64> {
        self.value.frame().epoch()
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> Py<PyAny> {
        let Ok(other) = other.cast::<Self>() else {
            return py.NotImplemented();
        };
        PyBool::new(py, self.value == other.get().value)
            .to_owned()
            .unbind()
            .into()
    }

    fn __hash__(&self) -> u64 {
        crate::collections::python_hash(&self.value)
    }

    /// Validate operational compatibility without replacing either retained label.
    fn _validate_compatible(&self, py: Python<'_>, other: &Self, operation: &str) -> PyResult<()> {
        py.detach(|| self.value.compatible(&other.value, operation).map(|_| ()))?;
        Ok(())
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let crs = self.value.frame().crs_str().into_pyobject(py)?.repr()?;
        let epoch = self.epoch().into_pyobject(py)?.repr()?;
        Ok(format!(
            "Space(crs={crs}, model={:?}, epoch={epoch})",
            self.model()
        ))
    }

    /// Return a complete Space with only the supplied fields replaced.
    ///
    /// Replacement revalidates the complete interpretation. Changing a
    /// spherical Space's CRS to a projected CRS therefore requires an explicit
    /// planar model; no field is silently changed.
    #[pyo3(signature = (**changes))]
    fn __replace__(&self, py: Python<'_>, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let mut definition = self.value.frame().crs_owned();
        let mut epoch = self.epoch();
        let mut model = self.value.model();
        if let Some(changes) = changes {
            for (key, value) in changes {
                match key.extract::<&str>()? {
                    "crs" => definition = parse_crs(Some(&value))?,
                    "epoch" => epoch = coordinate_epoch_option("epoch", Some(&value))?,
                    "model" => model = parse_model(value.extract::<&str>()?)?,
                    name => {
                        return Err(pyo3::exceptions::PyTypeError::new_err(format!(
                            "unexpected Space field {name:?}"
                        )));
                    },
                }
            }
        }
        let value = py.detach(|| Space::new(Frame::new(definition, epoch)?, model))?;
        Ok(Self { value })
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
        let restore = py
            .get_type::<Self>()
            .getattr(pyo3::intern!(py, "_restore_v1"))?;
        let frame = self.value.crs_str().map(|crs| (crs, self.epoch()));
        Ok((restore, (frame, self.model()))
            .into_pyobject(py)?
            .unbind()
            .into())
    }

    /// Restore the stored CRS/epoch pair and model of an owning Space.
    ///
    /// The optional pair represents the native frame variants directly:
    /// unreferenced, CRS-only, or CRS with epoch. Public construction owns
    /// admission; this pickle entry point performs no provider or epoch lookup.
    #[classmethod]
    #[pyo3(signature = (frame, model))]
    fn _restore_v1(
        _cls: &Bound<'_, PyType>,
        frame: Option<(String, Option<f64>)>,
        model: &str,
    ) -> PyResult<Self> {
        let model = parse_model(model)?;
        let frame = match frame {
            None => {
                if model != GeometryModel::Planar {
                    return Err(GeometryError::new_err(
                        "non-planar Space requires a geographic CRS",
                    ));
                }
                Frame::None
            },
            Some((crs, epoch)) => {
                if crs.trim().is_empty() {
                    return Err(GeometryError::new_err("restored Space CRS cannot be empty"));
                }
                match epoch {
                    None => Frame::Crs(crs.into()),
                    Some(epoch) if epoch.is_finite() => {
                        let epoch = if epoch == 0.0 { 0.0 } else { epoch };
                        Frame::CrsEpoch(crs.into(), epoch)
                    },
                    Some(_) => {
                        return Err(GeometryError::new_err(
                            "restored Space epoch must be finite",
                        ));
                    },
                }
            },
        };
        Ok(Self {
            value: Space::restored(frame, model),
        })
    }
}

/// Context of a native geometry column or parts view, independently of its
/// selected rows. Iteration alone loses this information on empty selections.
pub(crate) fn declared_space<'a>(value: &'a Bound<'_, PyAny>) -> Option<&'a Space> {
    if let Ok(array) = value.cast_exact::<crate::PyGeometryArray>() {
        return Some(&array.get().frame);
    }
    value
        .cast_exact::<crate::PyGeometryParts>()
        .ok()
        .map(|parts| parts.get().space_ref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::planar(GeometryModel::Planar)]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn space_reducer_restores_stored_metadata_without_provider_admission(
        #[case] model: GeometryModel,
        #[values(None, Some(2020.25))] epoch: Option<f64>,
    ) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            // This stored label represents a provider that is no longer
            // available. Re-running public CRS/epoch admission would fail.
            let label = "urn:gometry:test:retired-geographic-frame";
            let frame = epoch.map_or_else(
                || Frame::Crs(label.into()),
                |epoch| Frame::CrsEpoch(label.into(), epoch),
            );
            let expected = Space::restored(frame, model);
            let source = Bound::new(py, PySpace {
                value: expected.clone(),
            })
            .unwrap();
            let reduced = source.call_method0("__reduce__").unwrap();
            let (restore, arguments): (Bound<'_, PyAny>, Bound<'_, pyo3::types::PyTuple>) =
                reduced.extract().unwrap();
            let restored = restore.call1(arguments).unwrap();
            let restored = restored.cast::<PySpace>().unwrap().get();
            assert_eq!(restored.value, expected);
            assert_eq!(restored.value.crs_str(), Some(label));
            assert_eq!(restored.value.model(), model);
            assert_eq!(restored.value.epoch(), epoch);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    #[expect(
        clippy::used_underscore_items,
        reason = "unit test exercises the pickle reducer directly"
    )]
    fn space_reducer_rejects_corrupt_invariants() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let cls = py.get_type::<PySpace>();
            PySpace::_restore_v1(&cls, None, "spherical").unwrap_err();
            PySpace::_restore_v1(&cls, None, "chart").unwrap_err();
            PySpace::_restore_v1(&cls, Some(("EPSG:4326".into(), Some(f64::NAN))), "planar")
                .unwrap_err();
            PySpace::_restore_v1(
                &cls,
                Some(("EPSG:4326".into(), Some(f64::INFINITY))),
                "planar",
            )
            .unwrap_err();
            PySpace::_restore_v1(&cls, Some((String::new(), None)), "planar").unwrap_err();
            let zero = PySpace::_restore_v1(&cls, Some(("EPSG:4326".into(), Some(-0.0))), "planar")
                .unwrap();
            assert_eq!(
                zero.value.epoch().map(f64::to_bits),
                Some(0.0_f64.to_bits())
            );
        });
    }
}
