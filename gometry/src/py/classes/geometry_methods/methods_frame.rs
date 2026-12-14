//! Interpretation changes and coordinate-reference operations on scalar values.

use pyo3::types::PyDict;

use crate::geometry::SpaceShapeTransform;
use crate::geometry::space::{GeometryModel, RegionInput};
use crate::py::classes::geometry_methods::{
    Bound, CRSError, PyAny, PyGeometry, PyResult, Python, Typed, pymethods,
};
use crate::py::crs::drain_accuracy_warning;
use crate::py::replace::{reject_unknown_kwargs, replace_space};
use crate::py::space::{PySpace, selects_smaller_interior};
use crate::{PyCrs, TransformOptionArgs, crs, crs_arc};

pub(crate) fn parse_shape_transform_controls(
    tolerance: Option<&Bound<'_, PyAny>>,
    unit: Option<&str>,
) -> PyResult<(Option<f64>, bool)> {
    let tolerance = tolerance
        .map(|value| crate::finite_f64_required("tolerance", value))
        .transpose()?;
    if let Some(tolerance) = tolerance {
        crate::NonNegative::try_new("tolerance", tolerance)?;
    }
    let meters = match unit {
        None => false,
        Some("meters") => true,
        Some(_) => {
            return Err(crate::GeometryError::new_err(
                "unit must be 'meters' or None",
            ));
        },
    };
    Ok((tolerance, meters))
}

#[pymethods]
impl PyGeometry {
    /// Return an independently owned copy of this geometry.
    ///
    /// The copy preserves its geometry kind, coordinates, axes, complete Space,
    /// and selected polygon interior. It does not repair or normalize the
    /// geometry, and it does not retain prepared products owned by this value.
    ///
    /// Returns
    /// -------
    /// Geometry
    ///     A copy with coordinate storage independent of the source.
    pub fn materialize(&self) -> PyResult<Typed> {
        let shape = self.shape.shape().map_points(&Ok)?;
        Ok(Typed(Self::with_frame(shape, self.frame.clone())))
    }

    /// Estimate a conformal metric CRS for this geometry.
    ///
    /// Every local frame retains the source geodetic datum. A datum-matched
    /// UTM or UPS CRS is preferred when it meets the fixed 0.1% linear scale-
    /// error ceiling; otherwise a transverse-Mercator frame centered on the
    /// geometry is built on the source datum.
    /// Empty, CRS-free, or geographically unsafe geometries raise ``CRSError``.
    ///
    /// Returns
    /// -------
    /// CRS
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the geometry has no CRS, is empty, or one safe local frame
    ///     cannot represent its extent.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.Point(-122.4, 37.8, space=gm.Space(crs=4326)).estimate_local_crs()
    /// CRS("EPSG:32610")
    pub fn estimate_local_crs(&self, py: Python<'_>) -> PyResult<PyCrs> {
        self.reject_curves("estimate_local_crs")?;
        let source = self.crs_str().ok_or_else(|| {
            CRSError::new_err("estimate_local_crs requires a CRS-tagged geometry")
        })?;
        Ok(PyCrs::from_definition(crs_arc(py.detach(|| {
            crs::local::estimate_local_crs(&self.shape, source)
        })?)))
    }

    /// Reinterpret stored coordinates in one complete Space.
    ///
    /// Coordinates, axes and geometry kind are preserved. The new model changes
    /// their geometric meaning; this does not promise whole-geometry validity.
    /// Interpretation-dependent computational products are acquired afresh.
    /// By default, Planar rings entering a geographic model select their left
    /// side. Existing geographic polygons retain their selected sides when
    /// switching between Chart and Spherical edges. A Planar target drops
    /// selected-side metadata only when each shell and hole selects its bounded
    /// planar region; clockwise shells selecting their right side remain bounded.
    ///
    /// Parameters
    /// ----------
    /// space : Space
    ///     Complete target interpretation, including CRS, model and epoch.
    ///
    /// overwrite : bool, default False
    ///     Allow replacing a present, different CRS or epoch. Attaching, clearing
    ///     and restating metadata, or changing only the model, need no flag.
    ///
    /// interior : {"left", "smaller"}, optional
    ///     Only when reinterpreting Planar coordinates in Chart or Spherical
    ///     Space. By default the interior lies to the left of each ring.
    ///     Use ``"smaller"`` for unoriented input: select the smaller shell
    ///     and exclude the smaller side of each hole. Hemisphere ties are
    ///     independent of traversal direction. This does not repair invalid rings.
    ///
    /// Returns
    /// -------
    /// Geometry
    ///     A value in the requested Space, sharing its immutable coordinates.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If ``interior="smaller"`` cannot rank an invalid geographic ring.
    /// CRSError
    ///     If a present CRS or epoch would change without ``overwrite=True``.
    /// GeometryError
    ///     If coordinates are outside the target geographic domain or a newly
    ///     spherical edge has antipodal endpoints without a waypoint, or Full
    ///     or a selected ring support cannot be represented by a bounded Planar
    ///     shell or hole.
    ///
    /// See Also
    /// --------
    /// to_space_vertices : Transform stored vertices.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.Point(1, 2).with_space(gm.Space(crs=4326)).crs
    /// CRS("EPSG:4326")
    #[pyo3(signature = (space, *, overwrite = false, interior = None))]
    pub fn with_space(
        &self,
        py: Python<'_>,
        space: &PySpace,
        overwrite: bool,
        interior: Option<&str>,
    ) -> PyResult<Typed> {
        self.frame
            .frame()
            .check_retag(space.value.frame(), overwrite)?;
        let smaller = selects_smaller_interior(&self.frame, &space.value, interior)?;
        if self.frame == space.value {
            return Ok(Typed(self.clone()));
        }
        if smaller {
            return Ok(Typed(py.detach(|| {
                self.with_smaller_regions(space.value.clone(), RegionInput::Reinterpret)
            })?));
        }
        Ok(Typed(self.retag_admitted_space(space.value.clone())?))
    }

    /// Transform the complete represented geometry into a target Space.
    ///
    /// Curves are refined when the target cannot represent their coordinate
    /// image directly. Polygon shell and hole ownership and selected interiors
    /// are carried through the transformation. Geometry kind may change when
    /// the image splits or collapses; a GeometryCollection retains its member
    /// structure.
    ///
    /// Parameters
    /// ----------
    /// space : Space
    ///     Complete target interpretation, including CRS, model and epoch.
    ///
    /// area_of_interest : sequence of float, optional
    ///     Bounding ``(west, south, east, north)`` used to select a coordinate
    ///     operation.
    ///
    /// authority : str, optional
    ///     Restrict candidate coordinate operations to this authority.
    ///
    /// accuracy : float, optional
    ///     Maximum acceptable coordinate-operation accuracy, in meters.
    ///
    /// allow_ballpark : bool, optional
    ///     Allow low-accuracy ballpark operations when no precise one exists.
    ///
    /// only_best : bool, optional
    ///     Use only the single best operation; no fallback.
    ///
    /// force_over : bool, default False
    ///     Disable longitude wrapping in the coordinate operation. By default
    ///     a computed longitude may use -180 instead of +180, even between
    ///     equivalent CRS definitions. This does not select a geometry model.
    ///
    /// tolerance : float, optional
    ///     Nonnegative target-space error target for representing transformed
    ///     curves. Omission selects the operation's default target.
    ///
    /// unit : {"meters"} or None, default None
    ///     Interpret ``tolerance`` in meters. Without this option, the target
    ///     CRS's natural distance units apply.
    ///
    /// Returns
    /// -------
    /// Geometry
    ///     The transformed geometry in the requested Space. Its kind may change.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If a nonempty geometry requires transformation but exactly one
    ///     endpoint lacks CRS metadata, or ``unit='meters'`` requires a target
    ///     CRS with a known length unit.
    /// TransformError
    ///     If no coordinate operation exists or it fails, or the represented
    ///     path cannot be transformed continuously.
    /// GeometryError
    ///     If a transformed path or selected region cannot be represented in the
    ///     target model, ``tolerance`` is negative or nonfinite, or ``unit``
    ///     is unsupported.
    #[expect(
        clippy::too_many_arguments,
        reason = "PyO3 exposes independent to_space keywords; the binding gathers them into transform controls"
    )]
    #[pyo3(signature = (
        space,
        *,
        area_of_interest = None,
        authority = None,
        accuracy = None,
        allow_ballpark = None,
        only_best = None,
        force_over = false,
        tolerance = None,
        unit = None
    ))]
    pub fn to_space(
        &self,
        py: Python<'_>,
        space: &PySpace,
        area_of_interest: Option<&Bound<'_, PyAny>>,
        authority: Option<String>,
        accuracy: Option<&Bound<'_, PyAny>>,
        allow_ballpark: Option<bool>,
        only_best: Option<bool>,
        force_over: bool,
        tolerance: Option<&Bound<'_, PyAny>>,
        unit: Option<&str>,
    ) -> PyResult<Typed> {
        let options = TransformOptionArgs {
            area_of_interest,
            source_epoch: None,
            target_epoch: None,
            authority,
            accuracy,
            allow_ballpark,
            only_best,
            force_over,
        }
        .parse()?;
        let (tolerance, meters) = parse_shape_transform_controls(tolerance, unit)?;
        let target = space.value.clone();
        if self.shape.shape().is_empty() {
            // No vertices need transformation, but an empty curve still requires a planar frame.
            if target.model() != GeometryModel::Planar {
                self.reject_curves("to_space")?;
            }
            if meters && target.crs_str().is_none() {
                return Err(crate::CRSError::new_err(
                    "unit='meters' requires a target CRS with a known length unit",
                ));
            }
            return Ok(Typed(Self::with_frame(self.shape.shape().clone(), target)));
        }
        // A curve can never be transformed, so report that before any CRS admission error.
        self.reject_curves("to_space")?;
        let transform = SpaceShapeTransform::new(&self.frame, target, options, tolerance, meters)?;
        let target = transform.target().clone();
        let execution = transform.execution();
        let shape = py.detach(|| transform.transform(self.shape.shape()))?;
        if let Some(execution) = &execution {
            drain_accuracy_warning(py, execution)?;
        }
        Ok(Typed(Self::with_frame(shape, target)))
    }

    /// Transform stored vertices into a complete target Space.
    ///
    /// Geometry kind and component layout are retained. Intervening curves are
    /// reconnected between transformed vertices without approximation, so this
    /// method does not claim shape preservation. Target-model admission still
    /// checks geographic coordinates, spherical edges and selected polygon
    /// regions.
    ///
    /// Z follows the coordinate operation's computed output and remains an
    /// ordinate when the target CRS is 2D. A 2D source CRS cannot feed a
    /// geocentric target from a carried Z alone; the source Space must declare
    /// a physical 3D CRS and the geometry must contain Z. Geocentric source Z
    /// participates in transformed X/Y; a geocentric source without Z cannot
    /// supply a 2D target.
    ///
    /// Parameters
    /// ----------
    /// space : Space
    ///     Complete target interpretation, including CRS, model and epoch.
    ///
    /// area_of_interest : sequence of float, optional
    ///     Bounding ``(west, south, east, north)`` used to select a coordinate
    ///     operation.
    ///
    /// authority : str, optional
    ///     Restrict candidate coordinate operations to this authority.
    ///
    /// accuracy : float, optional
    ///     Maximum acceptable coordinate-operation accuracy, in meters.
    ///
    /// allow_ballpark : bool, optional
    ///     Allow low-accuracy ballpark operations when no precise one exists.
    ///
    /// only_best : bool, optional
    ///     Use only the single best operation; no fallback.
    ///
    /// force_over : bool, default False
    ///     Disable longitude wrapping in the coordinate operation. By default
    ///     a computed longitude may use -180 instead of +180, even between
    ///     equivalent CRS definitions. This does not select a geometry model.
    ///
    /// Returns
    /// -------
    /// Geometry
    ///     The transformed vertices in the requested Space.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If exactly one endpoint lacks CRS metadata.
    /// TransformError
    ///     If no coordinate operation exists or it fails to apply.
    /// GeometryError
    ///     If transformed coordinates or selected regions are inadmissible in
    ///     the target model.
    #[pyo3(signature = (
        space,
        *,
        area_of_interest = None,
        authority = None,
        accuracy = None,
        allow_ballpark = None,
        only_best = None,
        force_over = false
    ))]
    pub fn to_space_vertices(
        &self,
        py: Python<'_>,
        space: &PySpace,
        area_of_interest: Option<&Bound<'_, PyAny>>,
        authority: Option<String>,
        accuracy: Option<&Bound<'_, PyAny>>,
        allow_ballpark: Option<bool>,
        only_best: Option<bool>,
        force_over: bool,
    ) -> PyResult<Typed> {
        self.reject_curves("to_space_vertices")?;
        let options = TransformOptionArgs {
            area_of_interest,
            source_epoch: None,
            target_epoch: None,
            authority,
            accuracy,
            allow_ballpark,
            only_best,
            force_over,
        }
        .parse()?;
        if self.shape.shape().is_empty() {
            return Ok(Typed(Self::with_frame(
                self.shape.shape().clone(),
                space.value.clone(),
            )));
        }
        let transform =
            crs::SpaceCoordinateTransform::new(&self.frame, space.value.clone(), options)?;
        let target = transform.target().clone();
        let execution = transform.execution();
        let shape = py.detach(move || transform.transform_vertices(self.shape.shape()))?;
        if let Some(execution) = &execution {
            drain_accuracy_warning(py, execution)?;
        }
        Ok(Typed(Self::with_frame(shape, target)))
    }

    /// Return a copy with the complete Space replaced.
    ///
    /// Supports ``copy.replace`` on Python 3.13+; omitted keyword arguments
    /// keep the current value. Coordinates are not transformed.
    ///
    /// Parameters
    /// ----------
    /// space : Space, optional
    ///     Complete replacement interpretation.
    ///
    /// Returns
    /// -------
    /// Geometry
    #[pyo3(signature = (*, **kwargs), text_signature = "($self, /, *, space=...)")]
    pub fn __replace__(&self, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Typed> {
        reject_unknown_kwargs(kwargs, &["space"], "Geometry.__replace__")?;
        let frame = replace_space(kwargs, &self.frame)?;
        if self.frame == frame {
            return Ok(Typed(self.clone()));
        }
        Ok(Typed(self.retag_admitted_space(frame)?))
    }
}
