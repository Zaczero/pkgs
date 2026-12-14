use crate::array::{
    Bound, ComputedCaches, CoordinateAxes, Py, PyAny, PyGeometryArray, PyResult, Python,
    TransformOptionArgs, crs, note_array_row, pymethods,
};
use crate::geometry::space::{GeometryModel, RegionInput, ReinterpretationAdmission};
use crate::geometry::storage::GeometryArrayStorage;
use crate::geometry::{OrdinateAxis, SpaceShapeTransform, set_point_ordinate};
use crate::predicates::unary;
use crate::py::classes::geometry_methods::parse_shape_transform_controls;
use crate::py::crs::drain_accuracy_warning;
use crate::py::functions;
use crate::py::space::{PySpace, selects_smaller_interior};

/// Whether any present logical row contains geometry support. A vertex count
/// cannot establish emptiness because Full values have no stored coordinates.
fn has_nonempty_present_rows(array: &PyGeometryArray) -> bool {
    array
        .row_operation()
        .present_rows()
        .any(|row| !row.row().is_empty())
}

#[pymethods]
impl PyGeometryArray {
    /// Reinterpret every row in one complete Space without moving coordinates.
    ///
    /// Geometry kinds, axes, row order and missingness are preserved, including
    /// on empty or all-missing columns. Changed interpretation acquires fresh
    /// computational products. Selecting smaller interiors can repack an
    /// indexed view; dense polygon coordinates remain shared.
    /// By default, Planar rings entering a geographic model select their left
    /// side. Existing geographic polygon sides survive Chart/Spherical changes.
    /// A Planar target drops those sides only when each shell and hole selects
    /// its bounded planar region.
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
    /// GeometryArray
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If ``interior="smaller"`` cannot rank an invalid geographic ring.
    /// CRSError
    ///     If a present CRS or epoch would change without ``overwrite=True``.
    /// GeometryError
    ///     If a present row is outside the target geographic domain or contains
    ///     an undefined antipodal spherical edge, or has Full or an unrepresentable
    ///     selected ring support under a Planar target. The error identifies its row.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.GeometryArray([gm.Point(1, 2)]).with_space(gm.Space(crs=4326)).crs
    /// CRS("EPSG:4326")
    #[pyo3(signature = (space, *, overwrite = false, interior = None))]
    pub fn with_space(
        &self,
        py: Python<'_>,
        space: &PySpace,
        overwrite: bool,
        interior: Option<&str>,
    ) -> PyResult<Self> {
        self.frame
            .frame()
            .check_retag(space.value.frame(), overwrite)?;
        let smaller = selects_smaller_interior(&self.frame, &space.value, interior)?;
        if self.frame == space.value {
            return Ok(self.clone());
        }
        if smaller {
            return Ok(py.detach(|| {
                self.with_smaller_regions(space.value.clone(), RegionInput::Reinterpret)
            })?);
        }
        if let Some(admission) = ReinterpretationAdmission::new(&self.frame, &space.value)? {
            for row in self.row_operation().present_rows() {
                admission
                    .row(row.row())
                    .map_err(|error| note_array_row(error.into(), row.logical()))?;
            }
        }
        let mut result = self.retag_frame(space.value.clone());
        if self.frame.model() != GeometryModel::Planar
            && space.value.model() == GeometryModel::Planar
        {
            result.rows = self.rows.with_planar_regions()?;
        }
        Ok(result)
    }

    /// Transform every represented row into a target Space.
    ///
    /// Curves are refined when the target cannot represent their coordinate
    /// image directly. Polygon shell/hole ownership and selected interiors are
    /// carried through the transformation. Present row kinds may change; row
    /// order, missing rows and GeometryCollection member structure remain.
    /// Empty and all-missing arrays retain the exact requested Space.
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
    /// GeometryArray
    ///     The transformed rows in the requested Space. Present row kinds may
    ///     change; missing rows remain missing.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If present rows require transformation but exactly one endpoint lacks
    ///     CRS metadata, or ``unit='meters'`` requires a target CRS with a
    ///     known length unit.
    /// TransformError
    ///     If no coordinate operation exists or a represented path cannot be
    ///     transformed continuously.
    /// GeometryError
    ///     If a present row or selected region cannot be represented in the
    ///     target model, ``tolerance`` is negative or nonfinite, or ``unit``
    ///     is unsupported. Row errors identify the logical row.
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
    ) -> PyResult<Self> {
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
        let source = self.row_owner().clone();
        if !has_nonempty_present_rows(self) {
            // No vertices need transformation, but an empty curve still requires a planar frame.
            if target.model() != GeometryModel::Planar {
                self.reject_curves("to_space")?;
            }
            if meters && target.crs_str().is_none() {
                return Err(crate::CRSError::new_err(
                    "unit='meters' requires a target CRS with a known length unit",
                ));
            }
            return Ok(Self::from_admitted_rows(
                source,
                target,
                ComputedCaches::fresh(),
            ));
        }
        // A curve can never be transformed, so report that before any CRS admission error.
        self.reject_curves("to_space")?;
        let transform = SpaceShapeTransform::new(&self.frame, target, options, tolerance, meters)?;
        let target = transform.target().clone();
        let execution = transform.execution();
        let rows = py.detach(move || transform.transform_rows(&source))?;
        if let Some(execution) = &execution {
            drain_accuracy_warning(py, execution)?;
        }
        Ok(Self::from_admitted_rows(
            rows,
            target,
            ComputedCaches::fresh(),
        ))
    }

    /// Transform stored vertices into a complete target Space.
    ///
    /// Geometry kind, component layout, row order and missingness are preserved.
    /// Intervening curves are reconnected between transformed vertices without
    /// approximation, so this method does not claim shape preservation. Target
    /// model admission checks geographic coordinates, spherical edges and
    /// selected polygon regions.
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
    /// GeometryArray
    ///     The transformed rows in the requested Space.
    ///     Empty and all-missing arrays retain that exact target Space.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If present rows require transformation but exactly one endpoint lacks
    ///     CRS metadata.
    /// TransformError
    ///     If no coordinate operation exists or it fails to apply.
    /// GeometryError
    ///     If a present row is inadmissible in the target model. The error
    ///     identifies its logical row.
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
    ) -> PyResult<Self> {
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
        let target = space.value.clone();
        if !has_nonempty_present_rows(self) {
            return Ok(self.retag_frame(target));
        }
        let transform = crs::SpaceCoordinateTransform::new(&self.frame, target.clone(), options)?;
        let execution = transform.execution();
        let source = self.row_owner().clone();
        let rows = py.detach(move || transform.transform_vertices_rows(&source))?;
        if let Some(execution) = &execution {
            drain_accuracy_warning(py, execution)?;
        }
        Ok(Self::from_admitted_rows(
            rows,
            target,
            ComputedCaches::fresh(),
        ))
    }
    /// Per-element validity mask (see `Geometry.is_valid`).
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     ``True`` where the geometry is valid, one entry per row.
    #[getter]
    pub fn is_valid(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        unary::is_valid_array(py, self)
    }

    /// Pickle durable array state; packed storage uses portable little-endian
    /// columns and offsets, while mixed storage uses WKB rows.
    pub fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        functions::reduce_geometry_array(py, self, 4)
    }

    /// Use protocol-5 out-of-band buffers for the encoded array payload when
    /// the pickler provides a buffer callback. The buffers are read-only.
    #[pyo3(signature = (protocol, /))]
    pub fn __reduce_ex__(&self, py: Python<'_>, protocol: i32) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        functions::reduce_geometry_array(py, self, protocol)
    }
}

impl PyGeometryArray {
    pub(crate) fn replace_z_impl(
        &self,
        py: Python<'_>,
        value: Option<f64>,
        overwrite: bool,
    ) -> PyResult<Self> {
        if value.is_none() && !self.has_z() {
            // Clearing an ordinate no row carries: share the storage.
            return Ok(self.clone());
        }
        if value.is_some() && !overwrite && self.uniform_axes().is_some_and(CoordinateAxes::has_z) {
            return Ok(self.clone());
        }
        if !self.is_compact_nullable()
            && let GeometryArrayStorage::Packed(packed) = self.storage()
        {
            let input_axes = packed.axes();
            let output_axes = CoordinateAxes::new(
                crate::geometry::HasZ(value.is_some()),
                crate::geometry::HasM(input_axes.has_m()),
            );
            if let Some(mapped) = self.map_packed_points_detached(
                py,
                self.frame.clone(),
                output_axes,
                move |point| Ok(set_point_ordinate(point, OrdinateAxis::Z, value, overwrite)),
            )? {
                return Ok(mapped);
            }
        }
        self.map_shapes_detached(py, move |shape| shape.replace_z(value, overwrite))
    }
}
