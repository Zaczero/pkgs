use crate::py::crs::{
    Bound, GeometryError, IntoPyObject as _, PyAny, PyCrs, PyDict, PyList, PyResult, PyTuple,
    PyTupleMethods as _, TransformOptionArgs, crs_operation, crs_operation_at, crs_operations,
    pymethods,
};

#[pymethods]
impl PyCrs {
    /// Best coordinate operation from this CRS to ``target``.
    ///
    /// Parameters
    /// ----------
    /// target : CRS-like
    ///     Destination CRS.
    ///
    /// at : tuple of float, optional
    ///     Coordinate at which to select the best operation: ``(x, y)``,
    ///     ``(x, y, z)``, or ``(x, y, z, t)`` in the source CRS. This is an
    ///     alternative to a broader ``area_of_interest``.
    ///
    /// area_of_interest : sequence of float, optional
    ///     ``(west, south, east, north)`` area of interest.
    ///
    /// source_epoch, target_epoch : numeric scalar or 0-D numeric array, optional
    ///     Coordinate epochs for dynamic CRS.
    ///
    /// authority : str, optional
    ///     Restrict candidate coordinate operations to this authority
    ///     (e.g. ``'EPSG'``).
    ///
    /// accuracy : float, optional
    ///     Maximum acceptable operation accuracy, in meters.
    ///
    /// allow_ballpark : bool, optional
    ///     Allow low-accuracy ballpark operations when no precise one exists.
    ///
    /// only_best : bool, optional
    ///     Require PROJ's best operation. If a required transformation grid is
    ///     unavailable, raise ``TransformError`` instead of using a less
    ///     accurate fallback operation.
    ///
    /// force_over : bool, optional
    ///     Disable longitude wrapping (PROJ ``FORCE_OVER=YES``). Otherwise a
    ///     computed longitude may use -180 instead of +180, even between
    ///     equivalent CRS definitions.
    ///
    /// Returns
    /// -------
    /// CrsOperationInfo
    ///     ``definition`` is ``None`` for an unresolved operation or when a
    ///     PROJ string would lose angular semantics. With ``force_over=True``
    ///     this includes all nested steps. Use ``crs_transform`` with the
    ///     same options to transform coordinates. If selection depends on
    ///     location, supply ``at`` to inspect the operation used there.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the CRS arguments or operation-selection options are invalid.
    /// TransformError
    ///     If no coordinate operation exists (or ``only_best=True`` requires an
    ///     unavailable grid).
    /// GeometryError
    ///     If ``at`` is not a 2-, 3-, or 4-tuple of finite coordinates.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.CRS(4326).operation(3857)['name']
    /// 'pipeline'
    #[pyo3(signature = (target, *, at = None, area_of_interest = None, source_epoch = None, target_epoch = None, authority = None, accuracy = None, allow_ballpark = None, only_best = None, force_over = false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "the PyO3 method directly exposes PROJ's independent operation-selection inputs"
    )]
    fn operation<'py>(
        slf: &Bound<'py, Self>,
        target: &Bound<'_, PyAny>,
        at: Option<&Bound<'_, PyAny>>,
        area_of_interest: Option<&Bound<'_, PyAny>>,
        source_epoch: Option<&Bound<'_, PyAny>>,
        target_epoch: Option<&Bound<'_, PyAny>>,
        authority: Option<String>,
        accuracy: Option<&Bound<'_, PyAny>>,
        allow_ballpark: Option<bool>,
        only_best: Option<bool>,
        force_over: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let options = TransformOptionArgs {
            area_of_interest,
            source_epoch,
            target_epoch,
            authority,
            accuracy,
            allow_ballpark,
            only_best,
            force_over,
        };
        let py = slf.py();
        let Some(at) = at else {
            return crs_operation(py, slf.as_any(), target, options);
        };
        let at = at.cast::<PyTuple>().map_err(|_| {
            GeometryError::new_err("at must be a (x, y), (x, y, z), or (x, y, z, t) tuple")
        })?;
        if !(2..=4).contains(&at.len()) {
            return Err(GeometryError::new_err(
                "at must be a (x, y), (x, y, z), or (x, y, z, t) tuple",
            ));
        }
        let x = at.get_item(0)?;
        let y = at.get_item(1)?;
        let z = (at.len() >= 3).then(|| at.get_item(2)).transpose()?;
        let t = (at.len() == 4).then(|| at.get_item(3)).transpose()?;
        // Spatially-selected result is deliberately not Python-dict-cached
        // (answer depends on coordinates).
        let info = crs_operation_at(
            py,
            slf.as_any(),
            target,
            &x,
            &y,
            z.as_ref(),
            t.as_ref(),
            options,
        )?;
        info.into_pyobject(py)
    }

    /// All candidate operations from this CRS to ``target``, best first.
    ///
    /// Parameters
    /// ----------
    /// target : CRS-like
    ///     Destination CRS.
    ///
    /// area_of_interest : sequence of float, optional
    ///     ``(west, south, east, north)`` area of interest.
    ///
    /// source_epoch, target_epoch : numeric scalar or 0-D numeric array, optional
    ///     Coordinate epochs for dynamic CRS.
    ///
    /// authority : str, optional
    ///     Restrict candidate coordinate operations to this authority
    ///     (e.g. ``'EPSG'``).
    ///
    /// accuracy : float, optional
    ///     Maximum acceptable operation accuracy, in meters.
    ///
    /// allow_ballpark : bool, optional
    ///     Allow low-accuracy ballpark operations when no precise one exists.
    ///
    /// only_best : bool, optional
    ///     Require PROJ's best operation. If a required transformation grid is
    ///     unavailable, raise ``TransformError`` instead of using a less
    ///     accurate fallback operation.
    ///
    /// force_over : bool, optional
    ///     Disable longitude wrapping (PROJ ``FORCE_OVER=YES``). Otherwise a
    ///     computed longitude may use -180 instead of +180, even between
    ///     equivalent CRS definitions. Like ``only_best``, this also
    ///     collapses operation selection to a single
    ///     candidate, so enumerating surfaces return exactly one operation.
    ///
    /// Returns
    /// -------
    /// list of CrsOperationInfo
    ///     ``definition`` is ``None`` for an unresolved operation or when a
    ///     PROJ string would lose angular semantics. With ``force_over=True``
    ///     this includes all nested steps. A single returned pipeline may
    ///     still select among regional operations. Use ``operation`` with
    ///     ``at`` to inspect the operation used at a particular point.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the CRS arguments or operation-selection options are invalid.
    /// TransformError
    ///     If candidate operations cannot be queried (or ``only_best=True``
    ///     requires an unavailable grid).
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> len(gm.CRS(4326).operations(3857)) >= 1
    /// True
    #[pyo3(signature = (target, *, area_of_interest = None, source_epoch = None, target_epoch = None, authority = None, accuracy = None, allow_ballpark = None, only_best = None, force_over = false))]
    fn operations<'py>(
        slf: &Bound<'py, Self>,
        target: &Bound<'_, PyAny>,
        area_of_interest: Option<&Bound<'_, PyAny>>,
        source_epoch: Option<&Bound<'_, PyAny>>,
        target_epoch: Option<&Bound<'_, PyAny>>,
        authority: Option<String>,
        accuracy: Option<&Bound<'_, PyAny>>,
        allow_ballpark: Option<bool>,
        only_best: Option<bool>,
        force_over: bool,
    ) -> PyResult<Bound<'py, PyList>> {
        crs_operations(slf.py(), slf.as_any(), target, TransformOptionArgs {
            area_of_interest,
            source_epoch,
            target_epoch,
            authority,
            accuracy,
            allow_ballpark,
            only_best,
            force_over,
        })
    }
}
