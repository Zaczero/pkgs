use pyo3::exceptions::PyTypeError;

use crate::py::crs::{
    Bound, Py, PyAny, PyCrs, PyDict, PyResult, Python, crs, crs_factors, crs_geoid_models,
    crs_non_deprecated, crs_same, pymethods,
};
use crate::py::numpy::numeric_matrix;
#[pymethods]
impl PyCrs {
    /// Whether this CRS is geographic (lon/lat on an ellipsoid).
    ///
    /// For a compound CRS this is ``True`` when **any component** is
    /// geographic (not root-kind only) — e.g. ``EPSG:9707`` (WGS 84 + height).
    #[getter]
    fn is_geographic(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_geographic())
    }

    /// Whether this CRS is projected (planar, metric).
    ///
    /// For a compound CRS this is ``True`` when **any component** is
    /// projected (not root-kind only).
    #[getter]
    fn is_projected(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_projected())
    }

    /// Whether this CRS is vertical (height/depth only).
    ///
    /// For a compound CRS this is ``True`` when **any component** is
    /// vertical (not root-kind only).
    #[getter]
    fn is_vertical(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_vertical())
    }

    /// Whether this CRS is geocentric (earth-centered Cartesian).
    ///
    /// For a compound CRS this is ``True`` when **any component** is
    /// geocentric (not root-kind only).
    #[getter]
    fn is_geocentric(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_geocentric())
    }

    /// Whether this CRS is compound (horizontal + vertical).
    #[getter]
    fn is_compound(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_compound())
    }

    /// Whether this CRS is engineering (local/non-geodetic).
    #[getter]
    fn is_engineering(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_engineering())
    }

    /// Whether this CRS is a bound CRS (carries a datum transform).
    #[getter]
    fn is_bound(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_bound())
    }

    /// Whether this CRS is flagged deprecated by its authority.
    #[getter]
    fn is_deprecated(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_deprecated())
    }

    /// Whether this CRS is derived from a base CRS.
    #[getter]
    fn is_derived(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.cached_info(py)?.is_derived)
    }

    /// CRS kind as a snake_case token (``"geographic_2d"``, ``"geographic_3d"``,
    /// ``"projected"``, ``"geocentric"``, ``"vertical"``, ``"compound"``,
    /// ``"bound"``, ``"other"``, ...).
    #[getter]
    fn kind(&self, py: Python<'_>) -> PyResult<&'static str> {
        Ok(self.cached_info(py)?.kind)
    }

    /// Human-readable CRS name, if known.
    #[getter]
    fn name(&self, py: Python<'_>) -> PyResult<Option<String>> {
        Ok(self.cached_info(py)?.name.clone())
    }

    /// Registry authority (e.g. ``"EPSG"``), if identified.
    #[getter]
    fn authority(&self, py: Python<'_>) -> PyResult<Option<String>> {
        Ok(self.cached_info(py)?.authority.clone())
    }

    /// Authority code (e.g. ``"4326"``), if identified.
    #[getter]
    fn code(&self, py: Python<'_>) -> PyResult<Option<String>> {
        Ok(self.cached_info(py)?.code.clone())
    }

    /// Stored definition string for this CRS.
    #[getter]
    fn definition(&self) -> String {
        self.definition.to_string()
    }

    /// Axis roles in CRS order (lowercase, e.g. ``["lat", "lon"]`` for a
    /// lat/lon CRS; tokens ``"lat"``/``"lon"``/``"x"``/``"y"``/``"z"``/
    /// ``"height"``/``"other"``). For the raw PROJ abbreviations use ``axes``.
    #[getter]
    fn axis_order(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let info = self.cached_info(py)?;
        Ok(info.axis_order.iter().map(|a| (*a).to_owned()).collect())
    }

    /// Name of the celestial body (usually ``"Earth"``), if known.
    #[getter]
    fn celestial_body(&self, py: Python<'_>) -> PyResult<Option<String>> {
        Ok(self.cached_info(py)?.celestial_body.clone())
    }

    /// Coordinate-system axes as a list of dicts.
    #[getter]
    fn axes(&self, py: Python<'_>) -> PyResult<Vec<crs::AxisInfo>> {
        Ok(self.cached_info(py)?.axes.clone())
    }

    /// Area of use as a ``{west, south, east, north, name}`` dict, or ``None``.
    #[getter]
    fn area_of_use(&self, py: Python<'_>) -> PyResult<Option<crs::AreaOfUse>> {
        Ok(self.cached_info(py)?.area_of_use.clone())
    }

    /// Reference ellipsoid as a dict, or ``None``.
    #[getter]
    fn ellipsoid<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, pyo3::types::PyDict>>> {
        self.cached_info(py)?
            .ellipsoid
            .as_ref()
            .map(|ellipsoid| super::py_crs::ellipsoid_info_to_dict(py, ellipsoid))
            .transpose()
    }

    /// Geodetic datum as a dict, or ``None``.
    #[getter]
    fn datum(&self, py: Python<'_>) -> PyResult<Option<crs::DatumInfo>> {
        Ok(self.cached_info(py)?.datum.clone())
    }

    /// Prime meridian as a dict, or ``None``.
    #[getter]
    fn prime_meridian(&self, py: Python<'_>) -> PyResult<Option<crs::PrimeMeridianInfo>> {
        Ok(self.cached_info(py)?.prime_meridian.clone())
    }

    /// Underlying geodetic CRS as an authority-object dict, or ``None``.
    #[getter]
    fn geodetic_crs(&self, py: Python<'_>) -> PyResult<Option<crs::AuthorityObjectInfo>> {
        Ok(self.cached_info(py)?.geodetic_crs.clone())
    }

    /// Full raw PROJ description as a dict (escape hatch).
    #[getter]
    fn info<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, pyo3::types::PyDict>> {
        self.cached_info_dict(py)
    }

    /// Test whether this CRS describes the same system as ``other``.
    ///
    /// Parameters
    /// ----------
    /// other : CRS-like
    ///     The other CRS-like value to compare against.
    ///
    /// mode : str
    ///     ``'equivalent'`` compares CRS meaning in declared axis order,
    ///     allowing differences such as the CRS name. It does not round unit
    ///     factors. ``'ignore_axis_order'`` compares horizontal CRS in the X/Y
    ///     order used by geometry operations. ``'exact'`` requests strict PROJ
    ///     comparison, including descriptive details. Use ``==`` for stored
    ///     definition identity.
    ///
    /// Returns
    /// -------
    /// bool
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If ``other`` is not a recognized CRS.
    /// GeometryError
    ///     If ``mode`` is not a recognized comparison mode.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.CRS(4326).same_as(gm.CRS(4326), mode='exact')
    /// True
    #[pyo3(
        signature = (other, *, mode),
        text_signature = "($self, other, *, mode)"
    )]
    fn same_as(
        slf: &Bound<'_, Self>,
        other: &Bound<'_, PyAny>,
        mode: crs::CrsComparison,
    ) -> PyResult<bool> {
        crs_same(slf.as_any(), other, mode)
    }

    /// Candidate authority matches for this CRS, best first.
    ///
    /// Limited-precision catalogue numbers in external WKT can identify a CRS
    /// without being interchangeable with the catalogue definition. Neither
    /// the input CRS nor its transformation parameters are modified.
    ///
    /// Parameters
    /// ----------
    /// authority : str, optional
    ///     Restrict matches to this authority.
    ///
    /// Returns
    /// -------
    /// list of CrsIdentifyCandidate
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If identification fails.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.CRS(4326).identify()[0]['code']
    /// '4326'
    #[pyo3(signature = (*, authority = None))]
    fn identify(
        slf: &Bound<'_, Self>,
        authority: Option<&str>,
    ) -> PyResult<Vec<crs::IdentifyCandidate>> {
        Ok(slf.borrow().cached_identify(slf.py(), authority)?)
    }

    /// Non-deprecated authority objects equivalent to this CRS.
    ///
    /// Returns
    /// -------
    /// list of CrsAuthorityObject
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.CRS(4326).non_deprecated
    /// []
    #[getter]
    fn non_deprecated(slf: &Bound<'_, Self>) -> PyResult<Vec<crs::AuthorityObjectInfo>> {
        crs_non_deprecated(slf.as_any())
    }

    /// Geoid model names available for this CRS.
    ///
    /// Returns
    /// -------
    /// list of str
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.CRS(4326).geoid_models
    /// []
    #[getter]
    fn geoid_models(slf: &Bound<'_, Self>) -> PyResult<Vec<String>> {
        crs_geoid_models(slf.as_any())
    }

    /// Test a rectangular grid of geostationary pixel centers against the Earth disc.
    ///
    /// Pass two independent one-dimensional axes, not a meshgrid. Each ray is
    /// tested against this CRS's sphere or ellipsoid without computing geographic
    /// coordinates. Both sweep axes and false origins are supported. This does
    /// not test data quality or the domain of any target CRS.
    ///
    /// Parameters
    /// ----------
    /// x, y : sequence of float
    ///     Finite projected eastings and northings in the CRS's linear units,
    ///     not scan angles. For metre axes with zero offsets, multiply radian
    ///     scan angles by the satellite height above the ellipsoid in metres.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Writable boolean array of shape ``(len(y), len(x))``. Entry ``[j, i]``
    ///     is true if the ray at ``(x[i], y[j])`` intersects the disc, including
    ///     tangency as determined by the inverse projection.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     Unless the CRS resolves to a direct 2D geostationary projection
    ///     with east and north axes.
    /// TypeError
    ///     If either axis is a scalar or a multidimensional array.
    /// InvalidGeometryError
    ///     If an axis contains a nonfinite coordinate.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> satellite = gm.CRS("+proj=geos +ellps=WGS84 +h=35785831 +sweep=x")
    /// >>> satellite.geostationary_footprint([0, 6_000_000], [0]).tolist()
    /// [[True, False]]
    fn geostationary_footprint(
        &self,
        py: Python<'_>,
        x: &Bound<'_, PyAny>,
        y: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let axis = |value: &Bound<'_, PyAny>, name: &str| {
            let input = crate::coordinate_input_with_expected(py, value, name, None, &|| {
                format!("{name} must be finite")
            })?;
            if input.scalar {
                return Err(PyTypeError::new_err(format!(
                    "{name} must be a one-dimensional axis, not a scalar"
                )));
            }
            Ok(input.values)
        };
        let x = axis(x, "x")?;
        let y = axis(y, "y")?;
        let definition = self.definition.as_str();
        let mask = py.detach(|| crs::geostationary_footprint(definition, &x, &y))?;
        numeric_matrix(py, mask, y.len(), x.len())
    }

    /// Map-projection factors (scale, distortion, Tissot, …) at a lon/lat.
    ///
    /// For a **projected** CRS the evaluation point is geographic lon/lat on
    /// the base ellipsoid and the returned scales/distortions describe the
    /// projection at that location. For a pure geographic CRS the factors are
    /// near-identity (meridional/parallel scale ≈ 1).
    ///
    /// Parameters
    /// ----------
    /// lon : float or sequence of float
    ///     Longitude of the evaluation point(s), degrees unless
    ///     ``radians=True``.
    ///
    /// lat : float or sequence of float
    ///     Latitude of the evaluation point(s), degrees unless
    ///     ``radians=True``.
    ///
    /// radians : bool, optional
    ///     Interpret angular inputs as radians (default ``False``).
    ///
    /// Returns
    /// -------
    /// dict
    ///     Scalar call: mapping of factor names to floats
    ///     (``meridional_scale``, ``parallel_scale``, ``areal_scale``,
    ///     ``angular_distortion``, ``meridian_parallel_angle``,
    ///     ``meridian_convergence``, ``tissot_semimajor``,
    ///     ``tissot_semiminor``, ``dx_dlam``, ``dx_dphi``, ``dy_dlam``,
    ///     ``dy_dphi``). Array call: same keys with float arrays.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If ``lon``/``lat`` are non-finite or differ in length.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> f = gm.CRS(3857).factors(0.0, 0.0)
    /// >>> round(f['meridional_scale'], 5)
    /// 1.0
    #[pyo3(signature = (lon, lat, *, radians = false))]
    fn factors(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        lon: &Bound<'_, PyAny>,
        lat: &Bound<'_, PyAny>,
        radians: bool,
    ) -> PyResult<Py<PyDict>> {
        crs_factors(py, slf.as_any(), lon, lat, radians)
    }
}
