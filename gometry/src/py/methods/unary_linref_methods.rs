use pyo3::prelude::*;

use crate::dispatch::{MetricOp, kernels};
use crate::py::errors::GeometryError;
use crate::py::metric::parse_metric;
use crate::py::support::LineReferenceBasis;
use crate::py::vectors::Groups;
use crate::{
    DistanceUnit, F64Param, GeometryInput, NavigationPath, PyGeometry, PyGeometryArray, Typed,
    parameter_input_with_expected, parse_interpolate_plan,
};

/// `basis='m'` forbids distance-only options (`normalized`, `unit`).
fn reject_m_basis_distance_options(normalized: bool, unit: Option<DistanceUnit>) -> PyResult<()> {
    if normalized || unit.is_some() {
        return Err(GeometryError::new_err(
            "normalized and unit require basis='distance'",
        ));
    }
    Ok(())
}

method_doc! {
    doc_line_interpolate;
    pre: r"Interpolate point locations along linework. Empty linework yields
``POINT EMPTY`` at every location.

Distance-basis routes retain vertices at zero-length X/Y segments. At an
interior prefix shared by such a run, an exact boundary selects its first
stored vertex; normalized ``0`` and ``1`` select the first and last stored
vertices. M-basis interpolation follows the stored monotonic measure and keeps
vertices whose active Z/M ordinates differ even when X/Y is equal.

Distance stations follow cumulative length on the retained source edges
under the selected metric. An independently interpolated geographic point
uses canonical longitude; original endpoints retain their stored spelling.

Parameters
----------
at : float or sequence of float, optional
    One location or many explicit distance-basis locations. Under
    ``basis='m'``, pass one stored M value for a scalar result or a sequence of
    stored M values for one line; an array accepts one M value per row.

    For an array, numeric ``ListArray`` supplies a separate sequence of explicit
    locations per route, for either basis. Group count must match array length.

    Empty station groups produce empty point groups; missing routes or station
    groups produce missing groups. Empty routes yield one empty point per station.
    A plain numeric sequence stays flat, including an empty sequence; only
    ``ListArray`` selects per-route groups.

";
    scalar: (r"
count : int, optional
    Number of evenly spaced distance-basis samples (``>= 1``) under the
    selected metric. Mutually exclusive with ``at`` and unavailable with
    ``basis='m'``; ``normalized=True`` is invalid because count already supplies
    fractional positions.
", r"

Returns
-------
Point or GeometryArray[Point]
    One point for scalar ``at``; a point column for many ``at`` values or
    ``count`` samples.

");
    array: (r"
count : int or iterable of int, optional
    Number of evenly spaced distance-basis samples per row (``>= 1``) along the
    selected metric. A scalar broadcasts; otherwise pass one count
    per row. Mutually exclusive with ``at`` and unavailable with ``basis='m'``;
    ``normalized=True`` is invalid because count already supplies fractional
    positions.
", r"

Returns
-------
GeometryArray[Point] or ListArray[GeometryArray[Point]]
    One point per row for scalar or row-aligned ``at``; one point group per
    row for ``count`` samples or numeric ``ListArray`` of explicit stations.

");
    post: concat!(r"
basis : {'distance', 'm'}
    Use CRS-aware distance, or the line's monotonic M ordinate. Distance forms
    omit ``basis``; M stationing requires ``basis='m'`` and inverts the
    stored measure using the source edge's ordinate parameterization.

normalized : bool, default False
    Interpret distance-basis ``at`` values as fractions of the route length
    under the selected metric. Changing ``metric`` can change their positions.
    Invalid with ``basis='m'``.

metric : {'cartesian'}, Sphere, or None
    Measuring surface for distance stationing. With ``None``, use the
    geometry's default metric. An override is unavailable with ``basis='m'``.

", unit_parameter_doc!(), r"    Available only with ``basis='distance'``; invalid with
    ``basis='m'``.");
    tail: r"
Raises
------
GeometryTypeError
    If the geometry is not lineal.
InvalidGeometryError
    If M values are missing or non-monotonic. Array failures identify the
    original input row.
GeometryError
    If input forms conflict, a value is non-finite, or a distance-only option
    is used with ``basis='m'``.
ResourceLimitError
    If ``count`` exceeds the generated-output budget.

See Also
--------
line_locate : Locate the nearest route position; repeated support makes the inverse non-unique.
line_substring : Extract a contiguous portion of the line.
interpolate_m : Assign M ordinates along arc length.

Examples
--------
>>> import gometry as gm
>>> line = gm.LineString([(0, 0), (10, 0)])
>>> line.line_interpolate(4).to_wkt()
'POINT (4 0)'";
}

method_doc! {
    doc_line_substring;
    body: concat!(r"Return the portion of linework from ``start`` through ``end``. Empty
linework yields ``LINESTRING EMPTY``.

Both bounds are inclusive. Stored vertices at zero-length X/Y segments consume
no distance but remain in the result when their active ordinates differ,
including consecutive vertices with identical X/Y. This applies to distance
and M basis.

Distance stations follow cumulative length on the retained source edges
under the selected metric. New endpoints embedded in a retained source edge
keep that edge's continuous longitude spelling.

Parameters
----------
start, end : float or sequence of float
    Ordered locations on the selected basis. Distance values follow the CRS;
    M values are stored route measures. A scalar applies to every array row.

basis : {'distance', 'm'}
    Use CRS-aware distance, or the line's monotonic M ordinate. Distance forms
    omit ``basis``; M stationing requires ``basis='m'`` and inverts the
    stored measure using the source edge's ordinate parameterization.

normalized : bool, default False
    Interpret distance-basis positions as fractions of the route length under
    the selected metric. Changing ``metric`` can change the cut points. Invalid
    with ``basis='m'``.

metric : {'cartesian'}, Sphere, or None
    Measuring surface for distance stationing. With ``None``, use the
    geometry's default metric. An override is unavailable with ``basis='m'``.

", unit_parameter_doc!(), r"    Available only with ``basis='distance'``; invalid with
    ``basis='m'``.");
    scalar: r"

Returns
-------
LineString or Point
    The substring (a ``Point`` when ``start == end``).

";
    array: r"

Returns
-------
GeometryArray
    One substring per row.

";
    tail: r"
Raises
------
GeometryTypeError
    If the geometry is not lineal.
InvalidGeometryError
    If M values are missing or non-monotonic. Array failures identify the
    original input row.
GeometryError
    If locations are non-finite or out of order, or a distance-only option is
    used with ``basis='m'``.

See Also
--------
line_interpolate : Point at a location along the line.
line_locate : Locate the nearest route position on the line.
interpolate_m : Assign M ordinates along arc length.

Examples
--------
>>> import gometry as gm
>>> line = gm.LineString([(0, 0), (10, 0)])
>>> line.line_substring(2, 6).to_wkt()
'LINESTRING (2 0, 6 0)'";
}

method_doc! {
    doc_interpolate_m;
pre: r"Assign M ordinates by cumulative length along the retained linework.

M runs from ``start_m`` to ``end_m`` across all parts, with no distance
added between parts. The selected metric measures the source curves without
changing them or rescaling the supplied M range. It determines the stored
values, not how M is later evaluated between vertices.

Every vertex, its X/Y and Z, and the Space are preserved. Existing M requires
``overwrite=True``. A zero-length X/Y segment has equal M values at both
ends. Empty linework stays empty and gains an M axis.

Parameters
----------";
    scalar: (r"
start_m, end_m : float
    The measure range (finite, ``end_m >= start_m``).
", r"

Returns
-------
Geometry
    The geometry with interpolated M values (same kind as the input).

");
    array: (r"
start_m, end_m : float or sequence of float
    The measure range (finite, ``end_m >= start_m``) — a scalar applies to
    every geometry, or pass one value per geometry.
", r"

Returns
-------
GeometryArray
    One result per row, preserving geometry kinds and missing rows.

");
    post: r"overwrite : bool, default False
    Replace existing M ordinates instead of raising.

metric : {'cartesian'} or Sphere, optional
    ``None`` uses the default metric for the Space. ``'cartesian'`` requires
    Planar Space; ``Sphere()`` or ``Sphere(radius)`` selects a spherical
    measuring surface for a geographic CRS.";
    tail: r"
Raises
------
GeometryTypeError
    If the geometry is not lineal.
InvalidGeometryError
    If the linework carries M without ``overwrite``.
GeometryError
    If the measure range is invalid.

See Also
--------
line_interpolate : Point at a distance or M location along the line.
line_substring : Extract a contiguous portion of the line.
line_locate : Locate the nearest route position on the line.

Examples
--------
>>> import gometry as gm
>>> line = gm.LineString([(0, 0), (10, 0)])
>>> line.interpolate_m(0.0, 100.0).to_wkt()
'LINESTRING M (0 0 0, 10 0 100)'";
}

method_doc! {
    doc_line_locate;
    body: concat!(r"Locate the position on linework nearest ``point``. Empty linework, or
an empty query point, locates to ``nan``.

Projection is in X/Y. Zero-length X/Y segments add no distance-basis projection.
Planar distance-basis locate selects the exactly nearest segment; exact ties
prefer an interior projection over an endpoint, then the first segment in route
order, matching planar proximity. Geographic locate applies the same role and
source order when evaluated backend distances compare equal. It ranks available
measurements, including the chart projection trial, rather than asserting an
exact geodesic minimum. With ``basis='m'``, the returned M is taken from the
selected projection.

The Space defines the route: Planar segments retain their literal coordinate
paths, Chart segments follow the longitude/latitude chart, and Spherical
segments follow great-circle arcs. The selected metric measures that route
without changing it.

Parameters
----------
point : Point or GeometryArray[Point | None]
    A point to project, or one point per line row. Missing query rows produce
    ``nan`` in the result column.

basis : {'distance', 'm'}
    Return a CRS-aware distance, or the line's monotonic M ordinate. Distance
    forms omit ``basis``; M stationing requires ``basis='m'``. The selected
    metric chooses the nearest projection. Its source M is interpolated by
    coordinate fraction in Planar Space, or original-CRS ellipsoidal arclength
    in Chart/Spherical Space, independently of a selected Sphere.

normalized : bool, default False
    Return a distance-basis fraction in [0, 1] under the selected metric.
    Changing ``metric`` can change the nearest projection and returned fraction.
    Invalid with ``basis='m'``.

metric : {'cartesian'} or Sphere, optional
    ``None`` uses the CRS metric. ``'cartesian'`` requires Planar Space.
    ``Sphere()`` or ``Sphere(radius)`` selects a physical sphere on a
    geographic CRS. Available with either basis; it does not reinterpret the
    route or change the source M field.

", unit_parameter_doc!(), r"    Available only with ``basis='distance'``; invalid with
    ``basis='m'``.");
    scalar: r"

Returns
-------
float or numpy.ndarray
    One location, or a column when ``point`` is an array.

";
    array: r"

Returns
-------
numpy.ndarray
    One location per line row.

";
    tail: r"
Raises
------
CRSError
    If the CRS cannot provide an unambiguous distance metric.
CRSMismatchError
    If operands' CRS or coordinate-epoch metadata differ.
GeometryTypeError
    If the geometry is not lineal.
InvalidGeometryError
    If M values are missing or non-monotonic. Array failures identify the
    original input row.
GeometryError
    If a distance-only option is used with ``basis='m'``.

See Also
--------
line_interpolate : Point at a route station; locate/interpolate round-trip only at a unique nearest position.
line_substring : Extract a contiguous portion of the line.
interpolate_m : Assign M ordinates along arc length.

Examples
--------
>>> import gometry as gm
>>> line = gm.LineString([(0, 0), (10, 0)])
>>> line.line_locate(gm.Point(4, 3))
4.0";
}

#[pymethods]
impl PyGeometry {
    #[doc = doc_line_interpolate!(scalar)]
    #[pyo3(
        signature = (at = None, *, count = None, basis = LineReferenceBasis::Distance, normalized = false, unit = None, metric = None),
        text_signature = "($self, at=None, *, count=None, basis='distance', normalized=False, unit=None, metric=None)"
    )]
    pub fn line_interpolate(
        &self,
        py: Python<'_>,
        at: Option<&Bound<'_, PyAny>>,
        count: Option<&Bound<'_, PyAny>>,
        basis: LineReferenceBasis,
        normalized: bool,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.reject_curves("line_interpolate")?;
        let selection = parse_metric(metric)?;
        if basis == LineReferenceBasis::M && selection != crate::crs::MetricSelection::Default {
            return Err(GeometryError::new_err(
                "basis='m' does not accept a metric override",
            ));
        }
        let at_scalar = at
            .map(|value| crate::f64_scalar_named("at", value))
            .transpose()?
            .flatten();
        if basis == LineReferenceBasis::M
            && count.is_none()
            && at_scalar.is_none()
            && let Some(at) = at
        {
            reject_m_basis_distance_options(normalized, unit)?;
            let stations = parameter_input_with_expected(py, at, "at", None, &|| {
                "at must be finite".to_owned()
            })?
            .values;
            let op = crate::dispatch::Operation::Metric(MetricOp::LineInterpolate);
            let value = crate::dispatch::unary_scalar_linref_column(
                py,
                self,
                op,
                op.resolver_with_unit(None),
                stations,
                |data, ctx, station| {
                    kernels::unary_line_interpolate_point_m(data, ctx, &F64Param::Scalar(station))
                },
            )?;
            return value.into_pyobject(py).map(|value| value.unbind().into());
        }
        if count.is_some() || at_scalar.is_none() {
            if basis != LineReferenceBasis::Distance {
                return Err(GeometryError::new_err(
                    "count and multiple at values require basis='distance'",
                ));
            }
            let plan = parse_interpolate_plan(count, at, normalized)?;
            return crate::dispatch::line_interpolate_points_scalar(self, &plan, unit, selection)
                .and_then(|value| value.into_pyobject(py).map(|value| value.unbind().into()));
        }
        let at = at_scalar.expect("checked above");
        if basis == LineReferenceBasis::M {
            reject_m_basis_distance_options(normalized, unit)?;
            let m = F64Param::Scalar(at);
            m.ensure_finite("at")?;
            let op = crate::dispatch::Operation::Metric(MetricOp::LineInterpolate);
            let value = crate::dispatch::unary_scalar_linref_shape(
                py,
                self,
                op,
                op.resolver_with_unit(None),
                move |data, ctx| kernels::unary_line_interpolate_point_m(data, ctx, &m),
            )?;
            return value.into_pyobject(py).map(Bound::unbind);
        }
        let op = crate::dispatch::Operation::Metric(MetricOp::LineInterpolate);
        let distance = F64Param::Scalar(at);
        distance.ensure_finite("at")?;
        let resolver = op.resolver_with_unit(unit).with_metric(selection);
        let value = crate::dispatch::unary_scalar_linref_shape(
            py,
            self,
            op,
            resolver,
            move |data, ctx| {
                kernels::unary_line_interpolate_point(data, ctx, &distance, normalized)
            },
        )?;
        value.into_pyobject(py).map(Bound::unbind)
    }

    #[doc = doc_line_substring!(scalar)]
    #[pyo3(
        signature = (start, end, *, basis = LineReferenceBasis::Distance, normalized = false, unit = None, metric = None),
        text_signature = "($self, start, end, *, basis='distance', normalized=False, unit=None, metric=None)"
    )]
    pub fn line_substring(
        &self,
        py: Python<'_>,
        start: &Bound<'_, PyAny>,
        end: &Bound<'_, PyAny>,
        basis: LineReferenceBasis,
        normalized: bool,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Typed> {
        self.reject_curves("line_substring")?;
        let selection = parse_metric(metric)?;
        if basis == LineReferenceBasis::M {
            if selection != crate::crs::MetricSelection::Default {
                return Err(GeometryError::new_err(
                    "basis='m' does not accept a metric override",
                ));
            }
            reject_m_basis_distance_options(normalized, unit)?;
            let start = F64Param::parse_raw(start, "start", unary_len!(scalar))?;
            let end = F64Param::parse_raw(end, "end", unary_len!(scalar))?;
            start.ensure_finite("start")?;
            end.ensure_finite("end")?;
            let op = crate::dispatch::Operation::Metric(MetricOp::LineSubstring);
            return crate::dispatch::unary_scalar_linref_shape(
                py,
                self,
                op,
                op.resolver_with_unit(None),
                move |data, ctx| kernels::unary_line_substring_m(data, ctx, &start, &end),
            );
        }
        let op = crate::dispatch::Operation::Metric(MetricOp::LineSubstring);
        let start_distance = F64Param::parse_raw(start, "start", unary_len!(scalar))?;
        let end_distance = F64Param::parse_raw(end, "end", unary_len!(scalar))?;
        start_distance.ensure_finite("start")?;
        end_distance.ensure_finite("end")?;
        let resolver = op.resolver_with_unit(unit).with_metric(selection);
        crate::dispatch::unary_scalar_linref_shape(py, self, op, resolver, move |data, ctx| {
            kernels::unary_line_substring(data, ctx, &start_distance, &end_distance, normalized)
        })
    }

    #[doc = doc_interpolate_m!(scalar)]
    #[pyo3(signature = (start_m, end_m, *, overwrite = false, metric = None))]
    pub fn interpolate_m(
        &self,
        py: Python<'_>,
        start_m: &Bound<'_, PyAny>,
        end_m: &Bound<'_, PyAny>,
        overwrite: bool,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Typed> {
        let start_m = F64Param::parse_raw(start_m, "start_m", unary_len!(scalar))?;
        let end_m = F64Param::parse_raw(end_m, "end_m", unary_len!(scalar))?;
        start_m.ensure_finite("start_m")?;
        end_m.ensure_finite("end_m")?;
        crate::dispatch::unary_scalar_shape_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::InterpolateM),
            None,
            parse_metric(metric)?,
            move |data, ctx| kernels::unary_interpolate_m(data, ctx, &start_m, &end_m, overwrite),
        )
    }

    #[doc = doc_line_locate!(scalar)]
    #[pyo3(
        signature = (point, *, basis = LineReferenceBasis::Distance, normalized = false, metric = None, unit = None),
        text_signature = "($self, point, *, basis='distance', normalized=False, metric=None, unit=None)"
    )]
    pub fn line_locate(
        &self,
        py: Python<'_>,
        point: &Bound<'_, PyAny>,
        basis: LineReferenceBasis,
        normalized: bool,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Py<PyAny>> {
        self.reject_curves("line_locate")?;
        if basis == LineReferenceBasis::M {
            reject_m_basis_distance_options(normalized, unit)?;
        }
        crate::dispatch::line_locate_input(
            py,
            GeometryInput::One(self),
            point,
            basis,
            normalized,
            unit,
            parse_metric(metric)?,
        )
    }
}

#[pymethods]
impl PyGeometryArray {
    /// Walk each point along a geodesic or rhumb path. An empty point stays
    /// ``POINT EMPTY``.
    ///
    /// Parameters
    /// ----------
    /// bearing : float or sequence of float
    ///     Initial azimuth in degrees clockwise from north.
    /// distance : float or sequence of float
    ///     Finite, non-negative distance to travel in CRS-natural units, unless
    ///     `unit` is set.
    /// path : {'geodesic', 'rhumb'}
    ///     Route model. Geodesic forms omit ``path``; rhumb forms require
    ///     ``path='rhumb'`` and a geographic CRS.
    #[doc = unit_parameter_doc!()]
    ///     Rhumb paths accept the default or an explicit meter unit.
    /// metric : None, "cartesian", or Sphere, optional
    ///     Measuring surface. Cartesian requires Planar Space; Sphere requires
    ///     a geographic CRS. The default follows the CRS.
    ///
    /// Returns
    /// -------
    /// GeometryArray[Point]
    ///     One destination point per array row.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If `bearing` or `distance` is invalid.
    /// CRSError
    ///     If the selected route requires an unavailable CRS metric.
    /// GeometryTypeError
    ///     If an input row is not a point.
    /// InvalidGeometryError
    ///     If a coordinate is outside the longitude/latitude domain.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> points = gm.GeometryArray([
    /// ...     gm.Point(0, 0, space=gm.Space(crs=4326)), gm.Point(1, 1, space=gm.Space(crs=4326))
    /// ... ])
    /// >>> points.destination(90, 1000).quantize(5).to_wkt()[0]
    /// 'POINT (0.00898 0)'
    #[pyo3(
        signature = (bearing, distance, *, path = NavigationPath::Geodesic, unit = None, metric = None),
        text_signature = "($self, bearing, distance, *, path='geodesic', unit=None, metric=None)"
    )]
    pub fn destination(
        &self,
        py: Python<'_>,
        bearing: &Bound<'_, PyAny>,
        distance: &Bound<'_, PyAny>,
        path: NavigationPath,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let points = Py::new(py, self.clone())?;
        crate::measures::destination(
            py,
            points.bind(py),
            bearing,
            distance,
            path,
            unit,
            parse_metric(metric)?,
        )
    }

    #[doc = doc_line_interpolate!(array)]
    #[pyo3(
        signature = (at = None, *, count = None, basis = LineReferenceBasis::Distance, normalized = false, unit = None, metric = None),
        text_signature = "($self, at=None, *, count=None, basis='distance', normalized=False, unit=None, metric=None)"
    )]
    pub fn line_interpolate(
        &self,
        py: Python<'_>,
        at: Option<&Bound<'_, PyAny>>,
        count: Option<&Bound<'_, PyAny>>,
        basis: LineReferenceBasis,
        normalized: bool,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.reject_curves("line_interpolate")?;
        let selection = parse_metric(metric)?;
        if basis == LineReferenceBasis::M && selection != crate::crs::MetricSelection::Default {
            return Err(GeometryError::new_err(
                "basis='m' does not accept a metric override",
            ));
        }
        if count.is_some() {
            if basis != LineReferenceBasis::Distance || at.is_some() {
                return Err(GeometryError::new_err(
                    "count requires basis='distance' and no at value",
                ));
            }
            return crate::array::line_interpolate_points_rows(
                py, self, count, None, normalized, unit, selection,
            )?
            .into_pyobject(py)
            .map(|value| value.unbind().into());
        }
        let at =
            at.ok_or_else(|| GeometryError::new_err("line_interpolate requires at or count"))?;
        if let Ok(positions) = at.cast::<Groups>() {
            if basis == LineReferenceBasis::M {
                reject_m_basis_distance_options(normalized, unit)?;
            }
            return crate::array::line_interpolate_station_groups(
                py,
                self,
                positions.get(),
                normalized,
                basis == LineReferenceBasis::M,
                unit,
                selection,
            )?
            .into_pyobject(py)
            .map(|value| value.unbind().into());
        }
        if basis == LineReferenceBasis::M {
            reject_m_basis_distance_options(normalized, unit)?;
            let m = F64Param::parse_raw(at, "at", unary_len!(array, self))?;
            m.ensure_finite("at")?;
            let model =
                crate::broadcast::resolve_metric(self.crs_str(), None, MetricOp::LineInterpolate)?;
            let value = crate::dispatch::unary_array_linref_with_source_model(
                py,
                self,
                &model,
                move |data, ctx| kernels::unary_line_interpolate_point_m(data, ctx, &m),
            )?;
            return value.into_pyobject(py).map(|value| value.unbind().into());
        }
        let distance = F64Param::parse_raw(at, "at", unary_len!(array, self))?;
        distance.ensure_finite("at")?;
        let model = crate::broadcast::resolve_selected_metric_at(
            &self.frame,
            selection,
            unit,
            MetricOp::LineInterpolate,
            None,
        )?;
        if selection != crate::crs::MetricSelection::Default {
            let value = crate::dispatch::unary_array_linref_with_model(
                py,
                self,
                &model,
                move |data, ctx| {
                    kernels::unary_line_interpolate_point(data, ctx, &distance, normalized)
                },
            )?;
            return value.into_pyobject(py).map(|value| value.unbind().into());
        }
        let packed = crate::dispatch::PackedLinearReference::InterpolatePoint {
            distance: distance.clone(),
            normalized,
            metric: model,
        };
        let value =
            crate::dispatch::unary_array_linref_shapes(py, self, &packed, move |data, ctx| {
                kernels::unary_line_interpolate_point(data, ctx, &distance, normalized)
            })?;
        value.into_pyobject(py).map(|value| value.unbind().into())
    }

    #[doc = doc_line_substring!(array)]
    #[pyo3(
        signature = (start, end, *, basis = LineReferenceBasis::Distance, normalized = false, unit = None, metric = None),
        text_signature = "($self, start, end, *, basis='distance', normalized=False, unit=None, metric=None)"
    )]
    pub fn line_substring(
        &self,
        py: Python<'_>,
        start: &Bound<'_, PyAny>,
        end: &Bound<'_, PyAny>,
        basis: LineReferenceBasis,
        normalized: bool,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        self.reject_curves("line_substring")?;
        let selection = parse_metric(metric)?;
        if basis == LineReferenceBasis::M {
            if selection != crate::crs::MetricSelection::Default {
                return Err(GeometryError::new_err(
                    "basis='m' does not accept a metric override",
                ));
            }
            reject_m_basis_distance_options(normalized, unit)?;
            let start = F64Param::parse_raw(start, "start", unary_len!(array, self))?;
            let end = F64Param::parse_raw(end, "end", unary_len!(array, self))?;
            start.ensure_finite("start")?;
            end.ensure_finite("end")?;
            let model =
                crate::broadcast::resolve_metric(self.crs_str(), None, MetricOp::LineSubstring)?;
            return crate::dispatch::unary_array_linref_with_source_model(
                py,
                self,
                &model,
                move |data, ctx| kernels::unary_line_substring_m(data, ctx, &start, &end),
            );
        }
        let start_distance = F64Param::parse_raw(start, "start", unary_len!(array, self))?;
        let end_distance = F64Param::parse_raw(end, "end", unary_len!(array, self))?;
        start_distance.ensure_finite("start")?;
        end_distance.ensure_finite("end")?;
        let model = crate::broadcast::resolve_selected_metric_at(
            &self.frame,
            selection,
            unit,
            MetricOp::LineSubstring,
            None,
        )?;
        if selection != crate::crs::MetricSelection::Default {
            return crate::dispatch::unary_array_linref_with_model(
                py,
                self,
                &model,
                move |data, ctx| {
                    kernels::unary_line_substring(
                        data,
                        ctx,
                        &start_distance,
                        &end_distance,
                        normalized,
                    )
                },
            );
        }
        let packed = crate::dispatch::PackedLinearReference::Substring {
            start_distance: start_distance.clone(),
            end_distance: end_distance.clone(),
            normalized,
            metric: model,
        };
        crate::dispatch::unary_array_linref_shapes(py, self, &packed, move |data, ctx| {
            kernels::unary_line_substring(data, ctx, &start_distance, &end_distance, normalized)
        })
    }

    #[doc = doc_interpolate_m!(array)]
    #[pyo3(signature = (start_m, end_m, *, overwrite = false, metric = None))]
    pub fn interpolate_m(
        &self,
        py: Python<'_>,
        start_m: &Bound<'_, PyAny>,
        end_m: &Bound<'_, PyAny>,
        overwrite: bool,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let start_m = F64Param::parse_raw(start_m, "start_m", unary_len!(array, self))?;
        let end_m = F64Param::parse_raw(end_m, "end_m", unary_len!(array, self))?;
        start_m.ensure_finite("start_m")?;
        end_m.ensure_finite("end_m")?;
        crate::dispatch::unary_array_shapes_with_metric(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::InterpolateM),
            None,
            parse_metric(metric)?,
            None,
            move |data, ctx| kernels::unary_interpolate_m(data, ctx, &start_m, &end_m, overwrite),
        )
    }

    #[doc = doc_line_locate!(array)]
    #[pyo3(
        signature = (point, *, basis = LineReferenceBasis::Distance, normalized = false, metric = None, unit = None),
        text_signature = "($self, point, *, basis='distance', normalized=False, metric=None, unit=None)"
    )]
    pub fn line_locate(
        &self,
        py: Python<'_>,
        point: &Bound<'_, PyAny>,
        basis: LineReferenceBasis,
        normalized: bool,
        metric: Option<&Bound<'_, PyAny>>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Py<PyAny>> {
        self.reject_curves("line_locate")?;
        if basis == LineReferenceBasis::M {
            reject_m_basis_distance_options(normalized, unit)?;
        }
        crate::dispatch::line_locate_input(
            py,
            GeometryInput::Many(self),
            point,
            basis,
            normalized,
            unit,
            parse_metric(metric)?,
        )
    }
}
