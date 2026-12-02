use pyo3::exceptions::PyAttributeError;

use crate::py::classes::leaf_methods::{
    GeometryKind, PyLineString, PyPoint, PyPolygon, PyRef, PyResult, Python, Shape, Typed,
    pymethods,
};
use crate::py::errors::geometry_type_err_with;
use crate::py::metric::parse_metric;
use crate::{Bound, DistanceUnit, NavigationPath, Py, PyAny};

#[derive(Clone, Copy)]
enum PointAxis {
    X,
    Y,
    Z,
    M,
}

impl PyPoint {
    fn point_ordinate(slf: &PyRef<'_, Self>, axis: PointAxis) -> PyResult<f64> {
        match slf.as_super().shape.shape() {
            Shape::Point(point) => match axis {
                PointAxis::X => Ok(point.x),
                PointAxis::Y => Ok(point.y),
                PointAxis::Z => point.z().ok_or_else(|| {
                    geometry_type_err_with(
                        "Point geometry has no Z coordinate",
                        "Point Z",
                        Some("Point"),
                    )
                }),
                PointAxis::M => point.m().ok_or_else(|| {
                    geometry_type_err_with(
                        "Point geometry has no M coordinate",
                        "Point M",
                        Some("Point"),
                    )
                }),
            },
            Shape::Empty(GeometryKind::Point, _) => match axis {
                PointAxis::X => Err(PyAttributeError::new_err("empty point has no x coordinate")),
                PointAxis::Y => Err(PyAttributeError::new_err("empty point has no y coordinate")),
                PointAxis::Z => Err(PyAttributeError::new_err("empty point has no z coordinate")),
                PointAxis::M => Err(PyAttributeError::new_err("empty point has no m coordinate")),
            },
            Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("Point wraps a Point shape"),
            crate::geometry::Shape::Extended(extended) => {
                Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                )
                .into())
            },
        }
    }
}

#[pymethods]
impl PyPoint {
    /// Walk from this point along a geodesic or rhumb path. An empty point
    /// stays ``POINT EMPTY``.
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
    /// Point or GeometryArray[Point]
    ///     The destination point, or one destination per bearing or distance.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If `bearing` or `distance` is invalid.
    /// CRSError
    ///     If the selected route requires an unavailable CRS metric.
    /// InvalidGeometryError
    ///     If a coordinate is outside the longitude/latitude domain.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> point = gm.Point(0, 0, space=gm.Space(crs=4326))
    /// >>> point.destination(90, 1000).quantize(5).to_wkt()
    /// 'POINT (0.00898 0)'
    #[pyo3(
        signature = (bearing, distance, *, path = NavigationPath::Geodesic, unit = None, metric = None),
        text_signature = "($self, bearing, distance, *, path='geodesic', unit=None, metric=None)"
    )]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    pub(crate) fn destination(
        slf: PyRef<'_, Self>,
        py: Python<'_>,
        bearing: &Bound<'_, PyAny>,
        distance: &Bound<'_, PyAny>,
        path: NavigationPath,
        unit: Option<DistanceUnit>,
        metric: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let selection = parse_metric(metric)?;
        match path {
            NavigationPath::Geodesic => crate::measures::destination_point_receiver(
                py,
                slf.as_super(),
                bearing,
                distance,
                unit,
                selection,
            ),
            NavigationPath::Rhumb => crate::measures::rhumb_destination_point_receiver(
                py,
                slf.as_super(),
                bearing,
                distance,
                unit,
                selection,
            ),
        }
    }

    /// ``case Point(x, y)`` destructures the ordinates. ``POINT EMPTY`` does
    /// not match because its X/Y attributes are absent.
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("x", "y")
    }

    /// X coordinate of the point.
    ///
    /// Returns
    /// -------
    /// float
    ///     The X ordinate in the geometry's coordinate units.
    ///
    /// Raises
    /// ------
    /// AttributeError
    ///     If the point is empty (``POINT EMPTY``).
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn x(slf: PyRef<'_, Self>) -> PyResult<f64> {
        Self::point_ordinate(&slf, PointAxis::X)
    }

    /// Y coordinate of the point.
    ///
    /// Returns
    /// -------
    /// float
    ///     The Y ordinate in the geometry's coordinate units.
    ///
    /// Raises
    /// ------
    /// AttributeError
    ///     If the point is empty (``POINT EMPTY``).
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn y(slf: PyRef<'_, Self>) -> PyResult<f64> {
        Self::point_ordinate(&slf, PointAxis::Y)
    }

    /// Z (elevation) ordinate.
    ///
    /// Returns
    /// -------
    /// float
    ///     The Z ordinate in the geometry's coordinate units.
    ///
    /// Raises
    /// ------
    /// GeometryTypeError
    ///     If the point has no Z ordinate.
    /// AttributeError
    ///     If the point is empty (``POINT EMPTY``).
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn z(slf: PyRef<'_, Self>) -> PyResult<f64> {
        Self::point_ordinate(&slf, PointAxis::Z)
    }

    /// M (measure) ordinate.
    ///
    /// Returns
    /// -------
    /// float
    ///     The M measure value; it is not converted using CRS units.
    ///
    /// Raises
    /// ------
    /// GeometryTypeError
    ///     If the point has no M ordinate.
    /// AttributeError
    ///     If the point is empty (``POINT EMPTY``).
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn m(slf: PyRef<'_, Self>) -> PyResult<f64> {
        Self::point_ordinate(&slf, PointAxis::M)
    }
}

#[pymethods]
impl PyLineString {
    /// ``case LineString(coords)`` destructures the coordinate view, so a
    /// `LineString` nested inside a `Polygon(exterior, _)` match can recurse.
    #[classattr]
    const fn __match_args__() -> (&'static str,) {
        ("coords",)
    }
}

#[pymethods]
impl PyPolygon {
    /// ``case Polygon(shell, holes)`` destructures the rings.
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("exterior", "interiors")
    }

    /// Exterior ring as a closed ``LineString``. ``POLYGON EMPTY`` returns an
    /// empty line preserving the polygon's declared axes.
    ///
    /// Returns
    /// -------
    /// LineString
    ///     The closed exterior ring, or an axis-preserving empty line for
    ///     ``POLYGON EMPTY``. The result retains the polygon's CRS and epoch.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn exterior(slf: PyRef<'_, Self>) -> Typed {
        let base = slf.as_super();
        let ring = base.shape.exterior().expect("Polygon has an exterior ring");
        base.typed_shape(ring)
    }

    /// Interior rings (holes), each a closed ``LineString``. The list follows
    /// the polygon's ring order; ``POLYGON EMPTY`` has no interior rings.
    ///
    /// Returns
    /// -------
    /// list of LineString
    ///     A new list with one closed ring per hole, in polygon ring order.
    ///     Empty polygons return an empty list. Each ring retains the polygon's
    ///     declared axes, CRS, and epoch.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn interiors(slf: PyRef<'_, Self>) -> Vec<Typed> {
        let base = slf.as_super();
        base.shape
            .interiors()
            .into_iter()
            .map(|ring| base.typed_shape(ring))
            .collect()
    }
}

/// The stored members of a composite curve or surface; none for any other value.
fn extended_members(shape: &Shape) -> &[Shape] {
    if let Shape::Extended(extended) = shape
        && let crate::geometry::ExtendedParts::Members(members) = extended.parts()
    {
        return members;
    }
    &[]
}

#[pymethods]
impl crate::PyCircularString {
    /// ``case CircularString(coords)`` destructures the control points.
    #[classattr]
    const fn __match_args__() -> (&'static str,) {
        ("coords",)
    }
}

#[pymethods]
impl crate::PyCompoundCurve {
    /// ``case CompoundCurve(curves)`` destructures the sections.
    #[classattr]
    const fn __match_args__() -> (&'static str,) {
        ("curves",)
    }

    /// The sections in order, each a ``LineString`` or ``CircularString``.
    ///
    /// Returns
    /// -------
    /// list of LineString or CircularString
    ///     A new list of the sections; an empty compound curve has none. Each
    ///     section retains the curve's Space.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn curves(slf: PyRef<'_, Self>) -> Vec<Typed> {
        let base = slf.as_super();
        extended_members(base.shape.shape())
            .iter()
            .map(|section| base.typed_shape(section.clone()))
            .collect()
    }
}

#[pymethods]
impl crate::PyCurvePolygon {
    /// ``case CurvePolygon(exterior, interiors)`` destructures the rings.
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("exterior", "interiors")
    }

    /// The exterior ring: a closed ``LineString``, ``CircularString`` or
    /// ``CompoundCurve``.
    ///
    /// Returns
    /// -------
    /// LineString, CircularString or CompoundCurve
    ///     The first ring, or an empty ``LineString`` with the polygon's axes
    ///     for an empty curve polygon. The ring retains the polygon's Space.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn exterior(slf: PyRef<'_, Self>) -> Typed {
        let base = slf.as_super();
        let shape = base.shape.shape();
        let ring = extended_members(shape)
            .first()
            .cloned()
            .unwrap_or_else(|| Shape::typed_empty(GeometryKind::LineString, shape.axes()));
        base.typed_shape(ring)
    }

    /// The interior rings, in ring order.
    ///
    /// Returns
    /// -------
    /// list of LineString, CircularString or CompoundCurve
    ///     A new list with one closed ring per hole. Each ring retains the
    ///     polygon's Space.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn interiors(slf: PyRef<'_, Self>) -> Vec<Typed> {
        let base = slf.as_super();
        base.shape
            .interiors()
            .into_iter()
            .map(|ring| base.typed_shape(ring))
            .collect()
    }
}

#[pymethods]
impl crate::PyTriangle {
    /// ``case Triangle(exterior)`` destructures the ring.
    #[classattr]
    const fn __match_args__() -> (&'static str,) {
        ("exterior",)
    }

    /// The closed ring of four points, first and last equal.
    ///
    /// Returns
    /// -------
    /// LineString
    ///     The ring, or an empty ``LineString`` with the triangle's axes for an
    ///     empty triangle. The ring retains the triangle's Space.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to access the inherited PyGeometry"
    )]
    #[getter]
    pub(crate) fn exterior(slf: PyRef<'_, Self>) -> PyResult<Typed> {
        let base = slf.as_super();
        let shape = base.shape.shape();
        let ring = if let Shape::Extended(extended) = shape
            && let crate::geometry::ExtendedParts::Coords(coords) = extended.parts()
        {
            Shape::LineString(crate::geometry::LineSeq::try_new(coords.clone())?)
        } else {
            Shape::typed_empty(GeometryKind::LineString, shape.axes())
        };
        Ok(base.typed_shape(ring))
    }
}
