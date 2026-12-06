//! Callable leaf constructors (`Point(...)`, `LineString(...)`, ...).
//!
//! Each `#[new]` builds the base [`PyGeometry`] via the shared kernels in
//! [`crate::py::functions::constructors`], then attaches the typed leaf marker through
//! [`PyClassInitializer`].

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::{PyAnyMethods as _, PyClassInitializer, PyListMethods as _, PyResult, Python};
use pyo3::types::{PyDict, PyType};
use pyo3::{Bound, PyAny};

use crate::geometry::space::SpaceRequest;
use crate::geometry::{GeometryKind, MOrdinate, Point, Shape, ZOrdinate};
use crate::py::classes::leaf_methods::{
    PyGeometry, PyGeometryCollection, PyLineString, PyMultiLineString, PyMultiPoint,
    PyMultiPolygon, PyPoint, PyPolygon, PyRef, Typed, pymethods,
};
use crate::py::errors::InvalidGeometryError;
use crate::py::functions::constructors::{
    build_circular_string, build_composite, build_geometry_collection, build_line_string,
    build_multi_line_string, build_multi_point, build_multi_polygon, build_point, build_polygon,
    require_planar,
};
use crate::py::replace::{
    ReplacePresence, reject_unknown_kwargs, replace_optional_f64, replace_presence, replace_space,
};
use crate::py::space::PySpace;
use crate::{
    PyCircularString, PyCompoundCurve, PyCurvePolygon, PyMultiCurve, PyMultiSurface,
    PyPolyhedralSurface, PyTin, PyTriangle,
};

macro_rules! leaf_initializer {
    ($base:expr) => {
        PyClassInitializer::from($base).add_subclass(Self)
    };
}

#[pymethods]
impl PyPoint {
    /// Create a ``Point`` geometry — ``XY``, ``XYZ``, ``XYM``, or ``XYZM``.
    ///
    /// Pass one coordinate value or separate ``x``/``y`` scalars. A coordinate
    /// of length two, three, or four means ``XY``, ``XYZ``, or ``XYZM``.
    /// Pass ``m=`` to build ``XYM``; to build many points use ``points``.
    ///
    /// Parameters
    /// ----------
    /// x : Point, coordinate sequence, or float, optional
    ///     A Point to copy, one finite coordinate value, or the X coordinate.
    ///     Omit both coordinates for an empty point.
    /// y : float, optional
    ///     Finite Y coordinate when ``x`` is a scalar. Omit it when ``x`` is a
    ///     coordinate value or existing Point.
    ///
    /// z : float, optional
    ///     Z (elevation) ordinate, producing an ``XYZ`` or ``XYZM`` point.
    ///
    /// m : float, optional
    ///     M (measure) ordinate, producing an ``XYM`` or ``XYZM`` point.
    ///
    /// space : Space, optional
    ///     Complete interpretation, assigned to raw coordinates and checked
    ///     against native inputs. Omission preserves native context or defaults
    ///     raw coordinates to unreferenced planar. Coordinates are not transformed.
    ///
    /// Returns
    /// -------
    /// Point
    ///     A point geometry — empty when ``x``/``y`` are omitted.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If any coordinate is not finite.
    /// CRSMismatchError
    ///     If native input frames conflict with the selected Space.
    /// GeometryError
    ///     If native input models conflict with the selected Space.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.Point(1, 2).to_wkt()
    /// 'POINT (1 2)'
    /// >>> gm.Point(1, 2, z=3).to_wkt()
    /// 'POINT Z (1 2 3)'
    /// >>> gm.Point(1, 2, m=9).to_wkt()
    /// 'POINT M (1 2 9)'
    /// >>> gm.Point((1, 2, 3, 9)).to_wkt()
    /// 'POINT ZM (1 2 3 9)'
    /// >>> gm.Point(13.4, 52.5, space=gm.Space(crs=4326)).crs
    /// CRS("EPSG:4326")
    /// >>> gm.Point().to_wkt()
    /// 'POINT EMPTY'
    #[new]
    #[pyo3(
        signature = (x = None, y = None, *, z = None, m = None, space = None)
    )]
    fn new(
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
        z: Option<&Bound<'_, PyAny>>,
        m: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_point(x, y, z, m, request)?))
    }

    /// Return a copy with the given ordinates and metadata replaced.
    ///
    /// Supports ``copy.replace`` on Python 3.13+; omitted keyword arguments
    /// keep the current value. ``space=`` replaces the complete interpretation;
    /// ``z=None`` / ``m=None`` drop those ordinates.
    ///
    /// Parameters
    /// ----------
    /// x, y : float, optional
    ///     Replace the X/Y coordinates.
    ///
    /// z, m : float or None, optional
    ///     Replace or clear the Z/M ordinates.
    ///
    /// space : Space, optional
    ///     Replace interpretation without transforming coordinates.
    ///
    /// Returns
    /// -------
    /// Point
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3's PyRef receiver is required to read the inherited geometry"
    )]
    #[pyo3(signature = (*, **kwargs), text_signature = "($self, /, *, x=..., y=..., z=..., m=..., space=...)")]
    fn __replace__(slf: PyRef<'_, Self>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Typed> {
        reject_unknown_kwargs(kwargs, &["x", "y", "z", "m", "space"], "Point.__replace__")?;
        let base = slf.as_super();
        let x_edit = replace_presence(kwargs, "x")?;
        let y_edit = replace_presence(kwargs, "y")?;
        let z_edit = replace_optional_f64(kwargs, "z", "z")?;
        let m_edit = replace_optional_f64(kwargs, "m", "m")?;

        let shape = match base.shape.shape() {
            Shape::Empty(GeometryKind::Point, axes) => {
                // Stay empty unless X/Y materialize; preserve declared axes on
                // no-op and route Z/M through axis-aware empty retags.
                let mut empty = Shape::typed_empty(GeometryKind::Point, *axes);
                if let ReplacePresence::Set(value) = z_edit {
                    empty = empty.replace_z(value, true)?;
                }
                if let ReplacePresence::Set(value) = m_edit {
                    empty = empty.replace_m(value, true)?;
                }
                match (x_edit, y_edit) {
                    (ReplacePresence::Unset, ReplacePresence::Unset) => empty,
                    (ReplacePresence::Set(x), ReplacePresence::Set(y)) => {
                        // Materialize: require every ordinate declared by the
                        // resulting empty axes rather than silently flattening.
                        let axes = empty.axes();
                        let z = match z_edit {
                            ReplacePresence::Unset if axes.has_z() => {
                                return Err(InvalidGeometryError::new_err(
                                    "point materialization requires z for a Z-tagged empty",
                                ));
                            },
                            ReplacePresence::Unset => None,
                            ReplacePresence::Set(value) => value,
                        };
                        let m = match m_edit {
                            ReplacePresence::Unset if axes.has_m() => {
                                return Err(InvalidGeometryError::new_err(
                                    "point materialization requires m for an M-tagged empty",
                                ));
                            },
                            ReplacePresence::Unset => None,
                            ReplacePresence::Set(value) => value,
                        };
                        Shape::Point(Point::new_axes(x, y, ZOrdinate(z), MOrdinate(m))?)
                    },
                    _ => {
                        return Err(InvalidGeometryError::new_err(
                            "point requires both x and y, or neither",
                        ));
                    },
                }
            },
            Shape::Point(point) => {
                let x = match x_edit {
                    ReplacePresence::Unset => point.x,
                    ReplacePresence::Set(value) => value,
                };
                let y = match y_edit {
                    ReplacePresence::Unset => point.y,
                    ReplacePresence::Set(value) => value,
                };
                let z = match z_edit {
                    ReplacePresence::Unset => point.z(),
                    ReplacePresence::Set(value) => value,
                };
                let m = match m_edit {
                    ReplacePresence::Unset => point.m(),
                    ReplacePresence::Set(value) => value,
                };
                Shape::Point(Point::new_axes(x, y, ZOrdinate(z), MOrdinate(m))?)
            },
            Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("Point wraps a Point shape"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                )
                .into());
            },
        };

        let frame = replace_space(kwargs, &base.frame)?;

        Ok(Typed(PyGeometry::with_frame(shape, frame)))
    }
}

#[pymethods]
impl PyLineString {
    /// Create a LineString from an ordered coordinate sequence.
    ///
    /// Parameters
    /// ----------
    /// coordinates : iterable of coordinate tuples, optional
    ///     Ordered ``(x, y[, z[, m]])`` tuples, or an ``(N, 2..4)`` array.
    ///     Mutually exclusive with the ``x``/``y`` column form. Omit all inputs
    ///     for an empty linestring.
    ///
    /// x, y : sequence of float, optional
    ///     Per-vertex X and Y ordinates as parallel columns, as an alternative to
    ///     ``coordinates``. Both are required together.
    ///
    /// z, m : sequence of float, optional
    ///     Per-vertex Z and M ordinates, as an alternative to inline tuples.
    ///
    /// space : Space, optional
    ///     Complete interpretation assigned to the coordinate sequence. Omission
    ///     selects unreferenced planar. Coordinates are not transformed.
    ///
    /// Returns
    /// -------
    /// LineString
    ///     A linestring geometry — empty when no coordinates are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If coordinates are non-finite, ragged, or fewer than two vertices.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.LineString([(0, 0), (1, 1)]).to_wkt()
    /// 'LINESTRING (0 0, 1 1)'
    /// >>> gm.LineString().to_wkt()
    /// 'LINESTRING EMPTY'
    #[new]
    #[pyo3(
        signature = (coordinates = None, *, x = None, y = None, z = None, m = None, space = None)
    )]
    fn new(
        coordinates: Option<&Bound<'_, PyAny>>,
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
        z: Option<&Bound<'_, PyAny>>,
        m: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_line_string(
            coordinates,
            x,
            y,
            z,
            m,
            request
        )?))
    }
}

#[pymethods]
impl PyPolygon {
    /// Create a ``Polygon`` from an exterior ring and optional holes.
    ///
    /// Parameters
    /// ----------
    /// shell : iterable of coordinate tuples, optional
    ///     Exterior ring coordinates; closed automatically (needs ≥3 corners).
    ///     Mutually exclusive with the ``x``/``y`` column form.
    ///
    /// holes : iterable of rings, optional
    ///     Interior ring (hole) coordinate sequences, each closed automatically.
    ///
    /// x, y : sequence of float, optional
    ///     Per-vertex X and Y ordinates for the exterior ring, as an alternative
    ///     to ``shell``. Both are required together.
    ///
    /// z, m : sequence of float, optional
    ///     Per-vertex Z and M ordinates for the exterior ring.
    ///
    /// space : Space, optional
    ///     Complete interpretation assigned to the coordinate rings. Omission
    ///     selects unreferenced planar. Coordinates are not transformed.
    ///     In chart or spherical Space, the polygon interior lies to the left
    ///     of each supplied ring; winding can select a region larger than a
    ///     hemisphere.
    ///
    /// Returns
    /// -------
    /// Polygon
    ///     A polygon geometry.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a ring has fewer than three corners or any coordinate is non-finite.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]).to_wkt()
    /// 'POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))'
    /// >>> gm.Polygon().to_wkt()
    /// 'POLYGON EMPTY'
    #[new]
    #[pyo3(
        signature = (shell = None, holes = None, *, x = None, y = None, z = None, m = None, space = None)
    )]
    fn new(
        py: Python<'_>,
        shell: Option<&Bound<'_, PyAny>>,
        holes: Option<&Bound<'_, PyAny>>,
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
        z: Option<&Bound<'_, PyAny>>,
        m: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_polygon(
            py, shell, holes, x, y, z, m, request
        )?))
    }

    /// Create the entire geographic surface without stored coordinate records.
    ///
    /// Full is nonempty, has XY axes and has no stored shell or holes. The
    /// supplied Space, including its CRS and epoch, is retained.
    ///
    /// Parameters
    /// ----------
    /// space : Space
    ///     Complete chart or spherical interpretation with a geographic CRS.
    ///
    /// Returns
    /// -------
    /// Polygon
    ///     The full surface in the requested Space.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the Space is planar or its CRS does not resolve to a geographic frame.
    #[classmethod]
    #[pyo3(signature = (*, space))]
    fn full(cls: &Bound<'_, PyType>, space: &PySpace) -> PyResult<Typed> {
        let frame = space.value.clone();
        match cls
            .py()
            .detach(|| crate::geometry::topology_domain(&frame))?
        {
            crate::geometry::TopologyDomain::Cartesian => {
                return Err(crate::crs::CrsError::invalid(
                    "Polygon.full requires a chart or spherical Space",
                )
                .into());
            },
            crate::geometry::TopologyDomain::Chart(_)
            | crate::geometry::TopologyDomain::Spherical(_) => {},
        }
        Ok(Typed(PyGeometry::with_frame(
            Shape::Polygon(crate::geometry::Polygon::full()),
            frame,
        )))
    }
}

#[pymethods]
impl PyMultiPoint {
    /// Create a ``MultiPoint`` geometry from a coordinate sequence.
    ///
    /// Parameters
    /// ----------
    /// coordinates : iterable of points or coordinate tuples, optional
    ///     Member coordinate tuples ``(x, y[, z[, m]])``. Mutually exclusive with
    ///     the ``x``/``y`` column form. Omit all inputs for an empty multipoint.
    ///
    /// x, y : sequence of float, optional
    ///     Per-point X and Y ordinates as parallel columns, as an alternative to
    ///     ``coordinates``. Both are required together.
    ///
    /// z, m : sequence of float, optional
    ///     Per-point Z and M ordinates, as an alternative to inline tuples.
    ///
    /// space : Space, optional
    ///     Complete interpretation, assigned to raw coordinates and checked
    ///     against native inputs. Omission infers native context or defaults
    ///     raw coordinates to unreferenced planar. Coordinates are not transformed.
    ///
    /// Returns
    /// -------
    /// MultiPoint
    ///     A multipoint geometry — empty when no coordinates are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If any coordinate is non-finite or has mixed dimensionality.
    /// CRSMismatchError
    ///     If native members have conflicting coordinate frames.
    /// GeometryError
    ///     If models conflict or mixed geographic points lack a common Space.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.MultiPoint([(0, 0), (1, 1)]).to_wkt()
    /// 'MULTIPOINT ((0 0), (1 1))'
    /// >>> gm.MultiPoint().to_wkt()
    /// 'MULTIPOINT EMPTY'
    #[new]
    #[pyo3(
        signature = (coordinates = None, *, x = None, y = None, z = None, m = None, space = None)
    )]
    fn new(
        py: Python<'_>,
        coordinates: Option<&Bound<'_, PyAny>>,
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
        z: Option<&Bound<'_, PyAny>>,
        m: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_multi_point(
            py,
            coordinates,
            x,
            y,
            z,
            m,
            request
        )?))
    }
}

#[pymethods]
impl PyMultiLineString {
    /// Create a ``MultiLineString`` from a sequence of line coordinate sequences.
    ///
    /// Parameters
    /// ----------
    /// lines : iterable of LineString or coordinate sequences, optional
    ///     Each member is an ordered coordinate sequence (a line) or an
    ///     already-built ``LineString``. Omit for an empty multilinestring.
    ///
    /// space : Space, optional
    ///     Complete interpretation, assigned to raw coordinates and checked
    ///     against native members. Omission infers native context or defaults
    ///     raw coordinates to unreferenced planar. Coordinates are not transformed.
    ///
    /// Returns
    /// -------
    /// MultiLineString
    ///     A multilinestring geometry — empty when ``lines`` is omitted.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a member line has fewer than two vertices or non-finite coordinates.
    /// CRSMismatchError
    ///     If native members have conflicting coordinate frames.
    /// GeometryError
    ///     If native curve models conflict.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.MultiLineString([[(0, 0), (1, 1)], [(2, 2), (3, 3)]]).to_wkt()
    /// 'MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))'
    /// >>> gm.MultiLineString().to_wkt()
    /// 'MULTILINESTRING EMPTY'
    #[new]
    #[pyo3(
        signature = (lines = None, *, space = None)
    )]
    fn new(
        py: Python<'_>,
        lines: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_multi_line_string(
            py, lines, request
        )?))
    }
}

#[pymethods]
impl PyMultiPolygon {
    /// Create a ``MultiPolygon`` from a sequence of polygons.
    ///
    /// Parameters
    /// ----------
    /// polygons : iterable of Polygon or (shell, holes) pairs, optional
    ///     Each member is ``[shell]`` or ``[shell, *holes]`` of coordinate rings,
    ///     or an already-built ``Polygon``. Omit for an empty multipolygon.
    ///
    /// space : Space, optional
    ///     Complete interpretation, assigned to raw coordinates and checked
    ///     against native members. Omission infers native context or defaults
    ///     raw coordinates to unreferenced planar. Coordinates are not transformed.
    ///
    /// Returns
    /// -------
    /// MultiPolygon
    ///     A multipolygon geometry — empty when ``polygons`` is omitted.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If any ring has fewer than three corners or non-finite coordinates.
    /// CRSMismatchError
    ///     If native members have conflicting coordinate frames.
    /// GeometryError
    ///     If native curve models conflict.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> left = [[(0, 0), (1, 0), (1, 1)]]
    /// >>> right = [[(2, 2), (3, 2), (3, 3)]]
    /// >>> len(gm.MultiPolygon([left, right]).parts)
    /// 2
    /// >>> gm.MultiPolygon().to_wkt()
    /// 'MULTIPOLYGON EMPTY'
    #[new]
    #[pyo3(
        signature = (polygons = None, *, space = None)
    )]
    fn new(
        py: Python<'_>,
        polygons: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_multi_polygon(
            py, polygons, request
        )?))
    }
}

#[pymethods]
impl PyGeometryCollection {
    /// Create a ``GeometryCollection`` from a sequence of geometries.
    ///
    /// Parameters
    /// ----------
    /// geometries : sequence of Geometry, optional
    ///     Member geometries; may be of mixed types. Omit for an empty collection.
    ///
    /// space : Space, optional
    ///     Complete interpretation checked against every native member.
    ///     Omission infers member context, or defaults an anonymous empty
    ///     collection to unreferenced planar.
    ///
    /// Returns
    /// -------
    /// GeometryCollection
    ///     A geometry collection — empty when ``geometries`` is omitted.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If any member is not a Geometry.
    /// CRSMismatchError
    ///     If members carry conflicting CRS/epoch metadata.
    /// GeometryError
    ///     If native curve models conflict or mixed points lack a common Space.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gc = gm.GeometryCollection([gm.Point(0, 0), gm.Point(1, 1)])
    /// >>> gc.geometry_type
    /// 'GeometryCollection'
    /// >>> gm.GeometryCollection().to_wkt()
    /// 'GEOMETRYCOLLECTION EMPTY'
    #[new]
    #[pyo3(
        signature = (geometries = None, *, space = None)
    )]
    fn new(
        geometries: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_geometry_collection(
            geometries, request
        )?))
    }
}

#[cfg(test)]
mod tests {
    use pyo3::prelude::*;

    use super::*;
    use crate::geometry::space::{GeometryModel, Space};

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    fn full_classmethod_keeps_complete_space_without_coordinate_records(
        #[case] model: GeometryModel,
    ) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let expected = Space::new(
                crate::Frame::new(Some("EPSG:4326".into()), Some(2020.25)).unwrap(),
                model,
            )
            .unwrap();
            let input = Bound::new(py, PySpace {
                value: expected.clone(),
            })
            .unwrap();
            let kwargs = PyDict::new(py);
            kwargs.set_item("space", input).unwrap();
            let result = py
                .get_type::<PyPolygon>()
                .call_method("full", (), Some(&kwargs))
                .unwrap();
            drop(kwargs);
            assert!(result.is_instance_of::<PyPolygon>());
            let geometry = result.extract::<PyRef<'_, PyGeometry>>().unwrap();
            assert_eq!(geometry.frame, expected);
            assert!(!geometry.shape.is_empty());
            assert_eq!(geometry.shape.axes(), crate::geometry::CoordinateAxes::XY);
            assert_eq!(
                crate::geometry::ShapeCountQuery::default()
                    .coordinates(geometry.shape.shape())
                    .unwrap(),
                0
            );
            assert!(matches!(
                geometry.shape.shape(),
                Shape::Polygon(polygon) if polygon.is_full()
            ));
        });
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute Python and source CRS provider FFI"
    )]
    fn full_geographic_values_reject_planar_relabelling(#[case] model: GeometryModel) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let source = Bound::new(py, PySpace {
                value: Space::new(crate::Frame::Crs("OGC:CRS84".into()), model).unwrap(),
            })
            .unwrap();
            let kwargs = PyDict::new(py);
            kwargs.set_item("space", source).unwrap();
            let full = py
                .get_type::<PyPolygon>()
                .call_method("full", (), Some(&kwargs))
                .unwrap();
            let planar = Bound::new(py, PySpace {
                value: Space::default(),
            })
            .unwrap();
            let error = full
                .call_method1("with_space", (planar.clone(),))
                .unwrap_err();
            assert!(error.is_instance_of::<crate::GeometryError>(py));
            kwargs.set_item("space", planar).unwrap();
            let error = full
                .call_method("__replace__", (), Some(&kwargs))
                .unwrap_err();
            assert!(error.is_instance_of::<crate::GeometryError>(py));
            let geometry = full.extract::<PyRef<'_, PyGeometry>>().unwrap();
            assert_eq!(geometry.frame.model(), model);
            assert!(matches!(
                geometry.shape.shape(),
                Shape::Polygon(polygon) if polygon.is_full()
            ));
        });
    }

    #[rstest::rstest]
    #[case::unreferenced(false)]
    #[case::geographic_crs(true)]
    fn full_classmethod_rejects_planar_spaces(#[case] referenced: bool) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let frame = if referenced {
                crate::Frame::Crs("EPSG:4326".into())
            } else {
                crate::Frame::None
            };
            let input = Bound::new(py, PySpace {
                value: Space::new(frame, GeometryModel::Planar).unwrap(),
            })
            .unwrap();
            let kwargs = PyDict::new(py);
            kwargs.set_item("space", input).unwrap();
            let error = py
                .get_type::<PyPolygon>()
                .call_method("full", (), Some(&kwargs))
                .unwrap_err();
            assert!(error.is_instance_of::<crate::CRSError>(py));
        });
    }
}

// --- Curve and surface constructors ------------------------------------------
// Bare coordinate values reuse the simple-feature builders, so a ring closes and
// a column form parses exactly as `LineString` and `Polygon` do.

/// A coordinate sequence as a `LineString` curve member.
fn bare_line(item: &Bound<'_, PyAny>) -> PyResult<Shape> {
    let line = build_line_string(Some(item), None, None, None, None, SpaceRequest::default())?;
    Ok(line.shape.shape().clone())
}

/// A coordinate sequence as a `Polygon` shell, closed when needed.
fn bare_polygon(item: &Bound<'_, PyAny>) -> PyResult<Shape> {
    let polygon = build_polygon(
        item.py(),
        Some(item),
        None,
        None,
        None,
        None,
        None,
        SpaceRequest::default(),
    )?;
    Ok(polygon.shape.shape().clone())
}

/// A coordinate sequence as a closed `LineString` ring.
fn bare_ring(item: &Bound<'_, PyAny>) -> PyResult<Shape> {
    let polygon = bare_polygon(item)?;
    Ok(polygon
        .exterior()
        .expect("a polygon builder returns a polygon"))
}

/// A three- or four-point coordinate sequence as a `Triangle`.
fn bare_triangle(item: &Bound<'_, PyAny>) -> PyResult<Shape> {
    Ok(triangle_shape(&bare_polygon(item)?)?)
}

fn triangle_shape(polygon: &Shape) -> crate::error::Result<Shape> {
    if let Shape::Polygon(polygon) = polygon {
        if polygon.holes().next().is_some() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "Triangle has no interior rings",
            ));
        }
        if let Some(shell) = polygon.shell() {
            return crate::geometry::ExtendedShape::triangle(shell.coords().clone());
        }
    }
    Ok(Shape::typed_empty(GeometryKind::Triangle, polygon.axes()))
}

#[pymethods]
impl PyCircularString {
    /// Create a ``CircularString`` from its control points.
    ///
    /// Each consecutive ``(start, mid, end)`` triple defines the circular arc through
    /// those three points, and adjacent arcs share an endpoint. Three collinear points
    /// define a straight segment.
    ///
    /// Parameters
    /// ----------
    /// coordinates : iterable of coordinate tuples, optional
    ///     Ordered ``(x, y[, z[, m]])`` tuples, or an ``(N, 2..4)`` array, with an odd
    ///     number of at least three points. Mutually exclusive with the ``x``/``y``
    ///     column form. Omit all inputs for an empty circular string.
    ///
    /// x, y : sequence of float, optional
    ///     Per-point X and Y ordinates as parallel columns, as an alternative to
    ///     ``coordinates``. Both are required together.
    ///
    /// z, m : sequence of float, optional
    ///     Per-point Z and M ordinates, as an alternative to inline tuples.
    ///
    /// space : Space, optional
    ///     Planar interpretation assigned to the coordinates. Omission selects
    ///     unreferenced planar. Coordinates are not transformed.
    ///
    /// Returns
    /// -------
    /// CircularString
    ///     The circular string, or an empty one when no coordinates are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If the point count is not odd and at least 3, or ``space`` is not
    ///     planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> arc = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    /// >>> arc.to_wkt()
    /// 'CIRCULARSTRING (0 0, 1 1, 2 0)'
    /// >>> round(arc.length, 12)
    /// 3.14159265359
    #[new]
    #[pyo3(signature = (coordinates = None, *, x = None, y = None, z = None, m = None, space = None))]
    fn new(
        coordinates: Option<&Bound<'_, PyAny>>,
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
        z: Option<&Bound<'_, PyAny>>,
        m: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        Ok(leaf_initializer!(build_circular_string(
            coordinates,
            x,
            y,
            z,
            m,
            SpaceRequest::from(space)
        )?))
    }
}

#[pymethods]
impl PyCompoundCurve {
    /// Create a ``CompoundCurve`` from contiguous sections.
    ///
    /// Parameters
    /// ----------
    /// curves : iterable of LineString, CircularString or coordinate sequences, optional
    ///     Sections in order; each starts where the previous one ends. A coordinate
    ///     sequence is a straight ``LineString`` section. Omit for an empty compound
    ///     curve.
    ///
    /// space : Space, optional
    ///     Assign this planar Space to coordinate sequences. Existing members must
    ///     share the resulting Space; omission infers it from them or uses
    ///     unreferenced Planar Space.
    ///
    /// Returns
    /// -------
    /// CompoundCurve
    ///     The compound curve, or an empty one when no sections are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a section does not start where the previous one ends, a member
    ///     is not a line or circular string, or ``space`` is not planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> arc = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    /// >>> gm.CompoundCurve([arc, [(2, 0), (4, 0)]]).to_wkt()
    /// 'COMPOUNDCURVE (CIRCULARSTRING (0 0, 1 1, 2 0), (2 0, 4 0))'
    #[new]
    #[pyo3(signature = (curves = None, *, space = None))]
    fn new(
        curves: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_composite(
            GeometryKind::CompoundCurve,
            curves,
            request,
            bare_line
        )?))
    }
}

#[pymethods]
impl PyCurvePolygon {
    /// Create a ``CurvePolygon`` from closed rings.
    ///
    /// Parameters
    /// ----------
    /// shell : LineString, CircularString, CompoundCurve or coordinate sequence, optional
    ///     Closed exterior ring. Omit or pass an empty ring for an empty curve polygon.
    ///
    /// holes : iterable of rings, optional
    ///     Closed interior rings of the same kinds as ``shell``. An empty shell
    ///     cannot have holes.
    ///
    /// space : Space, optional
    ///     Assign this planar Space to coordinate sequences. Existing members must
    ///     share the resulting Space; omission infers it from them or uses
    ///     unreferenced Planar Space.
    ///
    /// Returns
    /// -------
    /// CurvePolygon
    ///     The curve polygon, or an empty one retaining any empty shell's axes.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a ring is not closed or not a curve, or ``space`` is not planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> circle = gm.CircularString([(0, 0), (2, 0), (0, 0)])
    /// >>> disc = gm.CurvePolygon(circle)
    /// >>> round(disc.area, 12)
    /// 3.14159265359
    #[new]
    #[pyo3(signature = (shell = None, holes = None, *, space = None))]
    fn new(
        py: Python<'_>,
        shell: Option<&Bound<'_, PyAny>>,
        holes: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        let rings = match shell {
            None => {
                if let Some(holes) = holes {
                    let mut holes = crate::py_iter_or_error(holes, || {
                        PyTypeError::new_err("curve polygon holes must be an iterable")
                    })?;
                    if holes.next().transpose()?.is_some() {
                        return Err(InvalidGeometryError::new_err(
                            "an empty curve polygon cannot have holes",
                        ));
                    }
                }
                None
            },
            Some(shell) => {
                let rings = pyo3::types::PyList::new(py, [shell])?;
                if let Some(holes) = holes {
                    for hole in holes.try_iter()? {
                        rings.append(hole?)?;
                    }
                }
                Some(rings.into_any())
            },
        };
        Ok(leaf_initializer!(build_composite(
            GeometryKind::CurvePolygon,
            rings.as_ref(),
            request,
            bare_ring
        )?))
    }
}

#[pymethods]
impl PyMultiCurve {
    /// Create a ``MultiCurve`` from curves or coordinate sequences.
    ///
    /// Parameters
    /// ----------
    /// curves : iterable of LineString, CircularString, CompoundCurve or coordinate sequences, optional
    ///     Members in order. A coordinate sequence is a straight ``LineString``
    ///     member. Omit for an empty multicurve.
    ///
    /// space : Space, optional
    ///     Assign this planar Space to coordinate sequences. Existing members must
    ///     share the resulting Space; omission infers it from them or uses
    ///     unreferenced Planar Space.
    ///
    /// Returns
    /// -------
    /// MultiCurve
    ///     The multicurve, or an empty one when no members are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a member is not a curve, or ``space`` is not planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> arc = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    /// >>> gm.MultiCurve([arc, [(5, 5), (6, 6)]]).to_wkt()
    /// 'MULTICURVE (CIRCULARSTRING (0 0, 1 1, 2 0), (5 5, 6 6))'
    #[new]
    #[pyo3(signature = (curves = None, *, space = None))]
    fn new(
        curves: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_composite(
            GeometryKind::MultiCurve,
            curves,
            request,
            bare_line
        )?))
    }
}

#[pymethods]
impl PyMultiSurface {
    /// Create a ``MultiSurface`` from surfaces or shell coordinate sequences.
    ///
    /// Parameters
    /// ----------
    /// surfaces : iterable of Polygon, CurvePolygon or shell coordinate sequences, optional
    ///     Members in order. A coordinate sequence is the shell of a ``Polygon``
    ///     member. Omit for an empty multisurface.
    ///
    /// space : Space, optional
    ///     Assign this planar Space to coordinate sequences. Existing members must
    ///     share the resulting Space; omission infers it from them or uses
    ///     unreferenced Planar Space.
    ///
    /// Returns
    /// -------
    /// MultiSurface
    ///     The multisurface, or an empty one when no members are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a member is not a ``Polygon`` or ``CurvePolygon``, or ``space`` is not
    ///     planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> disc = gm.CurvePolygon(gm.CircularString([(0, 0), (2, 0), (0, 0)]))
    /// >>> len(gm.MultiSurface([disc, [(5, 5), (6, 5), (6, 6)]]))
    /// 2
    #[new]
    #[pyo3(signature = (surfaces = None, *, space = None))]
    fn new(
        surfaces: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_composite(
            GeometryKind::MultiSurface,
            surfaces,
            request,
            bare_polygon
        )?))
    }
}

#[pymethods]
impl PyPolyhedralSurface {
    /// Create a ``PolyhedralSurface`` from polygon patches.
    ///
    /// Parameters
    /// ----------
    /// polygons : iterable of Polygon or shell coordinate sequences, optional
    ///     Patches in order. A coordinate sequence is the shell of a ``Polygon``
    ///     patch. Omit for an empty polyhedral surface.
    ///
    /// space : Space, optional
    ///     Assign this planar Space to coordinate sequences. Existing members must
    ///     share the resulting Space; omission infers it from them or uses
    ///     unreferenced Planar Space.
    ///
    /// Returns
    /// -------
    /// PolyhedralSurface
    ///     The polyhedral surface, or an empty one when no patches are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a patch is not a ``Polygon``, or ``space`` is not planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> faces = gm.PolyhedralSurface([[(0, 0), (1, 0), (1, 1)], [(0, 0), (1, 1), (0, 1)]])
    /// >>> faces.area
    /// 1.0
    #[new]
    #[pyo3(signature = (polygons = None, *, space = None))]
    fn new(
        polygons: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_composite(
            GeometryKind::PolyhedralSurface,
            polygons,
            request,
            bare_polygon
        )?))
    }
}

#[pymethods]
impl PyTin {
    /// Create a ``TIN`` (triangulated irregular network) from triangle patches.
    ///
    /// Parameters
    /// ----------
    /// triangles : iterable of Triangle or three-vertex coordinate sequences, optional
    ///     Patches in order. A coordinate sequence lists one triangle's three
    ///     vertices; the closing vertex may be repeated. Omit for an empty TIN.
    ///
    /// space : Space, optional
    ///     Assign this planar Space to coordinate sequences. Existing members must
    ///     share the resulting Space; omission infers it from them or uses
    ///     unreferenced Planar Space.
    ///
    /// Returns
    /// -------
    /// TIN
    ///     The TIN, or an empty one when no triangles are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If a patch is not a triangle, or ``space`` is not planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> tin = gm.TIN([[(0, 0), (1, 0), (1, 1)], [(0, 0), (1, 1), (0, 1)]])
    /// >>> tin.to_wkt()
    /// 'TIN (((0 0, 1 0, 1 1, 0 0)), ((0 0, 1 1, 0 1, 0 0)))'
    #[new]
    #[pyo3(signature = (triangles = None, *, space = None))]
    fn new(
        triangles: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let request = SpaceRequest::from(space);
        Ok(leaf_initializer!(build_composite(
            GeometryKind::Tin,
            triangles,
            request,
            bare_triangle
        )?))
    }
}

#[pymethods]
impl PyTriangle {
    /// Create a ``Triangle`` from three vertices.
    ///
    /// Parameters
    /// ----------
    /// shell : iterable of coordinate tuples, optional
    ///     The three vertices as ``(x, y[, z[, m]])`` tuples or a ``(3, 2..4)``
    ///     array; the closing vertex may be repeated. Mutually exclusive with the
    ///     ``x``/``y`` column form. Omit all inputs for an empty triangle.
    ///
    /// x, y : sequence of float, optional
    ///     Per-vertex X and Y ordinates as parallel columns, as an alternative to
    ///     ``shell``. Both are required together.
    ///
    /// z, m : sequence of float, optional
    ///     Per-vertex Z and M ordinates, as an alternative to inline tuples.
    ///
    /// space : Space, optional
    ///     Planar interpretation assigned to the coordinates. Omission selects
    ///     unreferenced planar. Coordinates are not transformed.
    ///
    /// Returns
    /// -------
    /// Triangle
    ///     The triangle, or an empty one when no coordinates are given.
    ///
    /// Raises
    /// ------
    /// InvalidGeometryError
    ///     If there are not exactly three vertices, or ``space`` is not planar.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.Triangle([(0, 0), (4, 0), (0, 3)]).area
    /// 6.0
    #[new]
    #[pyo3(signature = (shell = None, *, x = None, y = None, z = None, m = None, space = None))]
    fn new(
        py: Python<'_>,
        shell: Option<&Bound<'_, PyAny>>,
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
        z: Option<&Bound<'_, PyAny>>,
        m: Option<&Bound<'_, PyAny>>,
        space: Option<&PySpace>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let polygon = build_polygon(py, shell, None, x, y, z, m, SpaceRequest::from(space))?;
        require_planar(GeometryKind::Triangle, &polygon.frame)?;
        let shape = triangle_shape(polygon.shape.shape())?;
        Ok(leaf_initializer!(polygon.with_shape(shape)))
    }
}
