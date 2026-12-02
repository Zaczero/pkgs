use crate::boundary::buffer_endian::{buffer_item_count, try_typed_buffer};
use crate::boundary::coordinate_input::broadcast_optional_coordinate_input;
use crate::boundary::coordinates::checked_vector_len;
use crate::geometry::space::{ModelConstraint, SpaceRequest, SpaceResolver};
use crate::geometry::{GeometryKind, MOrdinate, Point, Shape, ZOrdinate};
use crate::py::errors::geometry_type_err_with;
use crate::py::functions::constructors::{
    Bound, CoordSeq, InvalidGeometryError, PyAny, PyAnyMethods as _, PyGeometry, PyGeometryArray,
    PyResult, Python, Space, Typed, broadcast_coordinate_group, broadcast_crs_coordinate_inputs,
    build_box_shape, build_geometry_array, coordinate_column_values_from_buffer,
    finite_coordinate_required, optional_coordinate_column_values_from_buffer, pyfunction,
};
use crate::py::numpy;
use crate::py::space::{PySpace, declared_space};
use crate::{F64Param, PyErr};

/// Create a rectangular polygon from bounds ``(minx, miny, maxx, maxy)``.
///
/// Parameters
/// ----------
/// minx, miny, maxx, maxy : float
///     Finite rectangle bounds.
///
/// space : Space, optional
///     Complete interpretation assigned to the rectangle. Coordinates are not
///     transformed. A geographic CRS alone does not enable wrapping. Chart and
///     Spherical bounds may use ``minx > maxx`` for a seam-crossing interval.
///
/// tolerance : float, optional
///     Positional tolerance in meters for Spherical refinement. Omission selects
///     a scale-aware default; zero requests the highest practical fidelity under
///     the construction budget.
///
/// unit : {'meters'} or None, default None
///     ``tolerance`` is a physical distance in meters.
///
/// ccw : bool or None, default None
///     Select ring winding for Planar bounds. ``None`` uses the ordinary
///     orientation; explicit values are not accepted for geographic models.
///
/// Returns
/// -------
/// Polygon | MultiPolygon
///     A rectangular polygon, or a MultiPolygon for a seam-crossing interval.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If a bound is non-finite or south exceeds north.
/// GeometryError
///     If Planar bounds are unordered, geographic bounds lie outside their
///     frame, or ``ccw`` is supplied for Chart/Spherical Space.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.box(0, 0, 2, 1).to_wkt()
/// 'POLYGON ((0 0, 2 0, 2 1, 0 1, 0 0))'
/// >>> gm.box(0, 0, 2, 1, ccw=False).to_wkt()
/// 'POLYGON ((0 0, 0 1, 2 1, 2 0, 0 0))'
/// >>> gm.box(170, -10, -170, 10, space=gm.Space(crs=4326, model='chart')).bounds
/// (170.0, -10.0, -170.0, 10.0)
#[pyfunction(name = "box")]
#[pyo3(signature = (minx, miny, maxx, maxy, *, space = None, ccw = None, tolerance = None, unit = None))]
pub(super) fn box_(
    minx: &Bound<'_, PyAny>,
    miny: &Bound<'_, PyAny>,
    maxx: &Bound<'_, PyAny>,
    maxy: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
    ccw: Option<bool>,
    tolerance: Option<&Bound<'_, PyAny>>,
    unit: Option<&str>,
) -> PyResult<Typed> {
    validate_box_unit(unit)?;
    let minx = finite_coordinate_required("minx", minx)?;
    let miny = finite_coordinate_required("miny", miny)?;
    let maxx = finite_coordinate_required("maxx", maxx)?;
    let maxy = finite_coordinate_required("maxy", maxy)?;
    let tolerance = tolerance
        .map(|value| crate::finite_f64_required("tolerance", value))
        .transpose()?;
    if let Some(tolerance) = tolerance {
        crate::NonNegative::try_new("tolerance", tolerance).map_err(PyErr::from)?;
    }
    let space = space.map_or_else(Space::default, |space| space.value.clone());
    let shape = build_box_shape(minx, miny, maxx, maxy, &space, ccw, tolerance)?;
    Ok(Typed(PyGeometry::with_frame(shape, space)))
}

/// Create a ``GeometryArray`` of points from parallel coordinate columns.
///
/// Pass either coordinate rows or separate ``x``/``y`` columns. Separate
/// columns keep axis order explicit and accept scalars that broadcast across
/// rows; when both are scalars, the result contains one point.
///
/// Parameters
/// ----------
/// x : coordinate rows or float or sequence of float
///     Coordinate rows as ``(x, y[, z[, m]])`` values, or the X column.
/// y : float or sequence of float, optional
///     Y column when ``x`` is an X column. Omit it when ``x`` contains rows.
///
/// z, m : float or sequence of float, optional
///     Z and M ordinates, broadcast like ``x``/``y``.
///
/// space : Space, optional
///     Complete interpretation assigned to raw coordinates and checked against
///     native points. Omission infers native context or defaults raw coordinates
///     to unreferenced planar. Mixed chart/spherical native points require an
///     explicit common Space. Coordinates are not transformed.
///
/// Returns
/// -------
/// GeometryArray
///     One Point per coordinate.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If columns differ in length or are non-finite.
/// CRSError
///     If a native input CRS cannot be resolved.
/// CRSMismatchError
///     If native points have incompatible coordinate reference systems or epochs.
/// GeometryError
///     If native point models require an explicit common Space.
///
/// See Also
/// --------
/// Point : Build a single point.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.points([0, 1], [0, 1]).to_wkt()
/// ['POINT (0 0)', 'POINT (1 1)']
/// >>> gm.points(1, 2).to_wkt()
/// ['POINT (1 2)']
/// >>> gm.points([(1, 2), (3, 4)]).to_wkt()
/// ['POINT (1 2)', 'POINT (3 4)']
#[pyfunction]
#[pyo3(
    signature = (x, y = None, *, z = None, m = None, space = None)
)]
pub(super) fn points(
    py: Python<'_>,
    x: &Bound<'_, PyAny>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    space: Option<&PySpace>,
) -> PyResult<PyGeometryArray> {
    let request = SpaceRequest::from(space);
    let Some(y) = y else {
        return points_from_rows(py, x, z, m, request);
    };
    for (name, value) in [("x", x), ("y", y)] {
        crate::reject_multidimensional_coordinate_array(value, name)?;
    }
    for (name, value) in [("z", z), ("m", m)]
        .into_iter()
        .filter_map(|(name, value)| {
            value
                .filter(|value| !value.is_none())
                .map(|value| (name, value))
        })
    {
        crate::reject_multidimensional_coordinate_array(value, name)?;
    }
    // Contiguous non-scalar buffers → final Arc columns (Item 12). Scalar
    // broadcast and arbitrary iterators keep the CoordinateInput path below.
    if let Some(seq) = try_points_from_arc_columns(py, x, y, z, m)? {
        let frame = request.into_raw();
        return Ok(PyGeometryArray::packed_points(seq, frame)?);
    }
    // Sibling length pin (D11): a list/buffer column establishes the count so
    // a bare `itertools.repeat` sibling rejects instantly instead of hanging.
    let mut established = crate::coordinate_sequence_len_hint(x, "x")?;
    if established.is_none() {
        established = crate::coordinate_sequence_len_hint(y, "y")?;
    }
    if established.is_none()
        && let Some(value) = z
    {
        established = crate::coordinate_sequence_len_hint(value, "z")?;
    }
    if established.is_none()
        && let Some(value) = m
    {
        established = crate::coordinate_sequence_len_hint(value, "m")?;
    }
    let mut x = crate::coordinate_input_with_expected(py, x, "x", established, &|| {
        "x must be finite".into()
    })?;
    let established = established.or_else(|| (!x.scalar).then_some(x.values.len()));
    let mut y = crate::coordinate_input_with_expected(py, y, "y", established, &|| {
        "y must be finite".into()
    })?;
    let established = established.or_else(|| (!y.scalar).then_some(y.values.len()));
    let mut z = crate::optional_coordinate_input_with_expected(py, z, "z", established)?;
    let established =
        established.or_else(|| z.as_ref().filter(|c| !c.scalar).map(|c| c.values.len()));
    let mut m = crate::optional_coordinate_input_with_expected(py, m, "m", established)?;
    broadcast_crs_coordinate_inputs(&mut x, &mut y, &mut z, &mut m)?;
    let frame = request.into_raw();
    let seq = CoordSeq::from_owned_columns(
        x.values,
        y.values,
        z.map(|value| value.values),
        m.map(|value| value.values),
    )?;
    Ok(PyGeometryArray::packed_points(seq, frame)?)
}

#[expect(
    clippy::float_cmp,
    reason = "embedded and supplied ordinates must be exactly equal; a tolerance would accept a different coordinate"
)]
fn points_from_rows(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometryArray> {
    numpy::reject_masked_array(values)?;
    let mut resolver = SpaceResolver::default();
    let mut shapes = if let Ok(native) = values.cast_exact::<crate::PyCoordinates>() {
        let coords = native.get();
        let len = coords.view.len_for_python(py)?;
        let capacity = checked_vector_len::<Shape>(len, "point rows")?;
        let mut shapes = Vec::with_capacity(capacity);
        let mut cursor = coords.view.point_cursor(false);
        while let Some(point) = cursor.next_point() {
            let row = shapes.len();
            crate::check_python_signals(py, row)?;
            let point = coords
                .constructor_point(point)
                .map_err(|error| crate::note_array_row(error, row))?;
            shapes.push(Shape::Point(point));
        }
        shapes
    } else {
        let iter = values.try_iter()?;
        let row_capacity = crate::optional_len(values)?.unwrap_or_default();
        let mut shapes = Vec::with_capacity(row_capacity);
        if let Some(space) = declared_space(values) {
            resolver.push(space, ModelConstraint::Declared, 0, "points source")?;
        }
        for (row, item) in iter.enumerate() {
            let item = item?;
            crate::check_python_signals(py, row)?;
            let shape = if let Some(geometry) = crate::exact_geometry(&item) {
                match geometry.shape.shape() {
                    Shape::Point(_) | Shape::Empty(GeometryKind::Point, _) => {
                        resolver.push(&geometry.frame, ModelConstraint::Points, row, "points")?;
                        geometry.shape.shape().clone()
                    },
                    shape @ (Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::Polygon(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..)) => {
                        return Err(crate::note_array_row(
                            geometry_type_err_with(
                                format!(
                                    "points rows must be Points, got {}",
                                    shape.geometry_type()
                                ),
                                "Point",
                                Some(shape.geometry_type()),
                            ),
                            row,
                        ));
                    },
                    crate::geometry::Shape::Extended(extended) => {
                        return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                            "this operation",
                            extended.kind(),
                        )
                        .into());
                    },
                }
            } else {
                let point = crate::extract_coordinate(&item)
                    .map_err(|error| crate::note_array_row(error, row))?;
                Shape::Point(point)
            };
            shapes.push(shape);
        }
        shapes
    };

    let mut z = crate::optional_coordinate_input_with_expected(py, z, "z", Some(shapes.len()))?;
    let mut m = crate::optional_coordinate_input_with_expected(py, m, "m", Some(shapes.len()))?;
    broadcast_optional_coordinate_input(&mut z, shapes.len(), "point rows and z")?;
    broadcast_optional_coordinate_input(&mut m, shapes.len(), "point rows and m")?;
    for (row, shape) in shapes.iter_mut().enumerate() {
        let z_value = z.as_ref().map(|input| {
            input
                .values
                .get(row)
                .copied()
                .expect("broadcast z input has one value per geometry row")
        });
        let m_value = m.as_ref().map(|input| {
            input
                .values
                .get(row)
                .copied()
                .expect("broadcast m input has one value per geometry row")
        });
        match shape {
            Shape::Point(point) => {
                let existing_z = point.z();
                let existing_m = point.m();
                if z_value.is_some_and(|value| existing_z.is_some_and(|old| old != value)) {
                    return Err(crate::note_array_row(
                        InvalidGeometryError::new_err(
                            "z column conflicts with an embedded point ordinate",
                        ),
                        row,
                    ));
                }
                if m_value.is_some_and(|value| existing_m.is_some_and(|old| old != value)) {
                    return Err(crate::note_array_row(
                        InvalidGeometryError::new_err(
                            "m column conflicts with an embedded point ordinate",
                        ),
                        row,
                    ));
                }
                *point = Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(existing_z.or(z_value)),
                    MOrdinate(existing_m.or(m_value)),
                );
            },
            Shape::Empty(GeometryKind::Point, axes) => {
                if z_value.is_some() || m_value.is_some() {
                    return Err(crate::note_array_row(
                        InvalidGeometryError::new_err(
                            "ordinate columns cannot add coordinates to an empty Point",
                        ),
                        row,
                    ));
                }
                *shape = Shape::typed_empty(GeometryKind::Point, *axes);
            },
            Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(
                GeometryKind::MultiPoint
                | GeometryKind::LineString
                | GeometryKind::MultiLineString
                | GeometryKind::Polygon
                | GeometryKind::MultiPolygon
                | GeometryKind::GeometryCollection
                | crate::geometry::GeometryKind::CircularString
                | crate::geometry::GeometryKind::CompoundCurve
                | crate::geometry::GeometryKind::CurvePolygon
                | crate::geometry::GeometryKind::MultiCurve
                | crate::geometry::GeometryKind::MultiSurface
                | crate::geometry::GeometryKind::PolyhedralSurface
                | crate::geometry::GeometryKind::Tin
                | crate::geometry::GeometryKind::Triangle,
                _,
            )
            | Shape::Extended(_) => {
                unreachable!("point row admission accepts only Point geometries")
            },
        }
    }
    let frame = resolver.finish(request, "points")?;
    Ok(PyGeometryArray::from_shapes(shapes, frame)?)
}

/// Fast path for `points(x, y, …)` when every supplied column is a real f64
/// buffer (NumPy/memoryview) — builds final Arc columns without the
/// intermediate `CoordinateInput` `Vec` bounce.
///
/// Returns `None` for scalars and sequences without f64 buffers.
fn try_points_from_arc_columns(
    py: Python<'_>,
    x: &Bound<'_, PyAny>,
    y: &Bound<'_, PyAny>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<CoordSeq>> {
    numpy::reject_masked_array(x)?;
    numpy::reject_masked_array(y)?;
    if let Some(value) = z {
        numpy::reject_masked_array(value)?;
    }
    if let Some(value) = m {
        numpy::reject_masked_array(value)?;
    }
    let Some(x_buffer) = try_typed_buffer::<f64>(x)? else {
        return Ok(None);
    };
    let Some(y_buffer) = try_typed_buffer::<f64>(y)? else {
        return Ok(None);
    };
    let z_buffer = match z {
        Some(value) if !value.is_none() => {
            let Some(buffer) = try_typed_buffer::<f64>(value)? else {
                return Ok(None);
            };
            Some(buffer)
        },
        _ => None,
    };
    let m_buffer = match m {
        Some(value) if !value.is_none() => {
            let Some(buffer) = try_typed_buffer::<f64>(value)? else {
                return Ok(None);
            };
            Some(buffer)
        },
        _ => None,
    };
    let x_len = buffer_item_count(&x_buffer)?;
    let y_len = buffer_item_count(&y_buffer)?;
    if x_len != y_len {
        return Err(InvalidGeometryError::new_err(format!(
            "x and y must have the same length, got {x_len} and {y_len}",
        )));
    }
    let xs = coordinate_column_values_from_buffer(py, &x_buffer, x_len)?;
    let ys = coordinate_column_values_from_buffer(py, &y_buffer, y_len)?;
    let zs = optional_coordinate_column_values_from_buffer(py, z_buffer.as_ref(), x_len, "z")?;
    let ms = optional_coordinate_column_values_from_buffer(py, m_buffer.as_ref(), x_len, "m")?;
    Ok(Some(CoordSeq::from_owned_columns(xs, ys, zs, ms)?))
}

/// Create a ``GeometryArray`` of rectangular polygons from bound columns.
///
/// Parameters
/// ----------
/// minx, miny, maxx, maxy : float or sequence of float
///     Rectangle bounds per row. Scalars broadcast numpy-style; four scalar
///     bounds produce a one-row array.
///
/// space : Space, optional
///     Complete interpretation assigned to every box. A geographic CRS alone
///     does not enable wrapping. Chart and Spherical bounds may use ``minx >
///     maxx`` for a seam-crossing interval.
///
/// tolerance : float or sequence of float, optional
///     Positional tolerance in meters for Spherical refinement. Omission selects
///     a per-row scale-aware default; zero requests the highest practical fidelity
///     under each row's budget.
///
/// unit : {'meters'} or None, default None
///     ``tolerance`` is a physical distance in meters.
///
/// ccw : bool or None, default None
///     Select ring winding for Planar bounds. ``None`` uses the ordinary
///     orientation; explicit values are not accepted for geographic models.
///
/// Returns
/// -------
/// GeometryArray
///     One `Polygon` or `MultiPolygon` per bound tuple.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If a bound is non-finite or south exceeds north in any row.
/// GeometryError
///     If Planar bounds are unordered, geographic bounds lie outside their
///     frame, or ``ccw`` is supplied for Chart/Spherical Space.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.boxes(0, 0, [1, 2], [1, 2]).to_wkt()
/// ['POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))', 'POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))']
/// >>> gm.boxes([170], [-10], [-170], [10], space=gm.Space(crs=4326, model='chart'))[0].bounds
/// (170.0, -10.0, -170.0, 10.0)
#[pyfunction]
#[pyo3(signature = (minx, miny, maxx, maxy, *, space = None, ccw = None, tolerance = None, unit = None))]
pub(super) fn boxes(
    py: Python<'_>,
    minx: &Bound<'_, PyAny>,
    miny: &Bound<'_, PyAny>,
    maxx: &Bound<'_, PyAny>,
    maxy: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
    ccw: Option<bool>,
    tolerance: Option<&Bound<'_, PyAny>>,
    unit: Option<&str>,
) -> PyResult<PyGeometryArray> {
    validate_box_unit(unit)?;
    // A known sibling length pins a bare iterator before any other column is
    // drained, so paired infinite inputs stop at the first excess item.
    let mut expected = crate::coordinate_sequence_len_hint(minx, "minx")?;
    if expected.is_none() {
        expected = crate::coordinate_sequence_len_hint(miny, "miny")?;
    }
    if expected.is_none() {
        expected = crate::coordinate_sequence_len_hint(maxx, "maxx")?;
    }
    if expected.is_none() {
        expected = crate::coordinate_sequence_len_hint(maxy, "maxy")?;
    }
    let mut minx = crate::coordinate_input_with_expected(py, minx, "minx", expected, &|| {
        "minx must be finite".into()
    })?;
    let expected = expected.or_else(|| (!minx.scalar).then_some(minx.values.len()));
    let mut miny = crate::coordinate_input_with_expected(py, miny, "miny", expected, &|| {
        "miny must be finite".into()
    })?;
    let expected = expected.or_else(|| (!miny.scalar).then_some(miny.values.len()));
    let mut maxx = crate::coordinate_input_with_expected(py, maxx, "maxx", expected, &|| {
        "maxx must be finite".into()
    })?;
    let expected = expected.or_else(|| (!maxx.scalar).then_some(maxx.values.len()));
    let mut maxy = crate::coordinate_input_with_expected(py, maxy, "maxy", expected, &|| {
        "maxy must be finite".into()
    })?;
    broadcast_coordinate_group(
        [
            (&mut minx, "minx"),
            (&mut miny, "miny"),
            (&mut maxx, "maxx"),
            (&mut maxy, "maxy"),
        ],
        "minx, miny, maxx, and maxy",
    )?;
    let space_value = space.map_or_else(Space::default, |space| space.value.clone());
    let tolerance = tolerance
        .map(|value| F64Param::parse(value, "tolerance", minx.values.len()))
        .transpose()?;
    if let Some(tolerance) = &tolerance {
        tolerance.require_non_negative("tolerance")?;
    }
    // The broadcast coordinate columns establish the exact output-row count.
    let mut rows = crate::array::StreamingShapes::with_capacity(0, minx.values.len());
    for (row, (((minx, miny), maxx), maxy)) in minx
        .values
        .iter()
        .zip(miny.values.iter())
        .zip(maxx.values.iter())
        .zip(maxy.values.iter())
        .enumerate()
    {
        let shape = build_box_shape(
            *minx,
            *miny,
            *maxx,
            *maxy,
            &space_value,
            ccw,
            tolerance.as_ref().map(|values| values.get(row)),
        )?;
        rows.try_push(shape)?;
    }
    Ok(rows.finish(space_value)?)
}

fn validate_box_unit(unit: Option<&str>) -> PyResult<()> {
    if unit.is_some_and(|unit| unit != "meters") {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "unit must be 'meters' or None",
        ));
    }
    Ok(())
}

/// Create a ``GeometryArray`` of linestrings from coordinate rows or Linestrings.
///
/// Parameters
/// ----------
/// values : sequence
///     Each member is a ``LineString`` or a raw coordinate sequence accepted
///     by `LineString`.
///
/// space : Space, optional
///     Complete interpretation assigned to raw rows and checked against native
///     rows. Omission infers native context or defaults raw coordinates to
///     unreferenced planar. Native curves must already use the selected model.
///     Coordinates are not transformed.
///
/// Returns
/// -------
/// GeometryArray
///     One `LineString` per input sequence.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If a member line has fewer than two vertices or non-finite coordinates.
/// TypeError
///     If a geometry row is not a ``LineString``.
/// CRSError
///     If a native input CRS cannot be resolved.
/// CRSMismatchError
///     If native rows have incompatible coordinate reference systems or epochs.
/// GeometryError
///     If native models cannot be combined in the selected Space.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> lines = gm.line_strings([[(0, 0), (1, 1)], [(2, 2), (3, 3)]])
/// >>> len(lines)
/// 2
#[pyfunction]
#[pyo3(
    signature = (values, *, space = None)
)]
pub(super) fn line_strings(
    values: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
) -> PyResult<PyGeometryArray> {
    build_geometry_array(values, SpaceRequest::from(space), GeometryKind::LineString)
}

/// Create a ``GeometryArray`` of polygons from raw coordinates or Polygons.
///
/// Parameters
/// ----------
/// values : sequence
///     Each member is a ``Polygon``, a raw shell coordinate sequence, or
///     ``[shell, *holes]``.
///
/// space : Space, optional
///     Complete interpretation assigned to raw rows and checked against native
///     rows. Omission infers native context or defaults raw coordinates to
///     unreferenced planar. Native curves must already use the selected model.
///     Coordinates are not transformed.
///
/// Returns
/// -------
/// GeometryArray
///     One `Polygon` per input.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If a ring has fewer than three corners or non-finite coordinates.
/// TypeError
///     If a geometry row is not a ``Polygon``.
/// CRSError
///     If a native input CRS cannot be resolved.
/// CRSMismatchError
///     If native rows have incompatible coordinate reference systems or epochs.
/// GeometryError
///     If native models cannot be combined in the selected Space.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> polys = gm.polygons([[(0, 0), (1, 0), (1, 1), (0, 1)]])
/// >>> len(polys)
/// 1
#[pyfunction]
#[pyo3(
    signature = (values, *, space = None)
)]
pub(super) fn polygons(
    values: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
) -> PyResult<PyGeometryArray> {
    build_geometry_array(values, SpaceRequest::from(space), GeometryKind::Polygon)
}

/// Create a ``GeometryArray`` of multipoints from per-row inputs.
///
/// Parameters
/// ----------
/// values : sequence
///     Each member is a ``MultiPoint`` or input accepted by `MultiPoint`,
///     including ``Point`` members and raw coordinate values.
///
/// space : Space, optional
///     Complete interpretation assigned to raw coordinates and checked against
///     native members. Omission infers native context or defaults raw coordinates
///     to unreferenced planar. Mixed chart/spherical native points require an
///     explicit common Space. Coordinates are not transformed.
///
/// Returns
/// -------
/// GeometryArray
///     One `MultiPoint` per input.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If any coordinate is non-finite or has mixed dimensionality.
/// TypeError
///     If a geometry row is not a ``MultiPoint``, or a member is not a
///     ``Point``.
/// CRSError
///     If a native input CRS cannot be resolved.
/// CRSMismatchError
///     If geometry rows or multipart members do not share a CRS or epoch.
/// GeometryError
///     If native models cannot be combined in the selected Space.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.multi_points([[(0, 0), (1, 1)]]).to_wkt()
/// ['MULTIPOINT ((0 0), (1 1))']
#[pyfunction]
#[pyo3(
    signature = (values, *, space = None)
)]
pub(super) fn multi_points(
    values: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
) -> PyResult<PyGeometryArray> {
    build_geometry_array(values, SpaceRequest::from(space), GeometryKind::MultiPoint)
}

/// Create a ``GeometryArray`` of multilinestrings from per-row inputs.
///
/// Parameters
/// ----------
/// values : sequence
///     Each member is a ``MultiLineString`` or input accepted by
///     `MultiLineString`, including ``LineString`` members.
///
/// space : Space, optional
///     Complete interpretation assigned to raw coordinates and checked against
///     native members. Omission infers native context or defaults raw coordinates
///     to unreferenced planar. Native curves must already use the selected model.
///     Coordinates are not transformed.
///
/// Returns
/// -------
/// GeometryArray
///     One `MultiLineString` per input.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If a member line has fewer than two vertices or non-finite coordinates.
/// TypeError
///     If a geometry row is not a ``MultiLineString``, or a member is not a
///     ``LineString``.
/// CRSError
///     If a native input CRS cannot be resolved.
/// CRSMismatchError
///     If geometry rows or multipart members do not share a CRS or epoch.
/// GeometryError
///     If native models cannot be combined in the selected Space.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.multi_line_strings([[[(0, 0), (1, 1)]]]).to_wkt()
/// ['MULTILINESTRING ((0 0, 1 1))']
#[pyfunction]
#[pyo3(
    signature = (values, *, space = None)
)]
pub(super) fn multi_line_strings(
    values: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
) -> PyResult<PyGeometryArray> {
    build_geometry_array(
        values,
        SpaceRequest::from(space),
        GeometryKind::MultiLineString,
    )
}

/// Create a ``GeometryArray`` of multipolygons from per-row inputs.
///
/// Parameters
/// ----------
/// values : sequence
///     Each member is a ``MultiPolygon`` or input accepted by `MultiPolygon`,
///     including ``Polygon`` members and shell/ring coordinate shorthand.
///
/// space : Space, optional
///     Complete interpretation assigned to raw coordinates and checked against
///     native members. Omission infers native context or defaults raw coordinates
///     to unreferenced planar. Native curves must already use the selected model.
///     Coordinates are not transformed.
///
/// Returns
/// -------
/// GeometryArray
///     One `MultiPolygon` per input.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If any ring has fewer than three corners or non-finite coordinates.
/// TypeError
///     If a geometry row is not a ``MultiPolygon``, or a member is not a
///     ``Polygon``.
/// CRSError
///     If a native input CRS cannot be resolved.
/// CRSMismatchError
///     If geometry rows or multipart members do not share a CRS or epoch.
/// GeometryError
///     If native models cannot be combined in the selected Space.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.multi_polygons([[[[(0, 0), (1, 0), (1, 1), (0, 1), (0, 0)]]]]).to_wkt()
/// ['MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)))']
#[pyfunction]
#[pyo3(
    signature = (values, *, space = None)
)]
pub(super) fn multi_polygons(
    values: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
) -> PyResult<PyGeometryArray> {
    build_geometry_array(
        values,
        SpaceRequest::from(space),
        GeometryKind::MultiPolygon,
    )
}
