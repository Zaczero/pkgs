use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::space::GeometryModel;
use crate::geometry::types::{SurfaceRing, ensure_coordseq_vertex_capacity};
use crate::geometry::{ExpansionBudget, same_topological_coordinate};
use crate::py::errors::GeometryError;

/// The canonical `LINESTRING EMPTY`.
pub(super) const fn empty_line_string() -> Shape {
    Shape::typed_empty(GeometryKind::LineString, CoordinateAxes::XY)
}

/// The canonical `MULTIPOINT EMPTY` — an `XY` multipoint with no members.
pub(super) const fn empty_multi_point() -> Shape {
    Shape::typed_empty(GeometryKind::MultiPoint, CoordinateAxes::XY)
}

/// The canonical `MULTILINESTRING EMPTY` — a multilinestring with no members.
pub(super) const fn empty_multi_line_string() -> Shape {
    Shape::typed_empty(GeometryKind::MultiLineString, CoordinateAxes::XY)
}

/// The canonical `MULTIPOLYGON EMPTY` — a multipolygon with no members.
pub(super) const fn empty_multi_polygon() -> Shape {
    Shape::typed_empty(GeometryKind::MultiPolygon, CoordinateAxes::XY)
}

/// The canonical `GEOMETRYCOLLECTION EMPTY` — a collection with no members.
pub(super) const fn empty_geometry_collection() -> Shape {
    Shape::typed_empty(GeometryKind::GeometryCollection, CoordinateAxes::XY)
}

/// Build a ``Point`` geometry — ``XY``, ``XYZ``, ``XYM``, or ``XYZM``.
pub(crate) fn build_point(
    x: Option<&Bound<'_, PyAny>>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    let mut source = None;
    let shape = match (x, y) {
        (Some(x), Some(y)) => {
            let x = finite_coordinate_required("x", x)?;
            let y = finite_coordinate_required("y", y)?;
            let z = z.map(|z| finite_coordinate_required("z", z)).transpose()?;
            let m = m.map(|m| finite_coordinate_required("m", m)).transpose()?;
            Shape::Point(Point::new_raw_axes(x, y, ZOrdinate(z), MOrdinate(m)))
        },
        (Some(value), None) => {
            let point = if let Some(geometry) = exact_geometry(value) {
                match geometry.shape.shape() {
                    Shape::Point(point) => {
                        source = Some(geometry.frame.clone());
                        *point
                    },
                    Shape::Empty(GeometryKind::Point, axes) => {
                        if z.is_some() || m.is_some() {
                            return Err(InvalidGeometryError::new_err(
                                "empty point takes no z/m; pass x and y for a non-empty point",
                            ));
                        }
                        return geometry_from_source(
                            Shape::typed_empty(GeometryKind::Point, *axes),
                            &geometry.frame,
                            request,
                        );
                    },
                    shape @ (Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::Polygon(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..)) => {
                        return Err(geometry_type_err_with(
                            format!(
                                "Point coordinate input must be a Point, got {}",
                                shape.geometry_type()
                            ),
                            "Point",
                            Some(shape.geometry_type()),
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
                extract_coordinate(value)?
            };
            let z = z.map(|z| finite_coordinate_required("z", z)).transpose()?;
            let m = m.map(|m| finite_coordinate_required("m", m)).transpose()?;
            Shape::Point(point_with_ordinates(point, z, m)?)
        },
        // No coordinates → `POINT EMPTY` (Shapely-compatible `Point()`); Z/M
        // are meaningless without X/Y.
        (None, None) if z.is_none() && m.is_none() => Shape::empty_point(),
        (None, None) => {
            return Err(InvalidGeometryError::new_err(
                "empty point takes no z/m; pass x and y for a non-empty point",
            ));
        },
        _ => {
            return Err(InvalidGeometryError::new_err(
                "point requires both x and y, or neither",
            ));
        },
    };
    if let Some(source) = source {
        geometry_from_source(shape, &source, request)
    } else {
        Ok(PyGeometry::with_frame(shape, request.into_raw()))
    }
}

#[expect(
    clippy::float_cmp,
    reason = "embedded and supplied ordinates must be exactly equal; a tolerance would accept a different coordinate"
)]
fn point_with_ordinates(point: Point, z: Option<f64>, m: Option<f64>) -> PyResult<Point> {
    if z.is_some_and(|value| point.z().is_some_and(|embedded| embedded != value)) {
        return Err(InvalidGeometryError::new_err(
            "z= conflicts with the coordinate's embedded Z ordinate",
        ));
    }
    if m.is_some_and(|value| point.m().is_some_and(|embedded| embedded != value)) {
        return Err(InvalidGeometryError::new_err(
            "m= conflicts with the coordinate's embedded M ordinate",
        ));
    }
    Ok(Point::new_raw_axes(
        point.x,
        point.y,
        ZOrdinate(point.z().or(z)),
        MOrdinate(point.m().or(m)),
    ))
}

/// Build a ``LineString`` from an ordered coordinate sequence.
pub(crate) fn build_line_string(
    coordinates: Option<&Bound<'_, PyAny>>,
    x: Option<&Bound<'_, PyAny>>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    // No coordinates → `LINESTRING EMPTY` (Shapely-compatible `LineString()`).
    if coordinates.is_none() && x.is_none() && y.is_none() && z.is_none() && m.is_none() {
        return Ok(PyGeometry::with_frame(
            empty_line_string(),
            request.into_raw(),
        ));
    }
    let vertices = coordinate_vertices(coordinates, x, y, z, m)?;
    if vertices.is_empty() {
        return Ok(PyGeometry::with_frame(
            Shape::typed_empty(GeometryKind::LineString, vertices.axes()),
            request.into_raw(),
        ));
    }
    Ok(PyGeometry::with_frame(
        Shape::LineString(LineSeq::try_new(vertices).map_err(PyErr::from)?),
        request.into_raw(),
    ))
}

/// Build a planar `CircularString` without applying line-string admission to
/// its control points. The arc kind owns its point-count diagnostic.
pub(crate) fn build_circular_string(
    coordinates: Option<&Bound<'_, PyAny>>,
    x: Option<&Bound<'_, PyAny>>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    let kind = GeometryKind::CircularString;
    let frame = request.into_raw();
    super::require_planar(kind, &frame)?;
    let vertices = if [coordinates, x, y, z, m].iter().all(Option::is_none) {
        CoordSeq::empty(CoordinateAxes::XY)
    } else {
        coordinate_vertices(coordinates, x, y, z, m)?
    };
    let shape = if vertices.is_empty() {
        Shape::typed_empty(kind, vertices.axes())
    } else {
        crate::geometry::ExtendedShape::circular_string(vertices)?
    };
    Ok(PyGeometry::with_frame(shape, frame))
}

/// Resolve a line/multipoint's vertices from EITHER a coordinate sequence
/// (``[(x, y), …]`` / ``(N, 2)`` array) OR parallel ``x``/``y`` columns (with
/// optional ``z``/``m`` columns) — the columnar inverse of ``coords.x``/``.y``.
pub(super) fn coordinate_vertices(
    coordinates: Option<&Bound<'_, PyAny>>,
    x: Option<&Bound<'_, PyAny>>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
) -> PyResult<CoordSeq> {
    for value in [coordinates, x, y, z, m].into_iter().flatten() {
        numpy::reject_masked_array(value)?;
    }
    match (coordinates, x, y) {
        // Contiguous / strided N×D buffer → final SoA Arcs (no Vec<Point>).
        // Nested lists / iterators keep the extract_points path.
        (Some(coordinates), None, None) => {
            if let Some(vertices) = try_native_vertices(coordinates, z, m)? {
                return Ok(vertices);
            }
            if let Some(buffer) = crate::try_coordseq_from_nd_buffer(
                coordinates,
                z,
                m,
                crate::CoordSeqBufferMode::Geometry(crate::CoordSeqStructure::Sequence),
            )? {
                return Ok(buffer.coordinates);
            }
            let points = extract_points(coordinates, z, m)?;
            if points.is_empty() {
                let axes = if z.is_some() || m.is_some() {
                    CoordinateAxes::new(HasZ(z.is_some()), HasM(m.is_some()))
                } else {
                    coordinates
                        .getattr_opt(pyo3::intern!(coordinates.py(), "shape"))?
                        .and_then(|shape| shape.extract::<Vec<usize>>().ok())
                        .and_then(|shape| match shape.as_slice() {
                            [0, 2] => Some(CoordinateAxes::XY),
                            [0, 3] => Some(CoordinateAxes::XYZ),
                            [0, 4] => Some(CoordinateAxes::XYZM),
                            _ => None,
                        })
                        .unwrap_or(CoordinateAxes::XY)
                };
                return Ok(CoordSeq::empty(axes));
            }
            Ok(CoordSeq::try_from_points(&points)?)
        },
        // Column input is already SoA — build the `CoordSeq` straight from the
        // `x`/`y`/`z`/`m` columns, with no `Vec<Point>` bounce.
        (None, Some(x), Some(y)) => {
            // Establish a sibling length before draining either bare column;
            // exact admission then stops an infinite paired source at the
            // first excess item.
            let x_hint = coordinate_sequence_len_hint(x, "x")?;
            let y_hint = coordinate_sequence_len_hint(y, "y")?;
            let z_hint = z
                .map(|value| coordinate_sequence_len_hint(value, "z"))
                .transpose()?
                .flatten();
            let m_hint = m
                .map(|value| coordinate_sequence_len_hint(value, "m"))
                .transpose()?
                .flatten();
            let established = x_hint.or(y_hint).or(z_hint).or(m_hint);
            let xs = if x_hint.is_none()
                && let Some(expected) = established
            {
                coordinate_column_values_exact(x.py(), x, "x", expected, |got| {
                    InvalidGeometryError::new_err(format!(
                        "x and y must have the same length, got {got} and {expected}"
                    ))
                })?
            } else {
                coordinate_column_values(x.py(), x, "x")?
            };
            let ys = if y_hint.is_none() && established.is_some() {
                let expected = xs.len();
                coordinate_column_values_exact(y.py(), y, "y", expected, |got| {
                    InvalidGeometryError::new_err(format!(
                        "x and y must have the same length, got {expected} and {got}"
                    ))
                })?
            } else {
                coordinate_column_values(y.py(), y, "y")?
            };
            if xs.len() != ys.len() {
                return Err(InvalidGeometryError::new_err(format!(
                    "x and y must have the same length, got {} and {}",
                    xs.len(),
                    ys.len(),
                )));
            }
            let expected = xs.len();
            let z = optional_coordinate_column_values(x.py(), z, expected, "z")?;
            let m = optional_coordinate_column_values(x.py(), m, expected, "m")?;
            Ok(CoordSeq::try_from_vecs(xs, ys, z, m)?)
        },
        (None, None, None) => Err(InvalidGeometryError::new_err(
            "provide a coordinate sequence or both x= and y= columns",
        )),
        (None, ..) => Err(InvalidGeometryError::new_err(
            "x= and y= columns must be provided together",
        )),
        (Some(_), ..) => Err(InvalidGeometryError::new_err(
            "provide either a coordinate sequence or x=/y= columns, not both",
        )),
    }
}

/// A native `Coordinates` view carries its axis names, unlike a bare tuple
/// stream. It still carries no Space into the geometry being constructed.
pub(super) fn try_native_vertices(
    value: &Bound<'_, PyAny>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<CoordSeq>> {
    let Ok(value) = value.cast_exact::<crate::PyCoordinates>() else {
        return Ok(None);
    };
    let coords = value.get();
    let z = z.filter(|value| !value.is_none());
    let m = m.filter(|value| !value.is_none());
    if let Some(seq) = coords.view.single_seq()
        && coords.layout.is_none_or(|layout| layout == seq.axes())
        && z.is_none()
        && m.is_none()
    {
        return Ok(Some(seq.clone()));
    }
    let py = value.py();
    let len = coords.view.len_for_python(py)?;
    ensure_coordseq_vertex_capacity(len)?;
    let axes = if let Some(layout) = coords.layout {
        layout
    } else {
        coords.view.axes_for_python(py)?
    };
    if (axes.has_z() || axes.has_m()) && (z.is_some() || m.is_some()) {
        return Err(InvalidGeometryError::new_err(
            "inline Z/M coordinates cannot be combined with z/m arrays",
        ));
    }
    let z = optional_coordinates(z, len, "z")?;
    let m = optional_coordinates(m, len, "m")?;
    let axes = CoordinateAxes::new(
        HasZ(axes.has_z() || z.is_some()),
        HasM(axes.has_m() || m.is_some()),
    );
    py.detach(|| {
        let mut builder = CoordSeqBuilder::with_capacity(axes, len);
        let mut zs = z.as_deref().into_iter().flatten();
        let mut ms = m.as_deref().into_iter().flatten();
        let mut cursor = coords.view.point_cursor(false);
        while let Some(point) = cursor.next_point() {
            let point = coords.constructor_point(point)?;
            builder.push_xyzm(
                point.x,
                point.y,
                point.z().or_else(|| zs.next().copied()),
                point.m().or_else(|| ms.next().copied()),
            );
        }
        Ok(Some(builder.finish()?))
    })
}

/// Build a ``Polygon`` from an exterior ring and optional holes.
pub(crate) fn build_polygon(
    py: pyo3::Python<'_>,
    shell: Option<&Bound<'_, PyAny>>,
    holes: Option<&Bound<'_, PyAny>>,
    x: Option<&Bound<'_, PyAny>>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    // No shell (or an empty one) yields `POLYGON EMPTY` (Shapely-compatible
    // `Polygon()`). A bare empty shell with holes is contradictory.
    let shell_coords = match (shell, x, y) {
        (Some(shell), None, None) => coordinate_vertices(Some(shell), None, None, z, m)?,
        (None, Some(x), Some(y)) => coordinate_vertices(None, Some(x), Some(y), z, m)?,
        (None, None, None) => {
            let z = optional_coordinates(z, 0, "z")?;
            let m = optional_coordinates(m, 0, "m")?;
            CoordSeq::empty(CoordinateAxes::new(HasZ(z.is_some()), HasM(m.is_some())))
        },
        (None, ..) => {
            return Err(InvalidGeometryError::new_err(
                "x= and y= columns must be provided together",
            ));
        },
        (Some(_), ..) => {
            return Err(InvalidGeometryError::new_err(
                "provide either a shell coordinate sequence or x=/y= columns, not both",
            ));
        },
    };
    if shell_coords.is_empty() {
        // `holes` must still be a (possibly empty) iterable: a wrong-kind value
        // is a TypeError, never silently ignored.
        if let Some(holes) = holes {
            let mut holes = crate::py_iter_or_error(holes, || {
                PyTypeError::new_err("polygon holes must be an iterable")
            })?;
            match holes.next() {
                None => {},
                Some(Err(error)) => return Err(error),
                Some(Ok(_)) => {
                    return Err(InvalidGeometryError::new_err(
                        "an empty polygon cannot have holes",
                    ));
                },
            }
        }
        return Ok(PyGeometry::with_frame(
            Shape::typed_empty(GeometryKind::Polygon, shell_coords.axes()),
            request.into_raw(),
        ));
    }
    let close_shell = Ring::closure_requires_append(&shell_coords)?;
    // Rings must share one axes layout at construction (same rule as WKT/WKB
    // writers via `require_serializable_axes`) — never admit mixed XY/XYZ that
    // would invent Z/M on serialize. Promote with force_3d/with_coordinates(m=...) first.
    let holes = match holes {
        Some(value) => crate::collect_py_iter(value, |item| {
            let coordinates = coordinate_vertices(Some(&item), None, None, None, None)?;
            Ring::closure_requires_append(&coordinates)?;
            Ok(coordinates)
        })?,
        None => Vec::new(),
    };
    let attached = !close_shell && holes.is_empty();
    let frame = request.into_raw();
    let finish = || -> crate::error::Result<_> {
        let shell = Ring::closed_coordseq(shell_coords)?;
        let holes = holes
            .into_iter()
            .map(Ring::closed_coordseq)
            .collect::<crate::error::Result<Vec<_>>>()?;
        let shape = Shape::Polygon(Polygon::new(shell, holes));
        crate::io::require_serializable_axes(&shape)?;
        frame.admit_coordinates(shape)
    };
    let shape = if attached {
        finish()?
    } else {
        py.detach(finish)?
    };
    Ok(PyGeometry::with_frame(shape, frame))
}

/// Build one non-wrapping chart piece or degenerate spherical piece.
/// A collapsed side still needs the branch waypoints of the original interval.
fn geographic_box_piece(
    bounds: Bounds,
    frame: GeographicFrame,
    spherical: Option<(f64, f64)>,
    budget: &mut ExpansionBudget,
) -> crate::error::Result<Polygon> {
    let side = crate::geometry::geographic_rectangle_side(frame);
    let mut line = match crate::geometry::geographic_bounds_chart(bounds, frame)? {
        Shape::Polygon(polygon) => return Ok(polygon),
        Shape::Point(point) => {
            return box_polygon(point.x, point.y, point.x, point.y)?.with_surface_sides(vec![side]);
        },
        Shape::LineString(line) => line,
        Shape::Empty(..)
        | Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Extended(_) => {
            unreachable!("geographic rectangle bounds produce one point, line or polygon")
        },
    };
    if let Some((tolerance, radius_bound)) = spherical {
        if same_topological_coordinate(bounds.miny(), -frame.pole())
            && same_topological_coordinate(bounds.maxy(), frame.pole())
        {
            // Opposite poles alone do not identify a meridian.
            line = LineSeq::try_new(CoordSeq::try_from_points(&[
                Point::new_raw_xy(bounds.minx(), bounds.miny()),
                Point::new_raw_xy(bounds.minx(), 0.0),
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
            ])?)?;
        } else if same_topological_coordinate(bounds.miny(), bounds.maxy())
            && bounds.miny() != 0.0
            && bounds.miny().abs() < frame.pole()
        {
            let mut anchors: Vec<_> = line.points().collect();
            if frame.longitude_orientation_sign() < 0.0 {
                anchors.reverse();
            }
            // The envelope refiner charges only inserted points. Reserve the
            // anchors, ring closure and space to retrace every insertion.
            budget.add(anchors.len().saturating_mul(2).saturating_add(1))?;
            let refined = budget.with_reserved(budget.remaining().div_ceil(2), |budget| {
                crate::geometry::spherical_parallel_line(
                    frame,
                    &anchors,
                    tolerance,
                    radius_bound,
                    budget,
                )
            })?;
            let Shape::LineString(refined) = refined else {
                unreachable!("a parallel with two or more anchors yields a line")
            };
            budget.add(refined.len().saturating_sub(anchors.len()))?;
            line = refined;
        }
    }
    if line.len() == 2 {
        return box_polygon(bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy())?
            .with_surface_sides(vec![side]);
    }
    // Reuse the identical sites on the return trip, not independently rounded
    // approximations that could leave a sliver of selected area.
    let mut ring = CoordSeqBuilder::with_capacity(
        CoordinateAxes::XY,
        line.len().saturating_mul(2).saturating_add(1),
    );
    for point in line.points().chain(line.points().rev()) {
        ring.push(point);
    }
    ring.push(line.first().expect("a line has a first point"));
    Ok(Polygon::surface(
        SurfaceRing::new(Ring::try_from_closed(ring.finish()?)?, side),
        Vec::new(),
    ))
}

pub(in crate::py::functions::constructors) fn build_box_shape(
    minx: f64,
    miny: f64,
    maxx: f64,
    maxy: f64,
    space: &Space,
    ccw: Option<bool>,
    tolerance: Option<f64>,
) -> PyResult<Shape> {
    if miny > maxy {
        return Err(InvalidGeometryError::new_err(format!(
            "box miny ({miny}) must not exceed maxy ({maxy})"
        )));
    }
    let shape = match space.model() {
        GeometryModel::Planar => {
            if minx > maxx {
                return Err(InvalidGeometryError::new_err(format!(
                    "Planar box minx ({minx}) must not exceed maxx ({maxx})"
                )));
            }
            Shape::Polygon(box_polygon(minx, miny, maxx, maxy)?)
        },
        GeometryModel::Chart | GeometryModel::Spherical => {
            if ccw.is_some() {
                return Err(GeometryError::new_err(
                    "ccw is a Planar box control; geographic bounds select a region",
                ));
            }
            let frame = geographic_frame(space)?;
            let bounds = Bounds::new_geographic(frame, minx, miny, maxx, maxy)?;
            let half = frame.longitude().half_period();
            // East seam to west seam has zero width. The reverse is a full turn.
            let meridian = same_topological_coordinate(minx, maxx)
                || (same_topological_coordinate(minx, half)
                    && same_topological_coordinate(maxx, -half));
            let degenerate = meridian || same_topological_coordinate(miny, maxy);
            let mut budget = ExpansionBudget::new("box", "tolerance");
            let spherical = (space.model() == GeometryModel::Spherical)
                .then(|| spherical_rectangle_quality(space, frame, bounds, tolerance))
                .transpose()?;
            if !degenerate && let Some((tolerance, radius_bound)) = spherical {
                crate::geometry::spherical_rectangle(
                    bounds,
                    frame,
                    tolerance,
                    radius_bound,
                    &mut budget,
                    |point| crate::geometry::spherical_site(frame, point).map(|site| site.ray),
                )?
            } else if let Some([west, east]) = bounds.split_geographic(frame) {
                let west = budget.with_reserved(budget.remaining() / 2, |budget| {
                    geographic_box_piece(west, frame, spherical, budget)
                })?;
                let east = geographic_box_piece(east, frame, spherical, &mut budget)?;
                Shape::multi_polygon(CoordinateAxes::XY, vec![west, east])
            } else if degenerate {
                Shape::Polygon(geographic_box_piece(bounds, frame, spherical, &mut budget)?)
            } else {
                geographic_bounds_to_shape(bounds, frame)?
            }
        },
    };
    Ok(
        if space.model() == GeometryModel::Planar && ccw == Some(false) {
            shape.reverse()?
        } else {
            shape
        },
    )
}

fn geographic_frame(space: &Space) -> PyResult<crate::geographic::GeographicFrame> {
    let crs = space.crs_str().expect("geographic Space has a CRS");
    crs::info(crs)
        .map_err(PyErr::from)?
        .geographic_frame()
        .ok_or_else(|| {
            PyErr::from(crate::crs::CrsError::invalid(
                "geographic Space requires a geographic CRS",
            ))
        })
}

fn spherical_rectangle_quality(
    space: &Space,
    frame: crate::geographic::GeographicFrame,
    bounds: Bounds,
    tolerance: Option<f64>,
) -> PyResult<(f64, f64)> {
    let mut scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric_context) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(space, &mut scratch)
        .map_err(PyErr::from)?;
    if !matches!(domain, crate::geometry::TopologyDomain::Spherical(_)) {
        unreachable!("the selected Space is spherical");
    }
    let metric = metric_context
        .geographic_chart_metric()
        .map_err(PyErr::from)?
        .expect("spherical Space has its CRS metric");
    let radius_bound = metric.maximum_principal_radius();
    let tolerance =
        crate::geometry::spherical_rectangle_tolerance(bounds, frame, radius_bound, tolerance);
    if !tolerance.is_finite() {
        return Err(GeometryError::new_err(
            "tolerance overflows the geographic distance scale",
        ));
    }
    Ok((tolerance, radius_bound))
}
