use super::*;
use crate::geometry::space::{DirectedRegionAdmission, ModelConstraint, SpaceResolver};

/// Finish coordinate interpretation after native source context has resolved.
///
/// Native planar curves cannot pass a geographic result's Space admission.
/// Remaining Planar polygon payloads therefore came from coordinate-only input;
/// already-selected geographic values keep their stored boundary sides.
pub(super) fn admit_coordinate_polygons(shape: Shape, space: &Space) -> Shape {
    use crate::geometry::space::GeometryModel;
    if matches!(space.model(), GeometryModel::Planar) {
        return shape;
    }
    DirectedRegionAdmission::default()
        .admit(&shape)
        .unwrap_or(shape)
}

pub(super) fn geometry_from_buffer(
    buffer: crate::CoordSeqBuffer,
    kind: GeometryKind,
) -> crate::error::Result<Shape> {
    match kind {
        GeometryKind::LineString => line_string_from_coordinates(buffer.coordinates),
        GeometryKind::MultiPoint => {
            let points = buffer.coordinates;
            Ok(Shape::multi_point(points.axes(), points))
        },
        GeometryKind::Polygon => polygon_shape_from_buffer(buffer, PolygonBufferContext::Polygon),
        GeometryKind::MultiLineString => multi_line_string_from_buffer(&buffer),
        GeometryKind::MultiPolygon => multi_polygon_from_buffer(&buffer),
        GeometryKind::Point | GeometryKind::GeometryCollection => {
            unreachable!("coordinate-array factories construct sequences or polygons")
        },
        kind @ crate::geometry::extended_kind!() => Err(
            crate::geometry::GeometryErrorKind::curve_or_surface("this operation", kind),
        ),
    }
}

fn line_string_from_coordinates(vertices: CoordSeq) -> crate::error::Result<Shape> {
    if vertices.is_empty() {
        Ok(Shape::typed_empty(
            GeometryKind::LineString,
            vertices.axes(),
        ))
    } else {
        Ok(Shape::LineString(LineSeq::try_new(vertices)?))
    }
}

fn multi_line_string_from_buffer(buffer: &crate::CoordSeqBuffer) -> crate::error::Result<Shape> {
    let [line_count, _] = buffer.shape.as_slice() else {
        unreachable!("MultiLineString buffers have line and coordinate dimensions");
    };
    if *line_count == 0 {
        return Ok(Shape::typed_empty(
            GeometryKind::MultiLineString,
            CoordinateAxes::XY,
        ));
    }
    let lines = (0..*line_count)
        .map(|index| buffer.row(index).map(|line| line.coordinates))
        .collect::<crate::error::Result<Vec<_>>>()?;
    // Admit every coordinate before checking line length or cross-line axes,
    // preserving the scalar constructor's error precedence.
    if lines.iter().any(|line| {
        line.points().any(|point| {
            !point.x.is_finite()
                || !point.y.is_finite()
                || point.z().is_some_and(|value| !value.is_finite())
                || point.m().is_some_and(|value| !value.is_finite())
        })
    }) {
        return Err(crate::geometry::GeometryErrorKind::message(
            "coordinates must be finite",
        ));
    }
    multi_line_string_from_sequences(lines)
}

fn multi_line_string_from_sequences(lines: Vec<CoordSeq>) -> crate::error::Result<Shape> {
    if lines.is_empty() {
        return Ok(Shape::typed_empty(
            GeometryKind::MultiLineString,
            CoordinateAxes::XY,
        ));
    }
    let mut axes = None;
    let members = lines
        .into_iter()
        .map(|line| {
            if line.is_empty() {
                Ok(MultiMember::Empty)
            } else {
                let line_axes = line.axes();
                if axes.is_some_and(|expected| expected != line_axes) {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "MultiLineString members must share one coordinate axes layout (XY, XYZ, XYM, or XYZM)",
                    ));
                }
                axes = Some(line_axes);
                Ok(MultiMember::Value(
                    LineSeq::try_new(line)?,
                ))
            }
        })
        .collect::<crate::error::Result<Vec<_>>>()?;
    let shape = Shape::MultiLineString(MultiLineString::try_new(
        axes.unwrap_or(CoordinateAxes::XY),
        members,
    )?);
    crate::io::require_serializable_axes(&shape)?;
    Ok(shape)
}

fn multi_polygon_from_buffer(buffer: &crate::CoordSeqBuffer) -> crate::error::Result<Shape> {
    let [polygon_count, _, _] = buffer.shape.as_slice() else {
        unreachable!("MultiPolygon buffers have polygon, ring, and coordinate dimensions");
    };
    if *polygon_count == 0 {
        return Ok(Shape::typed_empty(
            GeometryKind::MultiPolygon,
            CoordinateAxes::XY,
        ));
    }
    let mut polygons = Vec::with_capacity(*polygon_count);
    for index in 0..*polygon_count {
        let polygon = buffer.row(index)?;
        let Some(polygon) = polygon_from_buffer(polygon, PolygonBufferContext::MultiPolygon)?
        else {
            unreachable!("a MultiPolygon member must contain its shell");
        };
        polygons.push(polygon);
    }
    multi_polygon_from_polygons(polygons)
}

fn multi_polygon_from_polygons(polygons: Vec<Polygon>) -> crate::error::Result<Shape> {
    if polygons.is_empty() {
        return Ok(Shape::typed_empty(
            GeometryKind::MultiPolygon,
            CoordinateAxes::XY,
        ));
    }
    let axes = polygons.first().map_or(CoordinateAxes::XY, Polygon::axes);
    let members = polygons.into_iter().map(MultiMember::Value).collect();
    let shape = Shape::MultiPolygon(MultiPolygon::try_new(axes, members).map_err(|error| {
        if matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::CoordinateAxesMismatch { .. }
            )
        ) {
            crate::geometry::GeometryErrorKind::message(
                "MultiPolygon members must share one coordinate axes layout (XY, XYZ, XYM, or XYZM)",
            )
        } else {
            error
        }
    })?);
    crate::io::require_serializable_axes(&shape)?;
    Ok(shape)
}

pub(super) fn geometry_from_data_item(
    item: &Bound<'_, PyAny>,
    kind: GeometryKind,
    resolver: &mut SpaceResolver,
    row: usize,
) -> PyResult<Shape> {
    if let Some(geometry) = exact_geometry(item) {
        let shape = geometry.shape.shape();
        if GeometryKind::of(shape) != kind {
            let expected = kind.geometry_type();
            return Err(geometry_type_err_with(
                format!(
                    "{expected} array factories require {expected} rows, got {}",
                    shape.geometry_type()
                ),
                expected,
                Some(shape.geometry_type()),
            ));
        }
        resolver.push(
            &geometry.frame,
            ModelConstraint::of(shape),
            row,
            "GeometryArray",
        )?;
        return Ok(shape.clone());
    }
    match kind {
        GeometryKind::LineString => Ok(line_string_from_coordinates(coordinate_vertices(
            Some(item),
            None,
            None,
            None,
            None,
        )?)?),
        GeometryKind::Polygon => polygon_from_coordinates_item(item),
        GeometryKind::MultiPoint => Ok(build_multi_point_parts(
            Some(item),
            None,
            None,
            None,
            None,
            SpaceRequest::default(),
        )?
        .collect_sources(resolver)?
        .0),
        GeometryKind::MultiLineString => Ok(build_multi_line_string_parts(
            Some(item),
            SpaceRequest::default(),
        )?
        .collect_sources(resolver)?
        .0),
        GeometryKind::MultiPolygon => Ok(build_multi_polygon_parts(
            Some(item),
            SpaceRequest::default(),
        )?
        .collect_sources(resolver)?
        .0),
        GeometryKind::Point | GeometryKind::GeometryCollection => {
            unreachable!("coordinate-array factory kind")
        },
        kind @ crate::geometry::extended_kind!() => {
            Err(crate::geometry::GeometryErrorKind::curve_or_surface("this operation", kind).into())
        },
    }
}

pub(super) fn polygon_from_coordinates_item(item: &Bound<'_, PyAny>) -> PyResult<Shape> {
    if let Some(shell) = try_native_vertices(item, None, None)? {
        return Ok(if shell.is_empty() {
            Shape::typed_empty(GeometryKind::Polygon, shell.axes())
        } else {
            Shape::Polygon(Polygon::new(Ring::closed_coordseq(shell)?, Vec::new()))
        });
    }
    if let Some(buffer) = crate::try_coordseq_from_nd_buffer(
        item,
        None,
        None,
        crate::CoordSeqBufferMode::Geometry(crate::CoordSeqStructure::Polygon),
    )? {
        return Ok(polygon_shape_from_buffer(
            buffer,
            PolygonBufferContext::Polygon,
        )?);
    }
    // Materialize once, then classify. Speculative `extract_points` on the
    // parent would consume the first ring of a one-shot iterator and leave
    // only holes for the ring-list path (shell silently dropped).
    let members = crate::collect_py_iter(item, Ok)?;
    let shape = polygon_from_coordinate_members(&members)?;
    crate::io::require_serializable_axes(&shape).map_err(PyErr::from)?;
    Ok(shape)
}

#[derive(Clone, Copy)]
enum PolygonBufferContext {
    Polygon,
    MultiPolygon,
}

fn polygon_shape_from_buffer(
    buffer: crate::CoordSeqBuffer,
    context: PolygonBufferContext,
) -> crate::error::Result<Shape> {
    let shape =
        polygon_from_buffer(buffer, context)?.map_or_else(Shape::empty_polygon, Shape::Polygon);
    crate::io::require_serializable_axes(&shape)?;
    Ok(shape)
}

fn polygon_from_buffer(
    buffer: crate::CoordSeqBuffer,
    context: PolygonBufferContext,
) -> crate::error::Result<Option<Polygon>> {
    match buffer.shape.as_slice() {
        [_] => {
            if buffer.coordinates.is_empty() {
                return Ok(None);
            }
            let shell = ring_from_buffer_coordinates(buffer.coordinates, context)?;
            Ok(Some(Polygon::new(shell, Vec::new())))
        },
        [ring_count, _] => {
            if *ring_count == 0 {
                return match context {
                    PolygonBufferContext::Polygon => Ok(None),
                    PolygonBufferContext::MultiPolygon => {
                        Err(crate::geometry::GeometryErrorKind::message(
                            "multi_polygon member requires a shell",
                        ))
                    },
                };
            }
            let mut shell = None;
            let mut holes = Vec::with_capacity(ring_count.saturating_sub(1));
            match context {
                PolygonBufferContext::Polygon => {
                    for ring_index in 0..*ring_count {
                        append_buffer_ring(&buffer, ring_index, context, &mut shell, &mut holes)?;
                    }
                },
                PolygonBufferContext::MultiPolygon => {
                    for ring_index in 1..*ring_count {
                        append_buffer_ring(&buffer, ring_index, context, &mut shell, &mut holes)?;
                    }
                    append_buffer_ring(&buffer, 0, context, &mut shell, &mut holes)?;
                },
            }
            Ok(Some(Polygon::new(
                shell.expect("every non-empty ring list has a shell"),
                holes,
            )))
        },
        _ => unreachable!("Polygon buffers contain vertices or rings and vertices"),
    }
}

fn append_buffer_ring(
    buffer: &crate::CoordSeqBuffer,
    ring_index: usize,
    context: PolygonBufferContext,
    shell: &mut Option<Ring>,
    holes: &mut Vec<Ring>,
) -> crate::error::Result<()> {
    let coordinates = buffer.row(ring_index)?.coordinates;
    let ring = ring_from_buffer_coordinates(coordinates, context)?;
    if ring_index == 0 {
        *shell = Some(ring);
    } else {
        holes.push(ring);
    }
    Ok(())
}

fn ring_from_buffer_coordinates(
    coordinates: CoordSeq,
    context: PolygonBufferContext,
) -> crate::error::Result<Ring> {
    match context {
        PolygonBufferContext::Polygon => {
            for point in coordinates.points() {
                if !point.x.is_finite() {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "x must be finite",
                    ));
                }
                if !point.y.is_finite()
                    || point.z().is_some_and(|value| !value.is_finite())
                    || point.m().is_some_and(|value| !value.is_finite())
                {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "coordinate must be finite",
                    ));
                }
            }
        },
        PolygonBufferContext::MultiPolygon => {
            if coordinates.points().any(|point| {
                !point.x.is_finite()
                    || !point.y.is_finite()
                    || point.z().is_some_and(|value| !value.is_finite())
                    || point.m().is_some_and(|value| !value.is_finite())
            }) {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "coordinates must be finite",
                ));
            }
        },
    }
    Ring::closed_coordseq(coordinates)
}

enum PolygonMember<'py> {
    Coordinate(Point),
    Nested(Vec<Bound<'py, PyAny>>),
    Buffer(CoordSeq),
}

fn materialize_polygon_member<'py>(member: &Bound<'py, PyAny>) -> PyResult<PolygonMember<'py>> {
    if let Some(coords) = try_native_vertices(member, None, None)? {
        return Ok(PolygonMember::Buffer(coords));
    }
    if let Some(buffer) = crate::try_coordseq_from_nd_buffer(
        member,
        None,
        None,
        crate::CoordSeqBufferMode::Geometry(crate::CoordSeqStructure::Sequence),
    )? {
        return Ok(PolygonMember::Buffer(buffer.coordinates));
    }
    let mut iter = crate::py_iter_or_error(member, || {
        PyTypeError::new_err("polygon member must be a coordinate sequence")
    })?;
    let Some(first_item) = iter.next() else {
        return Ok(PolygonMember::Nested(Vec::new()));
    };
    let first_item = first_item?;
    let Some(first) = crate::f64_scalar_named("coordinate", &first_item)? else {
        // Ring cardinality is variable; only the coordinate-member branch is
        // bounded by the four-ordinate contract.
        let mut values = Vec::with_capacity(1);
        values.push(first_item);
        let rest = crate::collect_py_iter_from_iter(member, iter, Ok::<_, PyErr>)?;
        values.reserve(rest.len());
        values.extend(rest);
        return Ok(PolygonMember::Nested(values));
    };
    if !first.is_finite() {
        return Err(InvalidGeometryError::new_err("x must be finite"));
    }
    let rest = crate::collect_py_iter_at_most_from_iter(
        member,
        iter,
        3,
        |item| FloatInput::Coordinate.item("coordinate", &item),
        |got| {
            InvalidGeometryError::new_err(format!(
                "coordinate has too many ordinates (got {})",
                got.saturating_add(1)
            ))
        },
    )?;
    let mut values = Vec::with_capacity(rest.len().saturating_add(1));
    values.push(first);
    values.extend(rest);
    if values.len() < 2 {
        return Err(InvalidGeometryError::new_err("coordinate requires x and y"));
    }
    let [x, y, optional @ ..] = values.as_slice() else {
        unreachable!("coordinate length checked above");
    };
    let z = optional.first().copied();
    let m = optional.get(1).copied();
    Ok(PolygonMember::Coordinate(Point::new_raw_axes(
        *x,
        *y,
        ZOrdinate(z),
        MOrdinate(m),
    )))
}

/// Classify a materialized top-level polygon item as a bare shell or ring list.
fn polygon_from_coordinate_members(members: &[Bound<'_, PyAny>]) -> PyResult<Shape> {
    let Some((first_member, remaining_members)) = members.split_first() else {
        return Ok(Shape::empty_polygon());
    };
    let first = materialize_polygon_member(first_member)?;
    match first {
        PolygonMember::Coordinate(first) => {
            // Bare shell `[(x, y), ...]`: each top-level member is admitted
            // once as one coordinate.
            let mut points = Vec::with_capacity(members.len());
            points.push(first);
            for member in remaining_members {
                let PolygonMember::Coordinate(point) = materialize_polygon_member(member)? else {
                    return Err(PyTypeError::new_err(
                        "polygon shell must contain only coordinate values",
                    ));
                };
                points.push(point);
            }
            ensure_homogeneous_axes(&points)?;
            Ok(Shape::Polygon(Polygon::new(
                Ring::closed(points)?,
                Vec::new(),
            )))
        },
        PolygonMember::Buffer(shell) => {
            let shell = ring_from_buffer_coordinates(shell, PolygonBufferContext::Polygon)?;
            let mut holes = Vec::with_capacity(remaining_members.len());
            for member in remaining_members {
                let ring = materialize_polygon_member(member)?;
                holes.push(polygon_ring_from_member(ring)?);
            }
            Ok(Shape::Polygon(Polygon::new(shell, holes)))
        },
        PolygonMember::Nested(first) => {
            // Ring list: each ring source is materialized once before the
            // shell/holes distinction, so one-shot ring iterators survive.
            let shell = Ring::closed(points_from_coordinate_members(&first)?)?;
            let mut holes = Vec::with_capacity(remaining_members.len());
            for member in remaining_members {
                let ring = materialize_polygon_member(member)?;
                holes.push(polygon_ring_from_member(ring)?);
            }
            Ok(Shape::Polygon(Polygon::new(shell, holes)))
        },
    }
}

fn polygon_ring_from_member(member: PolygonMember<'_>) -> PyResult<Ring> {
    match member {
        PolygonMember::Buffer(coordinates) => Ok(ring_from_buffer_coordinates(
            coordinates,
            PolygonBufferContext::Polygon,
        )?),
        PolygonMember::Nested(coordinates) => {
            Ring::closed(points_from_coordinate_members(&coordinates)?).map_err(PyErr::from)
        },
        PolygonMember::Coordinate(_) => Err(PyTypeError::new_err(
            "polygon holes must contain coordinate sequences",
        )),
    }
}

/// Parse every top-level member as a coordinate (bare-shell form).
fn points_from_coordinate_members(members: &[Bound<'_, PyAny>]) -> PyResult<Vec<Point>> {
    let mut points = Vec::with_capacity(members.len());
    for member in members {
        points.push(extract_coordinate(member)?);
    }
    ensure_homogeneous_axes(&points)?;
    Ok(points)
}
