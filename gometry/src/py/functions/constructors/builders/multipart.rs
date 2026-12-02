use super::*;
use crate::geometry::space::{ModelConstraint, SpaceResolver};
use crate::py::space::declared_space;

pub(super) enum MultipartKind {
    Point,
    LineString,
    Polygon,
}

impl MultipartKind {
    const fn name(&self) -> &'static str {
        match self {
            Self::Point => "MultiPoint",
            Self::LineString => "MultiLineString",
            Self::Polygon => "MultiPolygon",
        }
    }
}

pub(super) enum MultipartParts {
    Raw {
        shape: Shape,
        request: SpaceRequest,
    },
    Members {
        kind: MultipartKind,
        members: Vec<Shape>,
        resolver: SpaceResolver,
        request: SpaceRequest,
    },
}

impl MultipartParts {
    pub(super) fn finish(self) -> crate::error::Result<(Shape, Space)> {
        let mut resolver = SpaceResolver::default();
        let (shape, request) = self.collect_sources(&mut resolver)?;
        let frame = resolver.finish(request, shape.geometry_type())?;
        let shape = data::admit_coordinate_polygons(shape, &frame);
        Ok((shape, frame))
    }

    /// Assemble payload while contributing native members to the enclosing
    /// construction. Raw coordinates impose no existing-value constraints.
    ///
    /// The returned request belongs to this construction; a coordinate-array
    /// factory uses an omitted child request and resolves its column request
    /// only after all rows have contributed.
    pub(super) fn collect_sources(
        self,
        resolver: &mut SpaceResolver,
    ) -> crate::error::Result<(Shape, SpaceRequest)> {
        let (kind, members, sources, request) = match self {
            Self::Raw { shape, request } => return Ok((shape, request)),
            Self::Members {
                kind,
                members,
                resolver,
                request,
            } => (kind, members, resolver, request),
        };
        resolver.absorb(sources, kind.name())?;
        let shape = match kind {
            MultipartKind::Point => finish_multi_point(members)?,
            MultipartKind::LineString => finish_multi_line_string(members)?,
            MultipartKind::Polygon => finish_multi_polygon(members)?,
        };
        Ok((shape, request))
    }

    fn publish(self, py: pyo3::Python<'_>) -> PyResult<PyGeometry> {
        let attached = match &self {
            Self::Raw { .. } => true,
            Self::Members { members, .. } => members.is_empty(),
        };
        let (shape, frame) = if attached {
            self.finish()?
        } else {
            py.detach(|| self.finish())?
        };
        Ok(PyGeometry::with_frame(shape, frame))
    }
}

fn multipart_members(
    values: &Bound<'_, PyAny>,
    request: SpaceRequest,
    kind: MultipartKind,
    expected: &'static str,
    exact: impl Fn(&Shape) -> Option<Shape>,
    raw: impl Fn(&Bound<'_, PyAny>) -> PyResult<Shape>,
) -> PyResult<MultipartParts> {
    let context = kind.name();
    numpy::reject_masked_array(values)?;
    // Materialize every member before frame reconciliation so a later member
    // error keeps precedence over a frame conflict.
    let iter = values.try_iter()?;
    let capacity = crate::optional_len(values)?.unwrap_or_default();
    let mut members = Vec::with_capacity(capacity);
    let mut resolver = SpaceResolver::default();
    if let Some(space) = declared_space(values) {
        resolver.push(space, ModelConstraint::Declared, 0, context)?;
    }
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(values.py(), row)?;
        if let Some(geometry) = exact_geometry(&item) {
            let shape = exact(geometry.shape.shape()).ok_or_else(|| {
                geometry_type_err_with(
                    format!("{context} expected {expected} at element {row}"),
                    expected,
                    Some(geometry.shape.geometry_type()),
                )
            })?;
            resolver.push(&geometry.frame, ModelConstraint::of(&shape), row, context)?;
            members.push(shape);
        } else {
            members.push(raw(&item)?);
        }
    }
    Ok(MultipartParts::Members {
        kind,
        members,
        resolver,
        request,
    })
}

fn homogeneous_multipart_axes(
    members: &[Shape],
    kind: &str,
) -> crate::error::Result<CoordinateAxes> {
    let axes = members.first().map_or(CoordinateAxes::XY, Shape::axes);
    if members.iter().any(|member| member.axes() != axes) {
        return Err(crate::geometry::GeometryErrorKind::message(format!(
            "{kind} members must share one coordinate axes layout (XY, XYZ, XYM, or XYZM)"
        )));
    }
    Ok(axes)
}

/// Build a ``MultiPoint`` geometry from a coordinate sequence.
pub(crate) fn build_multi_point(
    py: pyo3::Python<'_>,
    coordinates: Option<&Bound<'_, PyAny>>,
    x: Option<&Bound<'_, PyAny>>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    let parts = build_multi_point_parts(coordinates, x, y, z, m, request)?;
    parts.publish(py)
}

pub(super) fn build_multi_point_parts(
    coordinates: Option<&Bound<'_, PyAny>>,
    x: Option<&Bound<'_, PyAny>>,
    y: Option<&Bound<'_, PyAny>>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<MultipartParts> {
    if let Some(coordinates) = coordinates {
        numpy::reject_masked_array(coordinates)?;
    }
    // No coordinates → `MULTIPOINT EMPTY` (Shapely-compatible `MultiPoint()`).
    if coordinates.is_none() && x.is_none() && y.is_none() && z.is_none() && m.is_none() {
        return Ok(MultipartParts::Raw {
            shape: empty_multi_point(),
            request,
        });
    }
    if x.is_some() || y.is_some() || z.is_some() || m.is_some() {
        let points = coordinate_vertices(coordinates, x, y, z, m)?;
        return Ok(MultipartParts::Raw {
            shape: Shape::multi_point(points.axes(), points),
            request,
        });
    }
    let coordinates = coordinates.expect("non-empty multipart input checked above");
    if let Some(seq) = try_native_vertices(coordinates, None, None)? {
        return Ok(MultipartParts::Raw {
            shape: Shape::multi_point(seq.axes(), seq),
            request,
        });
    }
    // N×D buffer is a flat multipoint, not a sequence of Point members.
    if let Some(buffer) = crate::try_coordseq_from_nd_buffer(
        coordinates,
        None,
        None,
        crate::CoordSeqBufferMode::Geometry(crate::CoordSeqStructure::Sequence),
    )? {
        let seq = buffer.coordinates;
        return Ok(MultipartParts::Raw {
            shape: Shape::multi_point(seq.axes(), seq),
            request,
        });
    }
    multipart_members(
        coordinates,
        request,
        MultipartKind::Point,
        "Point or coordinate",
        |shape| match shape {
            Shape::Point(point) => Some(Shape::Point(*point)),
            Shape::Empty(GeometryKind::Point, _) => Some(shape.clone()),
            Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..)
            | crate::geometry::Shape::Extended(_) => None,
        },
        |item| {
            Ok(extract_coordinate_or_empty(item)?.map_or_else(
                || Shape::typed_empty(GeometryKind::Point, CoordinateAxes::XY),
                Shape::Point,
            ))
        },
    )
}

fn finish_multi_point(members: Vec<Shape>) -> crate::error::Result<Shape> {
    if members.is_empty() {
        return Ok(empty_multi_point());
    }
    let axes = homogeneous_multipart_axes(&members, "MultiPoint")?;
    if members.iter().all(|shape| matches!(shape, Shape::Point(_))) {
        let coordinates = dense_multi_point_coordinates(members, axes)?;
        return Ok(Shape::multi_point(axes, coordinates));
    }
    let mut point_members = Vec::with_capacity(members.len());
    for shape in members {
        point_members.push(match shape {
            Shape::Point(point) => MultiMember::Value(point),
            Shape::Empty(GeometryKind::Point, _) => MultiMember::Empty,
            Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("multipart member type checked above"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        });
    }
    Ok(Shape::MultiPoint(MultiPoint::try_new(axes, point_members)?))
}

pub(super) fn dense_multi_point_coordinates(
    members: Vec<Shape>,
    axes: CoordinateAxes,
) -> crate::error::Result<CoordSeq> {
    let mut coordinates = CoordSeqBuilder::with_capacity(axes, members.len());
    for member in members {
        let Shape::Point(point) = member else {
            unreachable!("dense MultiPoint members are points");
        };
        coordinates.push(point);
    }
    coordinates.finish()
}

/// Build a ``MultiLineString`` from a sequence of line coordinate sequences.
pub(crate) fn build_multi_line_string(
    py: pyo3::Python<'_>,
    lines: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    let parts = build_multi_line_string_parts(lines, request)?;
    parts.publish(py)
}

pub(super) fn build_multi_line_string_parts(
    lines: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<MultipartParts> {
    // No members → `MULTILINESTRING EMPTY` (Shapely-compatible `MultiLineString()`).
    let Some(lines) = lines else {
        return Ok(MultipartParts::Raw {
            shape: empty_multi_line_string(),
            request,
        });
    };
    multipart_members(
        lines,
        request,
        MultipartKind::LineString,
        "LineString or coordinate sequence",
        |shape| match shape {
            Shape::LineString(line) => Some(Shape::LineString(line.clone())),
            Shape::Empty(GeometryKind::LineString, _) => Some(shape.clone()),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..)
            | crate::geometry::Shape::Extended(_) => None,
        },
        |item| {
            let seq = coordinate_vertices(Some(item), None, None, None, None)?;
            if seq.is_empty() {
                Ok(Shape::typed_empty(GeometryKind::LineString, seq.axes()))
            } else {
                Ok(Shape::LineString(
                    LineSeq::try_new(seq).map_err(PyErr::from)?,
                ))
            }
        },
    )
}

fn finish_multi_line_string(members: Vec<Shape>) -> crate::error::Result<Shape> {
    if members.is_empty() {
        return Ok(empty_multi_line_string());
    }
    let axes = homogeneous_multipart_axes(&members, "MultiLineString")?;
    if members
        .iter()
        .all(|shape| matches!(shape, Shape::LineString(_)))
    {
        let mut lines = Vec::with_capacity(members.len());
        for shape in members {
            let Shape::LineString(line) = shape else {
                unreachable!("dense MultiLineString members are lines");
            };
            lines.push(line);
        }
        let shape = Shape::multi_line_string(axes, lines);
        crate::io::require_serializable_axes(&shape)?;
        return Ok(shape);
    }
    let member_count = members.len();
    let mut line_members = Vec::with_capacity(member_count);
    for shape in members {
        line_members.push(match shape {
            Shape::LineString(line) => MultiMember::Value(line),
            Shape::Empty(GeometryKind::LineString, _) => MultiMember::Empty,
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("multipart member type checked above"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        });
    }
    let shape = Shape::MultiLineString(MultiLineString::try_new(axes, line_members)?);
    // Match writers (`require_serializable_axes`): reject heterogeneous XY/XYZ
    // members at construction rather than admit a shape that cannot serialize
    // without inventing Z/M.
    crate::io::require_serializable_axes(&shape)?;
    Ok(shape)
}

/// Build a ``MultiPolygon`` from a sequence of polygons.
pub(crate) fn build_multi_polygon(
    py: pyo3::Python<'_>,
    polygons: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    let parts = build_multi_polygon_parts(polygons, request)?;
    parts.publish(py)
}

pub(super) fn build_multi_polygon_parts(
    polygons: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<MultipartParts> {
    // No members → `MULTIPOLYGON EMPTY` (Shapely-compatible `MultiPolygon()`).
    let Some(polygons) = polygons else {
        return Ok(MultipartParts::Raw {
            shape: empty_multi_polygon(),
            request,
        });
    };
    multipart_members(
        polygons,
        request,
        MultipartKind::Polygon,
        "Polygon or polygon coordinates",
        |shape| match shape {
            Shape::Polygon(polygon) => Some(Shape::Polygon(polygon.clone())),
            Shape::Empty(GeometryKind::Polygon, _) => Some(shape.clone()),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..)
            | crate::geometry::Shape::Extended(_) => None,
        },
        polygon_from_coordinates_item,
    )
}

fn finish_multi_polygon(members: Vec<Shape>) -> crate::error::Result<Shape> {
    if members.is_empty() {
        return Ok(empty_multi_polygon());
    }
    let axes = homogeneous_multipart_axes(&members, "MultiPolygon")?;
    if members
        .iter()
        .all(|shape| matches!(shape, Shape::Polygon(_)))
    {
        let mut polygons = Vec::with_capacity(members.len());
        for shape in members {
            let Shape::Polygon(polygon) = shape else {
                unreachable!("dense MultiPolygon members are polygons");
            };
            polygons.push(polygon);
        }
        let shape = Shape::multi_polygon(axes, polygons);
        crate::io::require_serializable_axes(&shape)?;
        return Ok(shape);
    }
    let member_count = members.len();
    let mut polygon_members = Vec::with_capacity(member_count);
    for shape in members {
        polygon_members.push(match shape {
            Shape::Polygon(polygon) => MultiMember::Value(polygon),
            Shape::Empty(GeometryKind::Polygon, _) => MultiMember::Empty,
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("multipart member type checked above"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        });
    }
    let shape = Shape::MultiPolygon(MultiPolygon::try_new(axes, polygon_members)?);
    crate::io::require_serializable_axes(&shape)?;
    Ok(shape)
}
