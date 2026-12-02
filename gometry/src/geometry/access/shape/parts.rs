use super::{GeometryKind, MultiLineString, MultiMember, MultiPoint, MultiPolygon, Shape};

/// A typed empty has one top-level part if its kind represents a single
/// geometry, even when that geometry has no vertices, sections or rings.
const fn empty_has_single_part(kind: GeometryKind) -> bool {
    match kind {
        GeometryKind::Point
        | GeometryKind::LineString
        | GeometryKind::Polygon
        | GeometryKind::CircularString
        | GeometryKind::CompoundCurve
        | GeometryKind::CurvePolygon
        | GeometryKind::Triangle => true,
        GeometryKind::MultiPoint
        | GeometryKind::MultiLineString
        | GeometryKind::MultiPolygon
        | GeometryKind::GeometryCollection
        | GeometryKind::MultiCurve
        | GeometryKind::MultiSurface
        | GeometryKind::PolyhedralSurface
        | GeometryKind::Tin => false,
    }
}

impl Shape {
    pub fn parts(&self) -> ShapePartsIter<'_> {
        match self {
            Self::Point(_) | Self::LineString(_) | Self::Polygon(_) => {
                ShapePartsIter::Single(Some(self))
            },
            Self::MultiPoint(points) => {
                ShapePartsIter::MultiPoint(points, 0..points.member_count())
            },
            Self::MultiLineString(lines) => {
                ShapePartsIter::MultiLineString(lines, 0..lines.member_count())
            },
            Self::MultiPolygon(polygons) => {
                ShapePartsIter::MultiPolygon(polygons, 0..polygons.member_count())
            },
            Self::GeometryCollection(geometries) => {
                ShapePartsIter::GeometryCollection(geometries.iter())
            },
            Self::Empty(kind, _) => {
                if empty_has_single_part(*kind) {
                    ShapePartsIter::Single(Some(self))
                } else {
                    ShapePartsIter::Empty
                }
            },
            Self::Extended(extended) => extended
                .multipart_members()
                .map_or(ShapePartsIter::Single(Some(self)), |members| {
                    ShapePartsIter::GeometryCollection(members.iter())
                }),
        }
    }

    /// Number of top-level parts, without materializing them — `1` for a single
    /// geometry, the member count for a multi/collection. The `O(1)`
    /// counterpart to `parts().count()`.
    pub fn part_count(&self) -> usize {
        match self {
            Self::Point(_) | Self::LineString(_) | Self::Polygon(_) => 1,
            Self::MultiPoint(points) => points.member_count(),
            Self::MultiLineString(lines) => lines.member_count(),
            Self::MultiPolygon(polygons) => polygons.member_count(),
            Self::GeometryCollection(geometries) => geometries.len(),
            Self::Empty(kind, _) => usize::from(empty_has_single_part(*kind)),
            Self::Extended(extended) => extended.multipart_members().map_or(1, <[Self]>::len),
        }
    }

    /// The `index`-th top-level part, cloning only that part. `None` when out
    /// of range. Avoids the `parts().collect()` that clones every part to
    /// reach one.
    #[expect(
        clippy::indexing_slicing,
        reason = "member_at returns stored-value indices admitted by the multipart layout"
    )]
    pub fn part_at(&self, index: usize) -> Option<Self> {
        match self {
            Self::Point(_) | Self::LineString(_) | Self::Polygon(_) => {
                (index == 0).then(|| self.clone())
            },
            Self::MultiPoint(points) => points.member_at(index).map(|member| match member {
                crate::geometry::MultiMember::Empty => {
                    Self::typed_empty(GeometryKind::Point, points.axes())
                },
                crate::geometry::MultiMember::Value(value_index) => {
                    Self::Point(points.point_at(value_index))
                },
            }),
            Self::MultiLineString(lines) => lines.member_at(index).map(|member| match member {
                crate::geometry::MultiMember::Empty => {
                    Self::typed_empty(GeometryKind::LineString, lines.axes())
                },
                crate::geometry::MultiMember::Value(value_index) => {
                    Self::LineString(lines.as_slice()[value_index].clone())
                },
            }),
            Self::MultiPolygon(polygons) => polygons.member_at(index).map(|member| match member {
                crate::geometry::MultiMember::Empty => {
                    Self::typed_empty(GeometryKind::Polygon, polygons.axes())
                },
                crate::geometry::MultiMember::Value(value_index) => {
                    Self::Polygon(polygons.as_slice()[value_index].clone())
                },
            }),
            Self::GeometryCollection(geometries) => geometries.get(index).cloned(),
            Self::Empty(kind, _) => {
                (index == 0 && empty_has_single_part(*kind)).then(|| self.clone())
            },
            Self::Extended(extended) => extended.multipart_members().map_or_else(
                || (index == 0).then(|| self.clone()),
                |members| members.get(index).cloned(),
            ),
        }
    }

    /// Exterior ring of a `Polygon` as a closed `LineString`. `None` for any
    /// other geometry kind (callers gate on `Shape::Polygon`). Coordinate-free
    /// Full has an empty exterior coordinate sequence.
    pub fn exterior(&self) -> Option<Self> {
        match self {
            Self::Polygon(polygon) => Some(polygon.shell().map_or_else(
                || {
                    Self::typed_empty(
                        GeometryKind::LineString,
                        crate::geometry::CoordinateAxes::XY,
                    )
                },
                |shell| Self::LineString(shell.as_line()),
            )),
            // `POLYGON EMPTY` has an empty shell; the shell carries the empty
            // polygon's declared axes.
            Self::Empty(GeometryKind::Polygon, axes) => {
                Some(Self::typed_empty(GeometryKind::LineString, *axes))
            },
            Self::Point(_)
            | Self::MultiPoint(_)
            | Self::LineString(_)
            | Self::MultiLineString(_)
            | Self::MultiPolygon(_)
            | Self::GeometryCollection(_)
            | Self::Empty(
                GeometryKind::Point
                | GeometryKind::MultiPoint
                | GeometryKind::LineString
                | GeometryKind::MultiLineString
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
            | Self::Extended(_) => None,
        }
    }

    /// Interior rings (holes) of a `Polygon`, each as a closed `LineString`.
    /// Empty for any other geometry kind.
    pub fn interiors(&self) -> Vec<Self> {
        match self {
            Self::Polygon(polygon) => polygon
                .holes()
                .map(|hole| Self::LineString(hole.as_line()))
                .collect(),
            Self::Point(_)
            | Self::MultiPoint(_)
            | Self::LineString(_)
            | Self::MultiLineString(_)
            | Self::MultiPolygon(_)
            | Self::GeometryCollection(_)
            | Self::Empty(..) => Vec::new(),
            Self::Extended(extended) => match extended.as_ref() {
                crate::geometry::ExtendedShape::CurvePolygon(rings) => rings
                    .as_slice()
                    .get(1..)
                    .map_or_else(Vec::new, <[Self]>::to_vec),
                crate::geometry::ExtendedShape::CircularString(_)
                | crate::geometry::ExtendedShape::CompoundCurve(_)
                | crate::geometry::ExtendedShape::MultiCurve(_)
                | crate::geometry::ExtendedShape::MultiSurface(_)
                | crate::geometry::ExtendedShape::PolyhedralSurface(_)
                | crate::geometry::ExtendedShape::Tin(_)
                | crate::geometry::ExtendedShape::Triangle(_) => Vec::new(),
            },
        }
    }
}

/// Exact-size top-level part iterator specialized once for the shape kind.
pub enum ShapePartsIter<'a> {
    Single(Option<&'a Shape>),
    MultiPoint(&'a MultiPoint, std::ops::Range<usize>),
    MultiLineString(&'a MultiLineString, std::ops::Range<usize>),
    MultiPolygon(&'a MultiPolygon, std::ops::Range<usize>),
    GeometryCollection(std::slice::Iter<'a, Shape>),
    Empty,
}

impl Iterator for ShapePartsIter<'_> {
    type Item = Shape;

    #[expect(
        clippy::indexing_slicing,
        reason = "member_at returns stored-value indices admitted by the multipart layout"
    )]
    fn next(&mut self) -> Option<Shape> {
        match self {
            Self::Single(shape) => shape.take().cloned(),
            Self::MultiPoint(points, indices) => indices.next().map(|index| {
                match points.member_at(index).expect("part index in range") {
                    MultiMember::Empty => Shape::typed_empty(GeometryKind::Point, points.axes()),
                    MultiMember::Value(value_index) => Shape::Point(points.point_at(value_index)),
                }
            }),
            Self::MultiLineString(lines, indices) => indices.next().map(|index| {
                match lines.member_at(index).expect("part index in range") {
                    MultiMember::Empty => {
                        Shape::typed_empty(GeometryKind::LineString, lines.axes())
                    },
                    MultiMember::Value(value_index) => {
                        Shape::LineString(lines.as_slice()[value_index].clone())
                    },
                }
            }),
            Self::MultiPolygon(polygons, indices) => indices.next().map(|index| {
                match polygons.member_at(index).expect("part index in range") {
                    MultiMember::Empty => {
                        Shape::typed_empty(GeometryKind::Polygon, polygons.axes())
                    },
                    MultiMember::Value(value_index) => {
                        Shape::Polygon(polygons.as_slice()[value_index].clone())
                    },
                }
            }),
            Self::GeometryCollection(geometries) => geometries.next().cloned(),
            Self::Empty => None,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.len();
        (remaining, Some(remaining))
    }
}

impl DoubleEndedIterator for ShapePartsIter<'_> {
    #[expect(
        clippy::indexing_slicing,
        reason = "member_at returns stored-value indices admitted by the multipart layout"
    )]
    fn next_back(&mut self) -> Option<Shape> {
        match self {
            Self::Single(shape) => shape.take().cloned(),
            Self::MultiPoint(points, indices) => indices.next_back().map(|index| {
                match points.member_at(index).expect("part index in range") {
                    MultiMember::Empty => Shape::typed_empty(GeometryKind::Point, points.axes()),
                    MultiMember::Value(value_index) => Shape::Point(points.point_at(value_index)),
                }
            }),
            Self::MultiLineString(lines, indices) => indices.next_back().map(|index| {
                match lines.member_at(index).expect("part index in range") {
                    MultiMember::Empty => {
                        Shape::typed_empty(GeometryKind::LineString, lines.axes())
                    },
                    MultiMember::Value(value_index) => {
                        Shape::LineString(lines.as_slice()[value_index].clone())
                    },
                }
            }),
            Self::MultiPolygon(polygons, indices) => {
                indices.next_back().map(|index| {
                    match polygons.member_at(index).expect("part index in range") {
                        MultiMember::Empty => {
                            Shape::typed_empty(GeometryKind::Polygon, polygons.axes())
                        },
                        MultiMember::Value(value_index) => {
                            Shape::Polygon(polygons.as_slice()[value_index].clone())
                        },
                    }
                })
            },
            Self::GeometryCollection(geometries) => geometries.next_back().cloned(),
            Self::Empty => None,
        }
    }
}

impl ExactSizeIterator for ShapePartsIter<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Single(shape) => usize::from(shape.is_some()),
            Self::MultiPoint(_, indices)
            | Self::MultiLineString(_, indices)
            | Self::MultiPolygon(_, indices) => indices.len(),
            Self::GeometryCollection(geometries) => geometries.len(),
            Self::Empty => 0,
        }
    }
}
