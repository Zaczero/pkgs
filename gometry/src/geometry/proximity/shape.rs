//! Same-kind publication for proximity edits, retaining stored region choices.

use super::{Point, Result};
use crate::geometry::{
    CoordSeq, Coordinates as _, GeometryKind, LineSeq, MultiMember, MultiPoint, MultiPolygon,
    Polygon, Shape,
};

/// Coordinate carrier role; point sets have no connecting source path.
#[derive(Clone, Copy)]
pub(super) enum SequenceRole {
    Points,
    Line,
    Ring,
}

/// Edited coordinates and, only when a point set shrinks, surviving original
/// value ordinals. Sparse EMPTY positions remain owned by the source layout.
pub(super) struct EditedSequence {
    pub(super) coordinates: CoordSeq,
    pub(super) point_indices: Option<Vec<usize>>,
}

impl From<CoordSeq> for EditedSequence {
    fn from(coordinates: CoordSeq) -> Self {
        Self {
            coordinates,
            point_indices: None,
        }
    }
}

/// Share one structural publication path across snap and proximity pruning.
/// Ring collapse removes that stored boundary without reselecting its interior.
pub(super) fn map_shape(
    source: &Shape,
    sequence: &impl Fn(&CoordSeq, SequenceRole) -> Result<Option<EditedSequence>>,
    point: &impl Fn(Point) -> Result<Point>,
) -> Result<Shape> {
    let line = |line: &LineSeq| -> Result<LineSeq> {
        LineSeq::try_new(
            sequence(line, SequenceRole::Line)?
                .expect("line editing preserves its two-endpoint carrier")
                .coordinates,
        )
    };
    let polygon = |polygon: &Polygon| {
        polygon.map_rings_collapsing(|ring| {
            Ok(sequence(ring, SequenceRole::Ring)?.map(|edited| edited.coordinates))
        })
    };
    Ok(match source {
        Shape::Point(value) => Shape::Point(point(*value)?),
        Shape::MultiPoint(values) => {
            let edited = sequence(values, SequenceRole::Points)?
                .expect("point-set editing has a coordinate carrier");
            let mut points = edited.coordinates.iter_coords();
            let mut index = 0_usize;
            let mut selection = edited
                .point_indices
                .as_deref()
                .map(|indices| indices.iter().copied().peekable());
            let members = values
                .members()
                .filter_map(|member| match member {
                    MultiMember::Empty => Some(MultiMember::Empty),
                    MultiMember::Value(_) => {
                        let keep = selection.as_mut().is_none_or(|selected| {
                            if selected.peek() == Some(&index) {
                                selected.next();
                                true
                            } else {
                                false
                            }
                        });
                        index = index.wrapping_add(1);
                        keep.then(|| {
                            MultiMember::Value(
                                points
                                    .next()
                                    .expect("one edited coordinate per surviving original point"),
                            )
                        })
                    },
                })
                .collect();
            Shape::MultiPoint(MultiPoint::try_new(values.axes(), members)?)
        },
        Shape::LineString(value) => Shape::LineString(line(value)?),
        Shape::MultiLineString(values) => {
            Shape::MultiLineString(values.try_map_values(values.axes(), line)?)
        },
        Shape::Polygon(value) => polygon(value)?.map_or_else(
            || Shape::typed_empty(GeometryKind::Polygon, value.axes()),
            Shape::Polygon,
        ),
        Shape::MultiPolygon(values) => {
            let members = values
                .members_with_values()
                .map(|member| match member {
                    MultiMember::Empty => Ok(MultiMember::Empty),
                    MultiMember::Value(value) => {
                        Ok(polygon(value)?.map_or(MultiMember::Empty, MultiMember::Value))
                    },
                })
                .collect::<Result<Vec<_>>>()?;
            Shape::MultiPolygon(MultiPolygon::try_new(values.axes(), members)?)
        },
        Shape::GeometryCollection(values) => Shape::GeometryCollection(
            values.try_map_members(|value| map_shape(value, sequence, point))?,
        ),
        Shape::Empty(..) => source.clone(),
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    })
}
