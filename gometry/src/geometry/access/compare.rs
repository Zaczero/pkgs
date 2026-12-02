use crate::geometry::types::{ExtendedParts, PolygonRegion, SurfaceRing};
use crate::geometry::{Bounds, Coordinates, GeometryKind, Ordering, Point, Polygon, Shape};
pub(crate) fn compare_shapes(left: &Shape, right: &Shape) -> Ordering {
    shape_sort_rank(left)
        .cmp(&shape_sort_rank(right))
        .then_with(|| match (left, right) {
            (Shape::Point(left), Shape::Point(right)) => compare_points(left, right),
            (Shape::MultiPoint(left), Shape::MultiPoint(right)) => {
                compare_point_slices(left, right)
            },
            (Shape::LineString(left), Shape::LineString(right)) => {
                compare_point_slices(left, right)
            },
            (Shape::MultiLineString(left), Shape::MultiLineString(right)) => {
                compare_nested_point_slices(left, right)
            },
            (Shape::Polygon(left), Shape::Polygon(right)) => compare_polygons(left, right),
            (Shape::MultiPolygon(left), Shape::MultiPolygon(right)) => {
                compare_polygon_slices(left, right)
            },
            (Shape::GeometryCollection(left), Shape::GeometryCollection(right)) => {
                compare_shape_slices(left, right)
            },
            // Same-kind typed empties order by their axes bits so the total
            // order stays deterministic across XY/Z/M/ZM empties.
            (Shape::Empty(_, left), Shape::Empty(_, right)) => left.bits().cmp(&right.bits()),
            (Shape::Extended(left), Shape::Extended(right)) => {
                match (left.parts(), right.parts()) {
                    (ExtendedParts::Coords(left), ExtendedParts::Coords(right)) => {
                        compare_point_slices(left, right)
                    },
                    (ExtendedParts::Members(left), ExtendedParts::Members(right)) => {
                        compare_shape_slices(left, right)
                    },
                    // Equal ranks mean equal kinds, which share one parts layout.
                    (ExtendedParts::Coords(_), ExtendedParts::Members(_))
                    | (ExtendedParts::Members(_), ExtendedParts::Coords(_)) => Ordering::Equal,
                }
            },
            _ => Ordering::Equal,
        })
}

pub(crate) fn shape_sort_rank(shape: &Shape) -> u8 {
    match shape {
        Shape::Point(_) => 0,
        Shape::MultiPoint(_) => 1,
        Shape::LineString(_) => 2,
        Shape::MultiLineString(_) => 3,
        Shape::Polygon(_) => 4,
        Shape::MultiPolygon(_) => 5,
        Shape::GeometryCollection(_) => 6,
        Shape::Empty(GeometryKind::Point, _) => 7,
        Shape::Empty(GeometryKind::Polygon, _) => 8,
        Shape::Empty(GeometryKind::MultiLineString, _) => 9,
        Shape::Empty(GeometryKind::MultiPolygon, _) => 10,
        Shape::Empty(GeometryKind::GeometryCollection, _) => 11,
        Shape::Empty(GeometryKind::MultiPoint, _) => 12,
        Shape::Empty(GeometryKind::LineString, _) => 13,
        // Ranks 14..22 and 22..30: a constant offset of a rank below 8 cannot overflow.
        Shape::Extended(extended) => extended_rank(extended.kind()).wrapping_add(14),
        Shape::Empty(kind @ crate::geometry::extended_kind!(), _) => {
            extended_rank(*kind).wrapping_add(22)
        },
    }
}

/// Position of a curve or surface kind among the eight, in ISO type-code order.
const fn extended_rank(kind: GeometryKind) -> u8 {
    match kind {
        GeometryKind::CompoundCurve => 1,
        GeometryKind::CurvePolygon => 2,
        GeometryKind::MultiCurve => 3,
        GeometryKind::MultiSurface => 4,
        GeometryKind::PolyhedralSurface => 5,
        GeometryKind::Tin => 6,
        GeometryKind::Triangle => 7,
        // Simple kinds never reach here; they share the first curve rank.
        GeometryKind::CircularString
        | GeometryKind::Point
        | GeometryKind::MultiPoint
        | GeometryKind::LineString
        | GeometryKind::MultiLineString
        | GeometryKind::Polygon
        | GeometryKind::MultiPolygon
        | GeometryKind::GeometryCollection => 0,
    }
}

pub(crate) fn compare_shape_slices(left: &[Shape], right: &[Shape]) -> Ordering {
    left.iter()
        .zip(right)
        .map(|(left, right)| compare_shapes(left, right))
        .find(|order| *order != Ordering::Equal)
        .unwrap_or_else(|| left.len().cmp(&right.len()))
}

pub(crate) fn compare_polygon_slices(left: &[Polygon], right: &[Polygon]) -> Ordering {
    left.iter()
        .zip(right)
        .map(|(left, right)| compare_polygons(left, right))
        .find(|order| *order != Ordering::Equal)
        .unwrap_or_else(|| left.len().cmp(&right.len()))
}

pub(crate) fn compare_polygons(left: &Polygon, right: &Polygon) -> Ordering {
    match (&left.region, &right.region) {
        (
            PolygonRegion::Planar {
                shell: left,
                holes: left_holes,
            },
            PolygonRegion::Planar {
                shell: right,
                holes: right_holes,
            },
        ) => compare_point_slices(left, right)
            .then_with(|| compare_nested_point_slices(left_holes, right_holes)),
        (
            PolygonRegion::Surface {
                shell: left,
                holes: left_holes,
            },
            PolygonRegion::Surface {
                shell: right,
                holes: right_holes,
            },
        ) => compare_surface_rings(left, right).then_with(|| {
            left_holes
                .iter()
                .zip(right_holes.iter())
                .map(|(left, right)| compare_surface_rings(left, right))
                .find(|order| *order != Ordering::Equal)
                .unwrap_or_else(|| left_holes.len().cmp(&right_holes.len()))
        }),
        (PolygonRegion::Full, PolygonRegion::Full) => Ordering::Equal,
        (PolygonRegion::Planar { .. }, PolygonRegion::Surface { .. } | PolygonRegion::Full)
        | (PolygonRegion::Surface { .. }, PolygonRegion::Full) => Ordering::Less,
        (PolygonRegion::Surface { .. }, PolygonRegion::Planar { .. })
        | (PolygonRegion::Full, PolygonRegion::Planar { .. } | PolygonRegion::Surface { .. }) => {
            Ordering::Greater
        },
    }
}

/// Coordinate order followed by selected side gives a total boundary order.
fn compare_surface_rings(left: &SurfaceRing, right: &SurfaceRing) -> Ordering {
    compare_point_slices(&left.ring, &right.ring).then_with(|| left.interior.cmp(&right.interior))
}

pub(crate) fn compare_nested_point_slices<T: Coordinates>(left: &[T], right: &[T]) -> Ordering {
    left.iter()
        .zip(right)
        .map(|(left, right)| compare_point_slices(left, right))
        .find(|order| *order != Ordering::Equal)
        .unwrap_or_else(|| left.len().cmp(&right.len()))
}

pub(crate) fn compare_point_slices<A: Coordinates + ?Sized, B: Coordinates + ?Sized>(
    left: &A,
    right: &B,
) -> Ordering {
    // Plain lexicographic order — pointwise, then shorter-first — gives every
    // canonical sort one total comparator.
    std::iter::zip(left.iter_coords(), right.iter_coords())
        .map(|(left, right)| compare_points(&left, &right))
        .find(|order| *order != Ordering::Equal)
        .unwrap_or_else(|| left.coord_count().cmp(&right.coord_count()))
}

pub(crate) fn compare_points(left: &Point, right: &Point) -> Ordering {
    compare_f64(left.x, right.x)
        .then_with(|| compare_f64(left.y, right.y))
        .then_with(|| compare_optional_f64(left.z(), right.z()))
        .then_with(|| compare_optional_f64(left.m(), right.m()))
}

pub(crate) fn compare_optional_f64(left: Option<f64>, right: Option<f64>) -> Ordering {
    match (left, right) {
        (Some(left), Some(right)) => compare_f64(left, right),
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => Ordering::Equal,
    }
}

pub(crate) fn compare_f64(left: f64, right: f64) -> Ordering {
    left.total_cmp(&right)
}

pub(crate) fn bounds_from_iter(bounds: impl IntoIterator<Item = Bounds>) -> Option<Bounds> {
    let mut bounds = bounds.into_iter();
    let mut result = bounds.next()?;
    for item in bounds {
        result.include_bounds(item);
    }
    Some(result)
}
