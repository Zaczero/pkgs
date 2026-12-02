use super::*;

#[test]
fn point_set_classification_keeps_nested_full_surfaces() {
    use crate::geometry::{CoordinateAxes, MultiMember, MultiPolygon, Polygon};

    let point = Shape::Point(Point::new_raw_xy(1.0, 2.0));
    let full = Shape::Polygon(Polygon::full());
    let collection = Shape::geometry_collection(vec![point.clone(), full]).unwrap();
    assert!(!collection.point_set_only());

    let full_member = MultiPolygon::try_new(CoordinateAxes::XY, vec![
        MultiMember::Empty,
        MultiMember::Value(Polygon::full()),
    ])
    .unwrap();
    let nested =
        Shape::geometry_collection(vec![point.clone(), Shape::MultiPolygon(full_member)]).unwrap();
    assert!(!nested.point_set_only());

    let empty = Shape::geometry_collection(vec![point, Shape::empty_polygon()]).unwrap();
    assert!(empty.point_set_only());
}

#[cfg(test)]
mod unique_points_capacity_tests {
    use super::*;

    #[test]
    fn unique_point_capacity_reserves_both_outputs_without_publishing_values() {
        let capacity = 17;
        let mut seen = HashSet::with_hasher(fast_hash_state());
        let mut unique = Vec::new();
        reserve_unique_points_capacity(capacity, &mut seen, &mut unique);

        assert!(seen.is_empty());
        assert!(unique.is_empty());
        assert!(seen.capacity() >= capacity);
        assert!(unique.capacity() >= capacity);
    }
}
