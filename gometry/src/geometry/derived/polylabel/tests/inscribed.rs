use crate::geometry::constructive::metric_disk::DiskAccuracy;
use crate::geometry::derived::circle::{
    inscribed_candidate_is_contained, planar_inscribed_test_value,
};

#[test]
fn zero_radius_boundary_point_uses_closed_membership() {
    let low = 1.0_f64;
    let high = low.next_up();
    let source = Shape::Polygon(Polygon::new(
        Ring::from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(0.0, low),
                Point::new_raw_xy(2.0, low),
                Point::new_raw_xy(2.0, high),
                Point::new_raw_xy(0.0, high),
                Point::new_raw_xy(0.0, low),
            ])
            .unwrap(),
        )
        .unwrap(),
        Vec::new(),
    ));
    // No binary64 Y coordinate lies strictly between these positive-area edges.
    let (circle, context) = planar_inscribed_test_value(&source, Some(high - low));
    assert_eq!(circle.radius(&context.metric), 0.0);
    let Shape::Point(point) = circle.geometry(&context, DiskAccuracy::Circle).unwrap() else {
        panic!("a zero-radius retained circle emits its actual center");
    };
    assert!(source.covers_point(point));
    assert!(!source.contains_point(point));
}

#[test]
fn numerical_inscribed_circle_realization_stays_inside_its_retained_disk() {
    let source = crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap();
    let (circle, context) = planar_inscribed_test_value(&source, None);
    assert_eq!(circle.center(), Some(Point::new_raw_xy(0.5, 0.5)));
    assert_eq!(circle.radius(&context.metric), 0.5);
    let geometry = circle.geometry(&context, DiskAccuracy::Circle).unwrap();
    assert!(matches!(geometry, Shape::Polygon(_)));
    assert!(source.covers(&geometry).unwrap());
    assert!(
        inscribed_candidate_is_contained(
            Point::new_raw_xy(0.5, 0.5),
            &Rational::from_f64(0.25),
            &geometry,
        )
        .unwrap()
    );
}

#[test]
fn inscribed_circle_realizations_reuse_one_numerical_solution() {
    let source =
        crate::io::parse_wkt("MULTIPOLYGON(((0 0,2 0,2 4,0 4,0 0)),((2 0,4 0,4 4,2 4,2 0)))")
            .unwrap();
    overlay::reset_partition_calls();
    let (circle, context) = planar_inscribed_test_value(&source, Some(0.1));
    let first = circle.geometry(&context, DiskAccuracy::Circle).unwrap();
    let second = circle
        .geometry(&context, DiskAccuracy::Absolute(0.0001))
        .unwrap();
    assert!(circle.radius(&context.metric) > 0.0);
    assert!(circle.center().is_some());
    assert_eq!(overlay::partition_calls(), 1);
    assert!(source.covers(&first).unwrap());
    assert!(source.covers(&second).unwrap());
}
