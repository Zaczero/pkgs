use super::*;

#[test]
fn raw_computed_shape_publication_subdivides_the_generated_line() {
    let source = Shape::LineString(
        LineSeq::try_new(
            crate::geometry::CoordSeq::try_from_points(&[
                Point::new_raw_xy(10.0, 20.0),
                Point::new_raw_xy(260.0, 40.0),
            ])
            .unwrap(),
        )
        .unwrap(),
    );
    let output =
        publish_raw_computed_shape(&source, GeographicFrame::crs84(), "computed_line").unwrap();
    let Shape::LineString(line) = output else {
        panic!("computed line remains lineal");
    };
    let points = line.as_coords().iter().collect::<Vec<_>>();
    assert_eq!(points, [
        Point::new_raw_xy(10.0, 20.0),
        Point::new_raw_xy(135.0, 30.0),
        Point::new_raw_xy(-100.0, 40.0),
    ]);
}
