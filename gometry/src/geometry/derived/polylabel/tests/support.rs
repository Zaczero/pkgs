fn dense_ring_capacity(subdivisions: usize) -> usize {
    subdivisions
        .checked_add(1)
        .and_then(|count| count.checked_mul(2))
        .and_then(|count| count.checked_add(1))
        .expect("dense test-ring coordinate count fits usize")
}

fn dense_reciprocal_polygon(subdivisions: usize) -> Shape {
    let extent = 1.0e162;
    let half_height = 1.0e-162;
    let mut points = Vec::with_capacity(dense_ring_capacity(subdivisions));
    for index in 0..=subdivisions {
        let fraction = index as f64 / subdivisions as f64;
        let x = -extent + 2.0 * extent * fraction;
        points.push(Point::new_raw_xy(x, -half_height));
    }
    for index in (0..=subdivisions).rev() {
        let fraction = index as f64 / subdivisions as f64;
        let x = -extent + 2.0 * extent * fraction;
        points.push(Point::new_raw_xy(x, half_height));
    }
    points.push(points[0]);
    Shape::Polygon(Polygon::new(
        Ring::from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
        Vec::new(),
    ))
}
