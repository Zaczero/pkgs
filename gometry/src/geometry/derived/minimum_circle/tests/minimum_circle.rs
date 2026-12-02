#[test]
fn minimum_circle_radius_rounds_min_subnormal_support_exactly() {
    let u = f64::from_bits(1);
    let shape = Shape::MultiPoint(
        crate::geometry::MultiPoint::try_new(crate::geometry::CoordinateAxes::XY, vec![
            crate::geometry::MultiMember::Value(Point::new_raw_xy(0.0, 0.0)),
            crate::geometry::MultiMember::Value(Point::new_raw_xy(4.0 * u, 2.0 * u)),
        ])
        .expect("minimum-subnormal pair"),
    );
    assert_eq!(
        crate::geometry::CircleSolution::bounding(&shape)
            .unwrap()
            .radius(1.0)
            .unwrap()
            .to_bits(),
        2,
        "the pair's exact radius sqrt(5)u rounds to 2u"
    );
}

#[test]
fn minimum_circle_maps_nonfinite_source_to_unrepresentable_output() {
    let error = crate::geometry::CircleSolution::bounding(&Shape::Point(Point::new_raw_xy(
        f64::INFINITY,
        0.0,
    )))
    .unwrap_err();
    assert!(matches!(
        error.kind(),
        ErrorKind::Geometry(crate::geometry::GeometryErrorKind::UnrepresentableOutput {
            operation: "minimum_bounding_circle",
            ..
        })
    ));
}

#[rstest::rstest]
#[case::acute_triangle(
    vec![
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(4.0, 0.0),
        Point::new_raw_xy(1.0, 3.0),
    ],
    vec![XY::new(0.0, 0.0), XY::new(4.0, 0.0), XY::new(1.0, 3.0)],
)]
#[case::obtuse_triangle(
    vec![
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(4.0, 0.0),
        Point::new_raw_xy(1.0, 0.5),
    ],
    vec![XY::new(0.0, 0.0), XY::new(4.0, 0.0)],
)]
#[case::collinear(
    vec![
        Point::new_raw_xy(-3.0, -3.0),
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(4.0, 4.0),
        Point::new_raw_xy(1.0, 1.0),
    ],
    vec![XY::new(-3.0, -3.0), XY::new(4.0, 4.0)],
)]
fn minimum_circle_support_matches_independent_boundary_cases(
    #[case] points: Vec<Point>,
    #[case] mut expected: Vec<XY>,
) {
    let circle = smallest_enclosing_circle(&points).unwrap();
    let (support, count) = circle.support_xy(&points);
    let mut actual = support[..count].to_vec();
    actual.sort_unstable_by(|left, right| {
        left.x
            .total_cmp(&right.x)
            .then_with(|| left.y.total_cmp(&right.y))
    });
    expected.sort_unstable_by(|left, right| {
        left.x
            .total_cmp(&right.x)
            .then_with(|| left.y.total_cmp(&right.y))
    });
    assert_eq!(actual, expected);
}

#[test]
fn minimum_circle_work_counters_cover_normal_and_inverse_fixed_shuffle_orders() {
    // Characterize the fixed parabola adversary, not every randomized solve.
    let length = 64;
    let source: Vec<_> = (0..length)
        .map(|index| {
            let x = index as f64;
            Point::new_raw_xy(x, x * x)
        })
        .collect();
    let ordinary_order = shuffle_with_seed(length, 0xD1B5_4A32_D192_ED03);
    let mut ordinary_work = CircleWork::default();
    let ordinary =
        solve_enclosing_circle_order(&source, &ordinary_order, &mut ordinary_work).unwrap();
    let permutation = fixed_shuffle(length);
    let mut inverse_source = vec![Point::new_raw_xy(0.0, 0.0); length];
    for (after, &before) in permutation.iter().enumerate() {
        inverse_source[before] = source[after];
    }
    let mut adversarial_work = CircleWork::default();
    let adversarial =
        solve_enclosing_circle_order(&inverse_source, &permutation, &mut adversarial_work).unwrap();
    assert_eq!(
        ordinary
            .certified_disk(&source)
            .unwrap()
            .radius()
            .unwrap()
            .to_bits(),
        adversarial
            .certified_disk(&inverse_source)
            .unwrap()
            .radius()
            .unwrap()
            .to_bits()
    );
    assert!(ordinary_work.contains > 0);
    assert!(adversarial_work.contains > 0);
    assert!(ordinary_work.contains < length * length / 4);
    assert!(adversarial_work.contains > length * length / 4);
    assert!(ordinary_work.one_supports > 0);
    assert!(ordinary_work.two_supports > 0);
    let three_source = [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(4.0, 0.0),
        Point::new_raw_xy(1.0, 3.0),
    ];
    let mut three_work = CircleWork::default();
    solve_enclosing_circle_order(&three_source, &[0, 1, 2], &mut three_work).unwrap();
    assert!(three_work.three_supports > 0);
}
