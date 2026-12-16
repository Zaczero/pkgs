#[test]
fn rational_area_accumulator_rounds_selected_fraction_once() {
    let exact = |value| ExactDyadic::from_f64(value);
    let mut area = ExactRationalArea::new();
    area.add_homogeneous_cross(&[exact(0.0), exact(0.0), exact(1.0)], &[
        exact(1.0),
        exact(0.0),
        exact(1.0),
    ])
    .expect("first edge");
    area.add_homogeneous_cross(&[exact(1.0), exact(0.0), exact(1.0)], &[
        exact(0.0),
        exact(1.0),
        exact(1.0),
    ])
    .expect("second edge");
    area.add_homogeneous_cross(&[exact(0.0), exact(1.0), exact(1.0)], &[
        exact(0.0),
        exact(0.0),
        exact(1.0),
    ])
    .expect("third edge");
    assert_eq!(area.round_abs_half_scaled(1.0).expect("rounded area"), 0.5);

    let mut rational = ExactRationalArea::new();
    rational
        .add_fraction(exact(1.0), exact(3.0))
        .expect("third");
    rational
        .add_fraction(exact(1.0), exact(6.0))
        .expect("sixth");
    assert_eq!(
        rational
            .round_abs_half_scaled(1.0)
            .expect("rounded rational"),
        0.25
    );
}

#[test]
fn rational_area_enclosure_certifies_or_replays_at_a_rounding_boundary() {
    let exact = ExactDyadic::from_f64;
    let area =
        ExactRationalArea::measure(2.0, |sum| sum.add_fraction(exact(-14.0), exact(3.0))).unwrap();
    assert_eq!(area, (7.0 / 3.0) * 4.0);

    // The first two terms put half the sum exactly halfway between
    // 1 and its successor. A perturbation below grid resolution decides it.
    let area = ExactRationalArea::measure(1.0, |sum| {
        sum.add_fraction(exact(2.0), exact(1.0))?;
        sum.add_fraction(exact(f64::EPSILON), exact(1.0))?;
        sum.add_fraction(ExactDyadic::try_from_u128(false, 1, -150)?, exact(3.0))
    })
    .unwrap();
    assert_eq!(area, 1.0_f64.next_up());
}
