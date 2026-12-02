use super::*;

#[test]
fn scalar_and_packed_snap_actual_half_away_slots() {
    let inputs = [
        (-1.5_f64).next_down(),
        -1.5,
        (-1.5_f64).next_up(),
        1.5_f64.next_down(),
        1.5,
        1.5_f64.next_up(),
        -0.0,
        0.0,
        2.625,
    ];
    for (origin, expected) in [
        (0.0, [-2.0, -2.0, -1.0, 1.0, 2.0, 2.0, -0.0, 0.0, 3.0]),
        (-1.0, [-2.0, -2.0, -1.0, 1.0, 2.0, 2.0, -0.0, 0.0, 3.0]),
    ] {
        let axis = AffineSnapAxis::new(origin, 1.0);
        let output = snap_column_simd(&inputs, origin, 1.0).unwrap();
        for ((&input, &packed), expected) in inputs.iter().zip(output.iter()).zip(expected) {
            assert_eq!(axis.snap(input).unwrap().to_bits(), f64::to_bits(expected));
            assert_eq!(packed.to_bits(), f64::to_bits(expected));
        }
    }
}

#[test]
fn tiny_steps_and_large_slots_have_finite_images() {
    let tiny = f64::from_bits(1);
    let cases = [
        (0.0, 2.0 * tiny, tiny, 2.0 * tiny),
        (0.0, 2.0 * tiny, -tiny, -2.0 * tiny),
        (0.0, tiny, f64::MAX, f64::MAX),
        (-f64::MAX, tiny, f64::MAX, f64::MAX),
        (
            f64::from_bits(0xFFCC_0000_0000_0000),
            f64::from_bits(0x7812_0000_0000_0000),
            f64::from_bits(0x7FEF_FFFF_FFFF_FFFE),
            f64::from_bits(0x7FEF_FFFF_FFFF_FFFE),
        ),
    ];
    for (origin, step, input, expected) in cases {
        let input = [input; 11];
        let output = snap_column_simd(&input, origin, step).unwrap();
        assert!(output.iter().all(|x| x.to_bits() == expected.to_bits()));
        assert_eq!(
            AffineSnapAxis::new(origin, step)
                .snap(input[0])
                .unwrap()
                .to_bits(),
            expected.to_bits()
        );
    }
    assert!(matches!(
        AffineSnapAxis::new(f64::MAX * 0.5, f64::MAX)
            .snap(f64::MAX)
            .unwrap_err()
            .kind(),
        ErrorKind::Geometry(GeometryErrorKind::UnrepresentableGridCoordinate)
    ));
}

#[test]
fn packed_filter_agrees_with_exact_owner_on_mixed_lanes() {
    for (origin, step) in [
        (0., 0.1),
        (-1.0, 1.0),
        (0.013, 0.3),
        (1e100, 1e90),
        (-1e300, 0.7),
    ] {
        let input = (0..257)
            .map(|i| {
                let value = f64::from(i) - 128.;
                origin + value * step * 0.5
            })
            .collect::<Vec<_>>();
        let axis = AffineSnapAxis::new(origin, step);
        let output = snap_column_simd(&input, origin, step).unwrap();
        for (&x, &packed) in input.iter().zip(output.iter()) {
            let expected = axis.snap_exact(x).unwrap().to_bits();
            assert_eq!(packed.to_bits(), expected);
            assert_eq!(axis.snap(x).unwrap().to_bits(), expected);
        }
    }
}

#[test]
fn once_rounded_images_match_independent_dyadic_oracle() {
    // Python Fraction on the exact bit patterns, then one nearest-even conversion.
    for (origin, step, input, result) in [
        (
            0x3F8A_9FBE_76C8_B439,
            0x3FF1_9999_9999_999A,
            0xC067_EF0B_9E50_CE48,
            0xC067_EC62_4DD2_F1AB,
        ),
        (
            0x403F_B645_A1CA_C083,
            0x3FF1_9999_9999_999A,
            0x405A_87C0_3AF0_93F0,
            0x405A_A0C4_9BA5_E354,
        ),
        (
            0xBFE7_0A3D_70A3_D70A,
            0x3F9E_B851_EB85_1EB8,
            0x4081_F5DE_4976_19A0,
            0x4081_F5EB_851E_B852,
        ),
        (
            0x3FD9_9999_9999_999A,
            0x3FB9_9999_9999_999A,
            0xC081_AB1D_F908_3C69,
            0xC081_AB33_3333_3333,
        ),
    ] {
        let origin = f64::from_bits(origin);
        let step = f64::from_bits(step);
        let input = f64::from_bits(input);
        assert_eq!(
            AffineSnapAxis::new(origin, step)
                .snap(input)
                .unwrap()
                .to_bits(),
            result
        );
        let output = snap_column_simd(&[input; 17], origin, step).unwrap();
        assert!(output.iter().all(|x| x.to_bits() == result));
    }
}

#[test]
fn binary_column_proof_matches_exact_at_scale_and_wall_boundaries() {
    for step in [f64::MIN_POSITIVE, 0.25, 1.0, MAX_BINARY_STEP] {
        for origin in [0.0, -0.0, step * 0.5, -step * 3.0] {
            let axis = AffineSnapAxis::new(origin, step);
            let mut input = vec![
                -0.0,
                0.0,
                f64::from_bits(1),
                -f64::from_bits(1),
                f64::MAX,
                -f64::MAX,
                INTEGER_QUOTIENT * step,
                -(INTEGER_QUOTIENT * step),
            ];
            for slot in [-3.5, -0.5, 0.5, 3.5] {
                let wall = origin + slot * step;
                input.extend([wall.next_down(), wall, wall.next_up()]);
            }
            input.push(0.0); // scalar tail
            let snapped = snap_column_simd(&input, origin, step).unwrap();
            for (&x, &result) in input.iter().zip(snapped.iter()) {
                assert_eq!(result.to_bits(), axis.snap_exact(x).unwrap().to_bits());
            }
        }
    }
    for step in [f64::MIN_POSITIVE.next_down(), 0.375, MAX_BINARY_STEP * 2.0] {
        assert!(binary_reciprocal(step).is_none());
    }
}

#[test]
fn general_shifted_portable_publication_matches_exact() {
    let axis = AffineSnapAxis::new(0.013, 0.3);
    let input: Vec<_> = (-32..37)
        .map(|i| axis.origin + f64::from(i) * 0.15)
        .collect();
    let mut portable = vec![0.0; input.len()];
    snap_portable::<false, false>(&input, &mut portable, axis, 0.0).unwrap();
    let dispatched = snap_column_simd(&input, axis.origin, axis.size).unwrap();
    for ((&x, portable), &dispatched) in input.iter().zip(portable).zip(dispatched.iter()) {
        let expected = axis.snap_exact(x).unwrap().to_bits();
        assert_eq!(portable.to_bits(), expected);
        assert_eq!(dispatched.to_bits(), expected);
    }
}

#[test]
fn rounded_half_wall_residuals_choose_the_actual_side() {
    let tiny = f64::from_bits(1);
    let input = [-tiny, 0.0, tiny].repeat(4);
    for (origin, expected) in [
        (0.125, [-0.125, -0.125, 0.125]),
        (-0.125, [-0.125, 0.125, 0.125]),
    ] {
        let result = snap_column_simd(&input, origin, 0.25).unwrap();
        assert_eq!(&*result, &expected.repeat(4));
    }

    // A single rounded division can also nominate a half that is not a tie.
    let step = 0.3;
    let inputs: Vec<_> = [-5.5, -0.5, 0.5, 5.5, 3_000_000_000_000_000.5]
        .into_iter()
        .flat_map(|q| {
            let wall: f64 = step * q;
            [wall.next_down(), wall, wall.next_up()]
        })
        .collect();
    let axis = AffineSnapAxis::new(0.0, step);
    let result = snap_column_simd(&inputs, 0.0, step).unwrap();
    for (&x, &value) in inputs.iter().zip(result.iter()) {
        assert_eq!(value.to_bits(), axis.snap_exact(x).unwrap().to_bits());
    }
}
