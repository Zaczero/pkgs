#[test]
fn dense_area_matches_exact_products_for_ordinary_and_degenerate_rings() {
    use crate::geometry::numerics::product::exact_power_of_two;

    type RingVisitor<'a> = dyn FnMut(&[f64], &[f64], bool) + 'a;
    let radial = |count: usize, radius: f64, phase: f64| {
        let mut xs = Vec::with_capacity(count + 1);
        let mut ys = Vec::with_capacity(count + 1);
        let count_f64 = f64::from(u32::try_from(count).expect("ring size fits u32"));
        for index in 0..count {
            let index_f64 = f64::from(u32::try_from(index).expect("index fits u32"));
            let angle = phase + 2.0 * std::f64::consts::PI * index_f64 / count_f64;
            let radius =
                radius * (1.0 + 0.07 * (5.0 * angle + 0.2).sin() + 0.025 * (13.0 * angle).cos());
            xs.push(radius * angle.cos());
            ys.push(radius * angle.sin());
        }
        xs.push(*xs.first().expect("radial ring has vertices"));
        ys.push(*ys.first().expect("radial ring has vertices"));
        (xs, ys)
    };
    // Both sizes exercise a block merge and tail. Native retains the 4096-edge
    // accuracy workload; Miri need not interpret that entire exact oracle.
    let shell_size = if cfg!(miri) { 274 } else { 4096 };
    let (shell_xs, shell_ys) = radial(shell_size, 100.0, 0.0);
    let (hole_xs, hole_ys) = radial(257, 15.0, 0.17);
    let passes = std::cell::Cell::new(0_u8);
    let rings = |visit: &mut RingVisitor<'_>| {
        passes.set(passes.get().wrapping_add(1));
        visit(&shell_xs, &shell_ys, false);
        visit(&hole_xs, &hole_ys, true);
    };
    let area = polygon_area_measure_with(rings);
    // Dense sampling alone must not trigger the original-coordinate exact replay.
    assert_eq!(passes.get(), 2);
    approx::assert_relative_eq!(
        area,
        exact_polygon_area_measure_with(rings),
        max_relative = 64.0 * f64::EPSILON
    );

    let mut seed = 0x1B74_6C2D_950F_A813_u64;
    let mut coordinate = || {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        f64::from(u32::try_from(seed >> 32).expect("upper word fits u32") % 257) - 128.0
    };
    for ring_index in 0..16 {
        let mut xs = Vec::with_capacity(65);
        let mut ys = Vec::with_capacity(65);
        for vertex in 0..64 {
            xs.push(500_000.0 + coordinate());
            ys.push(if ring_index % 3 == 0 {
                5_200_000.0 + f64::from(u32::try_from(vertex).expect("64 vertices fit u32"))
            } else {
                5_200_000.0 + coordinate()
            });
        }
        if ring_index % 4 == 0 {
            let duplicate_x = *xs.get(7).expect("64 generated vertices");
            let duplicate_y = *ys.get(7).expect("64 generated vertices");
            *xs.get_mut(8).expect("64 generated vertices") = duplicate_x;
            *ys.get_mut(8).expect("64 generated vertices") = duplicate_y;
        }
        xs.push(*xs.first().expect("64 generated vertices"));
        ys.push(*ys.first().expect("64 generated vertices"));
        assert_area_matches_exact_sum(&[(&xs, &ys, false)]);
    }

    let sliver_xs = [
        19.343_75,
        -30.765_625,
        -18.265_625,
        0.140_625,
        -3.109_375,
        30.359_375,
        19.343_75,
    ];
    let sliver_ys = [
        59.031_25,
        -91.296_875,
        -53.796_875,
        1.421_875_000_000_000_4,
        -8.328_125,
        92.078_125,
        59.031_25,
    ];
    assert_area_matches_exact_sum(&[(&sliver_xs, &sliver_ys, false)]);

    let (lo, hi) = (exact_power_of_two(-60), 1.0 - exact_power_of_two(-53));
    let shell_xs = [0.0, 1.0, 1.0, 0.5, 0.0, 0.0];
    let shell_ys = [0.0, 0.0, 1.0, 1.0 + exact_power_of_two(-52), 1.0, 0.0];
    let hole_xs = [0.0, 0.0, 1.0, 1.0, 0.0];
    let hole_ys = [0.0, 1.0, 1.0, 0.0, 0.0];
    let thin_hole_xs = [lo, lo, hi, hi, lo];
    let thin_hole_ys = [lo, hi, hi, lo, lo];
    assert_area_matches_exact_sum(&[(&shell_xs, &shell_ys, false), (&hole_xs, &hole_ys, true)]);
    assert_area_matches_exact_sum(&[
        (
            &[0.0, 1.0, 1.0, 0.0, 0.0],
            &[0.0, 0.0, 1.0, 1.0, 0.0],
            false,
        ),
        (&thin_hole_xs, &thin_hole_ys, true),
    ]);
}
