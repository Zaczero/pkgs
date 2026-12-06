//! Full-world vertical support follows native pixel wrapping on remote copies.

use super::*;

#[rstest::rstest]
#[case::ordinary("global-vertical", 360)]
#[case::duplicated_endpoint("global-vertical-duplicate", 361)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn full_world_vertical_windows_match_independent_native_execution(
    #[case] kind: &str,
    #[case] width: i32,
) {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, kind, false, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        // Inverse preparation preserves arbitrary finite lookup longitudes.
        // +over preserves them at finalization too; forward preparation's
        // angular range check is deliberately not the behavior under test.
        let definition = format!("+proj=vgridshift +grids={path} +multiplier=1 +over");
        let pipeline = literal(&plan, &definition);
        let independent = literal(&plan, &definition);
        pipeline
            .transform_lanes(
                &mut [0.0],
                &mut [0.0],
                Some(&mut [0.0]),
                None,
                ProjDirection::Inverse,
                &plan.execution,
            )
            .unwrap();
        let mut held = request(&plan, &pipeline);
        let degree = 1.0_f64.to_radians();
        let period = f64::from(width) * degree;
        let seam = -std::f64::consts::PI + 3.0 * period;
        let mut wrap_seen = false;
        let mut child_seen = false;
        let mut remote_indices = std::collections::BTreeSet::new();
        let mut probes = 0_usize;
        for (low, high, remote) in [
            (720.25 * degree, 724.75 * degree, true),
            (-724.75 * degree, -720.25 * degree, true),
            (seam - 0.75 * degree, seam + 1.75 * degree, false),
            (361.25 * degree, 362.75 * degree, false),
        ] {
            let mut cells = Vec::new();
            held.visit_stages(ProjDirection::Inverse, |stage| {
                if stage.event() != StageEvent::Kernel
                    || stage
                        .method()
                        .is_none_or(|name| name.to_bytes() != b"vgridshift")
                {
                    return Ok(());
                }
                stage.visit_grid_window(GridPhase::Main, [low, 0.0, high, 0.0], |view| {
                    match view {
                        GridView::Node(node) => {
                            if node.dimensions()[0] == width {
                                assert!((node.longitude_period().unwrap() - period).abs() < 1e-12);
                            }
                        },
                        GridView::Support(support) => {
                            assert_eq!(support.status(), GridSupportStatus::Present);
                            let indices = *support.node_indices();
                            let reported_period = support.longitude_period();
                            if let Some(reported) = reported_period {
                                assert!((reported - period).abs() < 1e-12);
                                wrap_seen |=
                                    indices[0].checked_add(1) == Some(width) && indices[2] == 0;
                                if remote {
                                    remote_indices.insert(indices[0]);
                                }
                            } else {
                                child_seen = true;
                            }
                            cells.push((
                                *support.region(),
                                support.open_axes(),
                                *support.extent(),
                                reported_period,
                                indices[0],
                                f64::from(support.values()[2]),
                                f64::from(support.values()[5]),
                            ));
                        },
                    }
                    Ok(())
                })?;
                Ok(())
            })
            .unwrap();
            assert!(!cells.is_empty());
            // Views have ended before executing on the independent native
            // context. Every nonempty open stratum and every closed boundary
            // must interpolate the reported nodes, including the wrap pair.
            for (region, open, extent, reported_period, ix, left, right) in cells {
                for fraction in [0.25, 0.5, 0.75] {
                    let longitude = region[0] + (region[2] - region[0]) * fraction;
                    if open & 1 != 0 && !(longitude > region[0] && longitude < region[2]) {
                        continue; // no binary64 probe inside this open stratum
                    }
                    let mut pixel = (longitude - extent[0]) * extent[4].recip();
                    if let Some(reported) = reported_period {
                        let count = (reported / extent[4]).round();
                        if longitude < extent[0] {
                            pixel = ((pixel + count) % count + count) % count;
                        } else if longitude > extent[2] {
                            pixel = ((pixel % count) + count) % count;
                        }
                    } else if longitude > extent[2] {
                        pixel = (longitude - std::f64::consts::TAU - extent[0]) * extent[4].recip();
                    } else if longitude < extent[0] {
                        pixel = (longitude + std::f64::consts::TAU - extent[0]) * extent[4].recip();
                    }
                    let weight = pixel - f64::from(ix);
                    assert!(
                        (-1e-10..=1.0 + 1e-10).contains(&weight),
                        "one support region crossed a pixel activation: {region:?}, {pixel}, {ix}",
                    );
                    let expected = left + (right - left) * weight.clamp(0.0, 1.0);
                    let mut z = [0.0];
                    independent
                        .transform_lanes(
                            &mut [longitude],
                            &mut [0.0],
                            Some(&mut z),
                            None,
                            ProjDirection::Inverse,
                            &plan.execution,
                        )
                        .unwrap();
                    assert!(
                        (z[0] + expected).abs() < 1e-7,
                        "{longitude}: {z:?} vs {expected}"
                    );
                    probes = probes.wrapping_add(1);
                }
            }
        }
        assert!(wrap_seen);
        assert!(child_seen);
        assert!(remote_indices.len() >= 5);
        assert!(probes > 10);
    });
}
