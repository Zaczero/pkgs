//! Native producer controls, using actual readers and separately executed maps.

use std::ffi::CString;

use pyo3::prelude::*;
use pyo3::types::PyTuple;

use super::*;
use crate::crs::{OwnedPj, ProjContext, ProjDirection, TransformOptions, runtime_state_snapshot};

mod network;
mod policy;
mod stages;
mod vertical;

fn fixtures<'py>(
    py: Python<'py>,
    kind: &str,
    missing: bool,
    parent_missing: bool,
    shift: f64,
) -> (Bound<'py, PyAny>, String) {
    let source = CString::new(include_str!("grid_fixture.py")).unwrap();
    let module = PyModule::from_code(
        py,
        &source,
        c"<grid-request-fixture>",
        c"grid_request_fixture",
    )
    .expect("native reader fixture module");
    let result = module
        .getattr("build")
        .unwrap()
        .call1((kind, missing, parent_missing, shift))
        .unwrap()
        .cast_into::<PyTuple>()
        .unwrap();
    let owner = result.get_item(0).unwrap();
    let path = result.get_item(1).unwrap().extract().unwrap();
    (owner, path)
}

fn literal(plan: &TransformPlan, definition: &str) -> ProjPipeline {
    literal_configured(plan, definition, |_| {})
}

fn literal_configured(
    plan: &TransformPlan,
    definition: &str,
    configure: impl FnOnce(&ProjContext),
) -> ProjPipeline {
    let context = ProjContext::new_with_state(plan.runtime_state()).unwrap();
    configure(&context);
    let definition = CString::new(definition).unwrap();
    // SAFETY: the definition and thread-bound context are live; a non-null
    // return transfers exactly one PJ owner into this fixture's pipeline.
    let transform = unsafe {
        OwnedPj::try_from_owned(proj_sys::proj_create(context.as_ptr(), definition.as_ptr()))
    }
    .expect("actual native fixture operation");
    ProjPipeline { transform, context }
}

fn grid_map(path: &str, method: &str, inverse: bool, affine: bool) -> String {
    format!(
        "+proj=pipeline {} +step +proj=unitconvert +xy_in=deg +xy_out=rad \
         +step {} +proj={method} +grids={path} +step +proj=unitconvert +xy_in=rad +xy_out=deg",
        if affine {
            "+step +proj=affine +s11=1 +s12=1 +s21=-1 +s22=1 +xoff=-4"
        } else {
            ""
        },
        if inverse { "+inv" } else { "" },
    )
}

fn request<'a>(plan: &'a TransformPlan, pipeline: &'a ProjPipeline) -> TransformRequest<'a> {
    TransformRequest {
        backend: RequestBackend::Native {
            plan,
            pipeline: RequestPipeline::Exclusive(pipeline),
        },
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn held_cache_request_executes_records_z_and_releases_after_failure() {
    let mut plan = TransformPlan::new("OGC:CRS84", "EPSG:32631").unwrap();
    // Exercise the real native-cache owner even if an in-core UTM kernel is
    // adopted later. This is the same configured CRS operation, not a test map.
    plan.operation = TransformOperation::Proj {
        source: "OGC:CRS84".into(),
        target: "EPSG:32631".into(),
        options: TransformOptions::default(),
    };
    plan.with_request(|mut held| {
        let policy = held.selection_policy_receipt();
        assert!(!policy.effective_filter);
        let trace = held.execute_observed(&mut [3.0], &mut [0.0], crate::Zt::None)?;
        assert!(!trace.stages().is_empty());
        let mut x = [3.0];
        let mut y = [0.0];
        held.execute(&mut x, &mut y, crate::Zt::None)?;
        approx::assert_abs_diff_eq!(x[0], 500_000.0, epsilon = 1e-7);
        approx::assert_abs_diff_eq!(y[0], 0.0, epsilon = 1e-7);
        assert_eq!(held.transform_geometry_z(3.0, 0.0, 17.0)?, 17.0);
        assert_eq!(policy, held.selection_policy_receipt());
        Ok(())
    })
    .unwrap();
    assert!(
        plan.with_request(|mut held| { held.execute(&mut [0.0], &mut [100.0], crate::Zt::None) })
            .is_err()
    );
    plan.with_request(|mut held| held.execute(&mut [3.0], &mut [0.0], crate::Zt::None))
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn shared_native_owner_does_not_erase_actual_default_source_preparation() {
    use crate::crs::frame::{Frame, GeometryTransformFrame};
    use crate::geometry::space::Space;

    let state = runtime_state_snapshot().unwrap();
    let target = "+proj=laea +lat_0=10 +lon_0=10 +datum=WGS84 +units=m +type=crs";
    let options = TransformOptions {
        force_over: true,
        ..Default::default()
    };
    let plain = TransformPlan::new_with_options_at(
        "OGC:CRS84",
        target,
        options.clone(),
        Arc::clone(&state),
    )
    .unwrap();
    let source = Space::planar(Frame::Crs("OGC:CRS84".into()));
    let (frame, _) = GeometryTransformFrame::for_spaces_at(
        &source,
        Space::planar(Frame::Crs(target.into())),
        options,
        state,
    )
    .unwrap();
    let geometry = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
    assert_eq!(plain.source_domain, geometry.source_domain);
    assert!(plain.default_proj_source_frame().is_none());
    assert!(geometry.default_proj_source_frame().is_some());
    TransformPlan::with_requests(&[&plain, &geometry], |mut held| {
        let (
            RequestBackend::Native {
                pipeline: first, ..
            },
            RequestBackend::Native {
                pipeline: second, ..
            },
        ) = (&held[0].backend, &held[1].backend)
        else {
            panic!("the real authored LAEA pair must use native execution");
        };
        assert!(
            first.shares_owner(*second),
            "both preparations must retain the same actual PJ"
        );
        assert!(!held[0].shares_native_xy_executor(&held[1]));
        // Geometry deliberately admits one exterior ULP for angular metadata
        // roundtrips. Native preparation permits a larger pole collar.
        let exterior_neighbor = 90.0_f64.next_up();
        held[1].execute(&mut [10.0], &mut [exterior_neighbor], crate::Zt::None)?;
        let latitude = exterior_neighbor.next_up();
        let mut plain_x = [10.0];
        let mut plain_y = [latitude];
        held[0].execute(&mut plain_x, &mut plain_y, crate::Zt::None)?;
        assert!(plain_x[0].is_finite() && plain_y[0].is_finite());
        let mut geometry_x = [10.0];
        let mut geometry_y = [latitude];
        let failure = held[1]
            .execute(&mut geometry_x, &mut geometry_y, crate::Zt::None)
            .unwrap_err();
        assert_eq!(failure.coordinate, Some(0));
        assert!(matches!(
            failure.error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
        ));
        assert_eq!(geometry_x, [10.0]);
        assert_eq!(geometry_y, [latitude]);
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn joint_cache_requests_keep_distinct_maps_and_reuse_equal_native_keys() {
    let mut first = TransformPlan::new("OGC:CRS84", "EPSG:32631").unwrap();
    first.operation = TransformOperation::Proj {
        source: "OGC:CRS84".into(),
        target: "EPSG:32631".into(),
        options: TransformOptions::default(),
    };
    let mut second = TransformPlan::new("OGC:CRS84", "EPSG:32632").unwrap();
    second.operation = TransformOperation::Proj {
        source: "OGC:CRS84".into(),
        target: "EPSG:32632".into(),
        options: TransformOptions::default(),
    };
    let repeated = first.for_invocation();
    TransformPlan::with_requests(&[&first, &second, &repeated], |mut held| {
        let pointers = held
            .iter()
            .map(|request| match request.backend {
                RequestBackend::Native { pipeline, .. } => pipeline.borrow().transform.as_ptr(),
                RequestBackend::Local(_) => panic!("the control requires native cache entries"),
            })
            .collect::<Vec<_>>();
        assert_eq!(pointers[0], pointers[2], "equal native keys share one PJ");
        assert_ne!(
            pointers[0], pointers[1],
            "different operations retain their PJ"
        );
        // Each zone maps its own central meridian to 500 km. Substituting the
        // first operation for the second does not preserve this result.
        for (index, longitude) in [(0, 3.0), (1, 9.0), (2, 3.0)] {
            let mut x = [longitude];
            let mut y = [0.0];
            held[index].execute(&mut x, &mut y, crate::Zt::None)?;
            approx::assert_abs_diff_eq!(x[0], 500_000.0, epsilon = 1e-7);
            approx::assert_abs_diff_eq!(y[0], 0.0, epsilon = 1e-7);
        }
        assert_eq!(held[0].transform_geometry_z(3.0, 0.0, 23.0)?, 23.0);
        assert_eq!(held[1].transform_geometry_z(9.0, 0.0, 47.0)?, 47.0);
        Ok(())
    })
    .unwrap();
    first
        .with_request(|mut held| held.execute(&mut [3.0], &mut [0.0], crate::Zt::None))
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn joint_same_key_request_cannot_reenter_a_native_reader_visit() {
    let mut plan = TransformPlan::new("OGC:CRS84", "EPSG:32631").unwrap();
    plan.operation = TransformOperation::Proj {
        source: "OGC:CRS84".into(),
        target: "EPSG:32631".into(),
        options: TransformOptions::default(),
    };
    let repeated = plan.for_invocation();
    TransformPlan::with_requests(&[&plan, &repeated], |mut held| {
        let (first, second) = held.split_at_mut(1);
        let mut visited = false;
        first[0].visit_stages(ProjDirection::Forward, |_| {
            visited = true;
            let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                second[0].execute(&mut [3.0], &mut [0.0], crate::Zt::None)
            }))
            .expect_err("the other request cannot execute while a same-PJ reader is live");
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .expect("RefCell reports the conflicting native borrow");
            assert!(message.contains("already borrowed"), "{message}");
            Ok(())
        })?;
        assert!(visited, "the control must reach an actual native visit");
        second[0].execute(&mut [3.0], &mut [0.0], crate::Zt::None)?;
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn joint_cache_request_panic_releases_all_operation_loans() {
    let mut plan = TransformPlan::new("OGC:CRS84", "EPSG:32631").unwrap();
    plan.operation = TransformOperation::Proj {
        source: "OGC:CRS84".into(),
        target: "EPSG:32631".into(),
        options: TransformOptions::default(),
    };
    let repeated = plan.for_invocation();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        TransformPlan::with_requests(
            &[&plan, &repeated],
            |mut held| -> Result<(), TransformFailure> {
                held[0].execute(&mut [3.0], &mut [0.0], crate::Zt::None)?;
                panic!("stop joint geometry staging");
            },
        )
    }))
    .expect_err("the callback panic must propagate after cache restoration");
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"stop joint geometry staging")
    );
    TransformPlan::with_requests(&[&repeated, &plan], |mut held| {
        held[0].execute(&mut [3.0], &mut [0.0], crate::Zt::None)?;
        held[1].execute(&mut [3.0], &mut [0.0], crate::Zt::None)?;
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn by_value_request_shares_xy_and_original_z_callbacks() {
    let mut plan = TransformPlan::new("OGC:CRS84", "EPSG:32631").unwrap();
    plan.operation = TransformOperation::Proj {
        source: "OGC:CRS84".into(),
        target: "EPSG:32631".into(),
        options: TransformOptions::default(),
    };
    plan.with_request(|held| {
        let held = std::cell::RefCell::new(held);
        let policy = held.borrow().selection_policy_receipt();
        let xy = |x: &mut [f64], y: &mut [f64]| held.borrow_mut().execute(x, y, crate::Zt::None);
        let original_z = |x, y, z| held.borrow_mut().transform_geometry_z(x, y, z);
        let mut x = [3.0];
        let mut y = [0.0];
        xy(&mut x, &mut y)?;
        approx::assert_abs_diff_eq!(x[0], 500_000.0, epsilon = 1e-7);
        assert_eq!(original_z(3.0, 0.0, 23.0)?, 23.0);
        xy(&mut [3.0], &mut [0.0])?;
        assert_eq!(policy, held.borrow().selection_policy_receipt());
        Ok(())
    })
    .unwrap();
}

#[rstest::rstest]
#[case::generic("gridshift")]
#[case::horizontal("hgridshift")]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn selected_child_nodata_is_visible_inside_a_valid_outer_window(#[case] method: &str) {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "horizontal", true, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let pipeline = literal(&plan, &grid_map(&path, method, false, true));
        let mut held = request(&plan, &pipeline);
        // The affine prefix sends this original point well outside the child.
        held.execute(&mut [2.1], &mut [2.1], crate::Zt::None)
            .unwrap();
        let s = (1.0_f64 / 4096.0).to_radians();
        let mut missing_regions = Vec::new();
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage
                .method()
                .is_some_and(|name| name.to_bytes() == method.as_bytes())
                && stage.event() == StageEvent::Kernel
            {
                assert_eq!(
                    stage.visit_grid_window(
                        GridPhase::Main,
                        [-3.0 * s, -3.0 * s, 3.0 * s, 3.0 * s],
                        |view| {
                            if let GridView::Support(support) = view
                                && support.status() == GridSupportStatus::MissingSamples
                            {
                                missing_regions.push(*support.region());
                            }
                            Ok(())
                        }
                    )?,
                    InspectionOutcome::Complete
                );
                // Four exact image windows cover the same outer rectangle
                // minus a [-2s,2s]^2 hole. No emitted Shape or second noder is
                // used to decide membership in the native stencil domain.
                for window in [
                    [-3.0 * s, 2.0 * s, 3.0 * s, 3.0 * s],
                    [-3.0 * s, -3.0 * s, 3.0 * s, -2.0 * s],
                    [-3.0 * s, -2.0 * s, -2.0 * s, 2.0 * s],
                    [2.0 * s, -2.0 * s, 3.0 * s, 2.0 * s],
                ] {
                    stage.visit_grid_window(GridPhase::Main, window, |view| {
                        if let GridView::Support(support) = view {
                            assert_eq!(support.status(), GridSupportStatus::Present);
                        }
                        Ok(())
                    })?;
                }
            }
            Ok(())
        })
        .unwrap();
        assert!(
            !missing_regions.is_empty(),
            "boundary success must not hide interior nodata"
        );
        // A source hole whose stage image contains [-2s,2s]^2 removes every
        // missing support cell; testing only source-coordinate boxes would not.
        assert!(missing_regions.iter().all(|r| {
            r[0] >= -2.0 * s && r[1] >= -2.0 * s && r[2] <= 2.0 * s && r[3] <= 2.0 * s
        }));
        held.execute_observed(&mut [2.0], &mut [2.0], crate::Zt::None)
            .unwrap_err();
        let reused = held
            .execute_observed(&mut [2.1], &mut [2.1], crate::Zt::None)
            .unwrap();
        assert!(reused.horizontal_stages().any(|site| site.event == 3));
    });
}

#[rstest::rstest]
#[case::generic("gridshift")]
#[case::horizontal("hgridshift")]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn inverse_reselects_child_before_parent_interpolation_fails(#[case] method: &str) {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "horizontal", false, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let inverse = literal(&plan, &grid_map(&path, method, true, false));
        let forward = literal(&plan, &grid_map(&path, method, false, false));
        let shift = 1.0_f64 / 4096.0;
        let extent = 4.0 * shift;
        let target = extent + shift / 2.0;
        let expected = (extent - shift / 2.0 - shift / 2.0) / (1.0 - 1.0 / 8.0);
        let mut x = [target];
        let mut y = [0.0];
        request(&plan, &inverse)
            .execute(&mut x, &mut y, crate::Zt::None)
            .unwrap();
        approx::assert_abs_diff_eq!(x[0], expected, epsilon = 1e-10);
        assert!(
            x[0] < extent,
            "the inverse entered the child from its parent"
        );
        // Execute forward independently; a composed inverse/forward identity
        // could be optimized away and would not exercise the inverse defect.
        request(&plan, &forward)
            .execute(&mut x, &mut y, crate::Zt::None)
            .unwrap();
        approx::assert_abs_diff_eq!(x[0], target, epsilon = 1e-10);
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn selected_child_masks_parent_missing_support_and_cache_hits_keep_lookup_events() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "horizontal", false, true, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let pipeline = literal(&plan, &grid_map(&path, "gridshift", false, false));
        let mut held = request(&plan, &pipeline);
        let s = (1.0_f64 / 4096.0).to_radians();
        let first = held
            .execute_observed(&mut [0.0], &mut [0.0], crate::Zt::None)
            .unwrap();
        let second = held
            .execute_observed(&mut [0.0], &mut [0.0], crate::Zt::None)
            .unwrap();
        for trace in [&first, &second] {
            assert!(trace.stages().iter().any(|event| {
                event.event == 3
                    && event
                        .method
                        .as_ref()
                        .is_some_and(|name| name == "gridshift")
            }));
        }
        let mut supports = 0;
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Kernel
                && stage
                    .method()
                    .is_some_and(|method| method.to_bytes() == b"gridshift")
            {
                stage.visit_grid_window(GridPhase::Main, [-s, -s, s, s], |view| {
                    if let GridView::Support(support) = view {
                        assert_eq!(
                            support.status(),
                            GridSupportStatus::Present,
                            "selected child masks the parent's nodata"
                        );
                        supports += 1;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })
        .unwrap();
        assert!(supports > 0);
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn vertical_missing_nodes_preserve_valid_weight_renormalization() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "vertical", true, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let definition = grid_map(&path, "vgridshift", false, false)
            .replace("+proj=vgridshift", "+proj=vgridshift +multiplier=1");
        let pipeline = literal(&plan, &definition);
        let mut held = request(&plan, &pipeline);
        let mut z = [7.0];
        held.execute(&mut [0.5], &mut [0.5], crate::Zt::Z(&mut z))
            .unwrap();
        assert_eq!(z[0], 13.0);
        let mut partial = false;
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Kernel
                && stage
                    .method()
                    .is_some_and(|method| method.to_bytes() == b"vgridshift")
            {
                let position = 0.5_f64.to_radians();
                stage.visit_grid_window(
                    GridPhase::Main,
                    [position, position, position, position],
                    |view| {
                        if let GridView::Support(support) = view {
                            assert_eq!(
                                support.interpolation(),
                                GridInterpolation::VerticalRenormalized
                            );
                            assert_eq!(support.status(), GridSupportStatus::MissingSamples);
                            assert_ne!(support.valid_samples(), 0);
                            partial = true;
                        }
                        Ok(())
                    },
                )?;
            }
            Ok(())
        })
        .unwrap();
        assert!(partial);
    });
}

#[rstest::rstest]
#[case::no_time(&[])]
#[case::broadcast_time(&[2015.0])]
#[case::per_row_time(&[2015.0, 2020.0])]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn compound_record_z_observations_do_not_become_horizontal_domain_evidence(#[case] epochs: &[f64]) {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "vertical", true, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let definition = grid_map(&path, "vgridshift", false, false)
            .replace("+proj=vgridshift", "+proj=vgridshift +multiplier=1");
        let pipeline = literal(&plan, &definition);
        let mut trace = crate::crs::ProjectionTrace::default();
        let mut x = [0.5; 2];
        let mut y = [0.5; 2];
        let mut z = [7.0, 8.0];
        let mut time = epochs.to_vec();
        let has_time = !time.is_empty();
        transform_geometry_lanes_indexed(
            &pipeline,
            None,
            &mut x,
            &mut y,
            Some(&mut z),
            has_time.then_some(time.as_mut_slice()),
            GeometryOrdinatePolicy::SeparateVertical,
            &plan.execution,
            Some(&mut trace),
        )
        .unwrap();
        assert_eq!(z, [13.0, 14.0]);
        assert_eq!(time, epochs);
        let original_z = trace
            .stages()
            .iter()
            .find(|site| {
                site.event == 0
                    && site.pass == crate::crs::TracePass::OriginalZ
                    && site
                        .method
                        .as_ref()
                        .is_some_and(|m| m.as_str() == "vgridshift")
            })
            .expect("the original physical Z pass is distinguished");
        assert_eq!(original_z.coordinate[2], 7.0);
        let horizontal = trace
            .horizontal_stages()
            .find(|site| {
                site.event == 0
                    && site
                        .method
                        .as_ref()
                        .is_some_and(|m| m.as_str() == "vgridshift")
            })
            .expect("the horizontal map has its own native pass");
        assert_eq!(horizontal.coordinate[2], 0.0);
        for &epoch in epochs {
            for pass in [
                crate::crs::TracePass::OriginalZ,
                crate::crs::TracePass::Horizontal,
            ] {
                assert!(trace.stages().iter().any(|site| {
                    site.event == 0
                        && site.pass == pass
                        && site.coordinate[3].to_bits() == epoch.to_bits()
                }));
            }
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn biquadratic_half_pixel_changes_support_without_becoming_inverse_iteration() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "horizontal", false, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let definition = grid_map(&path, "gridshift", false, false).replace(
            "+proj=gridshift",
            "+proj=gridshift +interpolation=biquadratic",
        );
        let pipeline = literal(&plan, &definition);
        let mut held = request(&plan, &pipeline);
        held.execute(&mut [0.0], &mut [0.0], crate::Zt::None)
            .unwrap();
        let s = (1.0_f64 / 4096.0).to_radians();
        let mut windows = std::collections::BTreeSet::new();
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Kernel
                && stage
                    .method()
                    .is_some_and(|method| method.to_bytes() == b"gridshift")
            {
                stage.visit_grid_window(
                    GridPhase::Main,
                    [0.25 * s, 0.25 * s, 0.75 * s, 0.75 * s],
                    |view| {
                        if let GridView::Support(support) = view {
                            assert_eq!(support.interpolation(), GridInterpolation::Biquadratic);
                            assert_eq!(support.indices()[2..], [3, 3]);
                            assert_eq!(support.inverse_rule(), GridInverseRule::OneCorrection);
                            windows.insert(*support.indices());
                        }
                        Ok(())
                    },
                )?;
            }
            Ok(())
        })
        .unwrap();
        assert!(
            windows.len() > 1,
            "half-pixel activation must retain distinct support windows"
        );
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn native_relation_retains_affine_stack_omission_and_lookup_frame() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "horizontal", false, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let definition = format!(
            "{} +step +proj=affine +xoff=99 +omit_fwd +step +proj=pop +v_3",
            grid_map(&path, "gridshift", false, true)
                .replace("+proj=pipeline", "+proj=pipeline +step +proj=push +v_3")
        );
        let pipeline = literal(&plan, &definition);
        let mut held = request(&plan, &pipeline);
        let mut x = [2.0];
        let mut y = [2.0];
        let mut z = [17.0];
        let trace = held
            .execute_observed(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap();
        approx::assert_abs_diff_eq!(x[0], 1.5 / 4096.0, epsilon = 1e-12);
        assert_eq!(y[0], 0.0);
        assert_eq!(z[0], 17.0);
        let lookup = trace
            .horizontal_stages()
            .find(|site| site.event == 3)
            .expect("actual native reader lookup");
        assert_eq!(&lookup.coordinate[..2], &[0.0, 0.0]);
        assert_eq!(lookup.direction, 1);
        let mut omitted = false;
        let mut stack = 0;
        let mut affine_offset = false;
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage.family() == StageFamily::Stack && stage.event() == StageEvent::Kernel {
                stack += 1;
            }
            if stage.method().is_some_and(|m| m.to_bytes() == b"affine") {
                if stage.event() == StageEvent::Omitted {
                    omitted = true;
                }
                stage.visit_parameters(|parameter| {
                    affine_offset |= parameter.to_bytes() == b"xoff=-4";
                    Ok(())
                })?;
                if stage.event() == StageEvent::Kernel {
                    let StageKernel::Affine(coefficients) = stage.kernel()? else {
                        panic!("the actual affine owner lends resolved coefficients");
                    };
                    assert_eq!(&coefficients.forward[..2], &[1.0, 1.0]);
                    assert_eq!(&coefficients.forward[4..6], &[-1.0, 1.0]);
                    assert_eq!(&coefficients.reverse[..2], &[0.5, -0.5]);
                    assert_eq!(coefficients.offset[0], -4.0);
                }
            }
            if stage.event() == StageEvent::Kernel
                && stage
                    .method()
                    .is_some_and(|m| m.to_bytes() == b"unitconvert")
            {
                let StageKernel::Units(units) = stage.kernel()? else {
                    panic!("actual unit factors are not reparsed from names");
                };
                assert!(units.time_in.to_bytes().is_empty());
                assert!(units.time_out.to_bytes().is_empty());
                assert!(units.factor[0] > 0.0);
            }
            Ok(())
        })
        .unwrap();
        assert!(omitted);
        assert_eq!(stack, 2);
        assert!(affine_offset);
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn resolved_axis_and_helmert_data_follow_actual_native_execution() {
    let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
    let axes = literal(&plan, "+proj=pipeline +step +proj=axisswap +order=2,-1");
    let mut held = request(&plan, &axes);
    let mut x = [3.0];
    let mut y = [4.0];
    held.execute(&mut x, &mut y, crate::Zt::None).unwrap();
    assert_eq!(x[0], 4.0);
    assert_eq!(y[0], -3.0);
    let mut lent_axis = false;
    held.visit_stages(ProjDirection::Forward, |stage| {
        if stage.event() == StageEvent::Kernel
            && stage.method().is_some_and(|m| m.to_bytes() == b"axisswap")
        {
            let StageKernel::Axis(axis) = stage.kernel()? else {
                panic!("resolved signed permutation");
            };
            assert_eq!(axis.order, [1, 0, 2, 3]);
            assert_eq!(axis.sign, [1, -1, 1, 1]);
            lent_axis = true;
        }
        Ok(())
    })
    .unwrap();
    assert!(lent_axis);
    let helmert = literal(
        &plan,
        "+proj=pipeline +step +proj=helmert +x=1 +y=2 +z=3 +dx=0.25 +dy=0.5 +dz=0.75 +t_epoch=2000",
    );
    let mut held = request(&plan, &helmert);
    let mut x = [3.0];
    let mut y = [4.0];
    let mut z = [5.0];
    let mut time = [2020.0];
    held.execute(&mut x, &mut y, crate::Zt::Zt {
        z: &mut z,
        t: &mut time,
    })
    .unwrap();
    assert_eq!(x[0], 9.0);
    assert_eq!(y[0], 16.0);
    assert_eq!(z[0], 23.0);
    let mut lent_helmert = false;
    held.visit_stages(ProjDirection::Forward, |stage| {
        if stage.event() == StageEvent::Kernel
            && stage.method().is_some_and(|m| m.to_bytes() == b"helmert")
        {
            let StageKernel::Helmert(parameters) = stage.kernel()? else {
                panic!("resolved datum parameters");
            };
            assert_eq!(parameters.base_translation, [1.0, 2.0, 3.0]);
            assert_eq!(parameters.translation_rate, [0.25, 0.5, 0.75]);
            assert_eq!(parameters.translation, [6.0, 12.0, 18.0]);
            assert_eq!(parameters.epoch, 2000.0);
            assert_eq!(parameters.observation_epoch, 2020.0);
            lent_helmert = true;
        }
        Ok(())
    })
    .unwrap();
    assert!(lent_helmert);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn mixed_main_grid_fallback_does_not_change_later_selection_or_auxiliary_scope() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "mixed", false, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let pipeline = literal(&plan, &grid_map(&path, "gridshift", false, false));
        let mut held = request(&plan, &pipeline);
        let mut outside_z = [20.0];
        held.execute(&mut [1.0], &mut [1.0], crate::Zt::Z(&mut outside_z))
            .unwrap();
        assert_eq!(
            outside_z[0], 30.0,
            "horizontal fallback applies its auxiliary height"
        );
        let mut inside_z = [20.0];
        held.execute(&mut [0.0], &mut [0.0], crate::Zt::Z(&mut inside_z))
            .unwrap();
        assert_eq!(
            inside_z[0], 27.0,
            "later lookup still selects the 3D main grid"
        );
        let mut described = false;
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Kernel
                && stage
                    .method()
                    .is_some_and(|method| method.to_bytes() == b"gridshift")
            {
                let GridPhaseState::Available(aux) =
                    stage.grid_phase(GridPhase::AuxiliaryVertical)?
                else {
                    panic!("opened mixed grid has an auxiliary phase");
                };
                assert_eq!(aux.activation, GridActivation::AfterNonGeographic3DMain);
                assert_eq!(aux.lookup_frame, GridLookupFrame::MainOutput);
                described = true;
            }
            Ok(())
        })
        .unwrap();
        assert!(described);
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn visitor_panic_releases_native_views_before_request_reuse() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_owner, path) = fixtures(py, "horizontal", false, false, 1.0 / 4096.0);
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let pipeline = literal(&plan, &grid_map(&path, "gridshift", false, false));
        let mut held = request(&plan, &pipeline);
        held.execute(&mut [0.0], &mut [0.0], crate::Zt::None)
            .unwrap();
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            held.visit_stages(ProjDirection::Forward, |stage| {
                if stage.family() == StageFamily::Grid {
                    stage.visit_grid_window(GridPhase::Main, [0.0; 4], |_| {
                        panic!("stop this reader visit");
                    })?;
                }
                Ok(())
            })
        }))
        .expect_err("the visitor panic resumes only after leaving native");
        assert_eq!(
            failure.downcast_ref::<&str>(),
            Some(&"stop this reader visit")
        );
        let trace = held
            .execute_observed(&mut [0.0], &mut [0.0], crate::Zt::None)
            .unwrap();
        assert!(trace.horizontal_stages().any(|site| site.event == 3));
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn same_named_grid_uses_the_execution_runtime_search_snapshot() {
    use crate::crs::runtime::{ConfigUpdate, configure_runtime};

    crate::test_support::initialize_python();
    Python::attach(|py| {
        struct Restore(crate::crs::RuntimeConfig);
        impl Drop for Restore {
            fn drop(&mut self) {
                configure_runtime(
                    ConfigUpdate::Set(self.0.search_paths.clone()),
                    ConfigUpdate::Set(self.0.user_writable_directory.clone()),
                )
                .expect("restore native grid search configuration");
            }
        }

        let previous = crate::crs::runtime_state_snapshot().unwrap();
        let (_first_owner, first) = fixtures(py, "horizontal", false, false, 1.0 / 4096.0);
        let (_second_owner, second) = fixtures(py, "horizontal", false, false, 2.0 / 4096.0);
        // Restore drops cached PJ/file owners before either fixture directory.
        let _restore = Restore((*previous.config).clone());
        let directory = |path: &str| {
            std::path::Path::new(path)
                .parent()
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned()
        };
        let source = "+proj=longlat +ellps=WGS84 +nadgrids=horizontal.tif +type=crs";
        configure_runtime(
            ConfigUpdate::Set(Some(vec![directory(&first)])),
            ConfigUpdate::Set(None),
        )
        .unwrap();
        let first_plan = TransformPlan::new(source, "OGC:CRS84").unwrap();
        let mut first_x = [0.0];
        first_plan
            .with_request(|mut held| {
                let trace = held.execute_observed(&mut first_x, &mut [0.0], crate::Zt::None)?;
                let lookup = trace
                    .horizontal_stages()
                    .find(|site| site.event == 3)
                    .expect("the source's actual datum grid lookup");
                let [x, y, _, _] = lookup.coordinate;
                let mut lent = false;
                held.visit_stages(ProjDirection::Forward, |stage| {
                    if stage.event() == StageEvent::Kernel && stage.identity() == lookup.identity {
                        assert!(matches!(
                            stage.grid_phase(GridPhase::Main)?,
                            GridPhaseState::Available(_)
                        ));
                        stage.visit_grid_window(GridPhase::Main, [x, y, x, y], |view| {
                            if let GridView::Support(support) = view {
                                assert_eq!(support.status(), GridSupportStatus::Present);
                                lent = true;
                            }
                            Ok(())
                        })?;
                    }
                    Ok(())
                })?;
                assert!(
                    lent,
                    "inspect the executed stage, not a separately opened grid"
                );
                assert_eq!(held.transform_geometry_z(0.0, 0.0, 17.0)?, 17.0);
                Ok(())
            })
            .unwrap();
        approx::assert_abs_diff_eq!(first_x[0], 1.5 / 4096.0, epsilon = 1e-10);
        configure_runtime(
            ConfigUpdate::Set(Some(vec![directory(&second)])),
            ConfigUpdate::Set(None),
        )
        .unwrap();
        let second_plan = TransformPlan::new(source, "OGC:CRS84").unwrap();
        let mut second_x = [0.0];
        second_plan
            .with_request(|mut held| held.execute(&mut second_x, &mut [0.0], crate::Zt::None))
            .unwrap();
        approx::assert_abs_diff_eq!(second_x[0], 3.0 / 4096.0, epsilon = 1e-10);
        let mut old_snapshot = [0.0];
        first_plan
            .with_request(|mut held| held.execute(&mut old_snapshot, &mut [0.0], crate::Zt::None))
            .unwrap();
        approx::assert_abs_diff_eq!(old_snapshot[0], 1.5 / 4096.0, epsilon = 1e-10);
    });
}
