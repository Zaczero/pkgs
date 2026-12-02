//! Joint coordinate-owner ordering and complete same-operation readmission.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::{TransformOptions, runtime_state_snapshot};
use crate::geometry::GeometryErrorKind;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native CRS programmes")]
fn held_xy_independence_preserves_independent_vertical_unit_execution() {
    use crate::geometry::{MOrdinate, ZOrdinate};

    let source = Space::planar(Frame::Crs(
        "+proj=longlat +datum=WGS84 +vunits=km +type=crs".into(),
    ));
    let target = Space::planar(Frame::Crs("EPSG:3857".into()));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation.admit_continuum().unwrap();
    operation
        .with_request(|held| {
            assert!(held.captured_xy_independence()?);
            held.admit_continuum()?;
            assert!(held.can_map_sample_xy()?);
            let point = |height| {
                Point::new_raw_axes(1.0, 1.0, ZOrdinate(Some(height)), MOrdinate(Some(17.0)))
            };
            let first = held.map_sample_record(point(11.0))?;
            let second = held.map_sample_record(point(1001.0))?;
            let xy = held.map_sample_xy(point(11.0))?;
            assert_eq!(first.to_xy(), second.to_xy());
            assert_eq!(first.to_xy(), xy);
            assert_eq!(first.z(), Some(11000.0));
            assert_eq!(second.z(), Some(1_001_000.0));
            assert_eq!(first.m(), Some(17.0));
            let overflow = held
                .map_sample_record(point(1e308))
                .expect_err("XY independence does not admit a failed original vertical field");
            assert!(matches!(
                overflow.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native datum programmes")]
fn independent_three_dimensional_datum_programme_retains_physical_records() {
    use crate::geometry::{MOrdinate, ZOrdinate};

    let source = Space::planar(Frame::Crs("EPSG:4979".into()));
    let target = Space::planar(Frame::Crs("EPSG:4937".into()));
    let operation =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    operation.with_request(|held| {
        assert!(
            held.captured_xy_independence()?,
            "the actual complete selected programme, not the distinct datum names, owns this admission",
        );
        assert!(
            !held.horizontal_input_is_heightless()?,
            "geometry XY independence cannot rewrite physical record policy",
        );
        assert!(held.can_map_sample_xy()?);
        held.admit_continuum()?;
        for (x, height) in [(0.0, 13.0), (1.0, 26.0)] {
            let record = Point::new_raw_axes(x, x, ZOrdinate(Some(height)), MOrdinate(Some(17.0)));
            assert_eq!(held.map_sample_record(record)?, record);
        }
        Ok(())
    }).unwrap();
    operation.admit_continuum().unwrap();
    let transform = crate::geometry::SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(1.0),
        false,
    )
    .unwrap();
    let line = crate::io::parse_wkt("LINESTRING ZM(0 0 13 17,1 1 26 19)").unwrap();
    assert_eq!(transform.transform(&line).unwrap(), line);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native datum programmes")]
fn held_xy_independence_does_not_cancel_a_height_coupled_datum_walk() {
    let source = Space::planar(Frame::Crs("EPSG:4979".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=longlat +ellps=clrk66 +towgs84=37,-11,53 +vunits=m +type=crs".into(),
    ));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            assert!(!held.captured_xy_independence()?);
            assert!(!held.can_map_sample_xy()?);
            let error = held
                .admit_continuum()
                .expect_err("complete Cartesian/Helmert/geodetic execution reads physical height");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn optional_xy_observation_keeps_physical_record_admission_separate() {
    use crate::geometry::{MOrdinate, ZOrdinate};

    let source = Space::planar(Frame::Crs("EPSG:4979".into()));
    let target = Space::planar(Frame::Crs("EPSG:4978".into()));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            let record = Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(17.0)), MOrdinate(None));
            assert!(held.can_observe_subdivision_source(record)?);
            assert!(
                !held.can_map_sample_xy()?,
                "XY-only execution cannot borrow a physical Z which it strips"
            );
            let mapped = held.map_sample_record(record)?;
            assert!(
                mapped.x > 6_000_000.0,
                "the authentic physical record still executes to geocentric coordinates"
            );
            let missing = held.map_sample_record(record.to_xy()).unwrap_err();
            assert!(
                matches!(
                    missing.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_)),
                ),
                "ordinary continuation retains the genuine missing-height error: {missing}"
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::raw("EPSG:4326", "EPSG:3857", true, None)]
#[case::one_step_authority("EPSG:4326", "EPSG:3395", false, None)]
#[case::written_units_false_origin(
    "EPSG:4326",
    "+proj=merc +datum=WGS84 +lon_0=17 +lat_ts=13 +x_0=433 +y_0=-271 +units=km +type=crs",
    false,
    None
)]
#[case::actual_ellipsoid(
    "+proj=longlat +a=7000000 +b=6900000 +type=crs",
    "+proj=merc +a=7000000 +b=6900000 +lon_0=17 +lat_ts=13 +y_0=-271 +units=km +type=crs",
    false,
    None
)]
#[case::actual_axis_signs(
    "EPSG:4326",
    "+proj=merc +datum=WGS84 +lon_0=17 +y_0=-271 +units=km +axis=wsu +type=crs",
    false,
    None
)]
#[case::uncoupled_epoch("EPSG:4326", "EPSG:3395", false, Some(2020.0))]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn owned_mercator_ordinates_retain_the_actual_profile_after_joint_requests_end(
    #[case] geographic: &str,
    #[case] projected: &str,
    #[case] raw: bool,
    #[case] epoch: Option<f64>,
) {
    let require_axis_sign = projected.contains("+axis=wsu");
    let ordinary_metre_inverse = raw || projected == "EPSG:3395";
    let (forward, inverse, observations, saturation) = {
        let geographic = Space::new_planar(Some(geographic.into()), epoch).unwrap();
        let projected = Space::new_planar(Some(projected.into()), epoch).unwrap();
        let forward = SpaceCoordinateTransform::new(
            &geographic,
            projected.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        let inverse =
            SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default())
                .unwrap();
        SpaceCoordinateTransform::with_requests(&[&forward, &inverse], |held| {
            let [forward, inverse] = held else {
                panic!("both ordered requests are required")
            };
            if raw {
                assert!(
                    forward
                        .in_core_operation()
                        .unwrap()
                        .is_raw_web_mercator_forward()
                );
                assert!(matches!(
                    inverse.in_core_operation(),
                    Some(crate::crs::InCoreTransform::One(_))
                ));
            } else {
                assert!(forward.in_core_operation().is_none());
                for request in [forward, inverse] {
                    let mut actual_mercator = false;
                    let mut actual_axis_sign = false;
                    let mut actual_angular_units = false;
                    request.visit_stages(ProjDirection::Forward, |stage| {
                        match stage.kernel()? {
                            crate::crs::StageKernel::Mercator(_) => actual_mercator = true,
                            crate::crs::StageKernel::Axis(axis) => {
                                actual_axis_sign |= axis.sign[..2].contains(&-1);
                            },
                            crate::crs::StageKernel::Units(_) => {
                                actual_angular_units |= stage.units() != [0, 0];
                            },
                            crate::crs::StageKernel::CommonParameters
                            | crate::crs::StageKernel::Affine(_)
                            | crate::crs::StageKernel::CoordinateSet(_)
                            | crate::crs::StageKernel::Helmert(_)
                            | crate::crs::StageKernel::Radial(_)
                            | crate::crs::StageKernel::Polar(_)
                            | crate::crs::StageKernel::Mollweide(_)
                            | crate::crs::StageKernel::Azimuthal(_)
                            | crate::crs::StageKernel::Cylindrical(_)
                            | crate::crs::StageKernel::EqualAreaCone(_)
                            | crate::crs::StageKernel::MeridionalCone(_)
                            | crate::crs::StageKernel::Pseudocylindrical(_)
                            | crate::crs::StageKernel::Orthographic(_)
                            | crate::crs::StageKernel::TrigPseudocylindrical(_)
                            | crate::crs::StageKernel::Sinusoidal(_)
                            | crate::crs::StageKernel::Sterea(_) => {},
                        }
                        Ok(())
                    })?;
                    assert!(
                        actual_mercator,
                        "the actual native callback supplies this profile"
                    );
                    assert!(
                        actual_angular_units,
                        "the native profile includes supplied angular unit framing"
                    );
                    assert!(
                        !require_axis_sign || actual_axis_sign,
                        "the signed-axis control must reach actual native axis data"
                    );
                }
            }
            let receipt = [
                forward.selection_policy_receipt(),
                inverse.selection_policy_receipt(),
            ];
            let forward_law = forward.fixed_mercator_ordinates()?.unwrap();
            let inverse_law = inverse.fixed_mercator_ordinates()?.unwrap();
            if ordinary_metre_inverse && epoch.is_none() {
                assert!(
                    inverse
                        .coordinate_box_regularity(Bounds::new_raw(-1.0, -1.0, 1.0, 1.0))?
                        .is_some()
                );
                assert!(
                    inverse
                        .coordinate_box_regularity(Bounds::new_raw(-1.0, 1e20, 1.0, 2e20))?
                        .is_none(),
                    "finite pole saturation is scalar geometry, not an ordinary XY bank"
                );
            }
            let observations = [-0.0, 1.0, -45.0, 60.0, 80.0].map(|latitude| {
                let projected = forward
                    .map_sample_xy(Point::new_raw_xy(17.0, latitude))
                    .unwrap();
                let returned = inverse.map_sample_xy(projected).unwrap();
                (latitude, projected.y, returned.y)
            });
            let saturation = [-f64::MAX, f64::MAX].map(|y| {
                (
                    y,
                    inverse
                        .map_sample_xy(Point::new_raw_xy(0.0, y))
                        .map(|point| point.y),
                )
            });
            assert_eq!(receipt, [
                forward.selection_policy_receipt(),
                inverse.selection_policy_receipt()
            ]);
            Ok((forward_law, inverse_law, observations, saturation))
        })
        .unwrap()
    };
    // Both transforms and their exclusive requests have ended. These values
    // own immutable numerical data, not an executor or native-resource lease.
    assert_eq!(forward.direction(), ProjDirection::Forward);
    assert_eq!(inverse.direction(), ProjDirection::Inverse);
    assert_eq!(
        forward.latitude_increases_y(),
        observations[3].1 > observations[2].1
    );
    for (latitude, y, returned) in observations {
        assert_eq!(
            forward.latitude_to_y(latitude).unwrap().to_bits(),
            y.to_bits()
        );
        assert_eq!(
            inverse.y_to_latitude(y).unwrap().to_bits(),
            returned.to_bits()
        );
    }
    let midpoint_y = forward.latitude_to_y(60.0).unwrap() * 0.5;
    let midpoint_latitude = forward.y_to_latitude(midpoint_y).unwrap();
    assert!(midpoint_latitude > 30.0 && midpoint_latitude < 60.0);
    assert_ne!(
        forward.latitude_to_y(30.0).unwrap().to_bits(),
        midpoint_y.to_bits()
    );
    for latitude in [-90.0, 90.0, f64::NAN, f64::INFINITY] {
        forward.latitude_to_y(latitude).unwrap_err();
    }
    for y in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        inverse.y_to_latitude(y).unwrap_err();
    }
    for (y, native) in saturation {
        if ordinary_metre_inverse {
            assert_eq!(
                *native
                    .as_ref()
                    .expect("the ordinary metre inverse saturates at its pole"),
                y.signum() * 90.0
            );
        }
        // Internal framing/sinh overflow reaches a finite native pole. An
        // external unit step can instead overflow BEFORE inv_prepare, whose
        // positive-infinity rejection must not be moved past the kernel.
        match native {
            Ok(native) => {
                assert_eq!(native.abs(), 90.0, "the actual inverse reaches its pole");
                assert_eq!(
                    inverse.y_to_latitude(y).unwrap().to_bits(),
                    native.to_bits()
                );
            },
            Err(error) => {
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
                ));
                assert!(matches!(
                    inverse.y_to_latitude(y).unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
                ));
            },
        }
    }
}

#[rstest::rstest]
#[case::identity("EPSG:4326", false)]
#[case::other_fixed_projection("EPSG:32632", false)]
#[case::oblique_mercator(
    "+proj=omerc +lat_0=40 +lonc=10 +alpha=45 +k=1 +datum=WGS84 +units=m +type=crs",
    false
)]
#[case::datum_coupled_mercator(
    "+proj=merc +ellps=clrk66 +towgs84=1,2,3,4,5,6,7 +units=m +type=crs",
    true
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn owned_mercator_ordinates_decline_unqualified_operations(
    #[case] target: &str,
    #[case] datum_coupled: bool,
) {
    let source = Space::planar(Frame::Crs("EPSG:4326".into()));
    let target = Space::planar(Frame::Crs(target.into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            if datum_coupled {
                let mut helmert = false;
                held.visit_stages(ProjDirection::Forward, |stage| {
                    helmert |= matches!(stage.kernel()?, crate::crs::StageKernel::Helmert(_));
                    Ok(())
                })?;
                assert!(
                    helmert,
                    "the real datum walk couples the horizontal coordinates"
                );
            }
            assert!(held.fixed_mercator_ordinates()?.is_none());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect native epoch obligations")]
fn owned_mercator_ordinates_do_not_erase_required_external_point_motion() {
    let source = Space::new_planar(Some("EPSG:4326".into()), Some(2010.0)).unwrap();
    let target = Space::new_planar(Some("EPSG:3395".into()), Some(2020.0)).unwrap();
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            assert_eq!(
                held.stage_invocation_context()?.motion,
                Some((2010.0, 2020.0))
            );
            assert!(held.fixed_mercator_ordinates()?.is_none());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn joint_coordinate_owners_preserve_unreferenced_and_local_input_order() {
    let state = runtime_state_snapshot().unwrap();
    let unreferenced = Space::planar(Frame::None);
    let first = SpaceCoordinateTransform::new_at(
        &unreferenced,
        unreferenced.clone(),
        TransformOptions::default(),
        std::sync::Arc::clone(&state),
    )
    .unwrap();
    let referenced = Space::planar(Frame::Crs("OGC:CRS84".into()));
    let second = SpaceCoordinateTransform::new_at(
        &referenced,
        referenced.clone(),
        TransformOptions::default(),
        state,
    )
    .unwrap();
    let points = SpaceCoordinateTransform::with_requests(&[&first, &second, &first], |held| {
        let [first_held, second_held, third_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        assert_eq!(held.len(), 3);
        assert!(first_held.selection_policy_receipt().is_none());
        assert!(second_held.selection_policy_receipt().is_some());
        assert!(third_held.selection_policy_receipt().is_none());
        assert!(std::ptr::eq(first_held.target(), first.target()));
        assert!(std::ptr::eq(second_held.target(), second.target()));
        let mut points = Vec::new();
        for (request, point) in held.iter().zip([
            Point::new_raw_xy(17.0, -8.0),
            Point::new_raw_xy(3.0, 12.0),
            Point::new_raw_xy(-9.0, 31.0),
        ]) {
            points.push(request.map_sample_xy(point)?);
        }
        Ok(points)
    })
    .unwrap();
    assert_eq!(points, [
        Point::new_raw_xy(17.0, -8.0),
        Point::new_raw_xy(3.0, 12.0),
        Point::new_raw_xy(-9.0, 31.0),
    ]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn joint_selection_transition_restages_all_owners_on_the_same_native_operation() {
    let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::crs::clear_cache();
    let state = runtime_state_snapshot().unwrap();
    let source = Space::planar(Frame::Crs("EPSG:4267".into()));
    let target = Space::planar(Frame::Crs("EPSG:4326".into()));
    let first =
        SpaceCoordinateTransform::new_at(&source, target, TransformOptions::default(), state)
            .unwrap();
    assert!(
        first
            .operation
            .as_ref()
            .unwrap()
            .in_core_operation()
            .is_none(),
        "the missing-best-grid control requires its actual native operation"
    );
    let second = first.for_invocation();
    let mut attempts = 0;
    let result = SpaceCoordinateTransform::with_requests(&[&first, &second], |held| {
        let [first_held, second_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        attempts += 1;
        // The same actual missing-best-grid control as the native policy
        // suite. The first warning changes the shared PJ's filter regime.
        let first_point = first_held.map_sample_xy(Point::new_raw_xy(-104.0, 40.0))?;
        let second_point = second_held.map_sample_xy(Point::new_raw_xy(-100.0, 55.0))?;
        let first_z = first_held.map_sample_z(Point::new_raw_xy(-104.0, 40.0), 23.0)?;
        let second_z = second_held.map_sample_z(Point::new_raw_xy(-100.0, 55.0), 47.0)?;
        Ok((first_point, second_point, first_z, second_z))
    })
    .unwrap();
    assert_eq!(attempts, 2, "the complete provisional group pass restages");
    assert!(result.0.x.is_finite() && result.0.y.is_finite());
    assert!(result.1.x.is_finite() && result.1.y.is_finite());
    assert_eq!((result.2, result.3), (23.0, 47.0));
    assert!(
        first
            .operation
            .as_ref()
            .unwrap()
            .execution()
            .diagnostic_count()
            > 0
    );
    assert_eq!(
        second
            .operation
            .as_ref()
            .unwrap()
            .execution()
            .diagnostic_count(),
        0,
        "each owner retains its own diagnostics despite sharing the native key"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn observed_coordinate_failure_keeps_trace_without_publishing_failed_lanes() {
    use crate::crs::frame::crs_arc_static;
    use crate::geometry::{MOrdinate, ZOrdinate};

    let source = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=merc +R=1 +units=m +type=crs",
    )));
    let target = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=gnom +R=1 +units=m +type=crs",
    )));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    assert!(
        !operation.operation.as_ref().unwrap().is_in_core(),
        "exercise the actual native CRS operation"
    );

    operation
        .with_request(|held| {
            let valid = Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(17.0)), MOrdinate(Some(-0.0)));
            let observed = held.observe_sample_execution(valid)?;
            observed.outcome().unwrap();
            assert!(!observed.trace().stages().is_empty());
            let (point, trace) = observed.into_parts();
            let point = point?;
            assert_eq!(point.to_xy(), valid.to_xy());
            assert_eq!(point.z(), Some(17.0));
            assert_eq!(point.m().unwrap().to_bits(), (-0.0_f64).to_bits());
            assert!(!trace.stages().is_empty());

            // Inverse Mercator produces a finite prepared longitude at the
            // antipode; terminal spherical Gnomonic then fails at its horizon.
            let failed = Point::new_raw_axes(
                std::f64::consts::PI,
                0.0,
                ZOrdinate(Some(29.0)),
                MOrdinate(Some(31.0)),
            );
            let observed = held.observe_sample_execution(failed)?;
            observed.outcome().unwrap_err();
            assert!(!observed.trace().stages().is_empty());
            let (outcome, trace) = observed.into_parts();
            assert!(matches!(
                outcome.unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                )
            ));
            assert!(
                trace.stages().iter().any(|site| {
                    site.method.as_deref() == Some("merc") && site.event == 6 && site.error == 0
                }),
                "the successful Mercator prefix remains visible"
            );
            assert!(
                trace.stages().iter().any(|site| {
                    site.method.as_deref() == Some("gnom")
                        && site.event == 1
                        && site.error == 0
                        && site.coordinate[..2].iter().all(|value| value.is_finite())
                }),
                "the failed Gnomonic stage received finite prepared coordinates"
            );
            assert!(
                trace.stages().iter().any(|site| {
                    site.method.as_deref() == Some("gnom") && site.event == 6 && site.error != 0
                }),
                "the same trace retains the terminal failure"
            );

            // Existing all-or-error convenience keeps the same error contract.
            assert!(matches!(
                held.map_sample_record_observed(failed).unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                )
            ));

            let recovered = held.observe_sample_execution(valid)?;
            let (point, _) = recovered.into_parts();
            assert_eq!(point?.z(), Some(17.0));
            Ok(())
        })
        .unwrap();
}
