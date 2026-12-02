//! Real factory controls for global quotient laws and native kernel ownership.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::{InspectionOutcome, ProjDirection, SpaceCoordinateTransform, TransformOptions};
use crate::geometry::Point;
use crate::geometry::space::{GeometryModel, Space};

mod polar;

fn sphere(definition: &str) -> Space {
    Space::new(Frame::Crs(definition.into()), GeometryModel::Spherical).unwrap()
}

#[test]
fn signed_affine_angular_lane_takes_its_own_directional_offset() {
    use NativeInputAxis::{X, Y};
    let row = [-0.0, -1.0, 0.0, -0.0];
    let offsets = [7.0, 13.0];
    let forward = AngularLane::affine(row, X, offsets, true).unwrap();
    let inverse = AngularLane::affine(row, X, offsets, false).unwrap();
    assert!(matches!(forward.source, Y) && forward.reflected);
    assert!(matches!(inverse.source, Y) && inverse.reflected);
    assert_eq!(forward.offset.to_bits(), 7.0_f64.to_bits());
    assert_eq!(inverse.offset.to_bits(), 13.0_f64.to_bits());
    assert!(
        AngularLane::affine([0.0, (-1.0_f64).next_down(), 0.0, 0.0], X, offsets, true).is_none()
    );
    assert!(AngularLane::affine([0.0, -1.0, 1.0, 0.0], X, offsets, true).is_none());
}

#[rstest::rstest]
#[case::normal_gnomonic("+proj=gnom +R=1 +lat_0=0 +lon_0=179 +type=crs", true)]
#[case::unwrapped_mercator("+proj=merc +R=1 +type=crs", false)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot inspect or execute native projection seams"
)]
fn physical_seam_continuity_is_separate_from_a_common_unwrapped_bank(
    #[case] target: &str,
    #[case] continuous: bool,
) {
    let source = sphere("+proj=longlat +R=1 +type=crs");
    SpaceCoordinateTransform::new(
        &source,
        Space::planar(Frame::Crs(target.into())),
        TransformOptions::default(),
    )
    .unwrap()
    .with_request(|held| {
        let windows = [
            crate::geometry::Bounds::new_raw(-180.0, -2.0, -178.0, 2.0),
            crate::geometry::Bounds::new_raw(178.0, -2.0, 180.0, 2.0),
        ];
        assert!(held.coordinate_boxes_regularity(&windows)?.is_some());
        assert_eq!(held.coordinate_spherical_seam_is_continuous()?, continuous);
        let west = held.map_sample_xy(Point::new_raw_xy(-180.0, 0.0))?;
        let east = held.map_sample_xy(Point::new_raw_xy(180.0, 0.0))?;
        if continuous {
            approx::assert_abs_diff_eq!(west.x, east.x, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(west.y, east.y, epsilon = 1e-12);
        } else {
            assert!((west.x - east.x).abs() > 6.0);
        }
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot inspect or execute native projection seams"
)]
fn literal_wrapped_projection_does_not_borrow_a_spherical_prefix_bank() {
    let source = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +R=1 +lat_0=0 +lon_0=179 +type=crs".into(),
    ));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let windows = [
                crate::geometry::Bounds::new_raw(-180.0, -2.0, -178.0, 2.0),
                crate::geometry::Bounds::new_raw(178.0, -2.0, 180.0, 2.0),
            ];
            for bounds in windows {
                let image = held
                    .coordinate_box_image(bounds, Point::new_raw_xy(bounds.minx(), bounds.miny()))?
                    .expect("each native input bank has finite-success containment");
                assert_eq!(image.domain, crate::crs::CoordinateBoxDomain::AdmittedXY);
            }
            assert!(
                held.coordinate_boxes_regularity(&windows)?.is_none(),
                "literal source ports cannot use the sphere's quotient identification"
            );
            let west = held.map_sample_xy(Point::new_raw_xy(-180.0, 0.0))?;
            let east = held.map_sample_xy(Point::new_raw_xy(180.0, 0.0))?;
            approx::assert_abs_diff_eq!(west.x, east.x, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(west.y, east.y, epsilon = 1e-12);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn degree_radian_factory_walk_qualifies_full_before_any_execution() {
    let degrees = sphere(
        r#"GEOGCRS["Degree axes",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],CS[ellipsoidal,2],AXIS["longitude",east,ORDER[1],ANGLEUNIT["degree",0.017453292519943295]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["degree",0.017453292519943295]]]"#,
    );
    let radians = sphere(
        r#"GEOGCRS["Radian axes",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["radian",1]],CS[ellipsoidal,2],AXIS["longitude",east,ORDER[1],ANGLEUNIT["radian",1]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["radian",1]]]"#,
    );
    for (source, target, source_pole, target_pole) in [
        (&degrees, radians.clone(), 90.0, std::f64::consts::FRAC_PI_2),
        (&radians, degrees.clone(), std::f64::consts::FRAC_PI_2, 90.0),
    ] {
        SpaceCoordinateTransform::new(source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                assert!(!held.is_coordinate_identity());
                let mut units = false;
                assert_eq!(
                    held.visit_stages(ProjDirection::Forward, |stage| {
                        if stage.event() == StageEvent::Kernel {
                            units |= matches!(stage.kernel()?, crate::crs::StageKernel::Units(_));
                        }
                        Ok(())
                    })?,
                    InspectionOutcome::Complete
                );
                assert!(units, "the factory must really convert angular units");
                let receipt = held.selection_policy_receipt();
                let proof: crate::crs::CoordinateSurfaceRegularity<'_, '_> =
                    held.coordinate_surface_regularity()?.expect(
                        "the complete pinned angular convention walk covers the physical surface",
                    );
                assert!(!proof.reversed()?);
                assert_eq!(receipt, held.selection_policy_receipt());
                for latitude in [-source_pole, 0.0, source_pole] {
                    let actual = held.map_sample_xy(Point::new_raw_xy(0.0, latitude))?;
                    assert_eq!(
                        actual.y,
                        if latitude == 0.0 {
                            0.0
                        } else {
                            latitude.signum() * target_pole
                        }
                    );
                }
                assert!(
                    !proof.reversed()?,
                    "ordinary execution retains the same proof receipt"
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn physical_orientation_conjugates_a_real_west_positive_native_axis_flip() {
    let source = sphere(
        r#"GEOGCRS["West-positive axes",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],CS[ellipsoidal,2],AXIS["longitude",west,ORDER[1],ANGLEUNIT["degree",0.017453292519943295]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["degree",0.017453292519943295]]]"#,
    );
    let target = sphere("+proj=longlat +ellps=WGS84 +type=crs");
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            assert!(
                !held
                    .source_geographic_frame()
                    .unwrap()
                    .orientation()
                    .longitude_east()
            );
            let mut flipped = false;
            held.visit_stages(ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Kernel
                    && let crate::crs::StageKernel::Axis(axis) = stage.kernel()?
                {
                    flipped |= axis.sign[..2].iter().any(|&sign| sign < 0);
                }
                Ok(())
            })?;
            assert!(
                flipped,
                "the factory must execute the actual signed-axis conversion"
            );
            assert!(
                !held
                    .coordinate_surface_regularity()?
                    .expect("axis conventions are a global physical-surface map")
                    .reversed()?,
                "raw native XY reversal is canceled by the physical source frame"
            );
            let point = held.map_sample_xy(Point::new_raw_xy(30.0, 10.0))?;
            approx::assert_abs_diff_eq!(point.x, -30.0, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(point.y, 10.0, epsilon = 1e-12);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn ntf_prime_meridian_and_grad_conventions_cover_both_poles_and_seam() {
    let source = sphere("EPSG:4807");
    let target = sphere("EPSG:4275");
    SpaceCoordinateTransform::new(&source, target, crate::crs::TransformOptions {
        authority: Some("PROJ".into()),
        allow_ballpark: Some(true),
        ..Default::default()
    })
    .unwrap()
    .with_request(|held| {
        assert!(!held.is_coordinate_identity());
        let mut longitude = false;
        let mut units = false;
        assert_eq!(
            held.visit_stages(ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Kernel {
                    longitude |= stage
                        .method()
                        .is_some_and(|name| matches!(name.to_bytes(), b"longlat" | b"latlong"));
                    units |= matches!(stage.kernel()?, crate::crs::StageKernel::Units(_));
                }
                Ok(())
            })?,
            InspectionOutcome::Complete
        );
        assert!(
            longitude && units,
            "this is the actual same-NTF longitude rotation, not a chosen datum fallback"
        );
        let proof = held
            .coordinate_surface_regularity()?
            .expect("the real NTF angular walk is a total quotient bijection");
        assert!(!proof.reversed()?);
        for (longitude, latitude) in [(-200.0, 0.0), (200.0, 0.0), (0.0, -100.0), (0.0, 100.0)] {
            let actual = held.map_sample_xy(Point::new_raw_xy(longitude, latitude))?;
            assert!(actual.x.is_finite() && actual.y.is_finite());
            if latitude != 0.0 {
                assert_eq!(actual.y, latitude.signum() * 90.0);
            }
        }
        Ok(())
    })
    .unwrap();
}

#[rstest::rstest]
#[case::oblique(35)]
#[case::transverse(0)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn actual_derived_geographic_rotation_is_global_in_both_directions(#[case] latitude: i32) {
    let rotated = sphere(&format!(
        "+proj=ob_tran +o_proj=longlat +o_lat_p={latitude} +o_lon_p=10 +lon_0=20 +R=6371000 +type=crs"
    ));
    let ordinary = sphere("+proj=longlat +R=6371000 +type=crs");
    for (source, target, direction) in [
        (&rotated, ordinary.clone(), -1),
        (&ordinary, rotated.clone(), 1),
    ] {
        SpaceCoordinateTransform::new(source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                assert!(!held.is_coordinate_identity());
                let mut rotation = false;
                assert_eq!(
                    held.visit_stages(ProjDirection::Forward, |stage| {
                        if stage.event() == StageEvent::Kernel
                            && stage
                                .method()
                                .is_some_and(|name| name.to_bytes() == b"ob_tran")
                        {
                            assert_eq!(stage.direction(), direction);
                            assert_eq!(
                                stage.surface_kernel()?,
                                Some(NativeSurfaceKernel::SphericalRotation)
                            );
                            rotation = true;
                        }
                        Ok(())
                    })?,
                    InspectionOutcome::Complete
                );
                assert!(
                    rotation,
                    "the actual factory must retain its resolved longlat-linked rotation"
                );
                assert!(
                    !held
                        .coordinate_surface_regularity()?
                        .expect("pure pole rotation and its actual angular wrappers are global")
                        .reversed()?
                );
                let frame = held
                    .source_geographic_frame()
                    .expect("the actual endpoint exposes angular coordinates");
                for point in [
                    Point::new_raw_xy(0.0, frame.pole()),
                    Point::new_raw_xy(0.0, -frame.pole()),
                    Point::new_raw_xy(frame.longitude().half_period(), 0.0),
                ] {
                    let actual = held.map_sample_xy(point)?;
                    assert!(actual.x.is_finite() && actual.y.is_finite());
                }
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn rotated_mercator_link_is_not_a_spherical_rotation_kernel() {
    let source = Space::planar(Frame::Crs(
        "+proj=ob_tran +o_proj=merc +o_lat_p=35 +o_lon_p=10 +lon_0=20 +R=6371000 +type=crs".into(),
    ));
    let target = sphere("+proj=longlat +R=6371000 +type=crs");
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let mut linked_projection = false;
            assert_eq!(
                held.visit_stages(ProjDirection::Forward, |stage| {
                    if stage
                        .method()
                        .is_some_and(|name| name.to_bytes() == b"ob_tran")
                    {
                        linked_projection = true;
                        assert_eq!(stage.surface_kernel()?, None);
                    }
                    Ok(())
                })?,
                InspectionOutcome::Complete
            );
            assert!(linked_projection);
            assert!(held.coordinate_surface_regularity()?.is_none());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn unresolved_adaptive_surface_and_stale_geographic_observation_remain_unavailable() {
    let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::crs::clear_cache();
    let source = sphere("EPSG:4267");
    SpaceCoordinateTransform::new(&source, sphere("EPSG:4326"), TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let before = held.selection_policy_receipt();
            assert!(matches!(
                StageProgram::capture(held)?.native_programs(),
                Some(NativePrograms::Alternatives(_))
            ));
            assert!(held.coordinate_surface_regularity()?.is_none());
            assert!(held.coordinate_geographic_boxes_regularity([])?.is_none());
            assert_eq!(before, held.selection_policy_receipt());
            let outside = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            assert_eq!(
                before,
                held.selection_policy_receipt(),
                "the non-North-American witness succeeds before missing-best warning settlement"
            );
            let _actual = held.map_sample_xy(Point::new_raw_xy(-104.0, 40.0))?;
            assert_ne!(
                before,
                held.selection_policy_receipt(),
                "the real missing-best-grid attempt must settle this request's native policy"
            );
            let error = held
                .coordinate_geographic_boxes_regularity([(
                    crate::geometry::Bounds::new_raw(-0.01, -0.01, 0.01, 0.01),
                    &outside,
                )])
                .err()
                .expect("an old authentic observation cannot authorize a new receipt");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::SelectionPolicyChanged
            ));
            let error = held
                .coordinate_source_cover_observed(
                    crate::geometry::Bounds::new_raw(-0.01, -0.01, 0.01, 0.01),
                    crate::geometry::Bounds::new_raw(-0.01, -0.01, 0.01, 0.01),
                    &outside,
                )
                .err()
                .expect("the stale receipt is checked before target-model eligibility");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::SelectionPolicyChanged
            ));
            assert!(held.coordinate_surface_regularity()?.is_none());
            Ok(())
        })
        .unwrap();
}
