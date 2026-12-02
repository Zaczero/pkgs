//! Actual held Chart factories for whole affine laws, sheets and directed images.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::{SpaceCoordinateTransform, TransformOptions};
use crate::geometry::space::{GeometryModel, Space};

fn chart(definition: &str) -> Space {
    Space::new(Frame::Crs(definition.into()), GeometryModel::Chart).unwrap()
}

fn axes(longitude: &str, latitude: &str) -> Space {
    chart(&format!(
        r#"GEOGCRS["{longitude}/{latitude}",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],CS[ellipsoidal,2],AXIS["longitude",{longitude},ORDER[1],ANGLEUNIT["degree",0.017453292519943295]],AXIS["latitude",{latitude},ORDER[2],ANGLEUNIT["degree",0.017453292519943295]]]"#
    ))
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native Chart CRS operations")]
fn unchanged_full_chart_declines_actual_prime_meridian_shift_in_both_directions() {
    let ordinary = chart("OGC:CRS84");
    let shifted = chart("+proj=longlat +datum=WGS84 +pm=paris +type=crs");
    for (source, target) in [(&ordinary, shifted.clone()), (&shifted, ordinary.clone())] {
        SpaceCoordinateTransform::new(source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                let source = Point::new_raw_xy(10.0, 0.0);
                let mapped = held.map_sample_xy(source).unwrap();
                assert!(
                    (mapped.x - source.x).abs() > 2.0,
                    "the held operation moves longitude"
                );
                assert!(!held.unchanged_chart_lift().unwrap());
                Ok(())
            })
            .unwrap();
    }
}

#[rstest::rstest]
#[case::east_north("east", "north", [1.0, 1.0], false)]
#[case::west_north("west", "north", [-1.0, 1.0], true)]
#[case::east_south("east", "south", [1.0, -1.0], true)]
#[case::west_south("west", "south", [-1.0, -1.0], false)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot resolve or execute native Chart CRS operations"
)]
fn whole_chart_axis_maps_keep_directed_parameters_and_inverse_orientation(
    #[case] longitude: &str,
    #[case] latitude: &str,
    #[case] signs: [f64; 2],
    #[case] reversed: bool,
) {
    let ordinary = axes("east", "north");
    let changed = axes(longitude, latitude);
    let bounds = Bounds::new_raw(-15.0, -25.0, 15.0, 25.0);
    for (inverse, (source, target)) in [(&ordinary, changed.clone()), (&changed, ordinary.clone())]
        .into_iter()
        .enumerate()
    {
        SpaceCoordinateTransform::new(source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                if longitude == "west" || latitude == "south" {
                    assert!(!held.is_coordinate_identity());
                    assert!(held.in_core_operation().is_none());
                }
                let relation = held
                    .coordinate_chart_affine(bounds)?
                    .expect("the actual complete signed-axis walk is affine on this Chart box");
                assert!(std::ptr::eq(relation.coordinate_request(), held));
                let TopologyDomain::Chart(source_frame) = held.source_domain() else {
                    unreachable!()
                };
                let TopologyDomain::Chart(target_frame) = held.target_domain() else {
                    unreachable!()
                };
                assert_eq!(relation.source_frame(), source_frame);
                assert_eq!(relation.target_frame(), target_frame);
                assert_eq!(
                    source_frame.orientation().longitude_east(),
                    inverse == 0 || longitude == "east"
                );
                assert_eq!(
                    source_frame.orientation().latitude_north(),
                    inverse == 0 || latitude == "north"
                );
                assert_eq!(
                    target_frame.orientation().longitude_east(),
                    inverse != 0 || longitude == "east"
                );
                assert_eq!(
                    target_frame.orientation().latitude_north(),
                    inverse != 0 || latitude == "north"
                );
                assert_eq!(relation.reversed()?, reversed);
                assert!(
                    held.fixed_affine_coordinates(bounds)?.is_none(),
                    "Cartesian construction conditioning keeps its separate model contract"
                );

                let start = [-10.0, -20.0].map(ExactRational::from_f64);
                let end = [10.0, 20.0].map(ExactRational::from_f64);
                let images = [
                    relation.image_xy_exact(&start)?.unwrap(),
                    relation.image_xy_exact(&end)?.unwrap(),
                ];
                for ((source, image), expected) in [&start, &end].into_iter().zip(&images).zip([
                    [-10.0 * signs[0], -20.0 * signs[1]],
                    [10.0 * signs[0], 20.0 * signs[1]],
                ]) {
                    assert_eq!(relation.source_xy_exact(image)?.as_ref(), Some(source));
                    let native = relation
                        .coordinate_request()
                        .map_sample_xy(Point::new_raw_xy(source[0].round()?, source[1].round()?))?;
                    for ((image, native), expected) in
                        image.iter().zip([native.x, native.y]).zip(expected)
                    {
                        approx::assert_abs_diff_eq!(image.round()?, expected, epsilon = 1e-12);
                        approx::assert_abs_diff_eq!(native, expected, epsilon = 1e-12);
                    }
                }
                let third = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                let at = |first: &[ExactRational; 2], last: &[ExactRational; 2]| {
                    Ok::<_, crate::error::Error>([
                        first[0].try_add(&last[0].try_subtract(&first[0])?.try_product(&third)?)?,
                        first[1].try_add(&last[1].try_subtract(&first[1])?.try_product(&third)?)?,
                    ])
                };
                assert_eq!(
                    relation.image_xy_exact(&at(&start, &end)?)?.unwrap(),
                    at(&images[0], &images[1])?,
                    "the complete map preserves the declared directed source fraction"
                );
                assert!(
                    relation
                        .image_xy_exact(&[ExactRational::from_f64(16.0), ExactRational::zero()])?
                        .is_none()
                );
                assert!(
                    relation
                        .source_xy_exact(&[
                            ExactRational::from_f64(signs[0] * 16.0),
                            ExactRational::zero(),
                        ])?
                        .is_none()
                );
                assert_eq!(relation.reversed()?, reversed);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot resolve or execute native angular units")]
fn whole_chart_angular_units_preserve_small_constructed_displacements_in_both_directions() {
    let degrees = axes("east", "north");
    let radians = chart(
        r#"GEOGCRS["Radians",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["radian",1]],CS[ellipsoidal,2],AXIS["longitude",east,ORDER[1],ANGLEUNIT["radian",1]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["radian",1]]]"#,
    );
    for (source, target, factor, bounds, point) in [
        (
            &degrees,
            radians.clone(),
            std::f64::consts::PI / 180.0,
            Bounds::new_raw(-70.0, -40.0, 70.0, 40.0),
            [60.0, 30.0],
        ),
        (
            &radians,
            degrees.clone(),
            180.0 / std::f64::consts::PI,
            Bounds::new_raw(-1.25, -0.5, 1.25, 0.5),
            [0.75, 0.25],
        ),
    ] {
        SpaceCoordinateTransform::new(source, target, TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                assert!(!held.is_coordinate_identity());
                let affine = held.coordinate_chart_affine(bounds)?.unwrap();
                assert!(!affine.reversed()?);
                let point = point.map(ExactRational::from_f64);
                let mapped = affine.image_xy_exact(&point)?.unwrap();
                assert_eq!(affine.source_xy_exact(&mapped)?, Some(point.clone()));
                let native = affine
                    .coordinate_request()
                    .map_sample_xy(Point::new_raw_xy(point[0].round()?, point[1].round()?))?;
                for ((mapped, source), native) in
                    mapped.iter().zip(&point).zip([native.x, native.y])
                {
                    approx::assert_abs_diff_eq!(
                        mapped.round()?,
                        source.round()? * factor,
                        epsilon = 1e-12
                    );
                    approx::assert_abs_diff_eq!(native, source.round()? * factor, epsilon = 1e-12);
                }
                let fraction = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                let nearby = [point[0].try_add(&fraction)?, point[1].clone()];
                let image = affine.image_xy_exact(&nearby)?.unwrap();
                approx::assert_abs_diff_eq!(
                    image[0].try_subtract(&mapped[0])?.round()?,
                    factor / 3.0,
                    epsilon = 1e-13
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute the actual NTF longitude and unit walk"
)]
fn whole_chart_grad_and_prime_meridian_walk_lends_its_actual_affine_shift() {
    let paris = chart("EPSG:4807");
    let greenwich = chart("EPSG:4275");
    // EPSG's Paris meridian is 2.5969213 grad: 2.33722917 degrees.
    for (source, target, point, expected) in [
        (&paris, greenwich.clone(), [0.0, 10.0], [2.337_229_17, 9.0]),
        (&greenwich, paris.clone(), [2.337_229_17, 9.0], [0.0, 10.0]),
    ] {
        SpaceCoordinateTransform::new(source, target, crate::crs::TransformOptions {
            // The EPSG catalog retains two historical NTF rotations with
            // different offsets. Request the factory's declared-CRS convention
            // conversion rather than an adaptive choice between those entries.
            authority: Some("PROJ".into()),
            // PROJ labels its computed rotation ballpark because the datum
            // objects include their distinct prime meridians.
            allow_ballpark: Some(true),
            ..Default::default()
        })
        .unwrap()
        .with_request(|held| {
            let mut prime_meridian = false;
            held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                assert_ne!(stage.family(), crate::crs::StageFamily::AdaptiveSelection);
                prime_meridian |= stage.frame().prime_meridian != 0.0;
                Ok(())
            })?;
            assert!(
                prime_meridian,
                "the constrained factory retains the actual Paris rotation"
            );
            let affine = held
                .coordinate_chart_affine(Bounds::new_raw(-10.0, -20.0, 15.0, 20.0))?
                .expect("the constrained NTF convention walk has one ordinary affine bank");
            assert!(!affine.reversed()?);
            let exact = point.map(ExactRational::from_f64);
            let image = affine.image_xy_exact(&exact)?.unwrap();
            assert_eq!(affine.source_xy_exact(&image)?, Some(exact));
            let native = held.map_sample_xy(Point::new_raw_xy(point[0], point[1]))?;
            for ((image, native), expected) in image.iter().zip([native.x, native.y]).zip(expected)
            {
                approx::assert_abs_diff_eq!(image.round()?, expected, epsilon = 1e-10);
                approx::assert_abs_diff_eq!(native, expected, epsilon = 1e-10);
            }
            Ok(())
        })
        .unwrap();
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot inspect actual native candidate alternatives"
)]
fn default_ntf_alternatives_do_not_lend_one_fixed_chart_affine_law() {
    SpaceCoordinateTransform::new(
        &chart("EPSG:4807"),
        chart("EPSG:4275"),
        TransformOptions::default(),
    )
    .unwrap()
    .with_request(|held| {
        let mut adaptive = false;
        held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
            adaptive |= stage.family() == crate::crs::StageFamily::AdaptiveSelection;
            Ok(())
        })?;
        assert!(
            adaptive,
            "the default factory retains distinct native Paris rotation alternatives"
        );
        assert!(
            held.coordinate_chart_affine(Bounds::new_raw(-10.0, -20.0, 15.0, 20.0))?
                .is_none()
        );
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot inspect actual Chart sheet metadata")]
fn chart_affine_requires_whole_source_and_target_ordinary_sheets() {
    let source = axes("east", "north");
    SpaceCoordinateTransform::new(&source, source.clone(), TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            for bounds in [
                Bounds::new_raw(170.0, -10.0, 179.0, 10.0),
                Bounds::new_raw(0.0, 0.0, 0.0, 0.0),
            ] {
                assert!(held.coordinate_chart_affine(bounds)?.is_some());
            }
            for bounds in [
                Bounds::new_raw(170.0, -10.0, 180.0, 10.0),
                Bounds::new_raw(-180.0, -10.0, -170.0, 10.0),
                Bounds::new_raw(-90.0, -10.0, 90.0, 10.0),
                Bounds::new_raw(0.0, 80.0, 1.0, 90.0),
                Bounds::new_raw(350.0, -10.0, 351.0, 10.0),
                Bounds::new_raw(1.0, 0.0, -1.0, 1.0),
                Bounds::new_raw(f64::NAN, 0.0, 1.0, 1.0),
            ] {
                assert!(held.coordinate_chart_affine(bounds)?.is_none());
            }
            Ok(())
        })
        .unwrap();

    let paris = chart("EPSG:4807");
    SpaceCoordinateTransform::new(&paris, chart("EPSG:4275"), TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let source = Bounds::new_raw(196.0, -1.0, 199.0, 1.0);
            let TopologyDomain::Chart(frame) = held.source_domain() else {
                unreachable!()
            };
            assert!(frame.bounds_certify_ordinary_support(source));
            assert!(
                held.coordinate_chart_affine(source)?.is_none(),
                "the complete affine image crosses the target seam even though its source is ordinary"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot inspect or execute a native oblique geographic rotation"
)]
fn a_nonlinear_geographic_rotation_is_not_a_chart_affine_law() {
    let source = chart("+proj=longlat +R=6371000 +type=crs");
    let target = chart(
        "+proj=ob_tran +o_proj=longlat +o_lat_p=35 +o_lon_p=10 +lon_0=20 +R=6371000 +type=crs",
    );
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let mut rotation = false;
            held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                rotation |= stage.surface_kernel()?
                    == Some(crate::crs::NativeSurfaceKernel::SphericalRotation);
                Ok(())
            })?;
            assert!(rotation, "the actual nonlinear rotation must be present");
            assert!(
                held.coordinate_chart_affine(Bounds::new_raw(-1.0, -1.0, 1.0, 1.0))?
                    .is_none()
            );
            let point = held.map_sample_xy(Point::new_raw_xy(0.0, 0.0))?;
            assert!(point.x.is_finite() && point.y.is_finite());
            Ok(())
        })
        .unwrap();
}
