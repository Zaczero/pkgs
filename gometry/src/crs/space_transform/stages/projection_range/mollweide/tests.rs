//! Actual factory controls for Mollweide admission, ranges and backward covers.

use crate::crs::cache::cache_info;
use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Backend, Projection, StageProgram, inspect_kernel};
use crate::crs::{CoordinateBoxDomain, SpaceCoordinateTransform, StageKernel, TransformOptions};
use crate::geometry::interval::Interval;
use crate::geometry::space::Space;
use crate::geometry::{Bounds, Point};

fn contains(bounds: Bounds, point: Point) -> bool {
    bounds.minx() <= point.x
        && point.x <= bounds.maxx()
        && bounds.miny() <= point.y
        && point.y <= bounds.maxy()
}

fn image_contains(image: [Interval; 2], point: Point) -> bool {
    image[0].lower() <= point.x
        && point.x <= image[0].upper()
        && image[1].lower() <= point.y
        && point.y <= image[1].upper()
}

fn around(point: Point, half: [f64; 2]) -> Bounds {
    Bounds::new_raw(
        point.x - half[0],
        point.y - half[1],
        point.x + half[0],
        point.y + half[1],
    )
}

#[rstest::rstest]
#[case::ordinary(
    "+proj=longlat +R=6371000 +type=crs",
    "+proj=moll +R=6371000 +type=crs",
    Point::new_raw_xy(0.0, 0.0),
    [0.0, 0.0]
)]
#[case::normalized(
    "+proj=longlat +R=6371000 +pm=paris +type=crs",
    "+proj=moll +R=6371000 +lon_0=17 +x_0=1234 +y_0=-5678 +units=km +type=crs",
    Point::new_raw_xy(15.0, 2.0),
    [1.234, -5.678]
)]
#[case::regional_sphere(
    "+proj=longlat +R=3 +type=crs",
    "+proj=moll +R=3 +lon_0=31 +x_0=7 +y_0=-11 +units=m +type=crs",
    Point::new_raw_xy(40.0, 65.0),
    [7.0, -11.0]
)]
#[case::wagner_four(
    "+proj=longlat +R=3 +type=crs",
    "+proj=wag4 +R=3 +type=crs",
    Point::new_raw_xy(0.0, 0.0),
    [0.0, 0.0]
)]
#[case::wagner_five(
    "+proj=longlat +R=3 +type=crs",
    "+proj=wag5 +R=3 +type=crs",
    Point::new_raw_xy(0.0, 0.0),
    [0.0, 0.0]
)]
#[cfg_attr(miri, ignore = "Miri cannot execute the native CRS factory")]
fn ordinary_factory_mollweide_has_complete_banks_images_and_directional_covers(
    #[case] geographic: &str,
    #[case] projected: &str,
    #[case] seed: Point,
    #[case] origin: [f64; 2],
) {
    let source = Space::planar(Frame::Crs(geographic.into()));
    let target = Space::planar(Frame::Crs(projected.into()));
    let forward =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    let (mapped, half) = forward
        .with_request(|held| {
            let observation = match held.observe_source_execution(seed)?.into_successful() {
                Ok(observation) => observation,
                Err(failed) => panic!(
                    "ordinary source record must succeed: {:?}",
                    failed.outcome()
                ),
            };
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the actual factory must select the native operation");
            };
            let family = table
                .stages()
                .iter()
                .find(|stage| matches!(stage.kernel.projection(), Some(Projection::Mollweide(_))))
                .expect("the coefficients must come from the actual Mollweide owner");
            assert_eq!(family.key.direction, 1);
            let parameters = inspect_kernel(held, |key, kernel| {
                if key == family.key
                    && let StageKernel::Mollweide(parameters) = kernel
                {
                    Some(parameters)
                } else {
                    None
                }
            });
            assert!(parameters.coefficients.into_iter().all(|value| value > 0.0));
            assert!(parameters.iterations > 1 && parameters.tolerance > 0.0);
            let source_box = around(seed, [1.0; 2]);
            // In the ordinary case this is the whole named [-1,1] polygon cover,
            // not a few successful points pretending to admit its interior.
            assert!(
                !held
                    .coordinate_box_regularity(source_box)?
                    .unwrap()
                    .reversed()?
            );
            let image = held
                .coordinate_box_image_observed(source_box, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            let small = held
                .coordinate_box_image_observed(around(seed, [0.1; 2]), &observation)?
                .unwrap();
            for (small, broad) in small.image.into_iter().zip(image.image) {
                assert!(small.upper() - small.lower() < (broad.upper() - broad.lower()) / 4.0);
            }
            assert!(
                !held
                    .coordinate_boxes_regularity_observed(&[
                        (source_box, &observation),
                        (around(seed, [0.1; 2]), &observation),
                    ])?
                    .unwrap()
                    .reversed()?
            );
            for point in [
                seed,
                Point::new_raw_xy(source_box.minx(), source_box.miny()),
                Point::new_raw_xy(source_box.maxx(), source_box.miny()),
                Point::new_raw_xy(source_box.maxx(), source_box.maxy()),
                Point::new_raw_xy(source_box.minx(), source_box.maxy()),
            ] {
                assert!(image_contains(image.image, held.map_sample_xy(point)?));
            }
            // Equatorial centre comes from the actual held frame, including its
            // prime meridian. False origins and units have an independent answer.
            let frame = held.source_geographic_frame().unwrap();
            let centre = frame
                .xy_from_geodesic_unwrapped(family.frame.central_meridian.to_degrees(), 0.0)
                .unwrap();
            let actual_origin = held.map_sample_xy(Point::new_raw_xy(centre.0, centre.1))?;
            // 10^-8 output units covers angular/scale rounding at this origin;
            // it is below 0.01 mm even for the kilometre case.
            assert!((actual_origin.x - origin[0]).abs() < 1e-8);
            assert!((actual_origin.y - origin[1]).abs() < 1e-8);
            let mapped = observation.mapped();
            let half = image.image.map(|axis| (axis.upper() - axis.lower()) * 0.05);
            let window = around(mapped, half);
            for cover in [
                held.coordinate_source_cover(source_box, window)?,
                held.coordinate_source_cover_observed(source_box, window, &observation)?,
            ] {
                let cover = cover.unwrap().source_bounds()?.unwrap();
                assert!(cover.maxx() - cover.minx() < 0.5);
                assert!(cover.maxy() - cover.miny() < 0.5);
                for point in [seed, Point::new_raw_xy(seed.x + 0.01, seed.y - 0.01)] {
                    assert!(contains(window, held.map_sample_xy(point)?));
                    assert!(contains(cover, point));
                }
            }
            Ok((mapped, half))
        })
        .unwrap();
    assert_eq!(cache_info().last_transform_engine, Some("proj"));
    let inverse =
        SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let source_box = around(mapped, half.map(|value| value * 4.0));
            let image = held
                .coordinate_box_image_observed(source_box, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            assert!(
                !held
                    .coordinate_box_regularity(source_box)?
                    .unwrap()
                    .reversed()?
            );
            for point in [
                mapped,
                Point::new_raw_xy(source_box.minx(), source_box.maxy()),
                Point::new_raw_xy(source_box.maxx(), source_box.miny()),
            ] {
                assert!(image_contains(image.image, held.map_sample_xy(point)?));
            }
            let window = around(observation.mapped(), [0.02; 2]);
            let cover = held
                .coordinate_source_cover_observed(source_box, window, &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, mapped));
            assert!(cover.maxx() - cover.minx() < source_box.maxx() - source_box.minx());
            assert!(cover.maxy() - cover.miny() < source_box.maxy() - source_box.miny());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native projections")]
fn finite_mollweide_points_do_not_admit_poles_cuts_or_failed_inverse_rectangles() {
    let source = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let target = Space::planar(Frame::Crs("+proj=moll +R=3 +type=crs".into()));
    let forward =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    forward
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let seam = Bounds::new_raw(-180.0, -1.0, 180.0, 1.0);
            let image = held
                .coordinate_box_image_observed(seam, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, None);
            assert!(held.coordinate_box_regularity(seam)?.is_none());
            let crossing = Bounds::new_raw(179.0, -1.0, 181.0, 1.0);
            for longitude in [179.5, 180.5] {
                let actual = held.map_sample_xy(Point::new_raw_xy(longitude, 0.0))?;
                assert!(actual.x.is_finite() && actual.y.is_finite());
            }
            assert!(held.coordinate_box_regularity(crossing)?.is_none());
            let pole = Bounds::new_raw(-1.0, 89.99, 1.0, 90.0);
            let image = held
                .coordinate_box_image_observed(pole, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, None);
            assert!(held.coordinate_box_regularity(pole)?.is_none());
            for latitude in [89.99, 90.0] {
                assert!(image_contains(
                    image.image,
                    held.map_sample_xy(Point::new_raw_xy(0.0, latitude))?
                ));
            }
            Ok(())
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let height = 3.0 * std::f64::consts::SQRT_2;
            let width = 2.0 * height;
            let upper = Point::new_raw_xy(0.0, height * 0.9);
            let east = Point::new_raw_xy(width * 0.9, 0.0);
            let upper_box = around(upper, [0.01; 2]);
            let east_box = around(east, [0.01; 2]);
            let upper_observation = held.observe_sample(upper)?;
            let east_observation = held.observe_sample(east)?;
            assert!(
                held.coordinate_boxes_regularity_observed(&[
                    (upper_box, &upper_observation),
                    (east_box, &east_observation),
                ])?
                .is_some(),
                "admitted inverse pieces share one bank without admitting discarded hull corners",
            );
            assert!(
                held.coordinate_box_regularity(Bounds::new_raw(
                    upper_box.minx(),
                    east_box.miny(),
                    east_box.maxx(),
                    upper_box.maxy(),
                ))?
                .is_none(),
                "the hull really reaches outside the native ellipse",
            );
            let failed = held.observe_source_execution(Point::new_raw_xy(30.0, 0.0))?;
            assert!(
                failed.outcome().is_err(),
                "the actual inverse rejects longitude beyond π"
            );
            assert!(failed.into_successful().is_err());
            let outside = Bounds::new_raw(29.0, -0.1, 31.0, 0.1);
            let image = held
                .coordinate_box_image_observed(outside, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::Unresolved);
            assert_eq!(image.geometric_reversed, None);
            assert!(held.coordinate_box_regularity(outside)?.is_none());
            Ok(())
        })
        .unwrap();
}
