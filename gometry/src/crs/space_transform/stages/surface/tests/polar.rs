//! Actual selected polar bounds, physical gauges and literal chart distinctions.

use crate::crs::frame::Frame;
use crate::crs::{CoordinateBoxDomain, SpaceCoordinateTransform, TransformOptions};
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::{Bounds, Point};

fn cap(sign: f64, latitude: f64) -> Bounds {
    if sign > 0.0 {
        Bounds::new_raw(-180.0, latitude, 180.0, 90.0)
    } else {
        Bounds::new_raw(-180.0, -90.0, 180.0, -latitude)
    }
}

fn contains(bounds: Bounds, point: Point) -> bool {
    bounds.minx() <= point.x
        && point.x <= bounds.maxx()
        && bounds.miny() <= point.y
        && point.y <= bounds.maxy()
}

#[rstest::rstest]
#[case::fixed_north("EPSG:4326", "EPSG:3413", 1.0, false, false)]
#[case::fixed_south("EPSG:4326", "EPSG:3031", -1.0, false, false)]
#[case::native_crs84("OGC:CRS84", "EPSG:3413", 1.0, true, true)]
#[case::native_ellipsoid(
    "+proj=longlat +datum=WGS84 +type=crs",
    "+proj=stere +datum=WGS84 +lat_0=90 +lat_ts=70 +lon_0=17 +x_0=1234 +y_0=-5678 +units=km +type=crs",
    1.0,
    true,
    true
)]
#[case::native_sphere_north(
    "+proj=longlat +R=3 +type=crs",
    "+proj=stere +R=3 +lat_0=90 +lon_0=31 +x_0=7 +y_0=-11 +units=m +type=crs",
    1.0,
    true,
    false
)]
#[case::native_sphere_south(
    "+proj=longlat +R=3 +type=crs",
    "+proj=stere +R=3 +lat_0=-90 +lon_0=-23 +x_0=7 +y_0=-11 +units=m +type=crs",
    -1.0, true, false,
)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot resolve or execute actual polar CRS operations"
)]
fn represented_poles_have_bounded_images_restrictions_and_physical_gauges(
    #[case] geographic_crs: &str,
    #[case] projected_crs: &str,
    #[case] sign: f64,
    #[case] native: bool,
    #[case] finite_native_antipode: bool,
) {
    let frame = Frame::Crs(geographic_crs.into());
    let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
    let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
    let literal = Space::planar(frame);
    let projected = Space::planar(Frame::Crs(projected_crs.into()));
    let forward =
        SpaceCoordinateTransform::new(&spherical, projected.clone(), TransformOptions::default())
            .unwrap();
    let literal_forward =
        SpaceCoordinateTransform::new(&literal, projected.clone(), TransformOptions::default())
            .unwrap();
    let chart_forward =
        SpaceCoordinateTransform::new(&chart, projected.clone(), TransformOptions::default())
            .unwrap();
    let pole = Point::new_raw_xy(0.0, sign * 90.0);
    let (origin, radius) = SpaceCoordinateTransform::with_requests(
        &[&forward, &literal_forward, &chart_forward],
        |held| {
            let [first_held, second_held, third_held] = held else {
                unreachable!("one loan per requested fixture operation");
            };
            let observation = first_held.observe_sample(pole)?;
            assert_eq!(
                first_held.in_core_operation().is_none(),
                native,
                "the actual held executor must exercise this case's owner",
            );
            if native {
                assert!(observation.trace().horizontal_stages().next().is_some());
            }
            let origin = observation.mapped();
            let broad = first_held
                .coordinate_box_image_observed(cap(sign, 80.0), &observation)?
                .expect("a complete represented-pole cap has a finite outer image");
            let small = first_held
                .coordinate_box_image_observed(cap(sign, 88.0), &observation)?
                .expect("the same physical pole remains bounded under refinement");
            assert_eq!(broad.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(broad.geometric_reversed, None);
            assert_eq!(small.geometric_reversed, None);
            for (small, broad) in small.image.iter().zip(broad.image) {
                assert!(small.upper() - small.lower() < (broad.upper() - broad.lower()) / 3.0);
            }
            assert!(
                !first_held
                    .coordinate_boxes_regularity_observed(&[(cap(sign, 80.0), &observation)])?
                    .expect("the actual spherical quotient map is regular at its represented pole")
                    .reversed()?,
            );
            let chart_observation = third_held.observe_sample(pole)?;
            assert!(
                third_held
                    .coordinate_boxes_regularity_observed(&[(cap(sign, 80.0), &chart_observation)])?
                    .is_some(),
            );
            let literal_observation = second_held.observe_sample(pole)?;
            assert!(
                second_held
                    .coordinate_box_image_observed(cap(sign, 80.0), &literal_observation)?
                    .is_some(),
                "finite outer transport also applies to literal coordinates",
            );
            assert!(
                second_held.coordinate_box_regularity(cap(sign, 80.0))?.is_none(),
                "different literal longitudes at the pole are not an injective Cartesian bank",
            );
            let normal = [
                -std::f64::consts::PI,
                cap(sign, 80.0).miny().to_radians(),
                std::f64::consts::PI,
                cap(sign, 80.0).maxy().to_radians(),
            ];
            let normal_cover = first_held
                .polar_normal_source_box(normal)?
                .expect("the original normal-sphere pole cover can use the complete ingress sheet");
            assert!(contains(normal_cover, pole));
            for longitude in [-180.0, -90.0, 0.0, 90.0, 180.0] {
                for latitude in [80.0, 85.0, 90.0] {
                    let actual = first_held.map_sample_xy(Point::new_raw_xy(longitude, sign * latitude))?;
                    for (axis, coordinate) in broad.image.iter().zip([actual.x, actual.y]) {
                        assert!(axis.lower() <= coordinate && coordinate <= axis.upper());
                    }
                }
            }
            let radius = (broad.image[0].upper() - broad.image[0].lower())
                .max(broad.image[1].upper() - broad.image[1].lower()) / 2.0;
            let full = Bounds::new_raw(-180.0, -90.0, 180.0, 90.0);
            assert_eq!(
                first_held.polar_normal_source_box([
                    -std::f64::consts::PI,
                    -std::f64::consts::FRAC_PI_2,
                    std::f64::consts::PI,
                    std::f64::consts::FRAC_PI_2,
                ])?,
                Some(full),
                "the actual polar owner lends physical Full ingress before Source sampler admission",
            );
            assert!(
                first_held.coordinate_box_image_observed(full, &observation)?.is_none(),
                "a finite target cover does not make the undefined antipode part of a whole-source map",
            );
            assert!(first_held.coordinate_box_regularity(full)?.is_none());
            let window = |half: f64| Bounds::new_raw(
                origin.x - half, origin.y - half, origin.x + half, origin.y + half,
            );
            let large_cover = first_held
                .coordinate_source_cover(full, window(radius / 2.0))?
                .expect("bounded Full restriction does not require a finite image of Full")
                .source_bounds()?.unwrap();
            let small_cover = first_held
                .coordinate_source_cover(full, window(radius / 8.0))?
                .unwrap()
                .source_bounds()?.unwrap();
            assert!(contains(large_cover, pole) && contains(small_cover, pole));
            assert!(
                small_cover.maxy() - small_cover.miny()
                    < (large_cover.maxy() - large_cover.miny()) / 2.0,
                "target restriction must shrink the polar latitude cover",
            );
            assert!(
                first_held
                    .coordinate_box_regularity(cap(-sign, 80.0))?
                    .is_none(),
            );
            let antipode = first_held.observe_source_execution(Point::new_raw_xy(0.0, -sign * 90.0))?;
            assert_eq!(antipode.outcome().is_ok(), finite_native_antipode);
            // The pinned ellipsoidal native formula can return a very large
            // finite spelling at the mathematical antipode. That observation
            // is not domain or physical-regularity evidence.
            if let Ok(mapped) = antipode.outcome() {
                assert!(mapped.x.is_finite() && mapped.y.is_finite());
            }
            Ok((origin, radius))
        },
    )
    .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, spherical, TransformOptions::default()).unwrap();
    let literal_inverse =
        SpaceCoordinateTransform::new(&projected, literal, TransformOptions::default()).unwrap();
    SpaceCoordinateTransform::with_requests(&[&inverse, &literal_inverse], |held| {
        let [first_held, second_held] = held else {
            unreachable!("one loan per requested fixture operation");
        };
        let source = Bounds::new_raw(
            origin.x - radius,
            origin.y - radius,
            origin.x + radius,
            origin.y + radius,
        );
        let small_source = Bounds::new_raw(
            origin.x - radius / 4.0,
            origin.y - radius / 4.0,
            origin.x + radius / 4.0,
            origin.y + radius / 4.0,
        );
        let observation = first_held.observe_sample(origin)?;
        let image = first_held
            .coordinate_box_image_observed(source, &observation)?
            .expect("the inverse image includes its represented physical pole");
        let small_image = first_held
            .coordinate_box_image_observed(small_source, &observation)?
            .unwrap();
        assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
        assert_eq!(image.geometric_reversed, None);
        assert!(
            small_image.image[1].upper() - small_image.image[1].lower()
                < (image.image[1].upper() - image.image[1].lower()) / 2.0,
        );
        let regularity = first_held
            .coordinate_geographic_boxes_regularity([(source, &observation)])?
            .expect("physical inverse regularity uses the actual omitted-pole gauge");
        assert!(!regularity.reversed()?);
        assert_eq!(regularity.excluded_target_site()?.y, -sign * 90.0);
        let literal_observation = second_held.observe_sample(origin)?;
        assert!(
            second_held
                .coordinate_box_image_observed(source, &literal_observation)?
                .is_some(),
        );
        assert!(second_held.coordinate_box_regularity(source)?.is_none());
        let cover = first_held
            .coordinate_source_cover(source, cap(sign, 88.0))?
            .expect("a target cap including its pole has a useful plane preimage")
            .source_bounds()?
            .unwrap();
        assert!(contains(cover, origin));
        assert!(cover.maxx() - cover.minx() < (source.maxx() - source.minx()) / 3.0);
        assert!(cover.maxy() - cover.miny() < (source.maxy() - source.miny()) / 3.0);
        for point in [
            origin,
            Point::new_raw_xy(source.minx(), source.maxy()),
            Point::new_raw_xy(source.maxx(), source.miny()),
        ] {
            let actual = first_held.map_sample_xy(point)?;
            for (axis, coordinate) in image.image.iter().zip([actual.x, actual.y]) {
                assert!(axis.lower() <= coordinate && coordinate <= axis.upper());
            }
        }
        Ok(())
    })
    .unwrap();
}

#[rstest::rstest]
#[case::hughes("EPSG:3411", false)]
#[case::hughes_south("EPSG:3412", false)]
#[case::over("EPSG:3413", true)]
#[case::best("EPSG:3413", false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native projection operations")]
fn native_polar_reference_on_plane(#[case] source: &str, #[case] force_over: bool) {
    let source = Space::planar(Frame::Crs(source.into()));
    let target = Space::planar(Frame::Crs("EPSG:4326".into()));
    let transform = SpaceCoordinateTransform::new(&source, target, TransformOptions {
        only_best: Some(true),
        force_over,
        ..TransformOptions::default()
    })
    .unwrap();
    transform
        .with_request(|held| {
            let bounds = Bounds::new_raw(-500_000., -500_000., 500_000., 500_000.);
            let crate::crs::InverseDomain::Polar { origin, .. } = held
                .inverse_surface(bounds)?
                .expect("admitted inverse on complete planar hull")
                .domain
            else {
                panic!("expected a polar inverse")
            };
            assert!(crate::geometry::same_point(
                origin,
                Point::new_raw_xy(0., 0.)
            ));
            Ok(())
        })
        .unwrap();
}
