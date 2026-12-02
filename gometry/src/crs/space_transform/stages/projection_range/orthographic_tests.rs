//! Actual native orthographic aspects, visibility and directional inverse banks.

use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Backend, Projection, StageProgram};
use crate::crs::{CoordinateBoxDomain, SpaceCoordinateTransform, TransformOptions};
use crate::geometry::space::Space;
use crate::geometry::{Bounds, Point};

fn around(point: Point, half: f64) -> Bounds {
    Bounds::new_raw(
        point.x - half,
        point.y - half,
        point.x + half,
        point.y + half,
    )
}

fn contains(bounds: Bounds, point: Point) -> bool {
    bounds.minx() <= point.x
        && point.x <= bounds.maxx()
        && bounds.miny() <= point.y
        && point.y <= bounds.maxy()
}

#[rstest::rstest]
#[case::sphere_equatorial(
    "+proj=longlat +R=3 +type=crs",
    "+proj=ortho +R=3 +lat_0=0 +lon_0=17 +alpha=13 +k=0.8 +x_0=7 +y_0=-11 +units=km +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::sphere_oblique(
    "+proj=longlat +R=3 +type=crs",
    "+proj=ortho +R=3 +lat_0=20 +lon_0=17 +alpha=13 +k=0.8 +x_0=7 +y_0=-11 +units=km +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::sphere_north(
    "+proj=longlat +R=3 +type=crs",
    "+proj=ortho +R=3 +lat_0=90 +lon_0=17 +type=crs",
    Point::new_raw_xy(20.0, 75.0),
    true
)]
#[case::sphere_south("+proj=longlat +R=3 +type=crs", "+proj=ortho +R=3 +lat_0=-90 +lon_0=17 +type=crs", Point::new_raw_xy(20.0, -75.0), true)]
#[case::ellipsoid_equatorial(
    "OGC:CRS84",
    "+proj=ortho +datum=WGS84 +lat_0=0 +lon_0=17 +alpha=13 +x_0=7 +y_0=-11 +units=km +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::ellipsoid_oblique(
    "OGC:CRS84",
    "+proj=ortho +datum=WGS84 +lat_0=20 +lon_0=17 +alpha=13 +x_0=7 +y_0=-11 +units=km +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::ellipsoid_north(
    "OGC:CRS84",
    "+proj=ortho +datum=WGS84 +lat_0=90 +lon_0=17 +type=crs",
    Point::new_raw_xy(20.0, 75.0),
    true
)]
#[case::ellipsoid_south("OGC:CRS84", "+proj=ortho +datum=WGS84 +lat_0=-90 +lon_0=17 +type=crs", Point::new_raw_xy(20.0, -75.0), true)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native orthographic callbacks"
)]
fn captured_orthographic_forward_profiles_keep_aspect_rotation_and_frame(
    #[case] geographic: &str,
    #[case] projected: &str,
    #[case] seed: Point,
    #[case] check_inverse: bool,
) {
    let source = Space::planar(Frame::Crs(geographic.into()));
    let target = Space::planar(Frame::Crs(projected.into()));
    let forward =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    let (mapped, half) = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the actual native orthographic constructor is required")
            };
            assert!(table.stages().iter().any(|stage| matches!(
                stage.kernel.projection(),
                Some(Projection::Orthographic(_))
            )));
            let mapped = observation.mapped();
            let point_image = held
                .coordinate_box_image_observed(
                    Bounds::new_raw(seed.x, seed.y, seed.x, seed.y),
                    &observation,
                )?
                .unwrap();
            assert!(
                point_image.image[0].lower() <= mapped.x
                    && mapped.x <= point_image.image[0].upper()
            );
            assert!(
                point_image.image[1].lower() <= mapped.y
                    && mapped.y <= point_image.image[1].upper()
            );
            let bounds = around(seed, 0.5);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            for point in [
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let actual = held.map_sample_xy(point)?;
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            }
            let half = image
                .image
                .into_iter()
                .map(|axis| axis.upper() - axis.lower())
                .fold(f64::INFINITY, f64::min)
                * 0.01;
            let cover = held
                .coordinate_source_cover_observed(bounds, around(mapped, half), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 0.25);
            assert!(cover.maxy() - cover.miny() < 0.25);
            Ok((mapped, half))
        })
        .unwrap();
    if check_inverse {
        let inverse =
            SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
        inverse
            .with_request(|held| {
                let observation = held.observe_sample(mapped)?;
                let actual = observation.mapped();
                let bounds = around(mapped, half);
                let image = held
                    .coordinate_box_image_observed(bounds, &observation)?
                    .unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(image.geometric_reversed, Some(false));
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
                let cover = held
                    .coordinate_source_cover_observed(bounds, around(actual, 0.001), &observation)?
                    .unwrap()
                    .source_bounds()?
                    .unwrap();
                assert!(contains(cover, mapped));
                assert!(cover.maxx() - cover.minx() < bounds.maxx() - bounds.minx());
                assert!(cover.maxy() - cover.miny() < bounds.maxy() - bounds.miny());
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native orthographic guards")]
fn native_orthographic_backside_failure_and_spherical_inverse_halo_remain_distinct() {
    let source = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let projected = Space::planar(Frame::Crs(
        "+proj=ortho +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let forward =
        SpaceCoordinateTransform::new(&source, projected.clone(), TransformOptions::default())
            .unwrap();
    forward
        .with_request(|held| {
            let failed = held.observe_source_execution(Point::new_raw_xy(170.0, 0.0))?;
            failed.outcome().unwrap_err();
            Ok(())
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let source = Point::new_raw_xy(1.0 + 5e-11, 0.0);
            let observation = held.observe_sample(source)?;
            assert!((observation.mapped().x - 90.0).abs() < 1e-8);
            let image = held
                .coordinate_box_image_observed(
                    Bounds::new_raw(source.x, source.y, source.x, source.y),
                    &observation,
                )?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, None);
            let failed = held.observe_source_execution(Point::new_raw_xy(1.0 + 2e-10, 0.0))?;
            failed.outcome().unwrap_err();
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual ellipsoidal native visibility"
)]
fn ellipsoidal_forward_cover_retains_the_actual_native_backside_collar() {
    let source = Space::planar(Frame::Crs("EPSG:4326".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=ortho +datum=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let forward =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    forward
        .with_request(|held| {
            let seed = Point::new_raw_xy(90.0 + 2e-9, 0.0);
            let observation = held.observe_sample(seed)?;
            let bounds = Bounds::new_raw(90.0 + 1e-9, -1e-6, 90.0 + 3e-9, 1e-6);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, None);
            let cover = held
                .coordinate_source_cover_observed(
                    bounds,
                    around(observation.mapped(), 1e-5),
                    &observation,
                )?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(cover.minx() <= bounds.minx() && cover.maxx() >= bounds.maxx());
            assert!(cover.miny() <= bounds.miny() && cover.maxy() >= bounds.maxy());
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::north(90, 75.0)]
#[case::south(-90, -75.0)]
#[case::equatorial(0, 30.0)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native ellipsoidal orthographic inverse"
)]
fn ellipsoidal_closed_inverse_modes_use_their_actual_guards_and_framing(
    #[case] origin: i32,
    #[case] latitude: f64,
) {
    let geographic = Space::planar(Frame::Crs("EPSG:4326".into()));
    let projected = Space::planar(Frame::Crs(format!(
        "+proj=ortho +datum=WGS84 +lat_0={origin} +lon_0=17 +alpha=13 +x_0=7 +y_0=-11 +units=km +type=crs",
    ).into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let mapped = forward
        .with_request(|held| held.map_sample_xy(Point::new_raw_xy(20.0, latitude)))
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let bounds = around(mapped, 0.01);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            for source in [
                mapped,
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let actual = held.map_sample_xy(source)?;
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            }
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::equatorial_inner_halo(0, 1.0 + 2e-12, true)]
#[case::equatorial_outside_ellipse(0, 1.0 + 1e-11, false)]
#[case::polar_inner_squared_halo(90, 1.0 + 1e-11, true)]
#[case::polar_outside_squared_halo(90, 1.0 + 7e-11, false)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native inverse guard comparisons"
)]
fn ellipsoidal_inverse_halos_follow_the_selected_mode_not_spherical_radius(
    #[case] origin: i32,
    #[case] x: f64,
    #[case] admitted: bool,
) {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +a=1 +b=0.9 +type=crs".into()));
    let projected = Space::planar(Frame::Crs(
        format!("+proj=ortho +a=1 +b=0.9 +lat_0={origin} +lon_0=0 +type=crs").into(),
    ));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let point = Point::new_raw_xy(x, 0.0);
            let execution = held.observe_source_execution(point)?;
            assert_eq!(execution.outcome().is_ok(), admitted);
            if admitted {
                let Ok(observation) = execution.into_successful() else {
                    panic!("the required native halo execution succeeded")
                };
                let image = held
                    .coordinate_box_image_observed(Bounds::new_raw(x, 0.0, x, 0.0), &observation)?
                    .unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(image.geometric_reversed, None);
                let actual = observation.mapped();
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            }
            Ok(())
        })
        .unwrap();
}
