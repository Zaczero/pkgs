//! Actual AEA/LEAC constructors and the distinct fixed/native inverse profiles.

use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Backend, StageProgram, inspect_kernel};
use crate::crs::{CoordinateBoxDomain, SpaceCoordinateTransform, StageKernel, TransformOptions};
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
#[case::sphere_north(
    "+proj=longlat +R=3 +type=crs",
    "+proj=aea +R=3 +lat_1=20 +lat_2=40 +lat_0=10 +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::sphere_south("+proj=longlat +R=3 +type=crs", "+proj=aea +R=3 +lat_1=-20 +lat_2=-40 +lat_0=-10 +lon_0=-23 +type=crs", Point::new_raw_xy(-20.0, -30.0), true)]
#[case::ellipsoid(
    "OGC:CRS84",
    "+proj=aea +datum=WGS84 +lat_1=20 +lat_2=40 +lon_0=17 +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::leac_north(
    "OGC:CRS84",
    "+proj=leac +datum=WGS84 +lat_1=40 +lon_0=17 +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::leac_south("+proj=longlat +R=3 +type=crs", "+proj=leac +R=3 +south +lat_1=-40 +lon_0=-23 +type=crs", Point::new_raw_xy(-20.0, -30.0), true)]
#[case::fixed("EPSG:4269", "EPSG:5070", Point::new_raw_xy(-100.0, 40.0), false)]
#[case::bracketed(
    "+proj=longlat +a=3 +rf=120 +type=crs",
    "+proj=aea +a=3 +rf=120 +lat_1=20 +lat_2=40 +lon_0=17 +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::strong_flattening(
    "+proj=longlat +a=3 +rf=2 +type=crs",
    "+proj=aea +a=3 +rf=2 +lat_1=20 +lat_2=40 +lon_0=17 +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual CRS constructors")]
fn signed_equal_area_cones_have_directional_images_and_bounded_preimages(
    #[case] geographic: &str,
    #[case] projected: &str,
    #[case] seed: Point,
    #[case] native: bool,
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
            assert_eq!(matches!(program.backend, Backend::Native { .. }), native);
            if let Backend::Native { .. } = &program.backend {
                let raw = inspect_kernel(held, |_, kernel| {
                    if let StageKernel::EqualAreaCone(raw) = kernel {
                        Some(raw)
                    } else {
                        None
                    }
                });
                assert_eq!(raw.parameters[0].is_sign_negative(), seed.y < 0.0);
            }
            let bounds = around(seed, 1.0);
            assert!(
                !held
                    .coordinate_box_regularity(bounds)?
                    .unwrap()
                    .reversed()?
            );
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            for point in [
                seed,
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let actual = held.map_sample_xy(point)?;
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            }
            let mapped = observation.mapped();
            let half = image
                .image
                .into_iter()
                .map(|axis| axis.upper() - axis.lower())
                .fold(f64::INFINITY, f64::min)
                * 0.02;
            let cover = held
                .coordinate_source_cover_observed(bounds, around(mapped, half), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 0.5);
            assert!(cover.maxy() - cover.miny() < 0.5);
            Ok((mapped, half))
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let bounds = around(mapped, half);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            assert!(held.coordinate_box_regularity(bounds)?.is_some());
            let cover = held
                .coordinate_source_cover_observed(
                    bounds,
                    around(observation.mapped(), 0.005),
                    &observation,
                )?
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

#[rstest::rstest]
#[case::sphere(
    "+proj=longlat +R=1 +type=crs",
    "+proj=aea +R=1 +lat_1=20 +lat_2=40 +type=crs"
)]
#[case::ellipsoid(
    "+proj=longlat +a=1 +rf=298.257223563 +type=crs",
    "+proj=aea +a=1 +rf=298.257223563 +lat_1=20 +lat_2=40 +type=crs"
)]
#[case::bracketed(
    "+proj=longlat +a=1 +rf=120 +type=crs",
    "+proj=aea +a=1 +rf=120 +lat_1=20 +lat_2=40 +type=crs"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native projections")]
fn installed_native_inverse_validates_outlying_ratios_even_at_the_apex(
    #[case] geographic: &str,
    #[case] projected: &str,
) {
    let geographic = Space::planar(Frame::Crs(geographic.into()));
    let projected = Space::planar(Frame::Crs(projected.into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("the real native cone is required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::EqualAreaCone(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            // Radius-one metre framing preserves this actual native apex exactly.
            for point in [
                Point::new_raw_xy(100.0, 100.0),
                Point::new_raw_xy(0.0, raw.parameters[3]),
            ] {
                let failed = held.observe_source_execution(point)?;
                failed.outcome().unwrap_err();
                let image = held.coordinate_box_image_observed(
                    Bounds::new_raw(point.x, point.y, point.x, point.y),
                    &observation,
                )?;
                assert!(image.is_none_or(|image| image.domain == CoordinateBoxDomain::Unresolved));
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native projections")]
fn installed_native_ellipsoid_inverts_an_interior_ratio_instead_of_snapping_a_pole_band() {
    let geographic = Space::planar(Frame::Crs("OGC:CRS84".into()));
    let projected = Space::planar(Frame::Crs(
        "+proj=aea +datum=WGS84 +lat_1=20 +lat_2=40 +type=crs".into(),
    ));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let mapped = forward
        .with_request(|held| held.map_sample_xy(Point::new_raw_xy(10.0, 89.99)))
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            // A microdegree distinguishes the discarded 0.01-degree pole snap.
            assert!((observation.mapped().y - 89.99).abs() < 1e-6);
            let image = held
                .coordinate_box_image_observed(around(mapped, 0.0001), &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::series(
    "+proj=longlat +a=3 +rf=200 +type=crs",
    "+proj=aea +a=3 +rf=200 +lat_1=20 +lat_2=40 +type=crs",
    false
)]
#[case::bracket(
    "+proj=longlat +a=3 +rf=120 +type=crs",
    "+proj=aea +a=3 +rf=120 +lat_1=20 +lat_2=40 +type=crs",
    true
)]
#[cfg_attr(miri, ignore = "Miri cannot capture actual native constructor modes")]
fn installed_native_inverse_mode_precedes_any_coefficient_copy(
    #[case] geographic: &str,
    #[case] projected: &str,
    #[case] bracketed: bool,
) {
    use crate::crs::in_core::bounds::latitude::Latitude;
    let projected = Space::planar(Frame::Crs(projected.into()));
    let inverse = SpaceCoordinateTransform::new(
        &projected,
        Space::planar(Frame::Crs(geographic.into())),
        TransformOptions::default(),
    )
    .unwrap();
    inverse
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("the actual native callback is required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::EqualAreaCone(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            assert_eq!(
                matches!(
                    Latitude::capture(raw.latitude).unwrap(),
                    Latitude::AuthalicBracket { .. }
                ),
                bracketed
            );
            Ok(())
        })
        .unwrap();
}
