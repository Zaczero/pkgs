//! Actual spherical/general/ellipsoidal sinusoidal constructor profiles.

use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Backend, Projection, StageProgram, inspect_kernel};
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
#[case::sphere("sinu", "+R=3", true)]
#[case::ellipsoid("sinu", "+datum=WGS84", true)]
#[case::eckert_six("eck6", "+R=3", false)]
#[case::flat_polar("mbtfps", "+R=3", false)]
#[case::general_newton("gn_sinu +m=1 +n=2.6", "+R=3", false)]
#[case::general_above_root_seed("gn_sinu +m=1 +n=1.2", "+R=3", false)]
#[case::general_negative_first_iterate("gn_sinu +m=0.5 +n=0.01", "+R=3", false)]
#[case::general_guarded_asin("gn_sinu +m=0 +n=0.9", "+R=3", false)]
#[case::urmaev("urmfps +n=0.6", "+R=3", true)]
#[case::urmaev_n_one("urmfps +n=1", "+R=3", true)]
#[case::wagner_one("wag1", "+R=3", true)]
#[case::wagner_two("wag2", "+R=3", true)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native sinusoidal callbacks"
)]
fn actual_sinusoidal_profiles_preserve_images_frames_and_native_modes(
    #[case] projection: &str,
    #[case] body: &str,
    #[case] tight_cover: bool,
) {
    let geographic = Space::planar(Frame::Crs(format!("+proj=longlat {body} +type=crs").into()));
    let projected = Space::planar(Frame::Crs(
        format!("+proj={projection} {body} +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs").into(),
    ));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let seed = Point::new_raw_xy(20.0, 30.0);
    let (mapped, half) = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("actual native sinusoidal required")
            };
            assert!(
                table.stages().iter().any(|stage| matches!(
                    stage.kernel.projection(),
                    Some(Projection::Sinusoidal(_))
                ))
            );
            let bounds = around(seed, 0.5);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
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
                * 0.01;
            let cover = held
                .coordinate_source_cover_observed(bounds, around(mapped, half), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            if tight_cover {
                assert!(cover.maxx() - cover.minx() < 0.25);
                assert!(cover.maxy() - cover.miny() < 0.25);
            }
            Ok((mapped, half))
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let image = held
                .coordinate_box_image_observed(
                    Bounds::new_raw(mapped.x, mapped.y, mapped.x, mapped.y),
                    &observation,
                )?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            let actual = observation.mapped();
            assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            let bounds = around(mapped, half);
            let cover = held
                .coordinate_source_cover_observed(bounds, around(actual, 0.001), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, mapped));
            if tight_cover {
                assert!(cover.maxx() - cover.minx() < 2.0 * half);
                assert!(cover.maxy() - cover.miny() < 2.0 * half);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native sinusoidal guards")]
fn native_sinusoidal_ellipsoid_inverse_keeps_its_pole_excess_failure() {
    let source = Space::planar(Frame::Crs("+proj=sinu +datum=WGS84 +type=crs".into()));
    let target = Space::planar(Frame::Crs("EPSG:4326".into()));
    let inverse =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let outside = Point::new_raw_xy(0.0, 12_000_000.0);
            held.observe_source_execution(outside)?
                .outcome()
                .unwrap_err();
            let image = held.coordinate_box_image_observed(
                Bounds::new_raw(outside.x, outside.y, outside.x, outside.y),
                &observation,
            )?;
            assert!(image.is_none_or(|image| image.domain == CoordinateBoxDomain::Unresolved));
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::urmaev("urmfps +n=0.6")]
#[case::wagner_two("wag2")]
#[cfg_attr(miri, ignore = "Miri cannot execute actual scaled-sine inverse guards")]
fn scaled_sine_inverse_retains_actual_guarded_asin_failure(#[case] projection: &str) {
    let source = Space::planar(Frame::Crs(
        format!("+proj={projection} +R=1 +type=crs").into(),
    ));
    let target = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("actual scaled-sine native profile required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::Sinusoidal(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            assert_eq!(raw.mode, 2);
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let outside = Point::new_raw_xy(0.0, raw.scale[1] * 1.4);
            held.observe_source_execution(outside)?
                .outcome()
                .unwrap_err();
            let image = held.coordinate_box_image_observed(
                Bounds::new_raw(outside.x, outside.y, outside.x, outside.y),
                &observation,
            )?;
            assert!(image.is_none_or(|image| image.domain == CoordinateBoxDomain::Unresolved));
            Ok(())
        })
        .unwrap();
}
