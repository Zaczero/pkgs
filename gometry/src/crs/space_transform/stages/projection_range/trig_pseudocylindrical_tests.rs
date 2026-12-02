//! Actual STS constructors, finite directional images and latitude-first covers.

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
#[case::foucaut("fouc")]
#[case::kavrayskiy_v("kav5")]
#[case::quartic_authalic("qua_aut")]
#[case::mcbryde_thomas_sine("mbt_s")]
#[cfg_attr(miri, ignore = "Miri cannot execute the actual native STS callbacks")]
fn constructor_scaled_trigonometric_maps_keep_actual_directional_arithmetic(
    #[case] projection: &str,
) {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let projected = Space::planar(Frame::Crs(
        format!("+proj={projection} +R=3 +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs").into(),
    ));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let seed = Point::new_raw_xy(20.0, 31.0);
    let (mapped, half) = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the actual STS callback pair is required")
            };
            assert!(table.stages().iter().any(|stage| matches!(
                stage.kernel.projection(),
                Some(Projection::TrigPseudocylindrical(_))
            )));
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
            let half = image
                .image
                .into_iter()
                .map(|axis| axis.upper() - axis.lower())
                .fold(f64::INFINITY, f64::min)
                * 0.01;
            let mapped = observation.mapped();
            let source = held
                .coordinate_source_cover_observed(bounds, around(mapped, half), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(source, seed));
            assert!(source.maxx() - source.minx() < 0.25);
            assert!(source.maxy() - source.miny() < 0.25);
            Ok((mapped, half))
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let image = held
                .coordinate_box_image_observed(around(mapped, half), &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            let actual = observation.mapped();
            assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            let source = held
                .coordinate_source_cover_observed(
                    around(mapped, half),
                    around(actual, 0.001),
                    &observation,
                )?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(source, mapped));
            assert!(source.maxx() - source.minx() < 2.0 * half);
            assert!(source.maxy() - source.miny() < 2.0 * half);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native guarded asin")]
fn native_sts_guarded_asin_rejects_excess_without_granting_a_geometry_bank() {
    use crate::geometry::interval::Interval;
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let projected = Space::planar(Frame::Crs("+proj=qua_aut +R=1 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("native STS required")
            };
            let profile = table
                .stages()
                .iter()
                .find_map(|stage| {
                    if let Some(Projection::TrigPseudocylindrical(profile)) =
                        stage.kernel.projection()
                    {
                        Some(*profile)
                    } else {
                        None
                    }
                })
                .unwrap();
            let halo = profile
                .image(-1, [
                    Interval::exact(0.0),
                    Interval::exact(2.0 * (1.0 + 5e-15)),
                    Interval::exact(0.0),
                    Interval::exact(0.0),
                ])
                .unwrap();
            assert!(halo.domain_admitted);
            assert_eq!(halo.reversed, None);
            let outside = Point::new_raw_xy(0.0, 2.0 * (1.0 + 2e-14));
            held.observe_source_execution(outside)?
                .outcome()
                .unwrap_err();
            let rejected = profile
                .image(-1, [
                    Interval::exact(outside.x),
                    Interval::exact(outside.y),
                    Interval::exact(0.0),
                    Interval::exact(0.0),
                ])
                .unwrap();
            assert!(!rejected.domain_admitted);
            assert_eq!(rejected.reversed, None);
            Ok(())
        })
        .unwrap();
}
