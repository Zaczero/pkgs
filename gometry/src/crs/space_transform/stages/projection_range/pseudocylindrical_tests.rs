//! Actual native width profiles, framed images and directional source relevance.

use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Backend, Projection, StageProgram, inspect_kernel};
use crate::crs::{
    CoordinateBoxDomain, CoordinateMapUse, SpaceCoordinateTransform, StageKernel, TransformOptions,
};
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
#[case::eckert_one("eck1")]
#[case::eckert_three("eck3")]
#[case::eckert_five("eck5")]
#[case::kavrayskiy_seven("kav7")]
#[case::wagner_six("wag6")]
#[case::putnins_one("putp1")]
#[case::putnins_three("putp3")]
#[case::putnins_three_prime("putp3p")]
#[case::putnins_five("putp5")]
#[case::putnins_five_prime("putp5p")]
#[case::winkel_one("wink1 +lat_ts=30")]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection callbacks"
)]
fn captured_native_width_profiles_preserve_frames_and_directional_covers(#[case] projection: &str) {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let projected = Space::planar(Frame::Crs(
        format!("+proj={projection} +R=3 +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs").into(),
    ));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let seed = Point::new_raw_xy(20.0, 30.0);
    let mapped = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the actual native width callback is required")
            };
            assert!(table.stages().iter().any(|stage| matches!(
                stage.kernel.projection(),
                Some(Projection::Pseudocylindrical(_))
            )));
            let actual = observation.mapped();
            let point = Bounds::new_raw(seed.x, seed.y, seed.x, seed.y);
            let point_image = held
                .coordinate_box_image_observed(point, &observation)?
                .unwrap();
            assert!(
                point_image.image[0].lower() <= actual.x
                    && actual.x <= point_image.image[0].upper()
            );
            assert!(
                point_image.image[1].lower() <= actual.y
                    && actual.y <= point_image.image[1].upper()
            );
            let bounds = around(seed, 0.5);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            for source in [
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let mapped = held.map_sample_xy(source)?;
                assert!(image.image[0].lower() <= mapped.x && mapped.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= mapped.y && mapped.y <= image.image[1].upper());
            }
            let field = held
                .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Field)?
                .unwrap();
            assert!(field.requirements()?.is_empty());
            assert_eq!(field.reversed()?, None);
            let cover = held
                .coordinate_source_cover_observed(bounds, around(actual, 1e-6), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 0.1);
            assert!(cover.maxy() - cover.miny() < 0.1);
            Ok(actual)
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let output = observation.mapped();
            let bounds = around(mapped, 1e-5);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert!(image.image[0].lower() <= output.x && output.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= output.y && output.y <= image.image[1].upper());
            let cover = held
                .coordinate_source_cover_observed(bounds, around(output, 0.001), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, mapped));
            assert!(cover.maxx() - cover.minx() < 1e-5);
            assert!(cover.maxy() - cover.miny() < 1e-5);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection callbacks"
)]
fn native_zero_width_inverse_retains_its_real_denominator_failure() {
    let projected = Space::planar(Frame::Crs("+proj=wag6 +R=1 +type=crs".into()));
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let outside = Point::new_raw_xy(0.0, 2.0);
            let failed = held.observe_source_execution(outside)?;
            failed.outcome().unwrap_err();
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
#[case::quadratic("putp3")]
#[case::quadratic_prime("putp3p")]
#[case::root_difference("putp5")]
#[case::root_difference_prime("putp5p")]
#[cfg_attr(miri, ignore = "Miri cannot execute actual Putnins callback profiles")]
fn native_putnins_high_latitudes_keep_unclamped_width_and_inverse_denominators(
    #[case] projection: &str,
) {
    let source = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        format!("+proj={projection} +R=1 +lon_0=17 +type=crs").into(),
    ));
    let forward =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    let seed = Point::new_raw_xy(20.0, 89.0);
    let mapped = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let image = held
                .coordinate_box_image_observed(around(seed, 0.01), &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            let actual = observation.mapped();
            assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            Ok(actual)
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let image = held
                .coordinate_box_image_observed(around(mapped, 1e-8), &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            let actual = observation.mapped();
            assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual signed Winkel width")]
fn winkel_one_signed_width_preserves_directional_orientation() {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let projected = Space::planar(Frame::Crs("+proj=wink1 +lat_ts=120 +R=1 +type=crs".into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let seed = Point::new_raw_xy(3.0, 80.0);
    let mapped = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let image = held
                .coordinate_box_image_observed(around(seed, 0.1), &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(true));
            let actual = observation.mapped();
            assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            Ok(actual)
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let image = held
                .coordinate_box_image_observed(around(mapped, 1e-6), &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(true));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual Winkel inverse overflow")]
fn winkel_one_inverse_preserves_numerator_overflow_despite_a_finite_reassociated_result() {
    use crate::crs::in_core::bounds::pseudocylindrical::Pseudocylindrical;
    use crate::geometry::interval::Interval;
    let projected = Space::planar(Frame::Crs("+proj=wink1 +lat_ts=0 +R=1 +type=crs".into()));
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("actual Winkel callback required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::Pseudocylindrical(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            assert_eq!(raw.profile, 5);
            let outside = Point::new_raw_xy(f64::MAX * 0.75, 0.0);
            held.observe_source_execution(outside)?
                .outcome()
                .unwrap_err();
            let image = Pseudocylindrical::capture(raw)
                .unwrap()
                .image(-1, [
                    Interval::exact(outside.x),
                    Interval::exact(outside.y),
                    Interval::exact(0.0),
                    Interval::exact(0.0),
                ])
                .unwrap();
            assert!(
                !image.domain_admitted,
                "the actual inverse multiplies 2*x before division"
            );
            assert_eq!(image.reversed, None);
            Ok(())
        })
        .unwrap();
}
