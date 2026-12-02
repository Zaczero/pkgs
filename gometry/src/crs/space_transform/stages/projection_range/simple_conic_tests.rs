//! Actual simple-conic constructor modes through shared signed-radius transport.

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
#[case::euler("euler", 1.0)]
#[case::murdoch_one("murd1", 1.0)]
#[case::murdoch_two("murd2", 1.0)]
#[case::murdoch_three("murd3", 1.0)]
#[case::perspective("pconic", 1.0)]
#[case::tissot("tissot", 1.0)]
#[case::vitkovsky("vitk1", 1.0)]
#[case::south_linear("euler", -1.0)]
#[case::south_tangent("murd2", -1.0)]
#[case::south_perspective("pconic", -1.0)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native simple-conic callbacks"
)]
fn actual_simple_conic_modes_preserve_signed_radius_frames_and_directional_covers(
    #[case] projection: &str,
    #[case] hemisphere: f64,
) {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let projected = Space::planar(Frame::Crs(format!(
        "+proj={projection} +R=3 +lat_1={} +lat_2={} +lat_0={} +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs",
        hemisphere * 20.0, hemisphere * 40.0, hemisphere * 10.0,
    ).into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let seed = Point::new_raw_xy(20.0, hemisphere * 30.0);
    let (mapped, half) = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("actual native conic required")
            };
            assert!(table.stages().iter().any(|stage| matches!(
                stage.kernel.projection(),
                Some(Projection::MeridionalCone(_))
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
            assert!(cover.maxx() - cover.minx() < 0.25);
            assert!(cover.maxy() - cover.miny() < 0.25);
            Ok((mapped, half))
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let bounds = around(mapped, half);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            let actual = observation.mapped();
            assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            let cover = held
                .coordinate_source_cover_observed(bounds, around(actual, 0.001), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, mapped));
            assert!(cover.maxx() - cover.minx() < 2.0 * half);
            assert!(cover.maxy() - cover.miny() < 2.0 * half);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native inverse apex behavior"
)]
fn simple_conic_apex_does_not_inherit_the_eqdc_pole_snap() {
    use crate::crs::in_core::bounds::meridional_cone::MeridionalCone;
    use crate::geometry::interval::Interval;
    let projected = Space::planar(Frame::Crs(
        "+proj=euler +R=1 +lat_1=30 +lat_2=60 +lat_0=0 +type=crs".into(),
    ));
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("actual native conic required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::MeridionalCone(parameters) = kernel {
                    Some(parameters)
                } else {
                    None
                }
            });
            assert_eq!(raw.radius_mode, 1);
            let apex = Point::new_raw_xy(0.0, raw.parameters[2]);
            let execution = held.observe_source_execution(apex)?;
            assert!(
                matches!(
                    execution.outcome().unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::Projection(_)
                    )
                ),
                "the ordinary geographic finalizer rejects the finite over-pole intercept",
            );
            let actual = execution
                .phases(crate::crs::NativePhaseKind::KernelOutput)
                .into_iter()
                .find(|phase| phase.mapping.method() == Some("euler"))
                .expect("the same failed execution retains the actual Euler kernel output");
            assert!(
                actual.point.y > std::f64::consts::FRAC_PI_2,
                "the actual simple-conic apex is its finite radial intercept, not EQDC's pole"
            );
            let image = MeridionalCone::capture(raw)
                .unwrap()
                .image(-1, [
                    Interval::exact(apex.x),
                    Interval::exact(apex.y),
                    Interval::exact(0.0),
                    Interval::exact(0.0),
                ])
                .unwrap();
            let latitude = actual.point.y;
            assert!(image.xy[1].lower() <= latitude && latitude <= image.xy[1].upper());
            assert_eq!(image.reversed, None);
            Ok(())
        })
        .unwrap();
}
