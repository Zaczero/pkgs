//! Actual equidistant-cone callbacks, scalar modes, framing and bounded transport.

use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Backend, StageProgram, inspect_kernel};
use crate::crs::{
    CoordinateBoxDomain, CoordinateMapUse, SpaceCoordinateTransform, StageKernel, TransformOptions,
};
use crate::geometry::interval::Interval;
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
    "+proj=eqdc +R=3 +lat_1=20 +lat_2=40 +lat_0=10 +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    false
)]
#[case::sphere_south("+proj=longlat +R=3 +type=crs", "+proj=eqdc +R=3 +lat_1=-20 +lat_2=-40 +lat_0=-10 +lon_0=-23 +type=crs", Point::new_raw_xy(-20.0, -30.0), false)]
#[case::ellipsoid(
    "OGC:CRS84",
    "+proj=eqdc +datum=WGS84 +lat_1=20 +lat_2=40 +lat_0=10 +lon_0=17 +x_0=70000 +y_0=-110000 +units=km +axis=wsu +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[case::strong_series(
    "+proj=longlat +a=3 +rf=2 +type=crs",
    "+proj=eqdc +a=3 +rf=2 +lat_1=20 +lat_2=40 +lat_0=10 +lon_0=17 +type=crs",
    Point::new_raw_xy(20.0, 30.0),
    true
)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection callbacks"
)]
fn native_meridional_cones_preserve_directional_coefficients_and_frame(
    #[case] geographic: &str,
    #[case] projected: &str,
    #[case] seed: Point,
    #[case] ellipsoidal: bool,
) {
    let geographic = Space::planar(Frame::Crs(geographic.into()));
    let projected = Space::planar(Frame::Crs(projected.into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let (mapped, half) = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("EQDC uses its actual native callback")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::MeridionalCone(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            assert_eq!(raw.latitude.kind != 0, ellipsoidal);
            assert_eq!(raw.parameters[0].is_sign_negative(), seed.y < 0.0);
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
            for point in [
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let actual = held.map_sample_xy(point)?;
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            }
            let loan = held
                .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Field)?
                .unwrap();
            assert!(loan.requirements()?.is_empty());
            assert_eq!(loan.reversed()?, None);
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
            let actual = observation.mapped();
            let bounds = around(mapped, half);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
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

#[rstest::rstest]
#[case::sphere(
    "+proj=longlat +R=1 +type=crs",
    "+proj=eqdc +R=1 +lat_1=20 +lat_2=40 +type=crs"
)]
#[case::ellipsoid(
    "+proj=longlat +a=1 +rf=298.257223563 +type=crs",
    "+proj=eqdc +a=1 +rf=298.257223563 +lat_1=20 +lat_2=40 +type=crs"
)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection callbacks"
)]
fn native_equidistant_apex_keeps_its_own_pole_branch(
    #[case] geographic: &str,
    #[case] projected: &str,
) {
    use crate::crs::in_core::bounds::meridional_cone::MeridionalCone;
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
                panic!("the actual native cone is required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::MeridionalCone(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            let apex = Point::new_raw_xy(0.0, raw.parameters[2]);
            let actual = held.map_sample_xy(apex)?;
            assert_eq!(actual.x, 0.0);
            assert_eq!(actual.y, 90.0);
            let image = MeridionalCone::capture(raw)
                .unwrap()
                .image(-1, [
                    Interval::exact(0.0),
                    Interval::exact(raw.parameters[2]),
                    Interval::exact(0.0),
                    Interval::exact(0.0),
                ])
                .unwrap();
            assert!(image.domain_admitted);
            assert_eq!(image.reversed, None);
            assert_eq!(image.xy[1], Interval::exact(std::f64::consts::FRAC_PI_2));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot capture actual native meridional coefficients"
)]
fn finite_meridional_execution_keeps_its_range_without_a_global_bank_prerequisite() {
    use crate::crs::in_core::bounds::latitude::Latitude;
    let geographic = Space::planar(Frame::Crs("+proj=longlat +a=1 +rf=2 +type=crs".into()));
    let projected = Space::planar(Frame::Crs("+proj=eqc +a=1 +rf=2 +type=crs".into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected, TransformOptions::default()).unwrap();
    forward
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("the actual meridional constructor is required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::Cylindrical(raw) = kernel {
                    Some(raw.latitude)
                } else {
                    None
                }
            });
            let latitude = Latitude::capture(raw).unwrap();
            let range = latitude
                .range(
                    1,
                    Interval::from_bounds(
                        -std::f64::consts::FRAC_PI_2,
                        std::f64::consts::FRAC_PI_2,
                    ),
                )
                .unwrap();
            assert!(range.lower().is_finite() && range.upper().is_finite());
            for phi in [-90.0, -45.0, 0.0, 45.0, 90.0] {
                let actual = held.map_sample_xy(Point::new_raw_xy(0.0, phi))?;
                assert!(range.lower() <= actual.y && actual.y <= range.upper());
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native inverse/finalization"
)]
fn inverse_cone_source_relevance_keeps_the_actual_finalized_longitude_copy() {
    let projected = Space::planar(Frame::Crs(
        "+proj=eqdc +R=1 +lat_1=20 +lat_2=40 +type=crs".into(),
    ));
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("the actual inverse cone is required")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::MeridionalCone(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            // Construct a real plane input in the native atan2 sector whose inverse
            // longitude is one full turn. Existing native finalization returns zero.
            let angle = raw.parameters[0] * std::f64::consts::TAU;
            assert!(angle > std::f64::consts::FRAC_PI_2 && angle < std::f64::consts::PI);
            let rho = raw.parameters[1];
            let input = Point::new_raw_xy(rho * angle.sin(), raw.parameters[2] - rho * angle.cos());
            let observation = held.observe_sample(input)?;
            assert!(observation.mapped().x.abs() < 1e-8);
            assert!(observation.mapped().y.abs() < 1e-8);
            let cover = held
                .coordinate_source_cover_observed(
                    around(input, 1e-5),
                    around(observation.mapped(), 1e-5),
                    &observation,
                )?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, input));
            assert!(cover.maxx() - cover.minx() < 1e-5);
            assert!(cover.maxy() - cover.miny() < 1e-5);
            Ok(())
        })
        .unwrap();
}
