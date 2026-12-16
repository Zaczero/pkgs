//! Actual constructor, framing and bounded-relevance controls for shared classes.

use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::{Backend, Projection, StageProgram, inspect_kernel};
use crate::crs::{
    CoordinateBoxDomain, CoordinateMapUse, SpaceCoordinateTransform, StageKernel, TransformOptions,
};
use crate::geometry::interval::Interval;
use crate::geometry::space::{GeometryModel, Space};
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
#[case::fixed("EPSG:3035", "EPSG:4258", 1.0)]
#[case::adaptive("EPSG:3035", "EPSG:4326", 1.0)]
#[case::native_south(
    "+proj=laea +lat_0=-52 +lon_0=10 +x_0=4321000 +y_0=3210000 +datum=WGS84 +units=m +type=crs",
    "EPSG:4326",
    -1.0
)]
#[cfg_attr(miri, ignore = "Miri cannot execute the CRS factory")]
fn inverse_equal_area_admits_continental_chart_extent(
    #[case] source: &str,
    #[case] target: &str,
    #[case] sign: f64,
) {
    let source = Space::planar(Frame::Crs(source.into()));
    let target = Space::new(Frame::Crs(target.into()), GeometryModel::Chart).unwrap();
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            // CORINE 100 m grid and its reflection about the equator. The
            // poleward extremum is not a corner: it lies on the central meridian.
            let edge = 3_210_000.0 + sign * 2_290_000.0;
            let opposite = 3_210_000.0 - sign * 2_310_000.0;
            let bounds = Bounds::new_raw(
                900_000.0,
                edge.min(opposite),
                7_400_000.0,
                edge.max(opposite),
            );
            let seed = Point::new_raw_xy(900_000.0, edge);
            let observation = held.observe_sample(seed)?;
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            let extreme = held.map_sample_xy(Point::new_raw_xy(4_321_000.0, edge))?;
            assert!(sign * extreme.y > 72.0);
            assert!(image.image[1].lower() <= extreme.y && extreme.y <= image.image[1].upper());
            let loan = held
                .coordinate_geographic_boxes_regularity([(bounds, &observation)])?
                .unwrap();
            assert!(!loan.reversed()?);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute the CRS factory")]
fn inverse_equal_area_branches_need_the_same_kernel_and_both_axis_maps() {
    use crate::crs::space_transform::stages::linear::source_box_input;
    use crate::crs::space_transform::stages::path::DirectionalPath;

    let inverse = |parameters: &str| {
        let definition = format!("+proj=laea +datum=WGS84 +type=crs {parameters}");
        SpaceCoordinateTransform::new(
            &Space::planar(Frame::Crs(definition.into())),
            Space::planar(Frame::Crs("EPSG:4326".into())),
            TransformOptions {
                allow_ballpark: Some(false),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let base = inverse("+lat_0=52 +lon_0=10");
    for (other, common) in [
        (inverse("+lat_0=52 +lon_0=10"), true),
        (inverse("+lat_0=52 +lon_0=10 +x_0=1"), false),
        (inverse("+lat_0=52 +lon_0=10 +units=km"), false),
        (inverse("+lat_0=51 +lon_0=10"), false),
        (inverse("+lat_0=52 +lon_0=11"), false),
    ] {
        SpaceCoordinateTransform::with_requests(&[&base, &other], |held| {
            // Compare real walks as alternatives without depending on the
            // catalog ever nominating these deliberately different frames.
            let programs = held
                .iter()
                .map(StageProgram::capture)
                .collect::<crate::error::Result<Vec<_>>>()?;
            let input = source_box_input(Bounds::new_raw(1.0, 1.0, 2.0, 2.0));
            let mut branches = Vec::new();
            for program in &programs {
                let path = program.directional_path(input, None)?.unwrap();
                assert_eq!(path.image()?.unwrap().reversed, Some(false));
                branches.push(path);
            }
            let combined = DirectionalPath::Alternatives {
                branches,
                invocation_admitted: true,
                choice_covered: true,
            };
            assert_eq!(combined.image()?.unwrap().reversed, common.then_some(false));
            Ok(())
        })
        .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native Gauss callbacks")]
fn captured_double_stereographic_uses_its_native_gauss_allocation_in_both_directions() {
    // A non-Greenwich meridian deliberately excludes the fixed shortcut.
    let source = Space::planar(Frame::Crs(
        "+proj=longlat +ellps=bessel +pm=paris +type=crs".into(),
    ));
    let target = Space::planar(Frame::Crs(
        concat!(
            "+proj=sterea +ellps=bessel +pm=paris +lat_0=52.1561605555556 ",
            "+lon_0=5.38763888888889 +k=0.9999079 +x_0=7 +y_0=-11 +units=km +type=crs",
        )
        .into(),
    ));
    let seed = Point::new_raw_xy(5.387_638_888_888_89, 52.156_160_555_555_6);
    let operation =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    let mapped = operation
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the non-Greenwich constructor must execute through the native owner");
            };
            assert!(
                table
                    .stages()
                    .iter()
                    .any(|stage| matches!(stage.kernel.projection(), Some(Projection::Sterea(_))))
            );
            let mapped = observation.mapped();
            assert!((mapped.x - 0.007).abs() < 1e-7);
            assert!((mapped.y + 0.011).abs() < 1e-7);
            let bounds = around(seed, 0.01);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            let cover = held
                .coordinate_source_cover_observed(bounds, around(mapped, 0.01), &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 0.01);
            Ok(mapped)
        })
        .unwrap();
    SpaceCoordinateTransform::new(&target, source, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let bounds = around(mapped, 0.1);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            for point in [
                mapped,
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let mapped = held.map_sample_xy(point)?;
                for (axis, value) in image.image.iter().zip([mapped.x, mapped.y]) {
                    assert!(axis.lower() <= value && value <= axis.upper());
                }
            }
            let cover = held
                .coordinate_source_cover_observed(
                    bounds,
                    around(observation.mapped(), 1e-5),
                    &observation,
                )?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, mapped));
            assert!(cover.maxx() - cover.minx() < 0.1);
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::laea("+proj=laea +a=6378137 +rf=2 +lat_0=10 +lon_0=17 +units=m +type=crs")]
#[case::cea("+proj=cea +a=6378137 +rf=2 +lat_ts=0 +lon_0=17 +units=m +type=crs")]
#[cfg_attr(miri, ignore = "Miri cannot execute native non-series authalic modes")]
fn nonseries_authalic_profiles_retain_the_actual_newton_inverse(#[case] projected: &str) {
    let source = Space::planar(Frame::Crs(
        "+proj=longlat +a=6378137 +rf=2 +type=crs".into(),
    ));
    let target = Space::planar(Frame::Crs(projected.into()));
    let seed = Point::new_raw_xy(20.0, 15.0);
    let forward =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    let mapped = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let bounds = around(seed, 0.01);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            let latitude = inspect_kernel(held, |_, kernel| match kernel {
                StageKernel::Azimuthal(raw) => Some(raw.latitude),
                StageKernel::Cylindrical(raw) => Some(raw.latitude),
                StageKernel::CommonParameters
                | StageKernel::Affine(_)
                | StageKernel::Axis(_)
                | StageKernel::Units(_)
                | StageKernel::CoordinateSet(_)
                | StageKernel::Helmert(_)
                | StageKernel::Radial(_)
                | StageKernel::Polar(_)
                | StageKernel::Mollweide(_)
                | StageKernel::EqualAreaCone(_)
                | StageKernel::MeridionalCone(_)
                | StageKernel::Pseudocylindrical(_)
                | StageKernel::Orthographic(_)
                | StageKernel::TrigPseudocylindrical(_)
                | StageKernel::Sinusoidal(_)
                | StageKernel::Sterea(_)
                | StageKernel::Mercator(_) => None,
            });
            assert_eq!(latitude.kind, 4);
            assert_eq!(latitude.eccentricity_squared, 0.75);
            assert!(
                latitude.inverse.into_iter().any(|c| c != 0.0),
                "the actual native seed, not a zero APA draft, must be retained"
            );
            Ok(observation.mapped())
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let bounds = around(mapped, 10.0);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .expect("the actual finite Newton program supplies inverse admission");
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            for point in [
                mapped,
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let actual = held.map_sample_xy(point)?;
                for (axis, value) in image.image.iter().zip([actual.x, actual.y]) {
                    assert!(axis.lower() <= value && value <= axis.upper());
                }
            }
            let loan = held
                .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Geometry)?
                .unwrap();
            assert!(loan.requirements()?.is_empty());
            assert_eq!(loan.reversed()?, Some(false));
            let cover = held
                .coordinate_source_cover_observed(
                    bounds,
                    around(observation.mapped(), 1e-6),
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
#[case::sphere_equatorial(
    "+proj=longlat +R=3 +type=crs",
    "+proj=laea +R=3 +type=crs",
    Point::new_raw_xy(0.0, 0.0),
    true
)]
#[case::sphere_oblique(
    "+proj=longlat +R=3 +type=crs",
    "+proj=laea +R=3 +lat_0=45 +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs",
    Point::new_raw_xy(20.0, 43.0),
    true
)]
#[case::sphere_north(
    "+proj=longlat +R=3 +type=crs",
    "+proj=laea +R=3 +lat_0=90 +type=crs",
    Point::new_raw_xy(20.0, 80.0),
    true
)]
#[case::sphere_south("+proj=longlat +R=3 +type=crs", "+proj=laea +R=3 +lat_0=-90 +type=crs", Point::new_raw_xy(-20.0, -80.0), true)]
#[case::ellipsoid_equatorial(
    "+proj=longlat +datum=WGS84 +type=crs",
    "+proj=laea +datum=WGS84 +type=crs",
    Point::new_raw_xy(0.0, 0.0),
    true
)]
#[case::ellipsoid_oblique(
    "+proj=longlat +datum=WGS84 +type=crs",
    "+proj=laea +datum=WGS84 +lat_0=45 +lon_0=17 +x_0=1234 +y_0=-5678 +units=km +type=crs",
    Point::new_raw_xy(20.0, 43.0),
    true
)]
#[case::ellipsoid_north(
    "+proj=longlat +datum=WGS84 +type=crs",
    "+proj=laea +datum=WGS84 +lat_0=90 +type=crs",
    Point::new_raw_xy(20.0, 80.0),
    true
)]
#[case::ellipsoid_south("+proj=longlat +datum=WGS84 +type=crs", "+proj=laea +datum=WGS84 +lat_0=-90 +type=crs", Point::new_raw_xy(-20.0, -80.0), true)]
#[case::fixed("EPSG:4258", "EPSG:3035", Point::new_raw_xy(10.0, 52.0), false)]
#[cfg_attr(miri, ignore = "Miri cannot execute the native CRS factory")]
fn equal_area_profiles_admit_complete_small_sources_and_shrink_bounded_relevance(
    #[case] source: &str,
    #[case] target: &str,
    #[case] seed: Point,
    #[case] native: bool,
) {
    let source = Space::planar(Frame::Crs(source.into()));
    let target = Space::planar(Frame::Crs(target.into()));
    let forward =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    let (mapped, projected_box) = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            assert_eq!(matches!(program.backend, Backend::Native { .. }), native);
            if let Backend::Native { table } = &program.backend {
                assert!(table.stages().iter().any(|stage| matches!(
                    stage.kernel.projection(),
                    Some(Projection::Azimuthal(_))
                )));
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
            let tight = held
                .coordinate_box_image_observed(around(seed, 0.1), &observation)?
                .unwrap();
            for (tight, broad) in tight.image.into_iter().zip(image.image) {
                assert!(tight.upper() - tight.lower() < (broad.upper() - broad.lower()) / 3.0);
            }
            for point in [
                seed,
                Point::new_raw_xy(bounds.minx(), bounds.maxy()),
                Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            ] {
                let mapped = held.map_sample_xy(point)?;
                assert!(image.image[0].lower() <= mapped.x && mapped.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= mapped.y && mapped.y <= image.image[1].upper());
            }
            let loan = held
                .selected_map_domain([(bounds, Some(&observation))], CoordinateMapUse::Geometry)?
                .unwrap();
            assert!(loan.requirements()?.is_empty());
            assert_eq!(loan.reversed()?, Some(false));
            let mapped = observation.mapped();
            let half = image
                .image
                .into_iter()
                .map(|axis| axis.upper() - axis.lower())
                .fold(f64::INFINITY, f64::min)
                * 0.03;
            let window = around(mapped, half);
            let cover = held
                .coordinate_source_cover_observed(bounds, window, &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 1.0);
            assert!(cover.maxy() - cover.miny() < 1.0);
            Ok((mapped, around(mapped, half)))
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let image = held
                .coordinate_box_image_observed(projected_box, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert!(held.coordinate_box_regularity(projected_box)?.is_some());
            for point in [
                mapped,
                Point::new_raw_xy(projected_box.minx(), projected_box.maxy()),
                Point::new_raw_xy(projected_box.maxx(), projected_box.miny()),
            ] {
                let actual = held.map_sample_xy(point)?;
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
            }
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::wgs84("OGC:CRS84", "+proj=eqc +lon_0=20 +datum=WGS84 +units=m +type=crs", Point::new_raw_xy(10.0, 5.0), [-1_113_194.907_932_735_7, 552_885.451_058_36], true)]
#[case::sphere("+proj=longlat +R=3 +type=crs", "+proj=eqc +R=3 +lat_ts=60 +lat_0=10 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs", Point::new_raw_xy(30.0, 40.0), [0.007_261_799_387_799_149, -0.009_429_203_673_205_104], false)]
#[case::high_latitude("OGC:CRS84", "+proj=eqc +datum=WGS84 +lat_0=75 +type=crs", Point::new_raw_xy(0.0, 75.0), [0.0, 0.0], true)]
#[case::equal_area_sphere("+proj=longlat +R=3 +type=crs", "+proj=cea +R=3 +lat_ts=60 +lat_0=12 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs", Point::new_raw_xy(30.0, 30.0), [0.007_261_799_387_799_149, -0.008], false)]
#[case::equal_area_ellipsoid("OGC:CRS84", "+proj=cea +datum=WGS84 +lat_ts=37 +lon_0=17 +x_0=7 +y_0=-11 +units=km +type=crs", Point::new_raw_xy(17.0, 0.0), [0.007, -0.011], true)]
#[case::central("+proj=longlat +R=3 +type=crs", "+proj=cc +R=3 +lat_0=12 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs", Point::new_raw_xy(30.0, 45.0), [0.007_523_598_775_598_299, -0.008], false)]
#[case::miller("+proj=longlat +R=3 +type=crs", "+proj=mill +R=3 +lat_0=12 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs", Point::new_raw_xy(30.0, 0.0), [0.007_523_598_775_598_299, -0.011], false)]
#[case::gall("+proj=longlat +R=3 +type=crs", "+proj=gall +R=3 +lat_0=12 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs", Point::new_raw_xy(30.0, 45.0), [0.007_370_240_244_846_531, -0.008_878_679_656_440_358], false)]
#[cfg_attr(miri, ignore = "Miri cannot execute the native CRS factory")]
fn cylindrical_profiles_use_actual_meridional_coefficients_and_frame(
    #[case] source: &str,
    #[case] target: &str,
    #[case] seed: Point,
    #[case] expected: [f64; 2],
    #[case] ellipsoidal: bool,
) {
    let source = Space::planar(Frame::Crs(source.into()));
    let target = Space::planar(Frame::Crs(target.into()));
    let forward =
        SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
            .unwrap();
    let mapped = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("the cylindrical family must use its held native callback");
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::Cylindrical(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            assert_eq!(raw.latitude.kind != 0, ellipsoidal);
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
            // One micrometre for metre outputs (one millimetre for kilometre
            // outputs) distinguishes native meridional northing and frame offsets.
            assert!((mapped.x - expected[0]).abs() < 1e-6);
            assert!((mapped.y - expected[1]).abs() < 1e-6);
            let bounds = around(seed, 0.5);
            assert!(held.coordinate_box_regularity(bounds)?.is_some());
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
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
            Ok(mapped)
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&target, source, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let actual = held.map_sample_xy(mapped)?;
            // The directional sixth-order meridional series is comfortably below a
            // tenth of a micrometre in angular distance for these WGS84 cases.
            assert!((actual.x - seed.x).abs() < 1e-12);
            assert!((actual.y - seed.y).abs() < 1e-12);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native projections")]
fn equal_area_cylindrical_nonzero_ellipsoid_uses_analytic_q_not_spherical_latitude() {
    let source = Space::planar(Frame::Crs("OGC:CRS84".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=cea +datum=WGS84 +lat_ts=37 +lon_0=17 +type=crs".into(),
    ));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let seed = Point::new_raw_xy(20.0, 30.0);
            let observation = held.observe_sample(seed)?;
            let mapped = observation.mapped();
            let point = Bounds::new_raw(seed.x, seed.y, seed.x, seed.y);
            let image = held
                .coordinate_box_image_observed(point, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert!(image.image[0].lower() <= mapped.x && mapped.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= mapped.y && mapped.y <= image.image[1].upper());
            let cover = held
                .coordinate_source_cover_observed(
                    around(seed, 0.5),
                    around(mapped, 100.0),
                    &observation,
                )?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 0.01);
            assert!(cover.maxy() - cover.miny() < 0.01);
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::spherical("+proj=longlat +R=3 +type=crs", "+proj=cea +R=3 +type=crs", true)]
#[case::ellipsoidal(
    "+proj=longlat +a=3 +rf=298.257223563 +type=crs",
    "+proj=cea +a=3 +rf=298.257223563 +type=crs",
    false
)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native projections")]
fn equal_area_cylindrical_inverse_keeps_actual_spherical_endpoint_tolerance(
    #[case] geographic: &str,
    #[case] projected: &str,
    #[case] tolerant: bool,
) {
    let geographic = Space::planar(Frame::Crs(geographic.into()));
    let projected = Space::planar(Frame::Crs(projected.into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let pole = forward
        .with_request(|held| held.map_sample_xy(Point::new_raw_xy(0.0, 90.0)))
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let source = Point::new_raw_xy(pole.x, pole.y * (1.0 + 5e-11));
            let outcome = held.observe_source_execution(source)?;
            if tolerant {
                let observation = match outcome.into_successful() {
                    Ok(observation) => observation,
                    Err(failed) => panic!(
                        "native spherical endpoint excess failed: {:?}",
                        failed.outcome()
                    ),
                };
                assert!((observation.mapped().y - 90.0).abs() < 1e-10);
                let image = held
                    .coordinate_box_image_observed(
                        Bounds::new_raw(source.x, source.y, source.x, source.y),
                        &observation,
                    )?
                    .unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(image.geometric_reversed, None);
            } else {
                assert!(
                    outcome.outcome().is_err(),
                    "native ellipsoidal plain asin must not inherit the spherical band"
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection arithmetic"
)]
fn cylindrical_inverse_overflow_retains_native_failure_without_metadata_nan() {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let projected = Space::planar(Frame::Crs("+proj=cea +R=3 +lat_ts=90 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let outside = Point::new_raw_xy(1e308, 0.0);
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
#[case::central("+proj=cc +R=3 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs")]
#[case::miller("+proj=mill +R=3 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs")]
#[case::gall("+proj=gall +R=3 +lon_0=20 +x_0=7 +y_0=-11 +units=km +type=crs")]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection callbacks"
)]
fn stateless_cylindrical_callbacks_bound_nonzero_latitude_and_both_directions(
    #[case] definition: &str,
) {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let projected = Space::planar(Frame::Crs(definition.into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected.clone(), TransformOptions::default())
            .unwrap();
    let seed = Point::new_raw_xy(30.0, 37.0);
    let mapped = forward
        .with_request(|held| {
            let observation = held.observe_sample(seed)?;
            let mapped = observation.mapped();
            let image = held
                .coordinate_box_image_observed(
                    Bounds::new_raw(seed.x, seed.y, seed.x, seed.y),
                    &observation,
                )?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert!(image.image[0].lower() <= mapped.x && mapped.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= mapped.y && mapped.y <= image.image[1].upper());
            let cover = held
                .coordinate_source_cover_observed(
                    around(seed, 0.5),
                    around(mapped, 1e-6),
                    &observation,
                )?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 0.1);
            assert!(cover.maxy() - cover.miny() < 0.1);
            Ok(mapped)
        })
        .unwrap();
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(mapped)?;
            let output = observation.mapped();
            let image = held
                .coordinate_box_image_observed(
                    Bounds::new_raw(mapped.x, mapped.y, mapped.x, mapped.y),
                    &observation,
                )?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert!(image.image[0].lower() <= output.x && output.x <= image.image[0].upper());
            assert!(image.image[1].lower() <= output.y && output.y <= image.image[1].upper());
            let cover = held
                .coordinate_source_cover_observed(
                    around(mapped, 1e-5),
                    around(output, 0.001),
                    &observation,
                )?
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
fn central_cylindrical_keeps_its_native_pole_collar() {
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let projected = Space::planar(Frame::Crs("+proj=cc +R=3 +type=crs".into()));
    let forward =
        SpaceCoordinateTransform::new(&geographic, projected, TransformOptions::default()).unwrap();
    forward
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let outside = Point::new_raw_xy(0.0, 90.0 - 1e-9);
            let failed = held.observe_source_execution(outside)?;
            failed.outcome().unwrap_err();
            let image = held.coordinate_box_image_observed(
                Bounds::new_raw(outside.x, outside.y, outside.x, outside.y),
                &observation,
            )?;
            assert!(image.is_none_or(|image| image.domain == CoordinateBoxDomain::Unresolved));
            held.observe_source_execution(Point::new_raw_xy(0.0, 90.0 - 1e-7))?
                .outcome()
                .unwrap();
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot capture the actual native Miller callback")]
fn miller_inverse_saturation_is_finite_and_not_clipped_to_a_geographic_pole() {
    use crate::crs::in_core::bounds::cylindrical::Cylindrical;
    let geographic = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let projected = Space::planar(Frame::Crs("+proj=mill +R=3 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&projected, geographic, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { .. } = &program.backend else {
                panic!("Miller uses its native callback")
            };
            let raw = inspect_kernel(held, |_, kernel| {
                if let StageKernel::Cylindrical(raw) = kernel {
                    Some(raw)
                } else {
                    None
                }
            });
            let profile = Cylindrical::capture(raw).unwrap();
            let image = profile
                .image(-1, [
                    Interval::exact(0.0),
                    Interval::exact(10000.0),
                    Interval::exact(0.0),
                    Interval::exact(0.0),
                ])
                .unwrap();
            let saturation = 5.0 * std::f64::consts::PI / 8.0;
            assert!(image.xy[1].lower() <= saturation && saturation <= image.xy[1].upper());
            assert!(image.xy[1].lower() > std::f64::consts::FRAC_PI_2);
            assert!(!image.domain_admitted);
            assert_eq!(image.reversed, None);
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::sphere("+proj=longlat +R=3 +type=crs", "+proj=laea +R=3 +type=crs")]
#[case::ellipsoid("OGC:CRS84", "+proj=laea +datum=WGS84 +type=crs")]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection arithmetic"
)]
fn radial_preimages_retain_native_near_collar_successes(
    #[case] geographic: &str,
    #[case] projected: &str,
) {
    let source = Space::planar(Frame::Crs(geographic.into()));
    let target = Space::planar(Frame::Crs(projected.into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            // This is outside the actual EPS10 collar, but cancellation in 1+dot
            // makes an ideal radius-two inverse an unsafe native preimage oracle.
            let seed = Point::new_raw_xy(179.999, 0.0);
            let observation = held.observe_sample(seed)?;
            let mapped = observation.mapped();
            let bounds = around(seed, 0.0001);
            let window = around(mapped, 1e-6 + mapped.x.abs() * 1e-12);
            let cover = held
                .coordinate_source_cover_observed(bounds, window, &observation)?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual native projection arithmetic"
)]
fn radial_inverse_domain_is_distinct_from_a_literal_pole_bank() {
    let source = Space::planar(Frame::Crs("+proj=laea +R=3 +lat_0=90 +type=crs".into()));
    let target = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    let inverse =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    inverse
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let image = held
                .coordinate_box_image_observed(
                    around(Point::new_raw_xy(0.0, 0.0), 0.001),
                    &observation,
                )?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, None);
            let failed = held.observe_source_execution(Point::new_raw_xy(7.0, 0.0))?;
            failed.outcome().unwrap_err();
            assert!(
                held.coordinate_box_regularity(Bounds::new_raw(5.9, -0.1, 6.1, 0.1))?
                    .is_none()
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot resolve actual authority CRS records")]
fn fixed_radial_preimage_keeps_the_original_far_side_longitude_lift() {
    let source = Space::planar(Frame::Crs("EPSG:4258".into()));
    let target = Space::planar(Frame::Crs("EPSG:3035".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            // The actual fixed centre is +10 degrees; this ordinary local source
            // uses a -189-degree delta before the periodic radial relation.
            let seed = Point::new_raw_xy(-179.0, 52.0);
            let bounds = around(seed, 0.1);
            let observation = held.observe_sample(seed)?;
            let target = around(observation.mapped(), 100.0);
            let cover = held
                .coordinate_source_cover_observed(bounds, target, &observation)?
                .unwrap()
                .source_bounds()?
                .expect("the observed source contributes");
            assert!(contains(cover, seed));
            assert!(cover.maxx() - cover.minx() < 0.1);
            assert!(cover.maxy() - cover.miny() < 0.1);
            Ok(())
        })
        .unwrap();
}
