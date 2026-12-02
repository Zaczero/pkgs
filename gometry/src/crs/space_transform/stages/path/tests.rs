//! Held-request controls for compositional family facts and incompatible banks.

use super::super::{Backend, Kernel, StageProgram};
use super::{BackwardStep, DirectionalPath};
use crate::crs::frame::Frame;
use crate::crs::space_transform::stages::Projection;
use crate::crs::{
    CoordinateBoxDomain, NativePhaseKind, SpaceCoordinateTransform, TransformOptions,
};
use crate::geometry::interval::Interval;
use crate::geometry::space::Space;
use crate::geometry::{Bounds, Point};

/// The source/target constructors and false origins are deliberate native inputs.
fn composed_operation(ellipsoid: &str, origin: [f64; 2]) -> SpaceCoordinateTransform {
    let source = Space::planar(Frame::Crs(
        format!("+proj=merc {ellipsoid} +k=0.8 +x_0=7 +y_0=-11 +units=km +type=crs").into(),
    ));
    let target = Space::planar(Frame::Crs(
        format!(
            "+proj=gnom {ellipsoid} +lon_0={} +lat_0={} +x_0=13 +y_0=-17 +units=km +type=crs",
            origin[0], origin[1],
        )
        .into(),
    ));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap()
}

/// Describe the held native owners when an executed-family control disagrees.
pub(super) fn native_walk_description(held: &crate::crs::SpaceCoordinateRequest<'_>) -> String {
    let mut rows = Vec::new();
    let inspected = held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
        let frame = stage.frame();
        rows.push(format!(
            "{:?} depth={} candidate={} direction={} family={:?} method={:?} units={:?} flags={} identity_phase={} a={} es={}",
            stage.event(),
            stage.depth(),
            stage.candidate(),
            stage.direction(),
            stage.family(),
            stage.method(),
            stage.units(),
            stage.preparation_flags(),
            frame.has_identity_phase,
            frame.semi_major,
            frame.eccentricity_squared,
        ));
        Ok(())
    });
    match inspected {
        Ok(_) => rows.join("\n"),
        Err(error) => format!("native inspection failed: {error:?}"),
    }
}

fn input(bounds: Bounds) -> [Interval; 4] {
    [
        Interval::from_bounds(bounds.minx(), bounds.maxx()),
        Interval::from_bounds(bounds.miny(), bounds.maxy()),
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
    ]
}

fn width(bounds: Bounds) -> [f64; 2] {
    [bounds.maxx() - bounds.minx(), bounds.maxy() - bounds.miny()]
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native datum callbacks")]
fn closed_datum_banks_keep_finite_transport_and_their_wrapped_source_cover() {
    let source = Space::planar(Frame::Crs(
        "+proj=longlat +ellps=clrk66 +towgs84=-10,158,187 +type=crs".into(),
    ));
    let target = Space::planar(Frame::Crs("EPSG:4326".into()));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            assert!(held.horizontal_input_is_heightless()?);
            let world = Bounds::new_raw(
                -180.000_000_000_000_06,
                -10.000_000_000_000_004,
                180.000_000_000_000_06,
                10.000_000_000_000_004,
            );
            let observation = held.observe_sample(Point::new_raw_xy(0.0, 0.0))?;
            let image = held
                .coordinate_box_image_observed(world, &observation)?
                .expect(
                    "an origin-containing Cartesian rectangle still has finite angular containment",
                );
            assert_eq!(image.domain, CoordinateBoxDomain::Unresolved);
            assert!(image.geometric_reversed.is_none());
            for point in [
                Point::new_raw_xy(-180.0, -10.0),
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(180.0, 10.0),
            ] {
                assert!(contains_xy(image.image, held.map_sample_xy(point)?));
            }
            let bank = Bounds::new_raw(-180.000_000_000_000_03, -0.001, -179.999_999, 0.001);
            let seed = Point::new_raw_xy(-180.0, 0.0);
            let observed = held.observe_sample(seed)?;
            assert!(
                observed.mapped().x > 179.0,
                "the real translation moves this negative bank to positive atan2 longitude"
            );
            let narrow = held
                .coordinate_box_image_observed(bank, &observed)?
                .unwrap();
            assert_eq!(narrow.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(narrow.geometric_reversed, Some(false));
            let mapped = observed.mapped();
            let cover = held
                .coordinate_source_cover_observed(
                    bank,
                    Bounds::new_raw(mapped.x, mapped.y, mapped.x, mapped.y),
                    &observed,
                )?
                .expect("the actual group lends a circular displacement preimage")
                .source_bounds()?
                .unwrap();
            assert!(
                contains(cover, seed),
                "literal +/-displacement would lose the opposite bank"
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::translation_forward("-8,160,176", false)]
#[case::translation_inverse("-8,160,176", true)]
#[case::seven_parameter_forward("-8,160,176,0.2,-0.1,0.3,1.2", false)]
#[case::seven_parameter_inverse("-8,160,176,0.2,-0.1,0.3,1.2", true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native geocentric datum groups")]
fn static_native_helmert_group_uses_the_actual_heightless_surface_and_common_bank(
    #[case] parameters: &str,
    #[case] inverse: bool,
) {
    let datum = Space::planar(Frame::Crs(
        format!("+proj=longlat +ellps=clrk66 +towgs84={parameters} +type=crs").into(),
    ));
    // The bound shift targets the WGS84 datum, not an unnamed datum that merely
    // uses its ellipsoid and can receive a ballpark projection-only operation.
    let mercator = Space::planar(Frame::Crs(
        "+proj=merc +datum=WGS84 +k=0.8 +units=m +type=crs".into(),
    ));
    let original = Point::new_raw_xy(-100.0, 40.0);
    let forward =
        SpaceCoordinateTransform::new(&datum, mercator.clone(), TransformOptions::default())
            .unwrap();
    let seed = if inverse {
        forward
            .with_request(|held| held.map_sample_xy(original))
            .unwrap()
    } else {
        original
    };
    let operation = if inverse {
        SpaceCoordinateTransform::new(&mercator, datum, TransformOptions::default()).unwrap()
    } else {
        forward
    };
    operation
        .with_request(|held| {
            assert!(held.horizontal_input_is_heightless()?);
            let observation = held.observe_sample(seed)?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the datum difference must use the actual native pipeline");
            };
            assert_eq!(
                table
                    .stages()
                    .iter()
                    .filter(|stage| matches!(stage.kernel, Kernel::Cartesian))
                    .count(),
                2,
                "the authentic datum execution must retain both Cartesian owners:\n{}",
                native_walk_description(held),
            );
            assert!(
                table
                    .stages()
                    .iter()
                    .any(|stage| matches!(stage.kernel, Kernel::Helmert(_))),
                "neither unchanged-datum shortcuts nor grid-only paths qualify this control",
            );
            let super::super::program::NativePrograms::Fixed(events) =
                program.native_programs().unwrap()
            else {
                panic!("the authored bound CRS supplies one actual static datum program");
            };
            let start = events
                .iter()
                .position(|event| {
                    event.phase == crate::crs::StageEvent::Kernel
                        && event.stage.key.direction > 0
                        && matches!(event.stage.kernel, Kernel::Cartesian)
                })
                .unwrap();
            let unknown = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
            assert!(
                StageProgram::datum_group(events.split_at(start).1, [
                    Interval::from_bounds(-1.8, -1.7),
                    Interval::from_bounds(0.6, 0.7),
                    unknown,
                    unknown,
                ],)
                .is_none(),
                "one nominal zero-height execution cannot replace an unbounded physical height",
            );
            let half_width = if inverse { 20_000.0 } else { 0.2 };
            let source = Bounds::new_raw(
                seed.x - half_width,
                seed.y - half_width,
                seed.x + half_width,
                seed.y + half_width,
            );
            let small = Bounds::new_raw(
                seed.x - half_width / 20.0,
                seed.y - half_width / 20.0,
                seed.x + half_width / 20.0,
                seed.y + half_width / 20.0,
            );
            let image = held
                .coordinate_box_image_observed(source, &observation)?
                .unwrap();
            let refined = held
                .coordinate_box_image_observed(small, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            assert!(
                !held
                    .coordinate_boxes_regularity(&[source, small])?
                    .unwrap()
                    .reversed()?,
            );
            for (small, broad) in refined.image.iter().zip(image.image) {
                assert!(small.upper() - small.lower() < (broad.upper() - broad.lower()) / 4.0);
            }
            let mapped = held.map_sample_xy(seed)?;
            let request_half_width = if inverse { 0.001 } else { 100.0 };
            let requested = Bounds::new_raw(
                mapped.x - request_half_width,
                mapped.y - request_half_width,
                mapped.x + request_half_width,
                mapped.y + request_half_width,
            );
            let cover = held
                .coordinate_source_cover(source, requested)?
                .expect("the datum's displacement envelope composes backward")
                .source_bounds()?
                .unwrap();
            assert!(contains(cover, seed));
            assert!(width(cover)[0] < width(source)[0]);
            assert!(width(cover)[1] < width(source)[1]);
            for point in [
                seed,
                Point::new_raw_xy(source.minx(), source.miny()),
                Point::new_raw_xy(source.maxx(), source.maxy()),
            ] {
                assert!(contains_xy(image.image, held.map_sample_xy(point)?));
            }
            let z_record = Point::new_raw_axes(
                seed.x,
                seed.y,
                crate::geometry::ZOrdinate(Some(1234.0)),
                crate::geometry::MOrdinate(None),
            );
            let carried = held.map_sample_record(z_record)?;
            assert_eq!(carried.z(), Some(1234.0));
            assert_eq!([carried.x, carried.y], [mapped.x, mapped.y]);
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::tmerc_forward("+proj=tmerc +ellps=WGS84 +lon_0=3 +lat_0=2 +k=0.9997", false)]
#[case::tmerc_inverse("+proj=tmerc +ellps=WGS84 +lon_0=3 +lat_0=2 +k=0.9997", true)]
#[case::lcc_forward("+proj=lcc +ellps=WGS84 +lon_0=3 +lat_0=25 +lat_1=33 +lat_2=45", false)]
#[case::lcc_inverse("+proj=lcc +ellps=WGS84 +lon_0=3 +lat_0=25 +lat_1=33 +lat_2=45", true)]
#[case::north_polar_forward("+proj=stere +ellps=WGS84 +lat_0=90 +lat_ts=70 +lon_0=3", false)]
#[case::north_polar_inverse("+proj=stere +ellps=WGS84 +lat_0=90 +lat_ts=70 +lon_0=3", true)]
#[case::south_polar_forward("+proj=stere +ellps=WGS84 +lat_0=-90 +lat_ts=-71 +lon_0=3", false)]
#[case::south_polar_inverse("+proj=stere +ellps=WGS84 +lat_0=-90 +lat_ts=-71 +lon_0=3", true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native projection families")]
fn ordinary_native_families_compose_directional_domains_images_and_source_covers(
    #[case] projection: &str,
    #[case] inverse: bool,
) {
    let mercator = Space::planar(Frame::Crs(
        "+proj=merc +ellps=WGS84 +k=0.8 +units=m +type=crs".into(),
    ));
    let projected = Space::planar(Frame::Crs(
        format!("{projection} +x_0=1234 +y_0=-5678 +units=m +type=crs").into(),
    ));
    let original_seed = Point::new_raw_xy(450_000.0, 2_700_000.0);
    let seed = if inverse {
        SpaceCoordinateTransform::new(&mercator, projected.clone(), TransformOptions::default())
            .unwrap()
            .with_request(|held| held.map_sample_xy(original_seed))
            .unwrap()
    } else {
        original_seed
    };
    let (source, target) = if inverse {
        (projected, mercator)
    } else {
        (mercator, projected)
    };
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the non-unit-scale Mercator composition must exercise native stages");
            };
            assert!(table.stages().iter().any(|stage| matches!(
                stage.kernel.projection(),
                Some(Projection::Tmerc(_) | Projection::Radial(_) | Projection::Polar(_))
            )),);
            let family = table
                .stages()
                .iter()
                .find(|stage| {
                    matches!(
                        stage.kernel.projection(),
                        Some(Projection::Tmerc(_) | Projection::Radial(_) | Projection::Polar(_))
                    )
                })
                .unwrap();
            let unobserved = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
            let singular = match family.kernel.projection().unwrap() {
                Projection::Tmerc(_) if family.key.direction > 0 => [
                    Interval::exact(std::f64::consts::FRAC_PI_2),
                    Interval::exact(0.0),
                    unobserved,
                    unobserved,
                ],
                Projection::Tmerc(_) => [
                    Interval::exact(100.0),
                    Interval::exact(0.0),
                    unobserved,
                    unobserved,
                ],
                Projection::Radial(parameters) if family.key.direction < 0 => [
                    Interval::from_bounds(-0.01, 0.01),
                    Interval::from_bounds(parameters[2] - 0.01, parameters[2] + 0.01),
                    unobserved,
                    unobserved,
                ],
                Projection::Radial(_) => [
                    Interval::exact(0.0),
                    Interval::exact(-std::f64::consts::FRAC_PI_2),
                    unobserved,
                    unobserved,
                ],
                Projection::Polar(parameters) if family.key.direction > 0 => [
                    Interval::exact(0.0),
                    Interval::exact(-parameters[0] * std::f64::consts::FRAC_PI_2),
                    unobserved,
                    unobserved,
                ],
                Projection::Polar(_) => [
                    Interval::from_bounds(-0.01, 0.01),
                    Interval::from_bounds(-0.01, 0.01),
                    unobserved,
                    unobserved,
                ],
                Projection::Gnomonic
                | Projection::Mercator(_)
                | Projection::Mollweide(_)
                | Projection::Azimuthal(_)
                | Projection::Cylindrical(_)
                | Projection::EqualAreaCone(_)
                | Projection::MeridionalCone(_)
                | Projection::Pseudocylindrical(_)
                | Projection::Orthographic(_)
                | Projection::TrigPseudocylindrical(_)
                | Projection::Sinusoidal(_)
                | Projection::Sterea(_) => {
                    unreachable!("the captured family was selected above")
                },
            };
            let singular_image =
                super::super::projection_range::image(family, singular, None, None);
            if matches!(family.kernel.projection(), Some(Projection::Polar(_)))
                && family.key.direction < 0
            {
                let image =
                    singular_image.expect("a true polar inverse covers its represented pole");
                assert!(image.domain_admitted);
                assert_eq!(
                    image.reversed, None,
                    "the longitude chart still has no inverse bank at its pole"
                );
            } else {
                assert!(
                    singular_image.is_none(),
                    "series boundaries, LCC apices and actual excluded poles remain unavailable",
                );
            }
            let wide = Bounds::new_raw(
                seed.x - 2000.0,
                seed.y - 2000.0,
                seed.x + 2000.0,
                seed.y + 2000.0,
            );
            let narrow = Bounds::new_raw(
                seed.x - 100.0,
                seed.y - 100.0,
                seed.x + 100.0,
                seed.y + 100.0,
            );
            let broad = held.coordinate_box_image(wide, seed)?.unwrap();
            let small = held.coordinate_box_image(narrow, seed)?.unwrap();
            assert_eq!(broad.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(small.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(broad.geometric_reversed, Some(false));
            assert!(
                !held
                    .coordinate_boxes_regularity(&[wide, narrow])?
                    .unwrap()
                    .reversed()?,
            );
            for (small, broad) in small.image.iter().zip(broad.image) {
                assert!(
                    small.upper() - small.lower() < (broad.upper() - broad.lower()) / 4.0,
                    "whole-family bounds must tighten as the actual source piece shrinks",
                );
            }
            let mapped = held.map_sample_xy(seed)?;
            let target_box = Bounds::new_raw(
                mapped.x - 20.0,
                mapped.y - 20.0,
                mapped.x + 20.0,
                mapped.y + 20.0,
            );
            let cover = held
                .coordinate_source_cover(wide, target_box)?
                .expect("the complete ordered family supplies its backward cover")
                .source_bounds()?
                .expect("the actual central contribution survives");
            assert!(contains(cover, seed));
            assert!(width(cover)[0] < width(wide)[0] / 2.0);
            assert!(width(cover)[1] < width(wide)[1] / 2.0);
            for point in [
                seed,
                Point::new_raw_xy(wide.minx(), wide.miny()),
                Point::new_raw_xy(wide.maxx(), wide.maxy()),
            ] {
                assert!(contains_xy(broad.image, held.map_sample_xy(point)?));
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn adaptive_datum_covers_remain_complete_through_native_policy_settlement() {
    let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::crs::clear_cache();
    let source = Space::planar(Frame::Crs("EPSG:4267".into()));
    let target = Space::planar(Frame::Crs("EPSG:4326".into()));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let initial = StageProgram::capture(held)?;
            let super::super::program::NativePrograms::Alternatives(programs) = initial
                .native_programs()
                .expect("the actual native factory enumeration is complete")
            else {
                panic!("this control requires the actual adaptive NAD27 dispatcher");
            };
            assert!(programs.len() >= 2);
            let before = held.selection_policy_receipt();
            let source = Bounds::new_raw(-104.1, 39.9, -103.9, 40.1);
            let target = Bounds::new_raw(-104.05, 39.95, -103.95, 40.05);
            let seed = Point::new_raw_xy(-104.0, 40.0);
            let before_cover = held
                .coordinate_source_cover(source, target)?
                .expect("every reachable supported datum family contributes its complete cover")
                .source_bounds()?
                .expect("the requested Denver box has a contributing source");
            assert!(contains(before_cover, seed));
            assert_eq!(
                before,
                held.selection_policy_receipt(),
                "source metadata cannot discover availability or consume a missing-grid warning"
            );
            let actual = held.map_sample_xy(seed)?;
            assert!(contains(target, actual));
            assert_ne!(
                before,
                held.selection_policy_receipt(),
                "the native missing-best-grid witness settles policy in this same request"
            );
            let settled = held.selection_policy_receipt();
            let after_cover = held
                .coordinate_source_cover(source, target)?
                .expect("native policy settlement retains the complete remaining family cover")
                .source_bounds()?
                .expect("the actual successful source contribution is retained");
            assert!(contains(after_cover, seed));
            assert_eq!(settled, held.selection_policy_receipt());
            Ok(())
        })
        .unwrap();
}

fn contains(bounds: Bounds, point: Point) -> bool {
    bounds.minx() <= point.x
        && point.x <= bounds.maxx()
        && bounds.miny() <= point.y
        && point.y <= bounds.maxy()
}

fn contains_xy(ranges: [Interval; 2], point: Point) -> bool {
    ranges
        .iter()
        .zip([point.x, point.y])
        .all(|(range, coordinate)| range.lower() <= coordinate && coordinate <= range.upper())
}

fn gnomonic_input(path: &DirectionalPath<'_>) -> [Interval; 2] {
    let DirectionalPath::Range(path) = path else {
        panic!("the ordinary projection path has finite successful contributions");
    };
    path.backward
        .iter()
        .find_map(|step| match step {
            BackwardStep::Projection { stage, input, .. }
                if matches!(stage.kernel.projection(), Some(Projection::Gnomonic)) =>
            {
                Some([input[0], input[1]])
            },
            BackwardStep::Affine(_)
            | BackwardStep::Projection { .. }
            | BackwardStep::Grid { .. }
            | BackwardStep::Datum { .. } => None,
        })
        .expect("the complete path reaches the actual Gnomonic kernel input")
}

#[rstest::rstest]
#[case::sphere(
    "+R=3",
    [7.0, 9.0],
    Point::new_raw_xy(0.0073, -0.0106),
    Bounds::new_raw(0.00725, -0.01065, 0.00735, -0.01055),
    Bounds::new_raw(0.00729, -0.01061, 0.00731, -0.01059),
    Bounds::new_raw(0.0071, -0.0109, 0.012, -0.0103),
    0.0001,
)]
#[case::wgs84(
    "+ellps=WGS84",
    [3.0, 4.0],
    Point::new_raw_xy(250.0, 400.0),
    Bounds::new_raw(245.0, 395.0, 255.0, 405.0),
    Bounds::new_raw(249.0, 399.0, 251.0, 401.0),
    Bounds::new_raw(200.0, 300.0, 10_000.0, 500.0),
    200.0,
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native projection observations")]
fn inverse_mercator_gnomonic_composes_native_frames_and_bounded_source_covers(
    #[case] ellipsoid: &str,
    #[case] origin: [f64; 2],
    #[case] seed: Point,
    #[case] wide: Bounds,
    #[case] narrow: Bounds,
    #[case] original: Bounds,
    #[case] target_half_width: f64,
) {
    composed_operation(ellipsoid, origin)
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("non-unit-scale Mercator and Gnomonic use the actual native program");
            };
            assert_eq!(
                table.stages()
                    .iter()
                    .filter(|stage| matches!(stage.kernel.projection(),
                        Some(Projection::Mercator(_) | Projection::Gnomonic)))
                    .count(),
                2,
                "this control must exercise the former one-nonlinear limitation",
            );
            assert!(
                table.stages().iter().any(|stage| {
                    !matches!(stage.frame.to_metre, 1.0)
                        || !matches!(stage.frame.from_metre, 1.0)
                        || matches!(&stage.kernel, Kernel::Units(units) if units.horizontal.iter().any(|lane| !matches!(lane.factor, 1.0)))
                }),
                "the fixture must retain its actual kilometre conversion, wherever native places it",
            );

            // All domain/common-bank facts and requested covers precede native
            // source probes. The later finite outputs are containment controls,
            // not the authority which admits this complete support.
            assert!(
                !held
                    .coordinate_boxes_regularity(&[wide, narrow])?
                    .expect("the common captured two-kernel bank is regular")
                    .reversed()?,
            );
            let broad_path = program.directional_path(input(wide), None)?.unwrap();
            let narrow_path = program.directional_path(input(narrow), None)?.unwrap();
            for (small, broad) in gnomonic_input(&narrow_path)
                .into_iter()
                .zip(gnomonic_input(&broad_path))
            {
                assert!(
                    small.upper() - small.lower() < (broad.upper() - broad.lower()) / 2.0,
                    "pure prepared ranges must shrink before any successful final observation",
                );
            }
            let requested = Bounds::new_raw(
                0.013 - target_half_width,
                -0.017 - target_half_width,
                0.013 + target_half_width,
                -0.017 + target_half_width,
            );
            let cover = held
                .coordinate_source_cover(original, requested)?
                .expect("every affine and nonlinear portion supplies its actual directional cover");
            let retained = cover.source_bounds()?.expect("this preimage is nonempty");
            assert!(retained.maxx() < original.maxx());
            assert_eq!(
                cover.regularity()?,
                Some(false),
                "bounded contribution coverage and subsequent domain admission are separate",
            );
            let smaller_requested = Bounds::new_raw(
                0.013 - target_half_width / 5.0,
                -0.017 - target_half_width / 5.0,
                0.013 + target_half_width / 5.0,
                -0.017 + target_half_width / 5.0,
            );
            let smaller = held
                .coordinate_source_cover(original, smaller_requested)?
                .expect("the same monotone inverse-Mercator path narrows the source request")
                .source_bounds()?.expect("this preimage is nonempty");
            for (smaller, previous) in width(smaller).into_iter().zip(width(retained)) {
                assert!(
                    smaller < previous / 2.0,
                    "a pole-wide codomain or unchanged source cover must not pass",
                );
            }

            let observation = held.observe_sample(seed)?;
            let path = program
                .directional_path(input(wide), Some(&observation))?
                .expect("the same captured stages also carry actual phase observations");
            let mercator_input = observation
                .phases(NativePhaseKind::PreparedInput)
                .into_iter()
                .find(|phase| {
                    phase.mapping.method() == Some("merc") && phase.mapping.direction() < 0
                })
                .expect("this execution actually entered inverse Mercator");
            let DirectionalPath::Range(path) = path else {
                panic!("the authentic successful observation has a nonempty path");
            };
            let prepared = path.backward.iter().find_map(|step| match step {
                BackwardStep::Projection { stage, input, .. }
                    if matches!(stage.kernel.projection(), Some(Projection::Mercator(_))) =>
                {
                    assert_ne!(stage.frame.false_x, 0.0);
                    assert_ne!(stage.frame.false_y, 0.0);
                    assert!(stage.frame.inverse_semi_major > 0.0);
                    assert_eq!(stage.frame.scale, 0.8);
                    Some([input[0], input[1]])
                },
                BackwardStep::Affine(_) | BackwardStep::Projection { .. } | BackwardStep::Grid { .. } | BackwardStep::Datum { .. } => None,
            });
            assert!(contains_xy(prepared.unwrap(), mercator_input.point));

            let broad_image = held.coordinate_box_image(wide, seed)?.unwrap();
            let narrow_image = held.coordinate_box_image(narrow, seed)?.unwrap();
            assert_eq!(narrow_image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(narrow_image.geometric_reversed, Some(false));
            for (small, broad) in narrow_image.image.iter().zip(broad_image.image) {
                assert!(
                    small.upper() - small.lower() < (broad.upper() - broad.lower()) / 2.0,
                    "inverse-Mercator offset ranges must shrink on sphere and ellipsoid",
                );
            }
            for point in [
                seed,
                Point::new_raw_xy(wide.minx(), wide.miny()),
                Point::new_raw_xy(wide.maxx(), wide.miny()),
                Point::new_raw_xy(wide.maxx(), wide.maxy()),
                Point::new_raw_xy(wide.minx(), wide.maxy()),
            ] {
                let actual = held.map_sample_xy(point)?;
                assert!(contains_xy(broad_image.image, actual));
                assert!(
                    contains(requested, actual),
                    "each witness must actually contribute to the requested work",
                );
                assert!(
                    contains(retained, point),
                    "a real finite native contribution must survive the outer source cover",
                );
            }
            let error = held
                .map_sample_xy(Point::new_raw_xy(original.maxx(), seed.y))
                .unwrap_err();
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::ProjectionDomain(_))
            ), "the native Gnomonic horizon retains its domain errno: {error:?}");
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native periodic projection banks")]
fn equal_orientation_on_periodic_copies_is_not_a_common_bank() {
    let source = Space::planar(Frame::Crs("+proj=merc +R=3 +k=0.8 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +R=3 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let operation = SpaceCoordinateTransform::new(&source, target, TransformOptions {
        force_over: true,
        ..TransformOptions::default()
    })
    .unwrap();
    operation
        .with_request(|held| {
            let period = std::f64::consts::TAU * 3.0 * 0.8;
            let copies = [
                Bounds::new_raw(-0.01, -0.01, 0.01, 0.01),
                Bounds::new_raw(period - 0.01, -0.01, period + 0.01, 0.01),
            ];
            for bounds in copies {
                assert!(
                    !held
                        .coordinate_box_regularity(bounds)?
                        .expect("each source copy separately belongs to a regular native bank")
                        .reversed()?,
                );
            }
            assert!(
                held.coordinate_boxes_regularity(&copies)?.is_none(),
                "the combined map has repeated geographic images despite equal local parity",
            );
            assert!(held.coordinate_boxes_regularity(&[])?.is_none());
            let outside_native = 2.0 * period;
            assert!(
                held.coordinate_box_regularity(Bounds::new_raw(
                    outside_native - 0.01,
                    -0.01,
                    outside_native + 0.01,
                    0.01,
                ))?
                .is_none(),
                "periodicity cannot bypass native fwd_prepare's raw longitude domain",
            );
            let error = held
                .map_sample_xy(Point::new_raw_xy(outside_native, 0.0))
                .unwrap_err();
            assert!(
                matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::Projection(_)
                    )
                ),
                "the native raw-longitude rejection remains a coordinate failure: {error:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::sphere("+R=1")]
#[case::wgs84("+ellps=WGS84")]
#[cfg_attr(miri, ignore = "Miri cannot execute native Gnomonic")]
fn common_gnomonic_hemisphere_does_not_admit_discarded_hull_points(#[case] ellipsoid: &str) {
    let source = Space::planar(Frame::Crs(
        format!("+proj=longlat {ellipsoid} +type=crs").into(),
    ));
    let target = Space::planar(Frame::Crs(
        format!("+proj=gnom {ellipsoid} +lat_0=45 +lon_0=0 +type=crs").into(),
    ));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let pieces = [
                Bounds::new_raw(-0.00001, -0.00001, 0.00001, 0.00001),
                Bounds::new_raw(119.99999, 69.99999, 120.00001, 70.00001),
            ];
            for &piece in &pieces {
                assert!(
                    !held
                        .coordinate_box_regularity(piece)?
                        .expect("each actual piece lies on the same positive-scale hemisphere")
                        .reversed()?,
                );
            }
            assert!(
                !held
                    .coordinate_boxes_regularity(&pieces)?
                    .expect("the family bank is shared even when the raw rectangle hull is not")
                    .reversed()?,
            );
            assert!(
                held.coordinate_box_regularity(Bounds::new_raw(
                    -0.00001, -0.00001, 120.00001, 70.00001,
                ))?
                .is_none(),
                "a discarded hull corner behind the horizon is not admitted",
            );
            let seed = Point::new_raw_xy(0.0, 0.0);
            let second = Point::new_raw_xy(120.0, 70.0);
            let image = held
                .coordinate_box_image(pieces[1], seed)?
                .expect("actual seed and piece share a family cap without a raw hull");
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert!(contains_xy(image.image, held.map_sample_xy(second)?));
            let error = held
                .map_sample_xy(Point::new_raw_xy(120.0, 0.0))
                .unwrap_err();
            assert!(
                matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                    )
                ),
                "the discarded native hull corner remains outside the horizon: {error:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native Mercator/Gnomonic")]
fn bounded_unit_sphere_cover_has_regular_guards_before_horizon_source_execution() {
    let source = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let original = Bounds::new_raw(0.0, 0.0, std::f64::consts::PI, 0.0);
            let requested = Bounds::new_raw(-0.5, -0.5, 0.5, 0.5);
            let cover = held
                .coordinate_source_cover(original, requested)?
                .expect("the finite requested image has a complete compact hemisphere preimage");
            let retained = cover.source_bounds()?.expect("this preimage is nonempty");
            assert!(retained.maxx() < std::f64::consts::FRAC_PI_2);
            assert_eq!(
                cover.regularity()?,
                Some(false),
                "source restriction must supply valid computational guard windows",
            );
            assert!(held.coordinate_box_regularity(original)?.is_none());
            let image = held
                .coordinate_box_image(retained, Point::new_raw_xy(0.0, 0.0))?
                .expect("the whole retained source window has a regular actual image");
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            for point in [
                Point::new_raw_xy(retained.minx(), retained.miny()),
                Point::new_raw_xy(retained.minx(), retained.maxy()),
                Point::new_raw_xy(retained.maxx(), retained.miny()),
                Point::new_raw_xy(retained.maxx(), retained.maxy()),
            ] {
                assert!(contains_xy(image.image, held.map_sample_xy(point)?));
            }
            for point in [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.25, 0.0)] {
                assert!(contains(requested, held.map_sample_xy(point)?));
                assert!(contains(retained, point));
            }
            let error = held
                .map_sample_xy(Point::new_raw_xy(std::f64::consts::PI, 0.0))
                .unwrap_err();
            assert!(
                matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                    )
                ),
                "bounded source admission does not admit the native horizon: {error:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geodesic Gnomonic")]
fn ellipsoidal_gnomonic_positive_scale_comparison_admits_an_ordinary_distant_piece() {
    let source = Space::planar(Frame::Crs("+proj=longlat +ellps=WGS84 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let bounds = Bounds::new_raw(84.99, -0.01, 85.01, 0.01);
            assert!(
                !held
                    .coordinate_box_regularity(bounds)?
                    .expect(
                        "the positive geodesic scale is not limited by a quadratic cosine bound"
                    )
                    .reversed()?,
            );
            let image = held
                .coordinate_box_image(bounds, Point::new_raw_xy(85.0, 0.0))?
                .expect("the same actual geodesic observation bounds this complete piece");
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            for point in [
                Point::new_raw_xy(bounds.minx(), bounds.miny()),
                Point::new_raw_xy(bounds.maxx(), bounds.maxy()),
            ] {
                assert!(contains_xy(image.image, held.map_sample_xy(point)?));
            }
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::sphere("+R=3")]
#[case::wgs84("+ellps=WGS84")]
#[cfg_attr(miri, ignore = "Miri cannot execute native inverse Gnomonic")]
fn inverse_gnomonic_has_its_own_directional_image_and_source_cover(#[case] ellipsoid: &str) {
    let source = Space::planar(Frame::Crs(
        format!("+proj=gnom {ellipsoid} +lat_0=0 +lon_0=0 +type=crs").into(),
    ));
    let target = Space::planar(Frame::Crs(
        format!("+proj=longlat {ellipsoid} +type=crs").into(),
    ));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the inverse Gnomonic law belongs to the captured native constructor");
            };
            let stage = table
                .stages()
                .iter()
                .find(|stage| matches!(stage.kernel.projection(), Some(Projection::Gnomonic)))
                .unwrap();
            assert_eq!(stage.key.direction, -1);
            let radius = stage.frame.semi_major;
            let bounds =
                Bounds::new_raw(-0.01 * radius, -0.01 * radius, 0.01 * radius, 0.01 * radius);
            assert!(
                !held
                    .coordinate_box_regularity(bounds)?
                    .expect("the inverse planar patch has a nonpolar geographic image")
                    .reversed()?,
            );
            let requested = Bounds::new_raw(-1.0, -1.0, 1.0, 1.0);
            let cover = held
                .coordinate_source_cover(
                    Bounds::new_raw(-10.0 * radius, -10.0 * radius, 10.0 * radius, 10.0 * radius),
                    requested,
                )?
                .expect("the inverse direction has its own complete planar source cover");
            let retained = cover.source_bounds()?.expect("this preimage is nonempty");
            assert!(retained.maxx() < radius);
            assert_eq!(cover.regularity()?, Some(false));
            let seed = Point::new_raw_xy(0.005 * radius, -0.004 * radius);
            let image = held.coordinate_box_image(bounds, seed)?.unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            for point in [
                seed,
                Point::new_raw_xy(bounds.minx(), bounds.miny()),
                Point::new_raw_xy(bounds.maxx(), bounds.maxy()),
            ] {
                let actual = held.map_sample_xy(point)?;
                assert!(contains_xy(image.image, actual));
                assert!(contains(requested, actual));
                assert!(contains(retained, point));
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical Gnomonic")]
fn inverse_spherical_gnomonic_keeps_native_tiny_radii_and_complementary_angles() {
    let source = Space::planar(Frame::Crs(
        "+proj=gnom +R=3 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let target = Space::planar(Frame::Crs("+proj=longlat +R=3 +type=crs".into()));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            let source = Bounds::new_raw(-3e-8, -3e-8, 3e-8, 3e-8);
            let seed = Point::new_raw_xy(1.5e-10, 0.0);
            let actual = held.map_sample_xy(seed)?;
            assert!(
                actual.x > 0.0,
                "the patched native kernel does not snap a nonzero radius"
            );
            assert_eq!(actual.y, 0.0);
            let requested = Bounds::new_raw(actual.x, actual.y, actual.x, actual.y);
            let retained = held
                .coordinate_source_cover(source, requested)?
                .expect("the actual tiny native image has a complete source cover")
                .source_bounds()?
                .expect("this preimage is nonempty");
            assert!(
                contains(retained, seed),
                "a real nonzero native contribution survives backward transport",
            );
            let tiny = Bounds::new_raw(1.5e-10, 0.0, 4.5e-10, 0.0);
            let image = held.coordinate_box_image(tiny, seed)?.unwrap();
            let farther = held.map_sample_xy(Point::new_raw_xy(4.5e-10, 0.0))?;
            assert!(farther.x > actual.x);
            assert!(contains_xy(image.image, farther));

            let horizon = Point::new_raw_xy(0.0, 3e8);
            let actual = held.map_sample_xy(horizon)?;
            assert!(actual.y > 89.999_999);
            assert!(
                actual.y < 90.0,
                "the patched native inverse retains the complementary angle"
            );
            let image = held
                .coordinate_box_image(Bounds::new_raw(0.0, horizon.y, 0.0, horizon.y), horizon)?
                .expect("the actual scaled native rotation has a finite-success range");
            assert!(
                contains_xy(image.image, actual),
                "range transport retains the actual finite complementary angle",
            );
            Ok(())
        })
        .unwrap();
}
