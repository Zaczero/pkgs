//! Horizontal framing across independent ancillary changes and later coupling.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::{CoordinateBoxDomain, SpaceCoordinateTransform, StageKernel, TransformOptions};
use crate::geometry::space::Space;
use crate::geometry::{MOrdinate, ZOrdinate};

#[test]
fn native_input_product_joins_on_each_axis_without_filling_gaps() {
    let first = NativeInputProduct::new([1.0, -0.0, 2.0, 0.0]);
    let next = NativeInputProduct::new([2.0_f64.next_up(), 0.0, 3.0, -0.0]);
    let joined = first.join(next, NativeInputAxis::X).unwrap();
    assert_eq!(
        joined.bounds().map(f64::to_bits),
        [1.0_f64, -0.0, 3.0, 0.0].map(f64::to_bits)
    );
    assert!(joined.contains(Point::new_raw_xy(2.0, 0.0)));
    assert!(first.join(next, NativeInputAxis::Y).is_none());

    let first = NativeInputProduct::new([-3.0, 10.0, -2.0, 20.0]);
    let touching = NativeInputProduct::new([-3.0, 20.0, -2.0, 30.0]);
    let separated = NativeInputProduct::new([-3.0, 20.0_f64.next_up().next_up(), -2.0, 30.0]);
    let joined = first.join(touching, NativeInputAxis::Y).unwrap();
    assert_eq!(
        joined.bounds().map(f64::to_bits),
        [-3.0_f64, 10.0, -2.0, 30.0].map(f64::to_bits)
    );
    assert!(first.join(separated, NativeInputAxis::Y).is_none());
}

#[test]
fn native_input_product_guard_clamps_and_rounds_in_native_xy_order() {
    let product = NativeInputProduct::new([-0.0, 10.0, 2.0, 20.0]);
    let input = product
        .guard_input(&[-1.0, 12.5].map(ExactRational::from_f64))
        .unwrap();
    assert_eq!(
        [input.x.to_bits(), input.y.to_bits()],
        [-0.0_f64, 12.5].map(f64::to_bits)
    );
    let input = product
        .guard_input(&[3.0, 21.0].map(ExactRational::from_f64))
        .unwrap();
    assert_eq!(
        [input.x.to_bits(), input.y.to_bits()],
        [2.0_f64, 20.0].map(f64::to_bits)
    );
}

#[test]
fn adjlon_near_cut_transport_does_not_grant_a_mixed_bank() {
    let cut = std::f64::consts::PI + NATIVE_LONGITUDE_SLACK;
    let mut near = LinearRun::with_preimage(source_box_input(Bounds::new_raw(
        std::f64::consts::PI.next_down(),
        0.0,
        std::f64::consts::PI.next_up(),
        0.0,
    )));
    let original = near.bounds[0];
    assert!(near.normalize_longitude());
    assert_eq!(near.bounds[0], original);
    assert_eq!(near.geometric_reversed(), Some(false));
    let mut crossing = LinearRun::with_preimage(source_box_input(Bounds::new_raw(
        cut - 1e-6,
        0.0,
        cut + 1e-6,
        0.0,
    )));
    assert!(crossing.normalize_longitude());
    assert!(crossing.bounds[0].lower() <= -std::f64::consts::PI);
    assert!(crossing.bounds[0].upper() >= std::f64::consts::PI);
    assert!(crossing.geometric_reversed().is_none());
    assert!(crossing.relation.is_none());
    assert!(!crossing.native_axis_monotone);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native Mercator framing")]
fn native_angular_preparation_keeps_wrap_before_and_after_the_actual_origin() {
    let source = Space::planar(Frame::Crs(
        "+proj=longlat +ellps=GRS80 +pm=paris +type=crs".into(),
    ));
    let target = Space::planar(Frame::Crs(
        "+proj=merc +ellps=GRS80 +lon_0=170 +pm=paris +k=0.9 +x_0=7 +y_0=-11 +units=km +type=crs"
            .into(),
    ));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(200.0, 3.0))?;
            let program = StageProgram::capture(held)?;
            let Backend::Native { table } = &program.backend else {
                panic!("the non-Greenwich constructor must use its actual native framing");
            };
            let stage = table
                .stages()
                .iter()
                .find(|stage| {
                    stage.key.direction > 0
                        && matches!(stage.kernel.projection(), Some(Projection::Mercator(_)))
                })
                .unwrap();
            assert_eq!(stage.flags & SKIP_PREPARE, 0);
            assert_ne!(stage.frame.central_meridian, 0.0);
            let entered = observation
                .trace()
                .horizontal_stages()
                .find(|sample| sample.identity == stage.key.identity && sample.event == 0)
                .unwrap();
            let mut run = LinearRun::with_preimage(entered.coordinate.map(Interval::exact));
            assert_eq!(run.bounds()[3], Interval::exact(f64::INFINITY));
            assert!(
                run.ordinary_preparation(stage),
                "omitted T is not an XYZ guard failure"
            );
            let mut missing_height = entered.coordinate.map(Interval::exact);
            missing_height[2] = Interval::exact(f64::INFINITY);
            assert!(
                !LinearRun::new(missing_height).ordinary_preparation(stage),
                "an active HUGE_VAL height cannot borrow that ordinary execution fact"
            );
            assert!(run.enter(stage));
            assert!(run.prepare_kernel(stage)?);
            let prepared = observation.phases(NativePhaseKind::PreparedInput);
            let prepared = prepared
                .iter()
                .find(|phase| {
                    phase.mapping.identity() == stage.key.identity
                        && phase.mapping.direction() == stage.key.direction
                })
                .unwrap();
            assert!(
                run.bounds()[0].lower() <= prepared.point.x
                    && prepared.point.x <= run.bounds()[0].upper()
            );
            // The actual source-longlat inverse can normalize the record before
            // this Enter. Exercise the captured forward wrapper's two phases
            // directly as well, without asserting a factory-dependent ingress.
            let mut unwrapped = entered.coordinate;
            unwrapped[0] = 200.0_f64.to_radians();
            let mut run = LinearRun::with_preimage(unwrapped.map(Interval::exact));
            assert!(run.enter(stage));
            assert!(
                run.bounds()[0].upper() < 0.0,
                "the first native wrap precedes the meridian subtraction"
            );
            assert!(run.prepare_kernel(stage)?);
            assert!(
                run.bounds()[0].lower() > 0.0,
                "the second native wrap follows the actual origin"
            );
            unwrapped[0] = 11.0;
            assert!(
                !LinearRun::new(unwrapped.map(Interval::exact)).enter(stage),
                "the actual raw ten-radian guard is retained"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn independent_ancillary_changes_preserve_xy_and_propagate_all_four_lanes() {
    let mut input = source_box_input(Bounds::new_raw(-2.0, -3.0, 4.0, 5.0));
    input[2] = Interval::exact(3.0);
    input[3] = Interval::exact(48.0);
    let mut run = LinearRun::with_preimage(input);
    assert!(run.ratio(2, 1000.0, 1.0).unwrap());
    assert!(run.translate(2, 7.0).unwrap());
    assert!(run.ratio(3, 1.0, 24.0).unwrap());
    assert!(run.translate(3, -11.0).unwrap());
    run.append(
        AffineKernel::new(
            [
                [-2.0, 0.0, 0.0, 0.0],
                [0.0, 3.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            [5.0, -7.0, 0.0, 0.0],
        )
        .unwrap(),
    )
    .unwrap();
    assert!(run.native_xy_defined());
    assert_eq!(run.geometric_reversed(), Some(true));
    assert!(run.native_axis_separable && run.native_axis_monotone);
    for (axis, expected) in [(2, 3007.0), (3, -9.0)] {
        assert!(run.bounds[axis].lower() <= expected && expected <= run.bounds[axis].upper());
        assert!(run.bounds[axis].upper() - run.bounds[axis].lower() < 0.01);
    }
    let relation = run.relation.as_ref().unwrap();
    for (axis, expected) in [3.0, -1.0, 3007.0, -9.0].into_iter().enumerate() {
        assert_eq!(
            relation
                .coordinate(axis, [Some(1.0), Some(2.0), Some(3.0), Some(48.0)])
                .unwrap(),
            Some(ExactRational::from_f64(expected)),
        );
    }
    let preimage = run.preimage.as_ref().unwrap();
    assert!(preimage.reversed());
    let source = preimage
        .source_box([Interval::exact(1.0), Interval::exact(2.0)])
        .unwrap();
    for (axis, expected) in source.into_iter().zip([2.0, 3.0]) {
        assert!(axis.lower() <= expected && expected <= axis.upper());
        assert!(axis.upper() - axis.lower() < 0.01);
    }
}

#[test]
fn later_xy_coupling_reads_the_changed_ancillary_lane_and_declines_horizontal_proofs() {
    for (output, input, expected) in [(0, 2, 18.0), (1, 3, 12.0)] {
        let mut run =
            LinearRun::with_preimage(source_box_input(Bounds::new_raw(0.0, 0.0, 2.0, 3.0)));
        assert!(run.ratio(2, 2.0, 1.0).unwrap());
        assert!(run.translate(2, 7.0).unwrap());
        assert!(run.ratio(3, 3.0, 1.0).unwrap());
        assert!(run.translate(3, -11.0).unwrap());
        assert!(run.native_xy_defined());
        let mut matrix = identity_matrix();
        matrix[output][input] = 1.0;
        run.append(AffineKernel::new(matrix, [0.0; 4]).unwrap())
            .unwrap();
        assert!(!run.native_xy_defined());
        assert!(run.geometric_reversed().is_none());
        assert!(!run.native_axis_separable && !run.native_axis_monotone);
        assert!(run.preimage.is_none());
        let relation = run.relation.as_ref().unwrap();
        assert!(
            relation
                .coordinate(output, [Some(1.0), Some(2.0), None, None])
                .unwrap()
                .is_none()
        );
        assert_eq!(
            relation
                .coordinate(output, [Some(1.0), Some(2.0), Some(5.0), Some(7.0)])
                .unwrap(),
            Some(ExactRational::from_f64(expected)),
            "the complete relation must use the transformed lane, not its old input or a default"
        );
    }
}

#[test]
fn coordinate_overwrites_replace_rows_and_bounds_without_inverting_the_assignment() {
    for values in [[17.0, 2010.0], [-23.0, 2025.0]] {
        let mut run =
            LinearRun::with_preimage(source_box_input(Bounds::new_raw(-2.0, -3.0, 4.0, 5.0)));
        assert!(
            run.coordinate_set(&proj_sys::GometryProjCoordinateSet {
                active: [0, 0, 1, 1],
                values: [0.0, 0.0, values[0], values[1]],
            })
            .unwrap()
        );
        assert!(run.native_xy_defined());
        assert_eq!(run.geometric_reversed(), Some(false));
        assert!(run.preimage.is_some());
        for (axis, expected) in [(2, values[0]), (3, values[1])] {
            assert_eq!(run.bounds[axis].lower(), expected);
            assert_eq!(run.bounds[axis].upper(), expected);
            assert_eq!(
                run.relation
                    .as_ref()
                    .unwrap()
                    .coordinate(axis, [Some(1.0), Some(2.0), None, None],)
                    .unwrap(),
                Some(ExactRational::from_f64(expected)),
            );
        }
        let mut coupled = identity_matrix();
        coupled[0][2] = 1.0;
        coupled[1][3] = 1.0;
        run.append(AffineKernel::new(coupled, [0.0; 4]).unwrap())
            .unwrap();
        assert_eq!(
            run.relation
                .as_ref()
                .unwrap()
                .coordinate(0, [Some(1.0), Some(2.0), None, None])
                .unwrap(),
            Some(ExactRational::from_f64(1.0 + values[0])),
        );
        assert_eq!(
            run.relation
                .as_ref()
                .unwrap()
                .coordinate(1, [Some(1.0), Some(2.0), None, None])
                .unwrap(),
            Some(ExactRational::from_f64(2.0 + values[1])),
        );
    }
    let mut run = LinearRun::with_preimage(source_box_input(Bounds::new_raw(-2.0, -3.0, 4.0, 5.0)));
    assert!(
        run.coordinate_set(&proj_sys::GometryProjCoordinateSet {
            active: [1, 0, 0, 0],
            values: [7.0, 0.0, 0.0, 0.0],
        })
        .unwrap()
    );
    assert!(run.geometric_reversed().is_none());
    assert!(
        run.preimage.is_none(),
        "a constant horizontal row has no nonsingular inverse"
    );
    let mut nonfinite = LinearRun::new(source_box_input(Bounds::new_raw(-1.0, -1.0, 1.0, 1.0)));
    assert!(
        nonfinite
            .coordinate_set(&proj_sys::GometryProjCoordinateSet {
                active: [0, 0, 0, 1],
                values: [0.0, 0.0, 0.0, f64::INFINITY],
            })
            .unwrap()
    );
    assert!(nonfinite.bounds[3].lower().is_infinite());
    assert!(
        nonfinite.relation.is_none(),
        "nonfinite prescribed time cannot become an exact affine credit"
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot resolve or execute native CRS unit conversions"
)]
fn native_geocentric_unit_changes_keep_horizontal_domain_and_preimage() {
    let source = Space::planar(Frame::Crs(
        "+proj=geocent +ellps=WGS84 +units=m +type=crs".into(),
    ));
    let target = Space::planar(Frame::Crs(
        "+proj=geocent +ellps=WGS84 +units=km +type=crs".into(),
    ));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            assert!(held.in_core_operation().is_none());
            let mut spatial_unit_change = false;
            held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                if let StageKernel::Units(units) = stage.kernel()? {
                    spatial_unit_change |= units.factor[2].to_bits() != 1.0_f64.to_bits();
                }
                Ok(())
            })?;
            assert!(
                spatial_unit_change,
                "the actual native walk must change Z units too"
            );
            let bounds = Bounds::new_raw(1000.0, 2000.0, 3000.0, 4000.0);
            let point = Point::new_raw_xy(2000.0, 3000.0);
            let record =
                Point::new_raw_axes(point.x, point.y, ZOrdinate(Some(5000.0)), MOrdinate(None));
            let image = held.coordinate_box_image(bounds, record)?.unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            assert!(
                held.map_sample_xy(point).is_err(),
                "horizontal admission does not supply a missing physical source height"
            );
            let mapped = held.map_sample_record(record)?;
            approx::assert_abs_diff_eq!(mapped.x, 2.0, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(mapped.y, 3.0, epsilon = 1e-12);
            let cover = held
                .coordinate_source_cover(bounds, Bounds::new_raw(1.9, 2.9, 2.1, 3.1))?
                .unwrap()
                .source_bounds()?
                .unwrap();
            assert!(cover.minx() <= point.x && point.x <= cover.maxx());
            assert!(cover.miny() <= point.y && point.y <= cover.maxy());
            assert!(cover.maxx() - cover.minx() < bounds.maxx() - bounds.minx());
            assert!(cover.maxy() - cover.miny() < bounds.maxy() - bounds.miny());
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::remove_false_easting(1000.0, 0.0)]
#[case::add_false_easting(0.0, 1000.0)]
#[cfg_attr(miri, ignore = "Miri cannot inspect or execute native EQC")]
fn spherical_cylindrical_affinity_retains_actual_radius_and_frames(
    #[case] source_origin: f64,
    #[case] target_origin: f64,
) {
    let crs = |origin| {
        Space::planar(Frame::Crs(
            format!("+proj=eqc +R=6378137 +x_0={origin} +type=crs").into(),
        ))
    };
    SpaceCoordinateTransform::new(
        &crs(source_origin),
        crs(target_origin),
        TransformOptions::default(),
    )
    .unwrap()
    .with_request(|held| {
        let mut inverse_radius = None;
        let mut forward_radius = None;
        held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Kernel
                && let StageKernel::Cylindrical(raw) = stage.kernel()?
            {
                assert_eq!(raw.longitude_scale, 1.0);
                assert_eq!(raw.latitude.kind, 0);
                assert_eq!(raw.latitude_mode, 0);
                assert_eq!(raw.latitude_origin, 0.0);
                if stage.direction() < 0 {
                    inverse_radius = Some(stage.frame().inverse_semi_major);
                } else {
                    forward_radius = Some(stage.frame().semi_major);
                }
            }
            Ok(())
        })?;
        let factor = ExactRational::from_f64(inverse_radius.unwrap())
            .try_product(&ExactRational::from_f64(forward_radius.unwrap()))?;
        assert_ne!(
            factor,
            ExactRational::one(),
            "represented a and stored ra are not an exact cancellation certificate"
        );
        let bounds = Bounds::new_raw(source_origin + 2.0, 0.0, source_origin + 4.0, 2.0);
        let affine = held
            .fixed_affine_coordinates(bounds)?
            .expect("actual identity-latitude cylindrical channels compose through the whole walk");
        let input = [source_origin + 3.0, 1.0].map(ExactRational::from_f64);
        let actual = affine.sample_exact(&input, ZOrdinate(Some(11.0)))?.unwrap();
        assert_eq!(
            actual[0],
            factor
                .try_product(&ExactRational::from_f64(3.0))?
                .try_add(&ExactRational::from_f64(target_origin))?
        );
        assert_eq!(actual[1], factor);
        let record = Point::new_raw_axes(
            source_origin + 3.0,
            1.0,
            ZOrdinate(Some(11.0)),
            MOrdinate(Some(17.0)),
        );
        let native = held.map_sample_record(record)?;
        assert!(native.x.is_finite() && native.y.is_finite());
        assert_eq!(native.z(), Some(11.0));
        assert_eq!(native.m(), Some(17.0));
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native TM compositions")]
fn distinct_native_tm_centers_keep_their_nonlinear_execution_path() {
    let source = Space::planar(Frame::Crs("EPSG:32631".into()));
    let target = Space::planar(Frame::Crs("EPSG:32632".into()));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            assert!(
                held.fixed_affine_coordinates(Bounds::new_raw(
                    500_000.0, 10000.0, 500_002.0, 10002.0
                ),)?
                    .is_none()
            );
            let native = held.map_sample_xy(Point::new_raw_xy(500_001.0, 10001.0))?;
            assert!(
                native.x.is_finite() && native.y.is_finite(),
                "absence of an affine certificate does not reject native composition"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot resolve or execute the native central cylindrical owner"
)]
fn native_projection_ancillary_units_do_not_erase_xy_admission() {
    let source = Space::planar(Frame::Crs("+proj=longlat +R=3 +vunits=m +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=cc +R=3 +units=km +vunits=km +type=crs".into(),
    ));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
        .unwrap()
        .with_request(|held| {
            assert!(held.in_core_operation().is_none());
            let mut vertical_units = false;
            held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Kernel {
                    let factor = stage.frame().vertical_from_metre;
                    vertical_units |= factor.to_bits() != 1.0_f64.to_bits();
                    if let StageKernel::Units(units) = stage.kernel()? {
                        vertical_units |= units.factor[2].to_bits() != 1.0_f64.to_bits();
                    }
                }
                Ok(())
            })?;
            assert!(
                vertical_units,
                "the actual captured walk must change the declared ancillary units",
            );
            let bounds = Bounds::new_raw(-1.0, -1.0, 1.0, 1.0);
            let image = held
                .coordinate_box_image(
                    bounds,
                    Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(5000.0)), MOrdinate(None)),
                )?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(image.geometric_reversed, Some(false));
            assert!(
                !held
                    .coordinate_box_regularity(bounds)?
                    .unwrap()
                    .reversed()?
            );
            for point in [Point::new_raw_xy(-1.0, -1.0), Point::new_raw_xy(1.0, 1.0)] {
                let mapped = held.map_sample_record(Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(Some(5000.0)),
                    MOrdinate(None),
                ))?;
                for (axis, value) in image.image.iter().zip([mapped.x, mapped.y]) {
                    assert!(axis.lower() <= value && value <= axis.upper());
                }
            }
            Ok(())
        })
        .unwrap();
}
