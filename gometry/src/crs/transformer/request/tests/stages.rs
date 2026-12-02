//! Actual converter outputs remain observable before lossy native finalization.

use super::*;
use crate::crs::ProjectionTrace;

#[rstest::rstest]
#[case::forward_spatial(
    ProjDirection::Forward,
    "+v_1=11 +v_2=0 +v_3=-37",
    [1, 1, 1, 0],
    [11.0, 0.0, -37.0, 0.0],
    [11.0, 0.0, -37.0, 2000.0]
)]
#[case::inverse_spatial(
    ProjDirection::Inverse,
    "+v_1=11 +v_2=0 +v_3=-37",
    [1, 1, 1, 0],
    [11.0, 0.0, -37.0, 0.0],
    [11.0, 0.0, -37.0, 2000.0]
)]
#[case::forward_epoch(
    ProjDirection::Forward,
    "+v_4=2050",
    [0, 0, 0, 1],
    [0.0, 0.0, 0.0, 2050.0],
    [3.0, 7.0, 13.0, 2050.0]
)]
#[case::inverse_epoch(
    ProjDirection::Inverse,
    "+v_4=2050",
    [0, 0, 0, 1],
    [0.0, 0.0, 0.0, 2050.0],
    [3.0, 7.0, 13.0, 2050.0]
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native coordinate-set callbacks")]
fn coordinate_set_descriptor_retains_actual_overwrites_in_both_directions(
    #[case] direction: ProjDirection,
    #[case] parameters: &str,
    #[case] active: [i32; 4],
    #[case] values: [f64; 4],
    #[case] expected: [f64; 4],
) {
    // Cartesian endpoint metadata keeps this native four-lane kernel control
    // independent of geographic latitude and carried-height admission.
    let plan = TransformPlan::new("EPSG:4978", "EPSG:4978").unwrap();
    let pipeline = literal(
        &plan,
        &format!("+proj=pipeline +step +proj=set {parameters}"),
    );
    let mut held = request(&plan, &pipeline);
    let mut descriptor = None;
    assert_eq!(
        held.visit_stages(direction, |stage| {
            if stage.event() == StageEvent::Kernel
                && stage
                    .method()
                    .is_some_and(|method| method.to_bytes() == b"set")
            {
                assert_eq!(stage.family(), StageFamily::Time);
                assert_eq!(stage.direction(), direction.to_proj());
                assert_eq!(stage.candidate(), -1);
                let StageKernel::CoordinateSet(raw) = stage.kernel()? else {
                    panic!("the actual native set callback must lend its resolved descriptor");
                };
                assert_eq!(raw.active, active);
                assert_eq!(raw.values, values);
                assert!(
                    descriptor
                        .replace((stage.identity(), stage.direction(), stage.candidate()))
                        .is_none()
                );
            }
            Ok(())
        })
        .unwrap(),
        InspectionOutcome::Complete,
    );
    let key = descriptor.expect("the held operation contains its actual set owner");
    let (mut x, mut y, mut z, mut t) = ([3.0], [7.0], [13.0], [2000.0]);
    // PROJ's formatter intentionally removes textual +inv on set because its
    // two callbacks are identical. Execute the actual inverse entry instead.
    let mut trace = ProjectionTrace::default();
    pipeline
        .transform_lanes_indexed(
            &mut x,
            &mut y,
            Some(&mut z),
            Some(&mut t),
            direction,
            &plan.execution,
            Some(&mut trace),
        )
        .unwrap();
    assert_eq!(trace.selected_candidate(), None);
    assert_eq!([x[0], y[0], z[0], t[0]], expected);
    let output = trace
        .horizontal_stages()
        .find(|sample| sample.identity == key.0 && sample.event == 6)
        .expect("the descriptor's same native owner produced the observed kernel output");
    assert_eq!(
        (output.identity, output.direction, output.candidate),
        key,
        "structural and executed phases must retain identical native provenance",
    );
    assert_eq!(output.direction, direction.to_proj());
    assert_eq!(output.candidate, -1);
    assert_eq!(output.error, 0);
    assert_eq!(output.coordinate, expected);
}

#[rstest::rstest]
#[case::missing(None)]
#[case::declared(Some(2020.0))]
#[cfg_attr(
    miri,
    ignore = "Miri cannot inspect native coordinate-operation metadata"
)]
fn invocation_context_retains_actual_candidate_epoch_and_time_requirement(
    #[case] epoch: Option<f64>,
) {
    let plan = TransformPlan::new_with_options("EPSG:7912", "EPSG:7909", TransformOptions {
        source_epoch: epoch,
        allow_ballpark: Some(false),
        only_best: Some(false),
        ..Default::default()
    })
    .unwrap();
    plan.with_request(|mut held| {
        assert_eq!(held.source_epoch(), epoch);
        let mut root = None;
        let mut ordinary_child = false;
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Enter {
                let context = stage.invocation_context()?;
                if stage.depth() == 0 {
                    root = context;
                } else if context.is_none() {
                    ordinary_child = true;
                }
            }
            Ok(())
        })?;
        let root = root.expect("the actual ITRF coordinate operation owns invocation metadata");
        assert_eq!(root.coordinate_epoch, epoch);
        if epoch.is_none() {
            assert!(
                root.requires_input_time,
                "a time-dependent Helmert operation cannot report a guessed false"
            );
        }
        assert!(
            ordinary_child,
            "an internal non-operation stage is unavailable, not false time metadata"
        );
        assert_eq!(held.dispatcher_fallback()?, Some(DispatcherFallback::Fixed));
        Ok(())
    })
    .unwrap();
}

/// Run a real pipeline and match its output observation to the same held stage.
fn observe_mercator(
    plan: &TransformPlan,
    definition: &str,
    input: [f64; 2],
) -> (ProjectionTrace, [f64; 2]) {
    let pipeline = literal(plan, definition);
    let mut held = request(plan, &pipeline);
    let mut x = [input[0]];
    let mut y = [input[1]];
    let trace = held
        .execute_observed(&mut x, &mut y, crate::Zt::None)
        .unwrap();
    let samples = trace
        .horizontal_stages()
        .filter(|site| site.method.as_deref() == Some("merc"))
        .collect::<Vec<_>>();
    assert_eq!(samples.iter().map(|site| site.event).collect::<Vec<_>>(), [
        0, 1, 6, 2
    ]);
    let output = samples.iter().find(|site| site.event == 6).unwrap();
    let mut output_seen = false;
    held.visit_stages(ProjDirection::Forward, |stage| {
        if stage.event() == StageEvent::KernelOutput
            && stage
                .method()
                .is_some_and(|name| name.to_bytes() == b"merc")
        {
            assert_eq!(stage.identity(), output.identity);
            assert_eq!(stage.direction(), output.direction);
            let frame = stage.frame();
            assert_eq!(frame.semi_major, 2.0);
            assert_eq!(frame.false_x, 1e15);
            assert_eq!(frame.false_y, -2e15);
            output_seen = true;
        }
        Ok(())
    })
    .unwrap();
    assert!(output_seen);
    (trace, [x[0], y[0]])
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn observed_execution_retains_successful_prefix_before_coordinate_failure() {
    let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
    let pipeline = literal(
        &plan,
        "+proj=pipeline +step +inv +proj=merc +R=1 \
         +step +proj=gnom +R=1",
    );
    let mut held = request(&plan, &pipeline);

    let valid = held
        .execute_observed_execution(&mut [0.0], &mut [0.0], crate::Zt::None)
        .unwrap();
    valid.outcome.unwrap();
    assert_eq!(valid.trace.selected_candidate(), None);
    assert!(
        valid
            .trace
            .stages()
            .iter()
            .any(|site| site.method.as_deref() == Some("merc")
                && site.event == 6
                && site.error == 0)
    );

    let invalid_input =
        held.execute_observed_execution(&mut [f64::NAN], &mut [0.0], crate::Zt::None);
    let failure = invalid_input.expect_err("source lane validation is an outer failure");
    assert!(failure.coordinate.is_none());
    assert!(matches!(
        failure.error.kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::NonFiniteCoordinate)
    ));

    // A spherical inverse Mercator maps the finite projected X=pi to the
    // antipodal longitude. Gnomonic then fails at its own horizon, after the
    // upstream Mercator kernel and Gnomonic prepared-input phases succeeded.
    let failed = held
        .execute_observed_execution(&mut [std::f64::consts::PI], &mut [0.0], crate::Zt::None)
        .unwrap();
    assert_eq!(
        failed.trace.selected_candidate(),
        None,
        "a fixed coordinate failure does not become a failed adaptive candidate",
    );
    assert!(
        failed
            .trace
            .horizontal_stages()
            .all(|site| site.candidate == -1),
        "fixed prefix phases retain their fixed operation identity on terminal failure",
    );
    assert!(matches!(
        failed.outcome.as_ref().unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::ProjectionDomain(_))
    ));
    assert!(
        failed.trace.stages().iter().any(|site| {
            site.method.as_deref() == Some("merc") && site.event == 6 && site.error == 0
        }),
        "the successful upstream converter remains observable"
    );
    assert!(
        failed.trace.stages().iter().any(|site| {
            site.method.as_deref() == Some("gnom")
                && site.event == 1
                && site.error == 0
                && site.coordinate[..2].iter().all(|value| value.is_finite())
        }),
        "the failed terminal projection had finite actual prepared input"
    );
    assert!(
        failed.trace.stages().iter().any(|site| {
            site.method.as_deref() == Some("gnom") && site.event == 6 && site.error != 0
        }),
        "the trace records the actual native terminal failure"
    );

    let ordinary = held.execute(&mut [std::f64::consts::PI], &mut [0.0], crate::Zt::None);
    assert!(matches!(
        ordinary.unwrap_err().error.kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::ProjectionDomain(_))
    ));
    let reused = held
        .execute_observed_execution(&mut [0.25], &mut [0.0], crate::Zt::None)
        .unwrap();
    assert!(
        reused.outcome.is_ok(),
        "the same held request remains reusable"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn forward_kernel_output_precedes_axis_scaling_and_lossy_false_origins() {
    let plan = TransformPlan::new(
        "+proj=longlat +R=2 +type=crs",
        "+proj=merc +R=2 +x_0=1000000000000000 +y_0=-2000000000000000 +type=crs",
    )
    .unwrap();
    let (trace, result) = observe_mercator(
        &plan,
        "+proj=pipeline +step +proj=unitconvert +xy_in=deg +xy_out=rad \
         +step +proj=merc +R=2 +x_0=1000000000000000 +y_0=-2000000000000000",
        [1.0, 30.0],
    );
    let prepared = trace
        .horizontal_stages()
        .find(|site| site.method.as_deref() == Some("merc") && site.event == 1)
        .unwrap();
    let output = trace
        .horizontal_stages()
        .find(|site| site.method.as_deref() == Some("merc") && site.event == 6)
        .unwrap();
    assert_eq!(output.direction, 1);
    assert_eq!(output.error, 0);
    // Spherical Mercator at 30 degrees has ordinate ln(sqrt(3)), before
    // multiplication by R=2. These checks distinguish input from kernel output.
    approx::assert_abs_diff_eq!(
        prepared.coordinate[1],
        std::f64::consts::FRAC_PI_6,
        epsilon = 1e-15
    );
    approx::assert_abs_diff_eq!(output.coordinate[0], 1.0_f64.to_radians(), epsilon = 1e-15);
    approx::assert_abs_diff_eq!(
        output.coordinate[1],
        0.549_306_144_334_054_9,
        epsilon = 1e-15
    );
    assert_eq!(result, [1e15, -2e15 + 1.0]);
    // The finalized X has already lost the entire nonzero local displacement.
    assert_eq!(result[0] - 1e15, 0.0);
    approx::assert_abs_diff_eq!(
        2.0 * output.coordinate[0],
        0.034_906_585_039_886_59,
        epsilon = 1e-15
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn gnomonic_stage_retains_ellipsoid_flattening_after_kernel_setup() {
    for (ellipsoid, flattening) in [("+ellps=WGS84", 1.0 / 298.257_223_563), ("+R=6378137", 0.0)] {
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let definition = format!(
            "+proj=pipeline +step +proj=unitconvert +xy_in=deg +xy_out=rad \
             +step +proj=gnom {ellipsoid}"
        );
        let pipeline = literal(&plan, &definition);
        let mut held = request(&plan, &pipeline);
        held.execute_observed(&mut [1.0], &mut [2.0], crate::Zt::None)
            .unwrap();
        let mut output_seen = false;
        held.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::KernelOutput
                && stage
                    .method()
                    .is_some_and(|name| name.to_bytes() == b"gnom")
            {
                let frame = stage.frame();
                assert_eq!(frame.semi_major, 6_378_137.0);
                // Gnomonic clears es after choosing its actual kernel.
                assert_eq!(frame.eccentricity_squared, 0.0);
                approx::assert_abs_diff_eq!(frame.flattening, flattening, epsilon = 1e-18);
                output_seen = true;
            }
            Ok(())
        })
        .unwrap();
        assert!(output_seen, "{ellipsoid}");
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn inverse_kernel_output_precedes_meridian_and_degree_finalization() {
    let plan = TransformPlan::new(
        "+proj=merc +R=2 +lon_0=20 +x_0=1000000000000000 +y_0=-2000000000000000 +type=crs",
        "+proj=longlat +R=2 +type=crs",
    )
    .unwrap();
    let (trace, result) = observe_mercator(
        &plan,
        "+proj=pipeline +step +inv +proj=merc +R=2 +lon_0=20 \
         +x_0=1000000000000000 +y_0=-2000000000000000 \
         +step +proj=unitconvert +xy_in=rad +xy_out=deg",
        [1e15 + 0.25, -2e15 + 1.0],
    );
    let prepared = trace
        .horizontal_stages()
        .find(|site| site.method.as_deref() == Some("merc") && site.event == 1)
        .unwrap();
    let output = trace
        .horizontal_stages()
        .find(|site| site.method.as_deref() == Some("merc") && site.event == 6)
        .unwrap();
    let finalized = trace
        .horizontal_stages()
        .find(|site| site.method.as_deref() == Some("merc") && site.event == 2)
        .unwrap();
    assert_eq!(output.direction, -1);
    assert_eq!(output.error, 0);
    assert_eq!([prepared.coordinate[0], prepared.coordinate[1]], [
        0.125, 0.5
    ]);
    let latitude = 0.5_f64.sinh().atan();
    approx::assert_abs_diff_eq!(output.coordinate[0], 0.125, epsilon = 1e-15);
    approx::assert_abs_diff_eq!(output.coordinate[1], latitude, epsilon = 1e-15);
    let longitude = 0.125 + 20.0_f64.to_radians();
    approx::assert_abs_diff_eq!(finalized.coordinate[0], longitude, epsilon = 1e-15);
    approx::assert_abs_diff_eq!(result[0], longitude.to_degrees(), epsilon = 1e-13);
    approx::assert_abs_diff_eq!(result[1], latitude.to_degrees(), epsilon = 1e-13);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn classic_inverse_retains_native_reciprocal_preparation() {
    let plan = TransformPlan::new(
        "+proj=merc +R=3 +x_0=7 +type=crs",
        "+proj=longlat +R=3 +type=crs",
    )
    .unwrap();
    let pipeline = literal(&plan, "+proj=pipeline +step +inv +proj=merc +R=3 +x_0=7");
    let mut held = request(&plan, &pipeline);
    let trace = held
        .execute_observed(&mut [12.0], &mut [0.0], crate::Zt::None)
        .unwrap();
    let prepared = trace
        .horizontal_stages()
        .find(|site| site.method.as_deref() == Some("merc") && site.event == 1)
        .expect("the actual inverse kernel has a prepared input");
    assert_eq!(prepared.direction, -1);
    assert_eq!(prepared.error, 0);
    // Native subtracts the false origin, then multiplies by its retained ra.
    // Replacing that multiplication with division by a changes this input.
    assert_eq!(prepared.coordinate[0], 1.666_666_666_666_666_5);
    assert_ne!(prepared.coordinate[0], 5.0 / 3.0);
    let mut matched = false;
    held.visit_stages(ProjDirection::Forward, |stage| {
        if stage.event() == StageEvent::Kernel
            && stage.identity() == prepared.identity
            && stage.direction() == prepared.direction
        {
            let frame = stage.frame();
            assert_eq!(frame.semi_major, 3.0);
            assert_eq!(frame.inverse_semi_major, 1.0 / 3.0);
            assert_eq!(frame.false_x, 7.0);
            matched = true;
        }
        Ok(())
    })
    .unwrap();
    assert!(matched);
}
