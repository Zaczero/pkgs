//! Held phase/terminal-outcome correspondence through actual native execution.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::{SpaceCoordinateTransform, TransformOptions};
use crate::geometry::space::Space;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn a_failed_first_execution_can_issue_only_its_actual_successful_source_phases() {
    let source = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            let outside = Point::new_raw_xy(std::f64::consts::PI, 0.0);
            let execution = held.observe_source_execution(outside)?;
            execution.outcome().unwrap_err();
            let phases = execution.phases(NativePhaseKind::KernelOutput);
            let inverse = phases
                .iter()
                .find(|phase| {
                    phase.mapping.method() == Some("merc") && phase.mapping.direction() < 0
                })
                .expect("inverse Mercator actually succeeded");
            assert!(inverse.point.x.is_finite() && inverse.point.y.is_finite());
            assert!(
                !phases
                    .iter()
                    .any(|phase| phase.mapping.method() == Some("gnom")),
                "the failed terminal kernel cannot issue a successful phase map"
            );
            let prepared = execution.phases(NativePhaseKind::PreparedInput);
            assert!(
                prepared
                    .iter()
                    .any(|phase| phase.mapping.method() == Some("gnom")),
                "Gnomonic's actual input was prepared before its kernel failed"
            );
            let inverse = inverse.mapping.clone();
            let error = execution
                .into_outcome()
                .expect_err("the terminal error remains owned");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                )
            ));
            assert!(matches!(
                inverse.sample(Point::new_raw_xy(0.0, 0.0))?,
                PhaseSample::Value(_)
            ));
            let (phase, terminal) = inverse.sample_source_execution(outside)?;
            assert!(matches!(phase, PhaseSample::Value(_)));
            terminal.unwrap_err();
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn finite_source_phases_retain_the_same_terminal_coordinate_failure() {
    let source = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation.with_request(|held| {
        let origin = Point::new_raw_xy(0.0, 0.0);
        let valid = held.observe_sample(origin)?;
        let inverse = valid.phases(NativePhaseKind::KernelOutput).into_iter()
            .find(|phase| phase.mapping.method() == Some("merc") && phase.mapping.direction() < 0)
            .expect("the SAME operation first executes inverse Mercator");
        let prepared = valid.phases(NativePhaseKind::PreparedInput).into_iter()
            .find(|phase| phase.mapping.method() == Some("gnom"))
            .expect("the SAME operation then prepares Gnomonic input");
        let terminal = valid.phases(NativePhaseKind::KernelOutput).into_iter()
            .find(|phase| phase.mapping.method() == Some("gnom"))
            .expect("the origin has a successful Gnomonic kernel observation");
        let outside = Point::new_raw_xy(std::f64::consts::PI, 0.0);
        for phase in [&inverse.mapping, &prepared.mapping] {
            let (sample, outcome) = phase.sample_source_execution(outside)?;
            assert!(matches!(sample, PhaseSample::Value(point) if point.x.is_finite() && point.y.is_finite()));
            let error = outcome.expect_err("a finite prefix cannot admit terminal XY");
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::ProjectionDomain(_)),
            ));
            assert!(phase.sample(outside).is_err(), "ordinary phase sampling retains the coordinate error");
            assert!(matches!(phase.sample(origin)?, PhaseSample::Value(_)));
        }
        let (phase, outcome) = terminal.mapping.sample_source_execution(outside)?;
        assert!(matches!(phase, PhaseSample::Failed));
        assert!(matches!(outcome.unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::ProjectionDomain(_))));
        assert!(matches!(terminal.mapping.sample(origin)?, PhaseSample::Value(_)));
        Ok(())
    }).unwrap();
}
