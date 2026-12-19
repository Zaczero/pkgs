//! Runtime-owned tool custody and one-shot output publication admission.

use super::*;

#[derive(Default)]
pub(crate) struct NativeBuildControl<'a> {
    pub(crate) cancellation: Option<&'a mut jai_link::LinkCancellation>,
    pub(crate) protected_sources: Option<jai_session::InvocationSources>,
    pub(crate) files: jai_link::FileCustody,
}

impl NativeBuildControl<'_> {
    pub(crate) fn reborrow(&mut self) -> NativeBuildControl<'_> {
        NativeBuildControl {
            protected_sources: self.protected_sources.clone(),
            cancellation: self.cancellation.as_deref_mut(),
            files: self.files.clone(),
        }
    }

    pub(crate) fn link_control(&mut self) -> jai_link::LinkControl<'_> {
        jai_link::LinkControl {
            cancellation: self.cancellation.as_deref_mut(),
            observer: None,
            files: self.files.clone(),
        }
    }
}

pub(super) struct PublicationTicket {
    _private: (),
}

pub(super) fn admit_native_publication(
    control: &NativeBuildControl<'_>,
) -> Result<PublicationTicket, DriverError> {
    jai_link::LinkControl {
        cancellation: None,
        observer: None,
        files: control.files.clone(),
    }
    .check_admission()
    .map_err(NativeBuildError::link)?;
    if let Some(cancellation) = control.cancellation.as_deref() {
        cancellation
            .admit_publication()
            .map_err(NativeBuildError::link)?;
    }
    Ok(PublicationTicket { _private: () })
}

pub(crate) fn finish_custody_result<T>(
    result: Result<T, DriverError>,
    files: &jai_link::FileCustody,
) -> Result<T, DriverError> {
    let report = files.snapshot();
    let error = match result {
        Ok(value) => {
            if report.unknown.is_some() {
                return Err(NativeBuildError::link(jai_link::LinkError::Driver {
                    operation: "settle native file custody",
                    message: "successful native publication bypassed the unknown-producer admission check".into(),
                }.with_cleanup(report)).into());
            }
            return Ok(value);
        },
        Err(error) => error,
    };
    if report.is_empty() {
        return Err(error);
    };
    if let DriverError::Reported(reported) = &error
        && let DriverError::NativeBuild(NativeBuildError::Link(failure)) = reported.typed_cause()
        && let Some(snapshot) = failure.error.cleanup()
    {
        files.acknowledge_projection(snapshot);
    }
    match error {
        DriverError::NativeBuild(NativeBuildError::Link(mut failure)) => {
            failure.error = Box::new((*failure.error).with_cleanup(report));
            Err(NativeBuildError::Link(failure).into())
        },
        error => {
            let delta = files.take_unprojected();
            if delta.is_empty() {
                return Err(error);
            }
            let secondary = DriverDiagnostic::source_free(
                jai_base::UnitId(0),
                delta.diagnostic_messages().join("\n"),
                1,
            );
            Err(crate::diagnostics::source_free_driver_error_with_diagnostics(error, [secondary]))
        },
    }
}

pub(crate) fn successful_custody_warnings(
    report: &jai_link::FileCustodyReport,
) -> Vec<DriverDiagnostic> {
    // Generated-file cleanup residue is presented as a nonfatal warning.
    report
        .successful_cleanup_warnings()
        .into_iter()
        .enumerate()
        .map(|(index, message)| {
            DriverDiagnostic::source_free_with_severity(
                jai_base::UnitId(0),
                jai_base::Severity::Warning,
                message,
                index as u64,
            )
        })
        .collect()
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    reason = "fixture assertions use boolean probes for generated paths"
)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_before_publication_admission_preserves_the_previous_output() {
        let root = jai_test_support::TestRoot::new("publication-cancel-before-ticket");
        let staged = root.join("staged");
        let output = root.join("output");
        std::fs::write(&staged, b"new-31").unwrap();
        std::fs::write(&output, b"old-59").unwrap();
        let (canceller, mut cancellation) = jai_link::link_cancellation();
        canceller.cancel().unwrap();
        let control = NativeBuildControl {
            cancellation: Some(&mut cancellation),
            ..Default::default()
        };
        let error = match admit_native_publication(&control) {
            Ok(_) => panic!("cancelled publication was admitted"),
            Err(error) => error,
        };
        assert!(
            matches!(error, DriverError::NativeBuild(NativeBuildError::Link(failure)) if matches!(failure.error.primary(), jai_link::LinkError::Cancelled))
        );
        assert_eq!(std::fs::read(output).unwrap(), b"old-59");
        assert_eq!(std::fs::read(staged).unwrap(), b"new-31");
    }

    #[test]
    fn a_publication_admitted_before_cancel_can_finish_after_the_request() {
        let root = jai_test_support::TestRoot::new("publication-cancel-after-ticket");
        let staged = root.join("staged");
        let output = root.join("output");
        std::fs::write(&staged, b"new-31").unwrap();
        std::fs::write(&output, b"old-59").unwrap();
        let (canceller, mut cancellation) = jai_link::link_cancellation();
        let control = NativeBuildControl {
            cancellation: Some(&mut cancellation),
            ..Default::default()
        };
        let ticket = admit_native_publication(&control).unwrap();
        canceller.cancel().unwrap();
        rename_native_output(ticket, &staged, &output).unwrap();
        assert_eq!(std::fs::read(output).unwrap(), b"new-31");
        assert!(!staged.exists());
        assert!(admit_native_publication(&control).is_err());
    }

    #[test]
    fn cleanup_residue_is_a_warning_but_unknown_success_remains_an_error() {
        let files = jai_link::FileCustody::default();
        files.record_cleanup(
            jai_link::CleanupCause::io(
                jai_link::CleanupOperation::RemoveGeneratedDirectory,
                &std::io::Error::from_raw_os_error(39),
            )
            .at_resource(Path::new("/tmp/.program.jai-build-31")),
        );
        assert!(finish_custody_result(Ok(()), &files).is_ok());
        let warnings = successful_custody_warnings(&files.take_unprojected());
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            warnings[0].primary().diagnostic.severity,
            jai_base::Severity::Warning
        );
        assert_eq!(
            warnings[0].primary().diagnostic.message,
            format!(
                "could not remove intermediate directory /tmp/.program.jai-build-31: {}",
                std::io::Error::from_raw_os_error(39)
            )
        );
    }

    #[test]
    fn source_free_failure_retains_the_original_cause_and_cleanup_evidence() {
        let files = jai_link::FileCustody::default();
        files.record_cleanup(
            jai_link::CleanupCause::io(
                jai_link::CleanupOperation::RemoveGeneratedDirectory,
                &std::io::Error::from_raw_os_error(39),
            )
            .at_resource(Path::new("/tmp/native-custody-test")),
        );
        let primary = NativeBuildError::Io {
            path: "test-output".into(),
            message: "primary failure".into(),
        };
        let error = finish_custody_result::<()>(Err(primary.clone().into()), &files).unwrap_err();
        let error = finish_custody_result::<()>(Err(error), &files).unwrap_err();
        let cause = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<DriverError>();
        assert!(matches!(cause, Some(DriverError::NativeBuild(cause)) if cause == &primary));
        let report = error.into_diagnostic_report();
        let diagnostics = report.diagnostics();
        assert_eq!(diagnostics.len(), 2);
        assert!(
            diagnostics
                .iter()
                .any(|record| record.diagnostic.message.contains("primary failure"))
        );
        assert!(diagnostics.iter().any(|record| {
            record
                .diagnostic
                .message
                .contains("/tmp/native-custody-test")
        }));
    }
}
