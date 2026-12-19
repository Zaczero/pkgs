use super::*;

#[test]
fn missing_program_preserves_spawn_operation_io_kind_and_source() {
    let root = jai_test_support::TestRoot::new("native-child-missing-program");
    let program = root.path().join("missing-native-child");
    assert!(!program.exists());
    let failure = run_command_with_timeout(&program, &[], Duration::from_secs(1)).unwrap_err();
    assert_eq!(failure.operation(), NativeChildOperation::Spawn);
    assert_eq!(failure.label(), "native-command");
    assert_eq!(failure.io_error_kind(), Some(io::ErrorKind::NotFound));
    assert!(matches!(failure.cause(), NativeChildCause::Io {
        context: NativeChildIoContext::CommandSpawn(_),
        ..
    }));
    assert!(
        std::error::Error::source(&failure)
            .and_then(|source| source.downcast_ref::<io::Error>())
            .is_some()
    );
    let rendered = failure.to_string();
    assert!(rendered.starts_with("native-command: spawn native child failed: "));
    assert!(rendered.contains(&program.display().to_string()));
}

#[test]
fn native_child_failure_display_renders_typed_fields_consistently() {
    let io_cause = |context, source| NativeChildCause::Io { source, context };
    let label = "capture";
    let cases: Vec<(&str, NativeChildOperation, &str, NativeChildCause, &[&str])> = vec![
        (
            "stdin_write_broken_pipe",
            NativeChildOperation::Stdin,
            label,
            io_cause(
                NativeChildIoContext::WriteStdin,
                io::Error::new(io::ErrorKind::BrokenPipe, "Broken pipe (os error 32)"),
            ),
            &["stdin write failed", "Broken pipe"],
        ),
        (
            "stdin_writer_panic",
            NativeChildOperation::Stdin,
            label,
            NativeChildCause::WorkerPanicked("stdin writer panicked".to_owned()),
            &["stdin writer panicked"],
        ),
        (
            "terminate_process_group",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::TerminateProcessGroup,
                io::Error::other("synthetic termination error"),
            ),
            &[
                "cannot terminate native process group",
                "synthetic termination error",
            ],
        ),
        (
            "child_waiter_panic",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::WorkerPanicked("child waiter panicked".to_owned()),
            &["child waiter panicked"],
        ),
        (
            "reap_direct_child",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::ReapChild,
                io::Error::other("synthetic wait error"),
            ),
            &["cannot reap child", "synthetic wait error"],
        ),
        (
            "stdin_writer_panic_after_exit",
            NativeChildOperation::Stdin,
            label,
            NativeChildCause::WorkerPanicked("stdin writer panicked".to_owned()),
            &["stdin writer panicked"],
        ),
        (
            "output_reader_panic",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::WorkerPanicked("output reader panicked".to_owned()),
            &["output reader panicked"],
        ),
        (
            "capture_channel_disconnected_after_reader_panic",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::WorkerPanicked("capture event channel disconnected".to_owned()),
            &["capture event channel disconnected"],
        ),
        (
            "consuming_wait_evidence_unavailable",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::WaitEvidenceUnavailable(
                "reserve consuming wait evidence: synthetic allocation failure".to_owned(),
            ),
            &[
                "reserve consuming wait evidence",
                "synthetic allocation failure",
            ],
        ),
        (
            "process_group_wait_without_receipt_status",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ProcessGroupWaitReturnedNoStatus,
            &[
                "cannot reap native process group",
                "waitid returned no status",
            ],
        ),
        (
            "process_group_wait_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::ReapProcessGroup,
                io::Error::other("synthetic group wait error"),
            ),
            &[
                "cannot reap native process group",
                "synthetic group wait error",
            ],
        ),
        (
            "cleanup_failure",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::CleanupFailure("synthetic cleanup failure".to_owned()),
            &["synthetic cleanup failure"],
        ),
        (
            "command_spawn_missing_program",
            NativeChildOperation::Spawn,
            "build-label",
            io_cause(
                NativeChildIoContext::CommandSpawn(Path::new("/tmp/jai").to_path_buf()),
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "No such file or directory (os error 2)",
                ),
            ),
            &["/tmp/jai", "No such file or directory (os error 2)"],
        ),
        (
            "enable_subreaper_error",
            NativeChildOperation::Prepare,
            "build-label",
            io_cause(
                NativeChildIoContext::EnableChildSubreaper,
                io::Error::other("synthetic prctl error"),
            ),
            &["cannot enable child subreaper", "synthetic prctl error"],
        ),
        (
            "unadorned_spawn_error",
            NativeChildOperation::Spawn,
            "",
            io_cause(
                NativeChildIoContext::Unadorned,
                io::Error::other("synthetic spawn error"),
            ),
            &["synthetic spawn error"],
        ),
        (
            "child_not_installed",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ChildNotInstalled,
            &["native child was not installed after spawn"],
        ),
        (
            "stdin_not_piped",
            NativeChildOperation::Stdin,
            label,
            NativeChildCause::PipeNotPiped(NativeChildStream::Stdin),
            &["child stdin was not piped"],
        ),
        (
            "child_already_cleaned",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ChildAlreadyCleanedUp,
            &["child was already cleaned up"],
        ),
        (
            "stdout_not_piped",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::PipeNotPiped(NativeChildStream::Stdout),
            &["child stdout was not piped"],
        ),
        (
            "stderr_not_piped",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::PipeNotPiped(NativeChildStream::Stderr),
            &["child stderr was not piped"],
        ),
        (
            "stdout_reader_spawn_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::SpawnStdoutReader,
                io::Error::other("synthetic output reader spawn failure"),
            ),
            &[
                "cannot spawn stdout reader",
                "synthetic output reader spawn failure",
            ],
        ),
        (
            "missing_stdout_pipe",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::PipeNotPiped(NativeChildStream::Stdout),
            &["child stdout was not piped"],
        ),
        (
            "stderr_reader_spawn_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::SpawnStderrReader,
                io::Error::other("synthetic output reader spawn failure"),
            ),
            &[
                "cannot spawn stderr reader",
                "synthetic output reader spawn failure",
            ],
        ),
        (
            "child_waiter_spawn_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::SpawnChildWaiter,
                io::Error::other("synthetic child waiter spawn failure"),
            ),
            &[
                "cannot spawn child waiter",
                "synthetic child waiter spawn failure",
            ],
        ),
        (
            "stdin_writer_spawn_error",
            NativeChildOperation::Stdin,
            label,
            io_cause(
                NativeChildIoContext::SpawnStdinWriter,
                io::Error::other("synthetic input writer spawn failure"),
            ),
            &[
                "cannot spawn stdin writer",
                "synthetic input writer spawn failure",
            ],
        ),
        (
            "capture_deadline",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::TimedOut {
                duration: Duration::from_secs(5),
            },
            &["timeout after", "5s"],
        ),
        (
            "stdout_read_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::ReadStdout,
                io::Error::other("synthetic read error"),
            ),
            &["stdout reader failed", "synthetic read error"],
        ),
        (
            "stderr_read_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::ReadStderr,
                io::Error::other("synthetic read error"),
            ),
            &["stderr reader failed", "synthetic read error"],
        ),
        (
            "stdout_output_overflow",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::OutputLimitExceeded {
                stream: NativeChildStream::Stdout,
                limit: 12_345,
            },
            &["stdout", "12345"],
        ),
        (
            "stderr_output_overflow",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::OutputLimitExceeded {
                stream: NativeChildStream::Stderr,
                limit: 12_345,
            },
            &["stderr", "12345"],
        ),
        (
            "injected_child_waiter_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::Unadorned,
                io::Error::other("synthetic child wait failure"),
            ),
            &["synthetic child wait failure"],
        ),
        (
            "child_waiter_panic_event",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::WorkerPanicked("child waiter panicked".to_owned()),
            &["child waiter panicked"],
        ),
        (
            "capture_event_channel_disconnected",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::CaptureEventChannelDisconnected,
            &["capture event channel disconnected"],
        ),
        (
            "child_status_not_reaped",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ChildStatusNotReaped,
            &["process status was not reaped"],
        ),
        (
            "direct_child_waitid_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::ObserveChildExit,
                io::Error::other("synthetic waitid error"),
            ),
            &["cannot observe child exit", "synthetic waitid error"],
        ),
        (
            "direct_child_status_unavailable",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ChildExitStatusUnavailable,
            &["child exit observation returned no status"],
        ),
        (
            "unsupported_capture_platform",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::UnsupportedPlatform,
            &["unsupported platform for native process groups"],
        ),
        (
            "unsupported_prepare_platform",
            NativeChildOperation::Prepare,
            "build-label",
            NativeChildCause::UnsupportedPlatform,
            &["unsupported platform for native process groups"],
        ),
        (
            "prepare_subreaper_error",
            NativeChildOperation::Prepare,
            "",
            io_cause(
                NativeChildIoContext::EnableChildSubreaper,
                io::Error::other("synthetic prctl error"),
            ),
            &["cannot enable child subreaper", "synthetic prctl error"],
        ),
        (
            "termination_process_group_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::TerminateProcessGroup,
                io::Error::other("synthetic termination error"),
            ),
            &[
                "cannot terminate native process group",
                "synthetic termination error",
            ],
        ),
        (
            "waitid_process_group_status_missing",
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ProcessGroupWaitReturnedNoStatus,
            &[
                "cannot reap native process group",
                "waitid returned no status",
            ],
        ),
        (
            "reap_process_group_error",
            NativeChildOperation::Observe,
            label,
            io_cause(
                NativeChildIoContext::ReapProcessGroup,
                io::Error::other("synthetic group wait error"),
            ),
            &[
                "cannot reap native process group",
                "synthetic group wait error",
            ],
        ),
    ];
    for (case_name, operation, label, cause, expected_fragments) in cases {
        let cause_detail = cause.to_string();
        let mut failure = NativeChildFailure::new(operation, label, cause);
        failure.append_cleanup(NativeChildFailureDetail::new(
            NativeChildOperation::Observe,
            "cleanup-one",
            NativeChildCause::CleanupFailure("first cleanup failure".to_owned()),
        ));
        failure.append_cleanup(NativeChildFailureDetail::new(
            NativeChildOperation::Prepare,
            "cleanup-two",
            NativeChildCause::CleanupFailure("second cleanup failure".to_owned()),
        ));
        assert_eq!(failure.label(), label, "{case_name}");
        assert_eq!(failure.operation(), operation, "{case_name}");
        assert_eq!(
            failure.io_error_kind(),
            match failure.cause() {
                NativeChildCause::Io { source, .. } => Some(source.kind()),
                _ => None,
            },
            "{case_name}"
        );
        if let NativeChildCause::Io { source, .. } = failure.cause() {
            let source_text = source.to_string();
            assert_eq!(
                failure.source().map(|error| error.to_string()),
                Some(source_text),
                "{case_name}"
            );
        }
        let rendered = failure.to_string();
        let prefix = if label.is_empty() {
            format!("{operation} failed: ")
        } else {
            format!("{label}: {operation} failed: ")
        };
        assert!(rendered.starts_with(&prefix), "{case_name}: {rendered}");
        assert!(
            rendered.starts_with(&format!("{prefix}{cause_detail}")),
            "{case_name}: cause was not retained in the primary position: {rendered}"
        );
        for fragment in expected_fragments {
            assert!(
                rendered.contains(fragment),
                "{case_name}: missing field {fragment:?} in {rendered}"
            );
        }
        assert_eq!(failure.cleanup().len(), 2, "{case_name}");
        assert_eq!(
            failure.cleanup()[0].operation(),
            NativeChildOperation::Observe,
            "{case_name}"
        );
        assert_eq!(failure.cleanup()[0].label(), "cleanup-one", "{case_name}");
        assert!(matches!(
            failure.cleanup()[0].cause(),
            NativeChildCause::CleanupFailure(detail) if detail == "first cleanup failure"
        ));
        assert_eq!(
            failure.cleanup()[1].operation(),
            NativeChildOperation::Prepare,
            "{case_name}"
        );
        assert_eq!(failure.cleanup()[1].label(), "cleanup-two", "{case_name}");
        assert!(matches!(
            failure.cleanup()[1].cause(),
            NativeChildCause::CleanupFailure(detail) if detail == "second cleanup failure"
        ));
        let first = failure.cleanup()[0].to_string();
        let second = failure.cleanup()[1].to_string();
        let first_position = rendered
            .find(&format!("; cleanup: {first}"))
            .expect("first typed cleanup detail is rendered");
        let second_position = rendered
            .find(&format!("; cleanup: {second}"))
            .expect("second typed cleanup detail is rendered");
        assert!(first_position < second_position, "{case_name}: {rendered}");
    }
}

#[test]
fn native_child_failure_display_retains_spawn_path_and_original_errno_text() {
    let path = Path::new("/tmp/jai");
    let source = io::Error::from_raw_os_error(2);
    let error_kind = source.kind();
    let error_text = source.to_string();
    let failure = NativeChildFailure::new(
        NativeChildOperation::Spawn,
        "build-label",
        NativeChildCause::Io {
            source,
            context: NativeChildIoContext::CommandSpawn(path.to_path_buf()),
        },
    );
    assert_eq!(failure.operation(), NativeChildOperation::Spawn);
    assert_eq!(failure.label(), "build-label");
    assert_eq!(failure.io_error_kind(), Some(error_kind));
    let rendered = failure.to_string();
    assert!(rendered.starts_with("build-label: spawn native child failed: "));
    assert!(rendered.contains(path.to_str().unwrap()));
    assert!(rendered.contains(&error_text));
    assert_eq!(
        failure.source().map(|error| error.to_string()),
        Some(error_text)
    );
}
