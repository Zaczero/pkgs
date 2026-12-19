use crate as support;

fn spawn_capture_fixture_helper(
    context: &mut RunnerContext,
    mode: fixture::HelperMode,
    stdin: std::process::Stdio,
    stdout: std::process::Stdio,
    stderr: std::process::Stdio,
) -> Result<(NativeChild, fixture::HelperInfo), String> {
    let mut command = context.helper_command(mode)?;
    command.stdin(stdin).stdout(stdout).stderr(stderr);
    context.spawn_owned_helper(&mut command, mode)?;
    let (child, helper) = context.await_owned_helper()?;
    Ok((child, helper))
}

fn runner_observation(
    passed: bool,
    operation: &str,
    detail: impl Into<String>,
    child: fixture::ChildObservation,
) -> RunnerObservation {
    RunnerObservation::from_parts(
        if passed {
            fixture::CaseVerdict::Passed
        } else {
            fixture::CaseVerdict::Failed
        },
        fixture::ObservationOperation::from_label(operation),
        detail,
        Some(child),
    )
}

fn run_capture_failure_case(
    context: &mut RunnerContext,
    fault: &'static fixture::NamedCaptureFault,
) -> RunnerObservation {
    let (child, helper) = match spawn_capture_fixture_helper(
        context,
        fixture::HelperMode::WaitWithDescendant,
        std::process::Stdio::piped(),
        std::process::Stdio::piped(),
        std::process::Stdio::piped(),
    ) {
        Ok(spawned) => spawned,
        Err(error) => return RunnerObservation::no_child(false, error),
    };
    let failure = run_child_with_test_fault(
        child,
        fault.input.map(|input| input.to_vec()),
        std::time::Duration::from_secs(5),
        fault.case,
        fault.capture_fault,
    )
    .unwrap_err();
    let observed_child = context.observe_child(&helper);

    let named_failure = fixture::named_capture_fault_matches(fault, failure.cause());
    RunnerObservation::from_native_child_failure(
        named_failure
            && observed_child.helper_settlement.is_runner_consumed()
            && observed_child.descendant_settlement.is_runner_consumed(),
        &failure,
        Some(observed_child),
    )
}

fn run_capture_fixture_case(context: &mut RunnerContext) -> Option<RunnerObservation> {
    if let Some(fault) = fixture::named_capture_fault(&context.case) {
        return Some(run_capture_failure_case(context, fault));
    }

    let observation = match context.case.as_str() {
        "close-before-identity" => {
            match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::CloseBeforeIdentity,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok((child, helper)) => {
                    drop(child);
                    let observed_child = context.observe_child(&helper);
                    runner_observation(
                        false,
                        "HelperStartup",
                        "close-before-identity helper unexpectedly became ready",
                        observed_child,
                    )
                },
                Err(error) => RunnerObservation::no_child(false, error),
            }
        },
        "drop-owned" => {
            let spawned = spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::WaitWithoutReading,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            );
            let (child, helper) = match spawned {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            drop(child);
            let observed_child = context.observe_child(&helper);
            let passed = observed_child.helper_settlement.is_runner_consumed();
            runner_observation(
                passed,
                "Drop",
                "owned child dropped before capture",
                observed_child,
            )
        },
        "stdin-broken-pipe" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::WaitWithClosedStdin,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let payload = vec![b'B'; 65_536];
            match support::native::run_child_with_stdin_timeout_named(
                child,
                payload,
                std::time::Duration::from_secs(5),
                "fixture-broken-pipe",
            ) {
                Err(failure) => {
                    let observed_child = context.observe_child(&helper);
                    let passed = failure.operation() == NativeChildOperation::Stdin
                        && failure.io_error_kind() == Some(std::io::ErrorKind::BrokenPipe)
                        && observed_child.helper_settlement.is_runner_consumed();
                    RunnerObservation::from_native_child_failure(
                        passed,
                        &failure,
                        Some(observed_child),
                    )
                },
                Ok(output) => {
                    let observed_child = context.observe_child(&helper);
                    runner_observation(
                        false,
                        "Output",
                        format!(
                            "closed-stdin helper unexpectedly completed: {:?}",
                            output.status
                        ),
                        observed_child,
                    )
                },
            }
        },
        "empty-stdin" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::ReadEmpty,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            match support::native::run_child_with_stdin_timeout_named(
                child,
                Vec::new(),
                std::time::Duration::from_secs(5),
                "fixture-empty-stdin",
            ) {
                Ok(output) => {
                    let marker = output
                        .stdout
                        .windows(b"NATIVE_CAPTURE_EMPTY_STDIN_EOF\n".len())
                        .any(|bytes| bytes == b"NATIVE_CAPTURE_EMPTY_STDIN_EOF\n");
                    let observed_child = context.observe_child(&helper);
                    runner_observation(
                        output.status.success()
                            && marker
                            && observed_child.helper_settlement.is_runner_consumed(),
                        "Output",
                        format!("empty stdin EOF marker={marker}"),
                        observed_child,
                    )
                },
                Err(failure) => {
                    let observed_child = context.observe_child(&helper);
                    RunnerObservation::from_native_child_failure(
                        false,
                        &failure,
                        Some(observed_child),
                    )
                },
            }
        },
        "blocked-stdin" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::WaitWithoutReading,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let stdin_capacity = helper.stdin_pipe_capacity().unwrap().get();
            let payload = vec![b'I'; stdin_capacity.saturating_add(4096)];
            match support::native::run_child_with_stdin_timeout_named(
                child,
                payload,
                std::time::Duration::from_millis(250),
                "fixture-blocked-stdin",
            ) {
                Err(failure) => {
                    let observed_child = context.observe_child(&helper);
                    let timed_out = matches!(
                        failure.cause(),
                        NativeChildCause::TimedOut { duration, .. }
                            if *duration == std::time::Duration::from_millis(250)
                    );
                    let passed = failure.operation() == NativeChildOperation::Observe
                        && timed_out
                        && observed_child.helper_settlement.is_runner_consumed();
                    RunnerObservation::from_native_child_failure(
                        passed,
                        &failure,
                        Some(observed_child),
                    )
                },
                Ok(output) => {
                    let observed_child = context.observe_child(&helper);
                    runner_observation(
                        false,
                        "Output",
                        format!(
                            "blocked-input helper unexpectedly exited: {:?}",
                            output.status
                        ),
                        observed_child,
                    )
                },
            }
        },
        "duplex" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::Duplex,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let stdin_capacity = helper.stdin_pipe_capacity().unwrap().get();
            let stdout_capacity = helper.stdout_pipe_capacity().unwrap().get();
            let input_size = stdin_capacity.saturating_add(4096);
            let input = vec![b'I'; input_size];
            match support::native::run_child_with_stdin_timeout_named(
                child,
                input,
                std::time::Duration::from_secs(5),
                "fixture-duplex",
            ) {
                Ok(output) => {
                    let observed_child = context.observe_child(&helper);
                    let marker = output
                        .stdout
                        .windows(b"NATIVE_CAPTURE_DUPLEX_OK\n".len())
                        .any(|bytes| bytes == b"NATIVE_CAPTURE_DUPLEX_OK\n");
                    let passed = output.status.success()
                        && marker
                        && observed_child.helper_settlement.is_runner_consumed()
                        && input_size > stdin_capacity
                        && stdout_capacity < 1024 * 1024;
                    runner_observation(
                        passed,
                        "Output",
                        format!(
                            "input={} stdin_capacity={} stdout_capacity={} marker={marker}",
                            input_size, stdin_capacity, stdout_capacity
                        ),
                        observed_child,
                    )
                },
                Err(failure) => {
                    let observed_child = context.observe_child(&helper);
                    RunnerObservation::from_native_child_failure(
                        false,
                        &failure,
                        Some(observed_child),
                    )
                },
            }
        },
        "exit-before-input-complete" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::ExitAfterFirstByte,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let stdin_capacity = helper.stdin_pipe_capacity().unwrap().get();
            let input = vec![b'E'; stdin_capacity.saturating_add(4096)];
            match support::native::run_child_with_stdin_timeout_named(
                child,
                input,
                std::time::Duration::from_secs(5),
                "fixture-exit-before-input-complete",
            ) {
                Err(failure) => {
                    let observed_child = context.observe_child(&helper);
                    let passed = failure.operation() == NativeChildOperation::Stdin
                        && failure.io_error_kind() == Some(std::io::ErrorKind::BrokenPipe)
                        && observed_child.helper_settlement.is_runner_consumed();
                    RunnerObservation::from_native_child_failure(
                        passed,
                        &failure,
                        Some(observed_child),
                    )
                },
                Ok(output) => {
                    let observed_child = context.observe_child(&helper);
                    runner_observation(
                        false,
                        "Output",
                        format!(
                            "early-exit helper unexpectedly completed: {:?}",
                            output.status
                        ),
                        observed_child,
                    )
                },
            }
        },
        "group-timeout" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::WaitWithDescendant,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let failure = support::native::run_child_with_timeout_named(
                child,
                std::time::Duration::from_millis(250),
                "fixture-group-timeout",
            )
            .unwrap_err();
            let observed_child = context.observe_child(&helper);
            let passed = matches!(
                failure.cause(),
                NativeChildCause::TimedOut { duration, .. }
                    if *duration == std::time::Duration::from_millis(250)
            ) && observed_child.helper_settlement.is_runner_consumed()
                && observed_child.descendant_settlement.is_runner_consumed();
            RunnerObservation::from_native_child_failure(passed, &failure, Some(observed_child))
        },
        "group-success" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::ExitSuccessWithDescendant,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            match support::native::run_child_with_timeout_named(
                child,
                std::time::Duration::from_secs(5),
                "fixture-group-success",
            ) {
                Ok(output) => {
                    let observed_child = context.observe_child(&helper);
                    let marker = output
                        .stdout
                        .windows(b"NATIVE_CAPTURE_GROUP_OK\n".len())
                        .any(|bytes| bytes == b"NATIVE_CAPTURE_GROUP_OK\n");
                    let passed = output.status.success()
                        && marker
                        && observed_child.helper_settlement.is_runner_consumed()
                        && observed_child.descendant_settlement.is_runner_consumed();
                    runner_observation(
                        passed,
                        "Output",
                        format!("group descendant marker={marker}"),
                        observed_child,
                    )
                },
                Err(failure) => RunnerObservation::from_native_child_failure(
                    false,
                    &failure,
                    Some(context.observe_child(&helper)),
                ),
            }
        },
        "missing-stdout" | "missing-stderr" => {
            let mode = fixture::HelperMode::WaitWithoutReading;
            let mut command = match context.helper_command(mode) {
                Ok(command) => command,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            command.stdin(std::process::Stdio::null());
            if context.case == "missing-stdout" {
                command
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null());
            } else {
                command
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::null());
            }
            if let Err(error) = context.spawn_owned_helper(&mut command, mode) {
                return Some(RunnerObservation::no_child(false, error));
            }
            let (child, helper) = match context.await_owned_helper() {
                Ok(ready) => ready,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let failure = support::native::run_child_with_timeout_named(
                child,
                std::time::Duration::from_secs(5),
                &context.case,
            )
            .unwrap_err();
            let observed_child = context.observe_child(&helper);
            let expected_stream = if context.case == "missing-stdout" {
                NativeChildStream::Stdout
            } else {
                NativeChildStream::Stderr
            };
            let passed = matches!(
                failure.cause(),
                NativeChildCause::PipeNotPiped(stream) if *stream == expected_stream
            ) && observed_child.helper_settlement.is_runner_consumed();
            RunnerObservation::from_native_child_failure(passed, &failure, Some(observed_child))
        },
        "missing-stdin" => {
            let mode = fixture::HelperMode::WaitWithoutReading;
            let mut command = match context.helper_command(mode) {
                Ok(command) => command,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            command
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
            if let Err(error) = context.spawn_owned_helper(&mut command, mode) {
                return Some(RunnerObservation::no_child(false, error));
            }
            let (child, helper) = match context.await_owned_helper() {
                Ok(ready) => ready,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let failure = support::native::run_child_with_stdin_timeout_named(
                child,
                b"required input".to_vec(),
                std::time::Duration::from_secs(5),
                "missing-stdin",
            )
            .unwrap_err();
            let observed_child = context.observe_child(&helper);
            let passed = failure.operation() == NativeChildOperation::Stdin
                && matches!(
                    failure.cause(),
                    NativeChildCause::PipeNotPiped(NativeChildStream::Stdin)
                )
                && observed_child.helper_settlement.is_runner_consumed();
            RunnerObservation::from_native_child_failure(passed, &failure, Some(observed_child))
        },
        "output-overflow" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::FloodOutput,
                std::process::Stdio::null(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            let failure = support::native::run_child_with_timeout_named(
                child,
                std::time::Duration::from_secs(5),
                "output-overflow",
            )
            .unwrap_err();
            let observed_child = context.observe_child(&helper);
            let passed = matches!(failure.cause(), NativeChildCause::OutputLimitExceeded {
                stream: NativeChildStream::Stdout,
                limit: support::native::MAX_CAPTURED_OUTPUT_BYTES,
            }) && observed_child.helper_settlement.is_runner_consumed();
            RunnerObservation::from_native_child_failure(passed, &failure, Some(observed_child))
        },
        "nonzero" => {
            let (child, helper) = match spawn_capture_fixture_helper(
                context,
                fixture::HelperMode::ExitNonzero,
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
                std::process::Stdio::piped(),
            ) {
                Ok(spawned) => spawned,
                Err(error) => return Some(RunnerObservation::no_child(false, error)),
            };
            match support::native::run_child_with_timeout_named(
                child,
                std::time::Duration::from_secs(5),
                "fixture-nonzero",
            ) {
                Ok(output) => {
                    let marker = output
                        .stdout
                        .windows(b"NATIVE_CAPTURE_NONZERO_OK\n".len())
                        .any(|bytes| bytes == b"NATIVE_CAPTURE_NONZERO_OK\n");
                    let observed_child = context.observe_child(&helper);
                    runner_observation(
                        output.status.code() == Some(17)
                            && marker
                            && observed_child.helper_settlement.is_runner_consumed(),
                        "Output",
                        format!("status={:?} marker={marker}", output.status.code()),
                        observed_child,
                    )
                },
                Err(failure) => RunnerObservation::from_native_child_failure(
                    false,
                    &failure,
                    Some(context.observe_child(&helper)),
                ),
            }
        },
        _ => return None,
    };
    Some(observation)
}

fn capture_fixture_entry() -> String {
    jai_test_support::child_test_path!(native_capture_fixture_process)
}

fn capture_fixture_report(case: &str) -> fixture::FixtureReport {
    let report = fixture::run_controller(case, &capture_fixture_entry())
        .unwrap_or_else(|error| panic!("native capture fixture {case}: {error}"));
    eprintln!("native capture fixture report: {report:?}");
    report
}

fn capture_fixture_failure_report(case: &str) -> fixture::FixtureReport {
    let report = fixture::run_controller_failure_report(case, &capture_fixture_entry())
        .unwrap_or_else(|error| panic!("native capture fixture {case}: {error}"));
    assert!(
        report.terminal.failure.is_some(),
        "native capture fixture {case} returned a success report: {report:?}"
    );
    eprintln!("native capture fixture failure report: {report:?}");
    report
}

fn assert_capture_fixture_reaped(report: &fixture::FixtureReport) {
    assert_capture_fixture_reaped_with_failure(report, false);
}

fn assert_capture_fixture_reaped_after_failure(report: &fixture::FixtureReport) {
    assert_capture_fixture_reaped_with_failure(report, true);
}

fn assert_capture_fixture_reaped_with_failure(
    report: &fixture::FixtureReport,
    expected_failure: bool,
) {
    assert!(
        report.rescue_complete(),
        "guardian child reconciliation did not complete: {report:?}"
    );
    if expected_failure {
        assert!(
            report.guardian_error().is_some(),
            "guardian omitted the expected retained failure: {report:?}"
        );
    } else {
        assert!(
            report.guardian_error().is_none(),
            "guardian reported a cleanup error: {report:?}"
        );
    }
    assert!(
        report.cgroup_empty_after_service(),
        "service cgroup remained populated: {report:?}"
    );
    let authority = report
        .before_rescue
        .authority
        .as_ref()
        .expect("authenticated admitted service authority");
    assert!(
        !authority.control_group.is_empty(),
        "admitted service lost its cgroup identity: {report:?}"
    );
    assert!(
        report.service_snapshot().control_group.is_empty()
            || report.service_snapshot().control_group == authority.control_group,
        "service terminal report substituted its admitted cgroup identity: {report:?}"
    );
    assert_eq!(
        report.cgroup_pids_after_rescue(),
        [report.terminal.guardian_pid],
        "only the guardian may remain before the service exits: {report:?}"
    );
}

#[test]
fn native_capture_fixture_helper_eof_before_identity_is_settled_by_native_child() {
    let report = capture_fixture_failure_report("close-before-identity");
    assert_eq!(report.service_exit_code(), Some(0), "{report:?}");
    let retained_failure = report
        .guardian_error()
        .expect("typed startup failure retained with its fixture report");
    assert_eq!(retained_failure.phase, fixture::FixturePhase::HelperStartup);
    assert_eq!(
        retained_failure.class,
        fixture::FixtureFailureClass::Protocol
    );
    assert!(
        retained_failure
            .detail
            .starts_with("helper closed before its metadata-free identity HELLO"),
        "{report:?}"
    );
    assert_capture_fixture_reaped_after_failure(&report);
    let observation = report.observation();
    assert_eq!(
        observation.verdict,
        fixture::CaseVerdict::Failed,
        "{report:?}"
    );
    assert_eq!(
        observation.operation,
        fixture::ObservationOperation::HelperStartup,
        "{report:?}"
    );
    assert_eq!(
        observation.detail, "helper closed before its metadata-free identity HELLO",
        "{report:?}"
    );
    let installed = match &report.before_rescue.admission {
        fixture::HelperAdmission::Installed(installed) => installed,
        admission => panic!("helper identity was not enrolled before HELLO: {admission:?}"),
    };
    let identity_pid = installed.identity.process.pid.as_raw_nonzero().get() as u32;
    assert_eq!(installed.descendant, fixture::DescendantAdmission::Absent);
    assert_eq!(installed.metadata, None);
    assert_eq!(
        installed
            .startup_failure
            .as_ref()
            .map(|failure| failure.detail.as_str()),
        Some(observation.detail.as_str())
    );
    let child = observation
        .child
        .as_ref()
        .expect("enrolled helper observation");
    assert_eq!(&child.admission, installed);
    let wait = match &child.helper_settlement {
        fixture::ChildSettlement::RunnerConsumed(wait) => *wait,
        other => panic!("runner did not preserve its consuming receipt: {other:?}"),
    };
    assert_eq!(wait.pid(), identity_pid);
    assert_eq!(
        report.terminal.helper,
        fixture::ChildSettlement::RunnerConsumed(wait)
    );
    assert_eq!(
        child.descendant_settlement,
        fixture::ChildSettlement::Absent
    );
    assert_eq!(report.terminal.descendant, fixture::ChildSettlement::Absent);
    let receipt = observation
        .diagnostics
        .custody
        .as_ref()
        .expect("NativeChild startup receipt");
    assert!(matches!(
        receipt.record,
        support::native::fixture_custody::CaptureRecord::Owned {
            helper: support::native::fixture_custody::ChildSlot::Consumed(receipt_wait),
            descendant: support::native::fixture_custody::DescendantSlot::Absent,
            teardown: support::native::fixture_custody::Teardown::Finished(
                support::native::fixture_custody::DrainEnd::Echild
            ),
            fault: None,
        } if receipt_wait == wait
    ));
}

#[test]
fn native_child_timeout_kills_only_its_owned_process_group() {
    let report = capture_fixture_report("group-timeout");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Observe
            && observation
                .native_child_failure
                .as_ref()
                .is_some_and(|failure| {
                    failure.primary.operation == NativeChildOperation::Observe
                        && failure.primary.label == "fixture-group-timeout"
                        && matches!(
                            &failure.primary.cause,
                            NativeChildCauseFacts::TimedOut { duration }
                                if *duration == std::time::Duration::from_millis(250)
                        )
                })
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed)
            && observation
                .descendant_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed)
            && report.terminal.helper.is_runner_consumed()
            && report.terminal.descendant.is_runner_consumed(),
        "timed-out helper group was not terminated and reaped: {report:?}"
    );
}

#[test]
fn native_child_success_reaps_background_descendant() {
    let report = capture_fixture_report("group-success");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.exit_code() == Some(0)
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed)
            && observation
                .descendant_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed)
            && report.terminal.helper.is_runner_consumed()
            && report.terminal.descendant.is_runner_consumed(),
        "successful helper left a background descendant: {report:?}"
    );
}

#[test]
fn native_child_drop_before_capture_reaps_spawned_child() {
    let report = capture_fixture_report("drop-owned");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Drop
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "dropping NativeChild before capture left a waitable child: {report:?}"
    );
}

#[test]
fn native_child_stdin_broken_pipe_preserves_cause_and_reaps_child() {
    let report = capture_fixture_report("stdin-broken-pipe");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Stdin
            && observation
                .native_child_failure
                .as_ref()
                .is_some_and(|failure| {
                    failure.primary.operation == NativeChildOperation::Stdin
                        && failure.primary.label == "fixture-broken-pipe"
                        && matches!(&failure.primary.cause, NativeChildCauseFacts::Io {
                            error_kind: NativeChildIoErrorKindFacts::BrokenPipe
                        })
                })
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "BrokenPipe was not the primary stdin failure or the child remained waitable: {report:?}"
    );
}

#[test]
fn native_child_empty_stdin_closes_pipe_and_preserves_output() {
    let report = capture_fixture_report("empty-stdin");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Output
            && observation.detail.contains("empty stdin EOF marker=true")
            && observation.exit_code() == Some(0)
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "empty input did not close stdin and preserve the child's output: {report:?}"
    );
}

#[test]
fn native_child_nonzero_exit_preserves_status_and_output() {
    let report = capture_fixture_report("nonzero");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Output
            && observation.exit_code() == Some(17)
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "completed nonzero child was misclassified as capture failure: {report:?}"
    );
}

#[test]
fn native_child_blocked_stdin_timeout_keeps_observation_cause() {
    let report = capture_fixture_report("blocked-stdin");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Observe
            && observation
                .native_child_failure
                .as_ref()
                .is_some_and(|failure| {
                    failure.primary.operation == NativeChildOperation::Observe
                        && failure.primary.label == "fixture-blocked-stdin"
                        && matches!(
                            &failure.primary.cause,
                            NativeChildCauseFacts::TimedOut { duration }
                                if *duration == std::time::Duration::from_millis(250)
                        )
                })
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "blocked writer lost its observation deadline cause: {report:?}"
    );
}

#[test]
fn native_child_duplex_input_and_output_preserve_bytes() {
    let report = capture_fixture_report("duplex");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Output
            && observation.detail.contains("marker=true")
            && observation.detail.contains("stdin_capacity=")
            && observation.detail.contains("stdout_capacity=")
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "duplex capture did not preserve the bounded pipe transfer: {report:?}"
    );
}

#[test]
fn native_child_exit_does_not_discard_input_failure() {
    let report = capture_fixture_report("exit-before-input-complete");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Stdin
            && observation
                .native_child_failure
                .as_ref()
                .is_some_and(|failure| {
                    failure.primary.operation == NativeChildOperation::Stdin
                        && failure.primary.label == "fixture-exit-before-input-complete"
                        && matches!(&failure.primary.cause, NativeChildCauseFacts::Io {
                            error_kind: NativeChildIoErrorKindFacts::BrokenPipe
                        })
                })
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "child exit hid the in-flight stdin failure: {report:?}"
    );
}

#[test]
fn native_child_output_is_bounded_and_overflow_is_reported() {
    let report = capture_fixture_report("output-overflow");
    assert_capture_fixture_reaped(&report);
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Observe
            && observation
                .native_child_failure
                .as_ref()
                .is_some_and(|failure| {
                    failure.primary.operation == NativeChildOperation::Observe
                        && failure.primary.label == "output-overflow"
                        && matches!(
                            &failure.primary.cause,
                            NativeChildCauseFacts::OutputLimitExceeded {
                                stream: NativeChildStream::Stdout,
                                limit
                            } if *limit > 0
                        )
                })
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "output overflow did not terminate and reap the helper: {report:?}"
    );
}

#[test]
fn native_child_reader_failures_and_panics_are_joined() {
    for fault in fixture::NAMED_CAPTURE_FAULTS.iter().filter(|fault| {
        !matches!(
            fault.capture_fault,
            CaptureFault::OutputReaderStdoutSpawn
                | CaptureFault::OutputReaderStderrSpawn
                | CaptureFault::ChildWaiterSpawn
                | CaptureFault::InputWriterSpawn
        )
    }) {
        let report = capture_fixture_report(fault.case);
        assert_capture_fixture_reaped(&report);
        let observation = report.observation();
        assert!(
            observation.passed()
                && fixture::named_capture_observation_matches(fault, observation)
                && observation
                    .helper_settlement()
                    .is_some_and(fixture::ChildSettlement::is_runner_consumed)
                && observation
                    .descendant_settlement()
                    .is_some_and(fixture::ChildSettlement::is_runner_consumed)
                && report.terminal.descendant.is_runner_consumed(),
            "{} did not preserve its named injected failure and reap its group: {report:?}",
            fault.case
        );
    }
}

#[test]
fn native_child_setup_and_wait_failures_reap_owned_groups() {
    for (case, operation) in [
        ("missing-stdout", fixture::ObservationOperation::Observe),
        ("missing-stderr", fixture::ObservationOperation::Observe),
        ("missing-stdin", fixture::ObservationOperation::Stdin),
        (
            "stdout-reader-spawn-failure",
            fixture::ObservationOperation::Observe,
        ),
        (
            "stderr-reader-after-stdout-spawn-failure",
            fixture::ObservationOperation::Observe,
        ),
        (
            "waiter-spawn-failure",
            fixture::ObservationOperation::Observe,
        ),
        (
            "input-writer-spawn-failure",
            fixture::ObservationOperation::Stdin,
        ),
    ] {
        let report = capture_fixture_report(case);
        assert_capture_fixture_reaped(&report);
        let observation = report.observation();
        let typed_failure_matches = if let Some(fault) = fixture::named_capture_fault(case) {
            fixture::named_capture_observation_matches(fault, observation)
        } else {
            let expected_stream = match case {
                "missing-stdout" => NativeChildStream::Stdout,
                "missing-stderr" => NativeChildStream::Stderr,
                "missing-stdin" => NativeChildStream::Stdin,
                _ => unreachable!("every other setup failure has a named fault"),
            };
            let expected_native_operation = if operation == fixture::ObservationOperation::Stdin {
                NativeChildOperation::Stdin
            } else {
                NativeChildOperation::Observe
            };
            observation
                .native_child_failure
                .as_ref()
                .is_some_and(|failure| {
                    failure.primary.operation == expected_native_operation
                        && failure.primary.label == case
                        && matches!(
                            &failure.primary.cause,
                            NativeChildCauseFacts::PipeNotPiped(stream)
                                if *stream == expected_stream
                        )
                })
        };
        assert!(
            observation.passed() && observation.operation == operation && typed_failure_matches,
            "{case} lost its initiating setup failure: {report:?}"
        );
        assert!(
            observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
            "{report:?}"
        );
    }
}
