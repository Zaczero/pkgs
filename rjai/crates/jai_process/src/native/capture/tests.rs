use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::native_capture_fixture::{self as fixture, RunnerContext, RunnerObservation};
use super::*;

fn run_fixture_case(context: &mut RunnerContext) -> RunnerObservation {
    match context.case.as_str() {
        "preflight" => {
            let mut command = match context.helper_command(fixture::HelperMode::WaitWithoutReading)
            {
                Ok(command) => command,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let child = match context
                .spawn_raw_helper(&mut command, fixture::HelperMode::WaitWithoutReading)
            {
                Ok(child) => child,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            let helper = match context.await_helper() {
                Ok(helper) => helper,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            drop(child);
            let observed_child = context.observe_child(&helper);
            RunnerObservation::from_parts(
                fixture::CaseVerdict::CooperativeTransfer,
                fixture::ObservationOperation::None,
                "runner transferred its unreaped helper to the guardian",
                Some(observed_child),
            )
        },
        "drop-omission" => {
            let mut command = match context.helper_command(fixture::HelperMode::WaitWithDescendant)
            {
                Ok(command) => command,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let child = match context
                .spawn_raw_helper(&mut command, fixture::HelperMode::WaitWithDescendant)
            {
                Ok(child) => child,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            let helper = match context.await_helper() {
                Ok(helper) => helper,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            drop(child);
            let observed_child = context.observe_child(&helper);
            let omission_observed = !observed_child.helper_settlement.is_runner_consumed()
                && !observed_child.descendant_settlement.is_runner_consumed();
            RunnerObservation::from_parts(
                if omission_observed {
                    fixture::CaseVerdict::Failed
                } else {
                    fixture::CaseVerdict::Passed
                },
                fixture::ObservationOperation::DropOmission,
                "unowned helper remained for guardian rescue",
                Some(observed_child),
            )
        },
        "cleanup-primary" => {
            let mut command = match context.helper_command(fixture::HelperMode::WaitWithClosedStdin)
            {
                Ok(command) => command,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            if let Err(error) =
                context.spawn_owned_helper(&mut command, fixture::HelperMode::WaitWithClosedStdin)
            {
                return RunnerObservation::no_child(false, error);
            }
            let (child, helper) = match context.await_owned_helper() {
                Ok(ready) => ready,
                Err(error) => return RunnerObservation::no_child(false, error),
            };
            let failure = run_child_with_test_fault(
                child,
                Some(b"stdin must fail".to_vec()),
                Duration::from_secs(5),
                "cleanup-primary",
                CaptureFault::CleanupSecondary,
            )
            .unwrap_err();
            let observed_child = context.observe_child(&helper);
            let cleanup_order = failure.cleanup().iter().any(|detail| {
                detail.operation() == NativeChildOperation::Observe
                    && detail.label() == "cleanup-primary"
                    && matches!(detail.cause(), NativeChildCause::CleanupFailure(_))
            });
            let passed = failure.operation() == NativeChildOperation::Stdin
                && matches!(failure.cause(), NativeChildCause::Io { source, .. }
                        if source.kind() == io::ErrorKind::BrokenPipe)
                && observed_child.helper_settlement.is_runner_consumed()
                && cleanup_order;
            RunnerObservation::from_native_child_failure(passed, &failure, Some(observed_child))
        },
        "full-queue-unwind" => full_queue_unwind(),
        _ => run_capture_fixture_case(context).unwrap_or_else(|| {
            RunnerObservation::no_child(
                false,
                format!("unknown private capture fixture case {}", context.case),
            )
        }),
    }
}

#[expect(
    clippy::let_underscore_must_use,
    reason = "unwind may drain or disconnect the queue; the test observes both worker completions"
)]
fn full_queue_unwind() -> RunnerObservation {
    let reader_done = Arc::new(AtomicBool::new(false));
    let writer_done = Arc::new(AtomicBool::new(false));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe({
        let reader_done = Arc::clone(&reader_done);
        let writer_done = Arc::clone(&writer_done);
        move || {
            let (sender, receiver) = mpsc::sync_channel(CAPTURE_EVENT_QUEUE);
            let mut guard = CaptureGuard::prepared(sender, receiver);
            let filler = guard.sender.as_ref().unwrap().clone();
            for _ in 0..CAPTURE_EVENT_QUEUE {
                filler
                    .send(CaptureEvent::Done { stdout: true })
                    .expect("fill capture queue");
            }
            let (attempting, attempts) = mpsc::sync_channel(2);

            let output_sender = guard.sender.as_ref().unwrap().clone();
            let output_attempting = attempting.clone();
            let output_done = Arc::clone(&reader_done);
            guard.readers.push(thread::spawn(move || {
                let event = CaptureEvent::Bytes {
                    stdout: true,
                    bytes: b"output".to_vec(),
                };
                let full = matches!(
                    output_sender.try_send(event),
                    Err(mpsc::TrySendError::Full(_))
                );
                output_attempting
                    .send(full)
                    .expect("report output queue state");
                let _ = output_sender.send(CaptureEvent::Done { stdout: true });
                output_done.store(true, Ordering::Release);
            }));

            let input_sender = guard.sender.as_ref().unwrap().clone();
            let input_done = Arc::clone(&writer_done);
            let completion = Arc::new(Mutex::new(None));
            let worker_completion = Arc::clone(&completion);
            guard.input_writer = Some(InputWriter {
                thread: thread::spawn(move || {
                    *worker_completion.lock().unwrap() = Some(InputCompletion::Written);
                    let full = matches!(
                        input_sender.try_send(CaptureEvent::InputReady),
                        Err(mpsc::TrySendError::Full(_))
                    );
                    attempting.send(full).expect("report input queue state");
                    let _ = input_sender.send(CaptureEvent::InputReady);
                    input_done.store(true, Ordering::Release);
                }),
                completion,
            });

            assert!(attempts.recv().expect("output queue check"));
            assert!(attempts.recv().expect("input queue check"));
            panic!("unwind while both capture producers face a full queue");
        }
    }));
    let passed = outcome.is_err()
        && reader_done.load(Ordering::Acquire)
        && writer_done.load(Ordering::Acquire);
    RunnerObservation::no_child(
        passed,
        format!(
            "unwind_caught={} output_joined={} input_joined={}",
            outcome.is_err(),
            reader_done.load(Ordering::Acquire),
            writer_done.load(Ordering::Acquire)
        ),
    )
}

#[test]
fn native_capture_fixture_admission_preflight_is_bounded_and_contained() {
    let report = fixture::run_controller(
        "preflight",
        &jai_test_support::child_test_path!(native_capture_fixture_process),
    )
    .expect("native capture fixture admission");
    eprintln!("native capture fixture admission: {report:?}");
    assert!(report.rescue_complete(), "{report:?}");
    assert_eq!(report.service_exit_code(), Some(0), "{report:?}");
    assert!(report.cgroup_empty_after_service(), "{report:?}");
    let authority = report
        .before_rescue
        .authority
        .as_ref()
        .expect("authenticated admitted service authority");
    assert!(!authority.control_group.is_empty(), "{report:?}");
    assert!(
        report.service_snapshot().control_group.is_empty()
            || report.service_snapshot().control_group == authority.control_group,
        "{report:?}"
    );
    assert_eq!(report.case, "preflight");
    assert_eq!(
        report.observation().verdict,
        fixture::CaseVerdict::CooperativeTransfer,
        "{report:?}"
    );
    assert_eq!(
        report.observation().helper_settlement(),
        Some(&fixture::ChildSettlement::Unsettled(
            fixture::Availability::Alive
        )),
        "{report:?}"
    );
    assert!(report.terminal.helper.is_guardian_consumed(), "{report:?}");
    let helper = report
        .observation()
        .helper()
        .expect("preflight helper identity");
    assert!(
        report
            .cgroup_pids_before_rescue()
            .contains(&(helper.identity.process.pid.as_raw_nonzero().get() as u32)),
        "{report:?}"
    );
    assert_eq!(
        report.cgroup_pids_after_rescue(),
        [report.terminal.guardian_pid],
        "{report:?}"
    );
    assert!(report.guardian_error().is_none(), "{report:?}");
}

#[test]
fn native_child_guard_omission_is_detected_before_independent_rescue() {
    let report = fixture::run_controller(
        "drop-omission",
        &jai_test_support::child_test_path!(native_capture_fixture_process),
    )
    .expect("contained raw-child ownership omission");
    assert!(report.rescue_complete(), "{report:?}");
    assert_eq!(report.service_exit_code(), Some(0), "{report:?}");
    assert!(report.cgroup_empty_after_service(), "{report:?}");
    let observation = report.observation();
    let helper = observation.helper().expect("enrolled helper identity");
    let descendant = helper
        .descendant
        .installed_identity()
        .map(|identity| identity.pid.as_raw_nonzero().get() as u32)
        .expect("enrolled descendant identity");
    let helper_pid = helper.identity.process.pid.as_raw_nonzero().get() as u32;
    assert!(
        !observation.passed()
            && observation.operation == fixture::ObservationOperation::DropOmission
            && matches!(
                observation.helper_settlement(),
                Some(fixture::ChildSettlement::Unsettled(
                    fixture::Availability::Alive | fixture::Availability::Exited
                ))
            )
            && observation.descendant_settlement()
                == Some(&fixture::ChildSettlement::Unsettled(
                    fixture::Availability::Alive
                ))
            && report.before_rescue.observation == *observation
            && report.terminal.helper.is_guardian_consumed()
            && report.terminal.descendant.is_guardian_consumed(),
        "{report:?}"
    );
    assert!(report.cgroup_pids_before_rescue().contains(&helper_pid));
    assert!(report.cgroup_pids_before_rescue().contains(&descendant));
}

#[test]
fn native_child_primary_failure_precedes_cleanup_failure() {
    let report = fixture::run_controller(
        "cleanup-primary",
        &jai_test_support::child_test_path!(native_capture_fixture_process),
    )
    .expect("contained primary-cause capture case");
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.operation == fixture::ObservationOperation::Stdin
            && observation
                .native_child_failure
                .as_ref()
                .is_some_and(|failure| {
                    failure.primary.operation == NativeChildOperation::Stdin
                        && failure.primary.label == "cleanup-primary"
                        && matches!(&failure.primary.cause, NativeChildCauseFacts::Io {
                            error_kind: NativeChildIoErrorKindFacts::BrokenPipe
                        })
                        && failure.cleanup.iter().any(|detail| {
                            detail.operation == NativeChildOperation::Observe
                                && detail.label == "cleanup-primary"
                                && matches!(detail.cause, NativeChildCauseFacts::CleanupFailure)
                        })
                })
            && observation
                .helper_settlement()
                .is_some_and(fixture::ChildSettlement::is_runner_consumed),
        "{report:?}"
    );
    assert!(report.rescue_complete(), "{report:?}");
    assert!(report.cgroup_empty_after_service(), "{report:?}");
}

#[test]
fn native_child_full_capture_queue_unwind_joins_workers() {
    let report = fixture::run_controller(
        "full-queue-unwind",
        &jai_test_support::child_test_path!(native_capture_fixture_process),
    )
    .expect("contained full-queue unwind case");
    let observation = report.observation();
    assert!(
        observation.passed()
            && observation.detail.contains("output_joined=true")
            && observation.detail.contains("input_joined=true"),
        "{report:?}"
    );
    assert!(report.rescue_complete(), "{report:?}");
    assert!(report.cgroup_empty_after_service(), "{report:?}");
}

#[test]
#[ignore = "private native-capture fixture subprocess entry"]
fn native_capture_fixture_process() {
    fixture::process_entry(
        &jai_test_support::child_test_path!(native_capture_fixture_process),
        run_fixture_case,
    );
}

include!("../../../tests/support/native_capture_controls.rs");

mod custody;

mod failure;

#[path = "tests/io.rs"]
mod io_tests;
