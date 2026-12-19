use super::*;

#[test]
fn named_fault_routes_match_typed_operation_label_and_cause() {
    let expected = [
        (
            "reader-error",
            None,
            super::super::CaptureFault::OutputReaderError,
            ObservationOperation::Observe,
            ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
        ),
        (
            "reader-panic",
            None,
            super::super::CaptureFault::OutputReaderPanic,
            ObservationOperation::Observe,
            ExpectedCaptureCause::WorkerPanicked,
        ),
        (
            "waiter-error",
            None,
            super::super::CaptureFault::ChildWaiterError,
            ObservationOperation::Observe,
            ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
        ),
        (
            "waiter-panic",
            None,
            super::super::CaptureFault::ChildWaiterPanic,
            ObservationOperation::Observe,
            ExpectedCaptureCause::WorkerPanicked,
        ),
        (
            "input-writer-panic",
            Some(b"input".as_slice()),
            super::super::CaptureFault::InputWriterPanic,
            ObservationOperation::Stdin,
            ExpectedCaptureCause::WorkerPanicked,
        ),
        (
            "stdout-reader-spawn-failure",
            None,
            super::super::CaptureFault::OutputReaderStdoutSpawn,
            ObservationOperation::Observe,
            ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
        ),
        (
            "stderr-reader-after-stdout-spawn-failure",
            None,
            super::super::CaptureFault::OutputReaderStderrSpawn,
            ObservationOperation::Observe,
            ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
        ),
        (
            "waiter-spawn-failure",
            None,
            super::super::CaptureFault::ChildWaiterSpawn,
            ObservationOperation::Observe,
            ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
        ),
        (
            "input-writer-spawn-failure",
            Some(b"input".as_slice()),
            super::super::CaptureFault::InputWriterSpawn,
            ObservationOperation::Stdin,
            ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
        ),
    ];
    assert_eq!(NAMED_CAPTURE_FAULTS.len(), expected.len());

    for (fault, (case, input, capture_fault, expected_operation, expected_cause)) in
        NAMED_CAPTURE_FAULTS.iter().zip(expected)
    {
        assert_eq!(fault.case, case);
        assert_eq!(fault.input, input);
        assert_eq!(fault.capture_fault, capture_fault);
        assert_eq!(fault.expected_operation, expected_operation);
        assert_eq!(fault.expected_cause, expected_cause);
        assert_eq!(named_capture_fault(case), Some(fault));
        let cause = match expected_cause {
            ExpectedCaptureCause::Io(kind) => super::super::NativeChildCause::Io {
                source: std::io::Error::new(kind, "synthetic"),
                context: super::super::NativeChildIoContext::Unadorned,
            },
            ExpectedCaptureCause::WorkerPanicked => {
                super::super::NativeChildCause::WorkerPanicked("injected panic".to_owned())
            },
        };
        assert!(named_capture_fault_matches(fault, &cause));
        assert!(!named_capture_fault_matches(
            fault,
            &super::super::NativeChildCause::TimedOut {
                duration: std::time::Duration::from_secs(1),
            }
        ));
        let native_operation = match expected_operation {
            ObservationOperation::Observe => super::super::NativeChildOperation::Observe,
            ObservationOperation::Stdin => super::super::NativeChildOperation::Stdin,
            other => panic!("unexpected injected capture operation {other:?}"),
        };
        let observation = RunnerObservation {
            verdict: CaseVerdict::Failed,
            operation: expected_operation,
            detail: "human-readable diagnostic is independent of the assertion".to_owned(),
            child: None,
            diagnostics: ObservationDiagnostics::default(),
            native_child_failure: Some(NativeChildFailureFacts {
                primary: super::super::NativeChildFailureDetailFacts {
                    operation: native_operation,
                    label: case.to_owned(),
                    cause: (&cause).into(),
                },
                cleanup: Vec::new(),
            }),
        };
        assert!(named_capture_observation_matches(fault, &observation));

        let mut wrong_operation = observation.clone();
        wrong_operation
            .native_child_failure
            .as_mut()
            .unwrap()
            .primary
            .operation = match native_operation {
            super::super::NativeChildOperation::Observe => {
                super::super::NativeChildOperation::Stdin
            },
            super::super::NativeChildOperation::Stdin => {
                super::super::NativeChildOperation::Observe
            },
            other => panic!("unexpected injected capture operation {other:?}"),
        };
        assert!(!named_capture_observation_matches(fault, &wrong_operation));

        let mut wrong_label = observation.clone();
        wrong_label
            .native_child_failure
            .as_mut()
            .unwrap()
            .primary
            .label = "a different capture".to_owned();
        assert!(!named_capture_observation_matches(fault, &wrong_label));

        let mut wrong_cause = observation;
        wrong_cause
            .native_child_failure
            .as_mut()
            .unwrap()
            .primary
            .cause = (&super::super::NativeChildCause::TimedOut {
            duration: std::time::Duration::from_secs(1),
        })
            .into();
        assert!(!named_capture_observation_matches(fault, &wrong_cause));
    }
    assert!(named_capture_fault("unrelated-case").is_none());
}
