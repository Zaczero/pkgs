#[test]
fn pending_commit_keeps_actual_waits_private_through_terminal_codec() {
    for helper_result in [
        ChildSettlement::RunnerConsumed(ConsumedWait::DirectChild {
            pid: 4101,
            status: ExitStatus::from_raw(37 << 8),
        }),
        ChildSettlement::GuardianConsumed(GroupExit {
            pid: 4101,
            code: 2,
            status: 9,
        }),
    ] {
        let admission = HelperAdmission::SpawnPending {
            mode: HelperMode::WaitWithDescendant,
            owner: RunnerChildOwner::NativeChild,
        };
        let mut failure = super::super::FixtureFailure::new(
            super::super::FixturePhase::HelperStartup,
            super::super::FixtureFailureClass::Persistence,
            "helper enrollment sync failed",
        );
        failure.private_evidence.try_reserve(2).unwrap();
        let (helper, descendant) = classify_terminal_settlement(
            &admission,
            helper_result.clone(),
            ChildSettlement::Unavailable("descendant not enrolled".into()),
            Some(&mut failure.private_evidence),
        );
        assert!(!helper.is_consumed());
        assert!(matches!(helper, ChildSettlement::Unavailable(_)));
        let mut terminal = terminal();
        terminal.failure = Some(failure.clone());
        terminal.helper = helper;
        terminal.descendant = descendant;
        let observed = super::super::RunnerObservation::from_parts(
            super::super::CaseVerdict::Failed,
            super::super::ObservationOperation::HelperStartup,
            "helper enrollment sync failed",
            None,
        );
        validate_terminal(&observed, &terminal, "settlement-model", &admission).unwrap();
        let frame =
            super::super::encode_journal_record(&super::super::JournalRecord::Terminal(terminal))
                .unwrap();
        let super::super::JournalRecord::Terminal(mut decoded) =
            super::super::decode_journal_record(&frame).unwrap()
        else {
            panic!("terminal");
        };
        assert_eq!(
            decoded.failure.unwrap().private_evidence,
            failure.private_evidence
        );
        decoded.failure = Some(failure);
        for fabricated in [helper_result, ChildSettlement::Absent] {
            decoded.helper = fabricated;
            assert!(
                validate_terminal(&observed, &decoded, "settlement-model", &admission)
                    .unwrap_err()
                    .starts_with("terminal child outcome invents a result")
            );
        }
    }
}

#[test]
fn native_pending_receipt_cannot_issue_a_guardian_consuming_claim() {
    let mut observed = observation();
    let CaptureRecord::Owned { helper, .. } =
        &mut observed.diagnostics.custody.as_mut().unwrap().record
    else {
        panic!("owned");
    };
    *helper = ChildSlot::Pending(4101);
    observed.child.as_mut().unwrap().helper_settlement =
        ChildSettlement::GuardianConsumed(GroupExit {
            pid: 4101,
            code: 1,
            status: 37,
        });
    assert_eq!(
        validate_observation(&observed, "settlement-model", &admission()).unwrap_err(),
        "runner observation cannot issue guardian consuming receipts"
    );
}

#[test]
fn startup_cause_prefix_preserves_class_and_rejects_a_different_origin() {
    let original = super::super::FixtureFailure::new(
        super::super::FixturePhase::HelperStartup,
        super::super::FixtureFailureClass::Io,
        "original descriptor failure",
    );
    let mut completed = original.clone();
    completed.append("later cleanup failed");
    assert!(original.is_prefix_of(&completed));
    completed.class = super::super::FixtureFailureClass::Persistence;
    assert!(!original.is_prefix_of(&completed));
    completed.class = super::super::FixtureFailureClass::Io;
    completed.detail = "original descriptor failure was fabricated".into();
    assert!(!original.is_prefix_of(&completed));

    let mut observed = super::super::RunnerObservation::from_parts(
        super::super::CaseVerdict::Failed,
        super::super::ObservationOperation::HelperStartup,
        "a different startup failure",
        None,
    );
    observed.diagnostics.startup_failure = Some(original);
    assert_eq!(
        validate_observation(
            &observed,
            "settlement-model",
            &HelperAdmission::SpawnPending {
                mode: HelperMode::WaitWithoutReading,
                owner: RunnerChildOwner::NativeChild,
            },
        )
        .unwrap_err(),
        "runner startup cause differs from its failed observation"
    );
}

#[test]
fn metadata_failure_has_no_descendant_enrollment() {
    let mut installed = helper().installed_admission();
    installed.descendant = DescendantAdmission::Absent;
    installed.metadata = None;
    let failure = super::super::FixtureFailure::new(
        super::super::FixturePhase::HelperStartup,
        super::super::FixtureFailureClass::Io,
        "inspect helper stdin descriptor: Bad file descriptor (os error 9)",
    );
    installed.startup_failure = Some(failure.clone());
    let helper_wait = ConsumedWait::DirectChild {
        pid: 4101,
        status: ExitStatus::from_raw(37 << 8),
    };
    let snapshot = ReceiptSnapshot {
        run_id: Arc::from("settlement-model"),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Consumed(helper_wait),
            descendant: DescendantSlot::Absent,
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: None,
        },
    };
    let observation = super::super::RunnerObservation {
        verdict: super::super::CaseVerdict::Failed,
        operation: super::super::ObservationOperation::HelperStartup,
        detail: failure.detail.clone(),
        child: Some(super::super::ChildObservation {
            admission: installed.clone(),
            helper_settlement: ChildSettlement::RunnerConsumed(helper_wait),
            descendant_settlement: ChildSettlement::Absent,
        }),
        diagnostics: super::ObservationDiagnostics {
            custody: Some(snapshot),
            descendant_error: None,
            private_evidence: Vec::new(),
            startup_failure: None,
        },
        native_child_failure: None,
    };
    validate_observation(
        &observation,
        "settlement-model",
        &HelperAdmission::Installed(installed),
    )
    .unwrap();
}

#[test]
fn settlement_truncation_and_bad_mechanism_tag_reject_specifically() {
    let expected = ChildSettlement::RunnerConsumed(ConsumedWait::GroupExit(GroupExit {
        pid: 4102,
        code: 2,
        status: 9,
    }));
    let mut encoder = Encoder::default();
    encode(&mut encoder, &expected).unwrap();
    for end in 0..encoder.0.len() {
        assert_eq!(
            decode(&mut Decoder::new(&encoder.0[..end])).unwrap_err(),
            "truncated fixture frame"
        );
    }
    encoder.0[1] = 99;
    assert_eq!(
        decode(&mut Decoder::new(&encoder.0)).unwrap_err(),
        "invalid runner consuming mechanism tag"
    );
    let invalid = [4, 0, 0, 0, 0, 99, 0, 0, 0, 9, 0, 0, 0];
    assert_eq!(
        decode(&mut Decoder::new(&invalid)).unwrap_err(),
        "invalid settlement group consuming status"
    );
}

#[test]
fn helper_admission_codec_rejects_bad_tags_and_truncation_specifically() {
    let mut encoder = Encoder::default();
    encode_helper_admission(&mut encoder, &HelperAdmission::SpawnPending {
        mode: HelperMode::WaitWithDescendant,
        owner: RunnerChildOwner::RawControl,
    })
    .unwrap();
    for end in 0..encoder.0.len() {
        assert_eq!(
            decode_helper_admission(&mut Decoder::new(&encoder.0[..end])).unwrap_err(),
            "truncated fixture frame"
        );
    }
    assert_eq!(
        decode_helper_admission(&mut Decoder::new(&[99])).unwrap_err(),
        "invalid helper admission tag"
    );
    encoder.0[2] = 99;
    assert_eq!(
        decode_helper_admission(&mut Decoder::new(&encoder.0)).unwrap_err(),
        "invalid runner child-owner tag"
    );

    let mut installed = Encoder::default();
    encode_helper_admission(&mut installed, &admission()).unwrap();
    installed.0[1..5].fill(0);
    assert_eq!(
        decode_helper_admission(&mut Decoder::new(&installed.0)).unwrap_err(),
        "fixture PID must be positive"
    );
}

#[test]
fn stream_capabilities_keep_nonpipe_distinct_from_positive_pipe_capacity() {
    for capability in [
        StreamCapability::NonPipe,
        StreamCapability::Pipe(NonZeroUsize::new(1).unwrap()),
        StreamCapability::Pipe(NonZeroUsize::new(65_536).unwrap()),
    ] {
        let mut encoder = Encoder::default();
        encode_stream_capability(&mut encoder, capability).unwrap();
        let mut decoder = Decoder::new(&encoder.0);
        assert_eq!(decode_stream_capability(&mut decoder).unwrap(), capability);
        decoder.finish().unwrap();
    }

    assert_eq!(
        decode_stream_capability(&mut Decoder::new(&[1, 0, 0, 0, 0])).unwrap_err(),
        "fixture pipe capacity must be positive"
    );
    assert_eq!(
        decode_stream_capability(&mut Decoder::new(&[2])).unwrap_err(),
        "invalid fixture stream capability tag"
    );
    if usize::BITS > u32::BITS {
        let capacity = NonZeroUsize::new(u32::MAX as usize + 1).unwrap();
        assert_eq!(
            encode_stream_capability(&mut Encoder::default(), StreamCapability::Pipe(capacity))
                .unwrap_err(),
            "fixture pipe capacity exceeds u32"
        );
    }
}

#[test]
fn metadata_records_nonpipe_stdin_after_owned_read_end_release() {
    let metadata = HelperMetadata {
        streams: StreamCapabilities {
            stdin: StreamCapability::NonPipe,
            stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
            stderr: StreamCapability::NonPipe,
        },
        stdin_pipe_released: true,
    };
    validate_metadata(HelperMode::WaitWithClosedStdin, metadata).unwrap();
    assert_eq!(
        validate_metadata(HelperMode::WaitWithClosedStdin, HelperMetadata {
            streams: StreamCapabilities {
                stdin: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                ..metadata.streams
            },
            ..metadata
        })
        .unwrap_err(),
        "helper metadata has an inconsistent stdin release state"
    );
}

#[test]
fn helper_admission_transitions_require_identity_before_metadata_and_enrollment() {
    let mode = HelperMode::WaitWithDescendant;
    let owner = RunnerChildOwner::NativeChild;
    let identity = HelperIdentity {
        process: ProcessIdentity {
            pid: Pid::from_raw(5101).unwrap(),
            pgid: Pid::from_raw(5101).unwrap(),
        },
        mode,
    };
    let pending = HelperAdmission::SpawnPending { mode, owner };
    let initial = InstalledHelperAdmission {
        identity,
        owner,
        descendant: DescendantAdmission::NotPermitted,
        metadata: None,
        startup_failure: None,
    };
    let installed = HelperAdmission::Installed(initial.clone());
    validate_admission_transition(&HelperAdmission::NotRequested, &pending).unwrap();
    validate_admission_transition(&pending, &installed).unwrap();
    assert!(
        validate_admission_transition(&HelperAdmission::NotRequested, &installed)
            .unwrap_err()
            .contains("invalid helper-admission transition")
    );

    let metadata = HelperMetadata {
        streams: StreamCapabilities {
            stdin: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
            stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
            stderr: StreamCapability::NonPipe,
        },
        stdin_pipe_released: false,
    };
    let with_metadata = HelperAdmission::Installed(InstalledHelperAdmission {
        metadata: Some(metadata),
        ..initial.clone()
    });
    validate_admission_transition(&installed, &with_metadata).unwrap();
    let installing = HelperAdmission::Installed(InstalledHelperAdmission {
        descendant: DescendantAdmission::Installing,
        ..InstalledHelperAdmission {
            metadata: Some(metadata),
            ..initial.clone()
        }
    });
    validate_admission_transition(&with_metadata, &installing).unwrap();
    let descendant = ProcessIdentity {
        pid: Pid::from_raw(5102).unwrap(),
        pgid: identity.process.pgid,
    };
    let enrolled = HelperAdmission::Installed(InstalledHelperAdmission {
        descendant: DescendantAdmission::Installed(descendant),
        ..InstalledHelperAdmission {
            descendant: DescendantAdmission::Installing,
            metadata: Some(metadata),
            ..initial
        }
    });
    validate_admission_transition(&installing, &enrolled).unwrap();
    assert!(
        validate_admission_transition(&enrolled, &enrolled)
            .unwrap_err()
            .contains("invalid helper-admission transition")
    );
}

#[test]
fn unregistered_claim_and_pending_owner_cannot_issue_runner_or_foreign_custody() {
    let observed = observation();
    assert_eq!(
        validate_observation(
            &observed,
            "settlement-model",
            &HelperAdmission::NotRequested
        )
        .unwrap_err(),
        "child observation has no admitted helper"
    );
    let pending = HelperAdmission::SpawnPending {
        mode: HelperMode::WaitWithoutReading,
        owner: RunnerChildOwner::RawControl,
    };
    assert_eq!(
        validate_observation(&observed, "settlement-model", &pending).unwrap_err(),
        "child observation has no completed helper enrollment"
    );
    let missing = super::super::RunnerObservation::not_observed("startup did not finish");
    let mut terminal = terminal();
    terminal.failure = Some(super::super::FixtureFailure::new(
        super::super::FixturePhase::HelperStartup,
        super::super::FixtureFailureClass::Protocol,
        "helper enrollment remained pending",
    ));
    terminal.helper = ChildSettlement::Unavailable("helper identity was not enrolled".to_owned());
    terminal.descendant = ChildSettlement::Absent;
    validate_terminal(&missing, &terminal, "settlement-model", &pending).unwrap();
    let mut no_child = super::super::TerminalReport {
        helper: ChildSettlement::Absent,
        descendant: ChildSettlement::Absent,
        failure: None,
        ..terminal
    };
    assert_eq!(
        validate_terminal(&missing, &no_child, "settlement-model", &pending).unwrap_err(),
        "not-observed runner outcome omits its failure"
    );
    no_child.failure = None;
    validate_terminal(
        &super::super::RunnerObservation::no_child(true, "no child spawned"),
        &no_child,
        "settlement-model",
        &HelperAdmission::NotRequested,
    )
    .unwrap();
}

#[test]
fn metadata_failure_can_preserve_an_exact_helper_consuming_receipt() {
    let mut installed = helper().installed_admission();
    installed.descendant = DescendantAdmission::Absent;
    installed.metadata = None;
    let failure = super::super::FixtureFailure::new(
        super::super::FixturePhase::HelperStartup,
        super::super::FixtureFailureClass::Io,
        "inspect helper stdin descriptor: Bad file descriptor (os error 9)",
    );
    installed.startup_failure = Some(failure.clone());
    let snapshot = ReceiptSnapshot {
        run_id: Arc::from("settlement-model"),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Consumed(ConsumedWait::DirectChild {
                pid: 4101,
                status: ExitStatus::from_raw(37 << 8),
            }),
            descendant: DescendantSlot::Absent,
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: None,
        },
    };
    let pair = admit_runner(Some(&snapshot), "settlement-model", &installed)
        .unwrap()
        .unwrap();
    assert_eq!(pair.descendant, None);
    let observation = super::super::RunnerObservation {
        verdict: super::super::CaseVerdict::Failed,
        operation: super::super::ObservationOperation::HelperStartup,
        detail: failure.detail.clone(),
        child: Some(super::super::ChildObservation {
            admission: installed.clone(),
            helper_settlement: ChildSettlement::RunnerConsumed(pair.helper),
            descendant_settlement: ChildSettlement::Absent,
        }),
        diagnostics: super::ObservationDiagnostics {
            custody: Some(snapshot),
            descendant_error: None,
            private_evidence: Vec::new(),
            startup_failure: None,
        },
        native_child_failure: None,
    };
    let admission = HelperAdmission::Installed(installed);
    validate_observation(&observation, "settlement-model", &admission).unwrap();
    assert_eq!(
        observation.child.as_ref().unwrap().helper_settlement.exit(),
        Some(ObservedExit::Code(37))
    );
}

#[test]
fn installing_descendant_without_a_receipt_remains_unknown_not_absent() {
    let mut installed = helper().installed_admission();
    installed.descendant = DescendantAdmission::Installing;
    installed.metadata = Some(helper().metadata);
    let failure = super::super::FixtureFailure::new(
        super::super::FixturePhase::HelperStartup,
        super::super::FixtureFailureClass::Protocol,
        "helper closed before descendant spawn result",
    );
    installed.startup_failure = Some(failure.clone());
    let snapshot = ReceiptSnapshot {
        run_id: Arc::from("settlement-model"),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Consumed(ConsumedWait::DirectChild {
                pid: 4101,
                status: ExitStatus::from_raw(37 << 8),
            }),
            descendant: DescendantSlot::Installing,
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: Some(CustodyFault::MissingEnrollment),
        },
    };
    let observation = super::super::RunnerObservation {
        verdict: super::super::CaseVerdict::Failed,
        operation: super::super::ObservationOperation::HelperStartup,
        detail: failure.detail.clone(),
        child: Some(super::super::ChildObservation {
            admission: installed.clone(),
            helper_settlement: ChildSettlement::RunnerConsumed(ConsumedWait::DirectChild {
                pid: 4101,
                status: ExitStatus::from_raw(37 << 8),
            }),
            descendant_settlement: ChildSettlement::Unavailable(
                "descendant installation outcome is unknown".to_owned(),
            ),
        }),
        diagnostics: super::ObservationDiagnostics {
            custody: Some(snapshot),
            descendant_error: None,
            private_evidence: Vec::new(),
            startup_failure: None,
        },
        native_child_failure: None,
    };
    let admission = HelperAdmission::Installed(installed);
    validate_observation(&observation, "settlement-model", &admission).unwrap();
    let mut fabricated_absence = observation;
    fabricated_absence
        .child
        .as_mut()
        .unwrap()
        .descendant_settlement = ChildSettlement::Absent;
    assert_eq!(
        validate_observation(&fabricated_absence, "settlement-model", &admission,).unwrap_err(),
        "installing descendant has neither a consuming identity nor proven absence"
    );
}
