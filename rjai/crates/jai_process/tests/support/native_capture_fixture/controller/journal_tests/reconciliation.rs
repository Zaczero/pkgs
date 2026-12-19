#[test]
fn installing_descendant_is_unavailable_and_cannot_be_filled_or_declared_absent() {
    use super::super::{
        ChildSettlement, DescendantAdmission, HelperAdmission, HelperMode, RunnerChildOwner,
    };
    let mut helper_info = helper_info(HelperMode::WaitWithDescendant, Some(3102));
    helper_info.owner = RunnerChildOwner::RawControl;
    let mut installed = helper_info.installed_admission();
    installed.descendant = DescendantAdmission::Installing;
    installed.metadata = None;
    let admission = HelperAdmission::Installed(installed);
    let helper = ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
        pid: 3101,
        code: 2,
        status: 9,
    });
    let unknown =
        ChildSettlement::Unavailable("pending descendant admission unavailable".to_owned());
    let (before, terminal, primary) =
        startup_model(admission.clone(), helper.clone(), unknown.clone());
    let (journal, failure) = reconcile_startup_model(before, terminal.clone());
    assert_eq!(journal.terminal.descendant, unknown);
    assert!(!journal.terminal.rescue_complete());
    assert_eq!(failure.phase, primary.phase);
    assert_eq!(failure.class, primary.class);
    assert_eq!(
        failure.detail.split("; ").next(),
        Some(primary.detail.as_str())
    );

    for wrong in [
        ChildSettlement::Absent,
        ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
            pid: 3102,
            code: 2,
            status: 9,
        }),
    ] {
        let (before, mut terminal, _) = startup_model(admission.clone(), helper.clone(), wrong);
        let identity = identity();
        let journal_bytes = bytes(&journal_records_for(before.clone(), terminal.clone()));
        assert_eq!(
            super::super::decode_journal_for_identity(&journal_bytes, &identity).unwrap_err(),
            "installing descendant has no completed registered identity"
        );
        terminal.helper = ChildSettlement::Absent;
        assert_eq!(
            super::super::settlement::validate_terminal(
                &before.observation,
                &terminal,
                &identity.run_id,
                &before.admission,
            )
            .unwrap_err(),
            "terminal child settlement differs from registered consuming authority"
        );
    }
}

#[test]
fn matching_complete_committed_evidence_is_the_only_successful_postmortem() {
    let identity = identity();
    let terminal = terminal(None);
    let journal_bytes = bytes(&records(&identity, terminal.clone()));
    let committed_completion = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(terminal.clone()),
    );

    let journal = reconcile_postmortem(
        &identity,
        Some(7001),
        Some(&committed_completion),
        Ok(&journal_bytes),
        None,
    )
    .unwrap();

    assert_eq!(journal.identity, identity);
    assert_eq!(journal.terminal, terminal);
    assert_eq!(journal.before_rescue, before_rescue());
}

#[test]
fn partial_missing_foreign_and_mismatched_journal_evidence_never_succeeds() {
    let identity = identity();
    let terminal = terminal(None);
    let complete_bytes = bytes(&records(&identity, terminal.clone()));
    let committed_completion = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(terminal.clone()),
    );

    let read_failure = reconcile_postmortem(
        &identity,
        Some(7001),
        Some(&committed_completion),
        Err("injected journal read failure"),
        None,
    )
    .unwrap_err();
    assert_eq!(read_failure.class, FixtureFailureClass::Persistence);
    assert!(
        read_failure
            .detail
            .contains("injected journal read failure")
    );

    let mut truncated = complete_bytes.clone();
    truncated.pop();
    assert!(
        reconcile_postmortem(
            &identity,
            Some(7001),
            Some(&committed_completion),
            Ok(&truncated),
            None,
        )
        .is_err()
    );

    let mut foreign = identity.clone();
    foreign.run_id = "another-run".to_owned();
    let foreign_bytes = bytes(&records(&foreign, terminal.clone()));
    assert!(
        reconcile_postmortem(
            &identity,
            Some(7001),
            Some(&committed_completion),
            Ok(&foreign_bytes),
            None,
        )
        .is_err()
    );

    let out_of_order = bytes(&[
        JournalRecord::Started(identity.clone()),
        JournalRecord::Terminal(terminal.clone()),
        JournalRecord::BeforeRescue(before_rescue()),
    ]);
    assert!(
        reconcile_postmortem(
            &identity,
            Some(7001),
            Some(&committed_completion),
            Ok(&out_of_order),
            None,
        )
        .is_err()
    );

    let mut different_terminal = terminal.clone();
    different_terminal.cgroup_pids = vec![7001, 7009];
    let mismatched = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(different_terminal),
    );
    assert!(
        reconcile_postmortem(
            &identity,
            Some(7001),
            Some(&mismatched),
            Ok(&complete_bytes),
            None,
        )
        .unwrap_err()
        .detail
        .contains("differs from the journal Terminal")
    );
}

#[test]
fn readable_unsynced_journal_and_unavailable_terminal_cannot_claim_success() {
    let identity = identity();
    let mut terminal = terminal(Some(FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::Persistence,
        "Terminal frame write completed but sync failed",
    )));
    terminal
        .failure
        .as_mut()
        .unwrap()
        .append("sync outcome remains failed");
    let terminal_frame_len = super::super::encode_frame(
        &super::super::encode_journal_record(&JournalRecord::Terminal(terminal.clone())).unwrap(),
    )
    .unwrap()
    .len() as u32;
    let journal_bytes = bytes(&records(&identity, terminal.clone()));
    let unsynced = completion(
        &identity,
        JournalOutcome::Failed {
            record: super::super::JournalRecordKind::Terminal,
            stage: super::super::JournalFailureStage::Sync,
            progress: super::super::JournalProgress::FullUnsynced {
                frame_len: terminal_frame_len,
            },
            committed_records: 2,
        },
        TerminalDelivery::Report(terminal.clone()),
    );
    let failure = reconcile_postmortem(
        &identity,
        Some(7001),
        Some(&unsynced),
        Ok(&journal_bytes),
        None,
    )
    .unwrap_err();
    assert_eq!(failure.phase, FixturePhase::Terminal);
    assert!(failure.detail.contains("sync failed"));
    assert!(failure.detail.contains("FullUnsynced"));

    let unavailable = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Unavailable {
            guardian_pid: 7001,
            primary_phase: FixturePhase::Terminal,
            primary_class: FixtureFailureClass::Persistence,
            reason: super::super::TerminalUnavailableReason::Encoding,
        },
    );
    assert!(
        reconcile_postmortem(
            &identity,
            Some(7001),
            Some(&unavailable),
            Ok(&journal_bytes),
            None,
        )
        .is_err()
    );
}

#[test]
fn matching_failure_prefix_still_moves_distinct_typed_private_evidence() {
    use super::super::capture_custody::{ConsumedWait, GroupExit, PrivateChildEvidence};
    let runner = PrivateChildEvidence::RunnerWait(ConsumedWait::GroupExit(GroupExit {
        pid: 7017,
        code: 1,
        status: 41,
    }));
    let guardian = PrivateChildEvidence::GuardianWait(GroupExit {
        pid: 7018,
        code: 2,
        status: 9,
    });
    let mut primary = FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Io,
        "original spawn failure; already recorded",
    );
    primary.private_evidence = vec![runner];
    let mut secondary = FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Io,
        "original spawn failure",
    );
    secondary.private_evidence = vec![runner, guardian, guardian];
    let mut retained = Some(primary);
    record_postmortem_failure(&mut retained, secondary.clone(), "guardian");
    record_postmortem_failure(&mut retained, secondary, "journal");
    let retained = retained.unwrap();
    assert_eq!(retained.phase, FixturePhase::HelperStartup);
    assert_eq!(retained.class, FixtureFailureClass::Io);
    assert_eq!(retained.detail, "original spawn failure; already recorded");
    assert_eq!(retained.private_evidence, vec![runner, guardian]);
}

#[test]
fn decoded_pending_terminal_keeps_private_wait_under_an_existing_controller_failure() {
    use super::super::capture_custody::{GroupExit, PrivateChildEvidence};
    let identity = identity();
    let private_wait = PrivateChildEvidence::GuardianWait(GroupExit {
        pid: 7019,
        code: 1,
        status: 43,
    });
    let mut guardian_failure = FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Persistence,
        "helper enrollment sync failed",
    );
    guardian_failure.private_evidence.push(private_wait);
    let report = TerminalReport {
        helper: super::super::ChildSettlement::Unavailable("helper not committed".into()),
        descendant: super::super::ChildSettlement::Absent,
        ..terminal(Some(guardian_failure))
    };
    let completion = completion(
        &identity,
        JournalOutcome::Failed {
            record: super::super::JournalRecordKind::HelperEnrolled,
            stage: super::super::JournalFailureStage::Sync,
            progress: super::super::JournalProgress::FullUnsynced { frame_len: 31 },
            committed_records: 4,
        },
        TerminalDelivery::Report(report),
    );
    let encoded = super::super::encode_completion_payload(&completion).unwrap();
    let decoded =
        super::super::decode_guardian_completion(&encoded, &identity.run_id, 7001).unwrap();
    let first = FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::Transport,
        "controller transport failed first",
    );
    let retained = reconcile_postmortem(
        &identity,
        Some(7001),
        Some(&decoded),
        Err("partial journal"),
        Some(first),
    )
    .unwrap_err();
    assert_eq!(retained.phase, FixturePhase::Terminal);
    assert_eq!(retained.class, FixtureFailureClass::Transport);
    assert!(
        retained
            .detail
            .starts_with("controller transport failed first; ")
    );
    assert!(retained.detail.contains("helper enrollment sync failed"));
    assert_eq!(retained.private_evidence, vec![private_wait]);
    let TerminalDelivery::Report(mut report) = decoded.terminal else {
        panic!("report");
    };
    assert!(matches!(
        report.helper,
        super::super::ChildSettlement::Unavailable(_)
    ));
    report.helper = super::super::ChildSettlement::GuardianConsumed(GroupExit {
        pid: 7019,
        code: 1,
        status: 43,
    });
    let pending = super::super::HelperAdmission::SpawnPending {
        mode: super::super::HelperMode::WaitWithoutReading,
        owner: super::super::RunnerChildOwner::NativeChild,
    };
    let observed = super::super::RunnerObservation::from_parts(
        super::super::CaseVerdict::Failed,
        super::super::ObservationOperation::HelperStartup,
        "helper enrollment sync failed",
        None,
    );
    assert!(
            super::super::settlement::validate_terminal(
                &observed,
                &report,
                &identity.run_id,
                &pending,
            )
            .unwrap_err()
            .starts_with("terminal child outcome invents a result")
        );
}

#[test]
fn controller_primary_and_authenticated_guardian_failure_keep_observed_precedence() {
    let identity = identity();
    let guardian_failure = FixtureFailure::new(
        FixturePhase::Running,
        FixtureFailureClass::Protocol,
        "runner supplied an invalid frame",
    );
    let journal_bytes = bytes(&records(
        &identity,
        terminal(Some(guardian_failure.clone())),
    ));
    let controller_failure = FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::Transport,
        "controller stream closed before completion",
    );

    let recovered = reconcile_postmortem(
        &identity,
        Some(7001),
        None,
        Ok(&journal_bytes),
        Some(controller_failure.clone()),
    )
    .unwrap_err();
    assert_eq!(recovered.phase, controller_failure.phase);
    assert_eq!(recovered.class, controller_failure.class);
    assert!(recovered.detail.starts_with(&controller_failure.detail));
    assert!(
        recovered
            .detail
            .contains("runner supplied an invalid frame")
    );
    assert!(
        recovered
            .detail
            .contains("no authenticated guardian completion")
    );

    let success_shaped_journal = bytes(&records(&identity, terminal(None)));
    let missing_completion = reconcile_postmortem(
        &identity,
        Some(7001),
        None,
        Ok(&success_shaped_journal),
        None,
    )
    .unwrap_err();
    assert_eq!(missing_completion.class, FixtureFailureClass::Protocol);
    assert!(
        missing_completion
            .detail
            .contains("no authenticated guardian completion")
    );

    let journal_read_error = reconcile_postmortem(
        &identity,
        Some(7001),
        None,
        Err("journal file disappeared"),
        Some(controller_failure.clone()),
    )
    .unwrap_err();
    assert_eq!(journal_read_error.phase, controller_failure.phase);
    assert_eq!(journal_read_error.class, controller_failure.class);
    assert!(
        journal_read_error
            .detail
            .starts_with(&controller_failure.detail)
    );
    assert!(
        journal_read_error
            .detail
            .contains("journal file disappeared")
    );

    let completion = completion(
        &identity,
        JournalOutcome::Failed {
            record: super::super::JournalRecordKind::BeforeRescue,
            stage: super::super::JournalFailureStage::Write,
            progress: super::super::JournalProgress::NoWrite,
            committed_records: 1,
        },
        TerminalDelivery::Report(terminal(Some(guardian_failure.clone()))),
    );
    let recovered_with_completion = reconcile_postmortem(
        &identity,
        Some(7001),
        Some(&completion),
        Err("truncated report file"),
        None,
    )
    .unwrap_err();
    assert_eq!(recovered_with_completion.phase, guardian_failure.phase);
    assert_eq!(recovered_with_completion.class, guardian_failure.class);
    assert!(
        recovered_with_completion
            .detail
            .starts_with(&guardian_failure.detail)
    );
    assert!(
        recovered_with_completion
            .detail
            .contains("truncated report file")
    );
}

#[test]
fn foreign_completion_cannot_supply_its_terminal_failure_as_primary() {
    let identity = identity();
    let completion = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(terminal(Some(FixtureFailure::new(
            FixturePhase::Running,
            FixtureFailureClass::Protocol,
            "untrusted terminal failure",
        )))),
    );
    let failure = reconcile_postmortem(
        &identity,
        Some(7002),
        Some(&completion),
        Err("no journal"),
        None,
    )
    .unwrap_err();
    assert_eq!(failure.class, FixtureFailureClass::Identity);
    assert!(!failure.detail.contains("untrusted terminal failure"));
}
