#[test]
fn controller_failure_report_retains_exact_held_context_after_the_primary() {
    let identity = identity();
    let service = admitted_service();
    let mut stopped = service.clone();
    stopped.active_state = "inactive".to_owned();
    stopped.main_pid = 0;
    stopped.control_group.clear();
    stopped.exec_main_code = 1;
    let service_terminal = ServiceTerminal {
        snapshot: stopped,
        cgroup_empty: false,
    };
    let completion = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(terminal(None)),
    );
    let mut failure = Some(FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::AuthorityLost,
        "initiating authority rejection; admitted snapshot=before-marker; observed snapshot=after-marker",
    ));
    append_failure(
        &mut failure,
        FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Transport,
            "cleanup-close-marker",
        ),
    );
    record_postmortem_failure(
        &mut failure,
        FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Persistence,
            "journal-read-marker",
        ),
        "journal",
    );
    let failure = failure.unwrap();
    assert_eq!(failure.phase, FixturePhase::Terminal);
    assert_eq!(failure.class, FixtureFailureClass::AuthorityLost);
    let report = controller_failure_report(
        &identity,
        Some(&service),
        Some(&service_terminal),
        Some(&completion),
        &failure,
    );
    assert!(
            report.starts_with(
                "native capture controller failed in Terminal (AuthorityLost): initiating authority rejection; admitted snapshot=before-marker; observed snapshot=after-marker; cleanup Transport failure: cleanup-close-marker; journal Terminal Persistence: journal-read-marker; fixture identity="
            ),
            "{report}"
        );
    for expected in [
        "fixture identity=",
        "admitted service=",
        "terminal service=",
        "decoded guardian completion=",
        identity.run_id.as_str(),
        identity.case.as_str(),
        identity.unit.as_str(),
        service.active_state.as_str(),
        service_terminal.snapshot.active_state.as_str(),
        completion.run_id.as_str(),
    ] {
        assert!(report.contains(expected), "{expected}: {report}");
    }
    assert!(report.contains("cgroup_empty: false"), "{report}");
    assert!(
        report.contains("decoded journal outcome=TerminalCommitted"),
        "{report}"
    );
    assert!(
        report.ends_with("raw completion bytes=unavailable"),
        "{report}"
    );
}

#[test]
fn controller_failure_report_keeps_missing_terminal_facts_unavailable() {
    let identity = identity();
    let service = admitted_service();
    let completion = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(terminal(None)),
    );
    let failure = FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::AuthorityLost,
        "no accepted terminal service observation",
    );
    let report =
        controller_failure_report(&identity, Some(&service), None, Some(&completion), &failure);
    assert!(
        report.contains("; terminal service=unavailable; "),
        "{report}"
    );
    assert!(
        report.contains("; decoded journal outcome=TerminalCommitted; "),
        "{report}"
    );
    let missing = controller_failure_report(&identity, None, None, None, &failure);
    for field in [
        "admitted service=unavailable",
        "terminal service=unavailable",
        "decoded guardian completion=unavailable",
        "decoded journal outcome=unavailable",
        "raw completion bytes=unavailable",
    ] {
        assert!(missing.contains(field), "{field}: {missing}");
    }
    assert!(missing.starts_with(
            "native capture controller failed in Terminal (AuthorityLost): no accepted terminal service observation"
        ));
}

fn records(identity: &FixtureIdentity, terminal: TerminalReport) -> Vec<JournalRecord> {
    vec![
        JournalRecord::Started(identity.clone()),
        JournalRecord::BeforeRescue(before_rescue()),
        JournalRecord::Terminal(terminal),
    ]
}

fn bytes(records: &[JournalRecord]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for record in records {
        let frame = super::super::encode_journal_record(record).unwrap();
        bytes.extend(super::super::encode_frame(&frame).unwrap());
    }
    bytes
}

fn journal_records_for(
    before: super::super::BeforeRescueReport,
    terminal: TerminalReport,
) -> Vec<JournalRecord> {
    let mut records = vec![
        JournalRecord::Started(identity()),
        JournalRecord::Phase(FixturePhase::RunnerStartup),
        JournalRecord::Phase(FixturePhase::HelperStartup),
    ];
    records.extend(super::super::journal_admission_records(&before.admission));
    records.push(JournalRecord::Phase(FixturePhase::Running));
    records.push(JournalRecord::BeforeRescue(before));
    records.push(JournalRecord::Phase(FixturePhase::Rescue));
    records.push(JournalRecord::Terminal(terminal));
    records
}

fn completion(
    identity: &FixtureIdentity,
    outcome: JournalOutcome,
    terminal: TerminalDelivery,
) -> GuardianCompletion {
    GuardianCompletion {
        run_id: identity.run_id.clone(),
        journal: outcome,
        terminal,
    }
}

#[test]
fn retained_diagnostic_fault_keeps_original_rescue_failure_primary() {
    use super::super::capture_custody::{
        CaptureRecord, ChildSlot, CustodyFault, DescendantSlot, DrainEnd, ReceiptSnapshot, Teardown,
    };

    let identity = identity();
    let helper = helper_info(super::super::HelperMode::WaitWithDescendant, Some(3102));
    let mut before = before_rescue();
    before.admission = super::super::HelperAdmission::Installed(helper.installed_admission());
    before.observation = super::super::RunnerObservation::from_parts(
        super::super::CaseVerdict::Failed,
        super::super::ObservationOperation::Observe,
        "original capture timeout; original cleanup detail",
        Some(super::super::ChildObservation {
            admission: helper.installed_admission(),
            helper_settlement: super::super::ChildSettlement::Unsettled(
                super::super::Availability::NotWaitable,
            ),
            descendant_settlement: super::super::ChildSettlement::Unsettled(
                super::super::Availability::Error,
            ),
        }),
    );
    before.observation.diagnostics.custody = Some(ReceiptSnapshot {
        run_id: std::sync::Arc::from(identity.run_id.as_str()),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Pending(3101),
            descendant: DescendantSlot::Registered(ChildSlot::Pending(3102)),
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: Some(CustodyFault::PoisonedRetention),
        },
    });
    super::super::diagnostics::validate_identity(
        &before.observation.diagnostics,
        &identity.run_id,
        &before.admission,
    )
    .unwrap();

    let primary = FixtureFailure::new(
        FixturePhase::Rescue,
        FixtureFailureClass::Reap,
        "descendant is not owned by the guardian after helper exit",
    );
    let mut terminal = terminal(Some(primary.clone()));
    terminal.helper =
        super::super::ChildSettlement::Failed("no admitted consuming receipt".to_owned());
    terminal.descendant = super::super::ChildSettlement::Failed(primary.detail.clone());
    let journal_bytes = bytes(&journal_records_for(before, terminal.clone()));
    let decoded = super::super::decode_journal_for_identity(&journal_bytes, &identity).unwrap();
    assert!(matches!(
        decoded
            .before_rescue
            .observation
            .diagnostics
            .custody
            .unwrap()
            .record,
        CaptureRecord::Owned {
            fault: Some(CustodyFault::PoisonedRetention),
            ..
        }
    ));
    assert_eq!(
        decoded.before_rescue.observation.detail,
        "original capture timeout; original cleanup detail"
    );
    let completion = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(terminal),
    );
    let failure = reconcile_postmortem(
        &identity,
        Some(7001),
        Some(&completion),
        Ok(&journal_bytes),
        None,
    )
    .unwrap_err();
    assert_eq!(failure.phase, FixturePhase::Rescue);
    assert_eq!(failure.class, FixtureFailureClass::Reap);
    assert_eq!(
        failure.detail.split("; ").next(),
        Some(primary.detail.as_str())
    );
    let diagnostic = failure
        .detail
        .find("recorded capture diagnostics=")
        .unwrap();
    let fault = failure.detail.find("PoisonedRetention").unwrap();
    assert!(fault > diagnostic && diagnostic > primary.detail.len());
}

fn startup_model(
    admission: super::super::HelperAdmission,
    helper: super::super::ChildSettlement,
    descendant: super::super::ChildSettlement,
) -> (
    super::super::BeforeRescueReport,
    TerminalReport,
    FixtureFailure,
) {
    let primary = FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Io,
        "original helper startup transport failure",
    );
    let mut before = before_rescue();
    before.admission = admission;
    before.observation = super::super::RunnerObservation::not_observed(&primary.detail);
    let mut terminal = terminal(Some(primary.clone()));
    terminal.helper = helper;
    terminal.descendant = descendant;
    (before, terminal, primary)
}

fn reconcile_startup_model(
    before: super::super::BeforeRescueReport,
    terminal: TerminalReport,
) -> (super::super::GuardianJournal, FixtureFailure) {
    let identity = identity();
    let journal_bytes = bytes(&journal_records_for(before, terminal.clone()));
    let journal = super::super::decode_journal_for_identity(&journal_bytes, &identity).unwrap();
    let completion = completion(
        &identity,
        JournalOutcome::TerminalCommitted,
        TerminalDelivery::Report(terminal),
    );
    let failure = reconcile_postmortem(
        &identity,
        Some(7001),
        Some(&completion),
        Ok(&journal_bytes),
        None,
    )
    .unwrap_err();
    (journal, failure)
}

#[test]
fn spawn_pending_failure_preserves_unknown_child_outcome_in_journal() {
    use super::super::{CaseVerdict, ChildSettlement, HelperMode, RunnerChildOwner};
    let admission = HelperAdmission::SpawnPending {
        mode: HelperMode::WaitWithoutReading,
        owner: RunnerChildOwner::RawControl,
    };
    let unknown = ChildSettlement::Unavailable("helper spawn outcome is unknown".to_owned());
    let (before, terminal, primary) =
        startup_model(admission.clone(), unknown.clone(), ChildSettlement::Absent);
    let (journal, failure) = reconcile_startup_model(before, terminal);
    assert_eq!(journal.before_rescue.admission, admission);
    assert_eq!(
        journal.before_rescue.observation.verdict,
        CaseVerdict::NotObserved
    );
    assert_eq!(journal.before_rescue.observation.child, None);
    assert_eq!(journal.terminal.helper, unknown);
    assert_eq!(failure.phase, FixturePhase::HelperStartup);
    assert_eq!(failure.class, FixtureFailureClass::Io);
    assert_eq!(
        failure.detail.split("; ").next(),
        Some(primary.detail.as_str())
    );
}

#[test]
fn admitted_helper_without_runner_observation_preserves_startup_primary() {
    use super::super::{
        CaseVerdict, ChildSettlement, HelperAdmission, HelperMode, RunnerChildOwner,
    };
    let mut helper = helper_info(HelperMode::WaitWithDescendant, Some(3102));
    helper.owner = RunnerChildOwner::RawControl;
    let admission = HelperAdmission::Installed(helper.installed_admission());
    let helper = ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
        pid: 3101,
        code: 2,
        status: 9,
    });
    let descendant = ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
        pid: 3102,
        code: 2,
        status: 15,
    });
    let (before, terminal, primary) =
        startup_model(admission.clone(), helper.clone(), descendant.clone());
    let (journal, failure) = reconcile_startup_model(before, terminal);
    assert_eq!(journal.before_rescue.admission, admission);
    assert_eq!(journal.before_rescue.observation.child, None);
    assert_eq!(
        journal.before_rescue.observation.verdict,
        CaseVerdict::NotObserved
    );
    assert_eq!(journal.terminal.helper, helper);
    assert_eq!(journal.terminal.descendant, descendant);
    assert_eq!(
        journal.terminal.descendant.exit(),
        Some(super::super::ObservedExit::Signal(15))
    );
    assert_eq!(failure.phase, FixturePhase::HelperStartup);
    assert_eq!(failure.class, FixtureFailureClass::Io);
    assert_eq!(
        failure.detail.split("; ").next(),
        Some(primary.detail.as_str())
    );
}

#[test]
fn native_child_loss_without_receipt_remains_failed_after_exact_guardian_wait() {
    use super::super::{ChildSettlement, HelperAdmission, HelperMode};
    let helper_info = helper_info(HelperMode::WaitWithDescendant, Some(3102));
    let admission = HelperAdmission::Installed(helper_info.installed_admission());
    let helper = ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
        pid: 3101,
        code: 2,
        status: 9,
    });
    let descendant = ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
        pid: 3102,
        code: 2,
        status: 15,
    });
    let (before, terminal, primary) =
        startup_model(admission.clone(), helper.clone(), descendant.clone());
    let (journal, failure) = reconcile_startup_model(before, terminal);

    assert_eq!(journal.before_rescue.admission, admission);
    assert_eq!(
        journal.before_rescue.observation.verdict,
        super::super::CaseVerdict::NotObserved
    );
    assert_eq!(journal.before_rescue.observation.child, None);
    assert_eq!(journal.terminal.helper, helper);
    assert_eq!(journal.terminal.descendant, descendant);
    assert_eq!(failure.phase, primary.phase);
    assert_eq!(failure.class, primary.class);
    let mut fabricated_success = journal.terminal.clone();
    fabricated_success.failure = None;
    assert_eq!(
        super::super::settlement::validate_terminal(
            &journal.before_rescue.observation,
            &fabricated_success,
            &journal.identity.run_id,
            &journal.before_rescue.admission,
        )
        .unwrap_err(),
        "not-observed runner outcome omits its failure"
    );
}

#[test]
fn guardian_consumption_cannot_replace_a_nativechild_wait_receipt() {
    use super::super::capture_custody::{
        CaptureRecord, ChildSlot, CustodyFault, DescendantSlot, DrainEnd, ReceiptSnapshot, Teardown,
    };
    use super::super::{
        Availability, CaseVerdict, ChildObservation, ChildSettlement, HelperMode,
        ObservationOperation,
    };
    let helper = helper_info(HelperMode::WaitWithDescendant, Some(3102));
    let failure = FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Io,
        "helper metadata probe failed",
    );
    let mut installed = helper.installed_admission();
    installed.startup_failure = Some(failure.clone());
    let admission = HelperAdmission::Installed(installed.clone());
    let snapshot = ReceiptSnapshot {
        run_id: std::sync::Arc::from(identity().run_id.as_str()),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Pending(3101),
            descendant: DescendantSlot::Registered(ChildSlot::Pending(3102)),
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: Some(CustodyFault::PoisonedRetention),
        },
    };
    let mut observation = super::super::RunnerObservation::from_parts(
        CaseVerdict::Failed,
        ObservationOperation::HelperStartup,
        failure.detail.clone(),
        Some(ChildObservation {
            admission: installed,
            helper_settlement: ChildSettlement::Unsettled(Availability::Alive),
            descendant_settlement: ChildSettlement::Unsettled(Availability::Alive),
        }),
    );
    observation.diagnostics.custody = Some(snapshot);
    let mut terminal = terminal(None);
    terminal.helper = ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
        pid: 3101,
        code: 2,
        status: 9,
    });
    terminal.descendant =
        ChildSettlement::GuardianConsumed(super::super::capture_custody::GroupExit {
            pid: 3102,
            code: 2,
            status: 15,
        });

    assert_eq!(
        super::super::settlement::validate_terminal(
            &observation,
            &terminal,
            &identity().run_id,
            &admission,
        )
        .unwrap_err(),
        "NativeChild terminal outcome has no runner helper receipt"
    );
}
