#[test]
fn no_spawn_journal_failure_settles_the_committed_prefix_and_original_cause() {
    for stage in [JournalFailureStage::Write, JournalFailureStage::Sync] {
        let (mut journal, sink) = scripted_journal();
        let pending = HelperAdmission::SpawnPending {
            mode: HelperMode::WaitWithoutReading,
            owner: RunnerChildOwner::NativeChild,
        };
        append_records(&mut journal, &[
            JournalRecord::Started(identity()),
            JournalRecord::Phase(FixturePhase::RunnerStartup),
            JournalRecord::Phase(FixturePhase::HelperStartup),
            JournalRecord::HelperAdmission(pending.clone()),
        ]);
        let mut original = FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Io,
            "original helper spawn failed",
        );
        original
            .private_evidence
            .push(capture_custody::PrivateChildEvidence::NotSpawned);
        let mut retained = None;
        append_fixture_failure(&mut retained, original.clone(), "guardian");
        match stage {
            JournalFailureStage::Write => sink.write_action(WriteAction::Fail(
                ErrorKind::Other,
                "no-spawn journal write failed",
            )),
            JournalFailureStage::Sync => sink.sync_action(SyncAction::Fail(
                ErrorKind::Other,
                "no-spawn journal sync failed",
            )),
            _ => unreachable!(),
        }
        let failed = journal
            .append(&JournalRecord::HelperAdmission(
                HelperAdmission::NotSpawned {
                    mode: HelperMode::WaitWithoutReading,
                    owner: RunnerChildOwner::NativeChild,
                    failure: original.clone(),
                },
            ))
            .unwrap_err();
        assert_eq!(failed.stage, stage);
        assert_eq!(journal.committed_admission(), pending);
        append_fixture_failure(&mut retained, failed.to_fixture_failure(), "journal");
        let payload = guardian::prepare_startup_settlement(
            "run-23",
            &journal.committed_admission(),
            original,
            &mut retained,
        )
        .unwrap();
        let (_, admission, decoded) = decode_runner_settlement(&payload).unwrap();
        assert_eq!(admission, pending);
        assert_eq!(decoded.phase, FixturePhase::HelperStartup);
        assert_eq!(decoded.class, FixtureFailureClass::Io);
        assert!(decoded.detail.starts_with("original helper spawn failed; "));
        assert!(decoded.detail.contains("no-spawn journal"));
        assert_eq!(decoded.private_evidence, vec![
            capture_custody::PrivateChildEvidence::NotSpawned
        ],);
        append_fixture_failure(
            &mut retained,
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Transport,
                "settlement transport failed",
            ),
            "guardian",
        );
        let retained = retained.unwrap();
        assert_eq!(retained.class, FixtureFailureClass::Io);
        assert!(
            retained
                .detail
                .starts_with("original helper spawn failed; ")
        );
        assert!(retained.detail.contains("settlement transport failed"));
    }
}

#[test]
fn helper_enrollment_is_not_committed_when_its_journal_sync_fails() {
    let (mut journal, sink) = scripted_journal();
    append_records(&mut journal, &[
        JournalRecord::Started(identity()),
        JournalRecord::Phase(FixturePhase::RunnerStartup),
        JournalRecord::Phase(FixturePhase::HelperStartup),
        JournalRecord::HelperAdmission(HelperAdmission::SpawnPending {
            mode: HelperMode::WaitWithoutReading,
            owner: RunnerChildOwner::NativeChild,
        }),
    ]);
    let helper = HelperIdentity {
        process: ProcessIdentity {
            pid: Pid::from_raw(8102).unwrap(),
            pgid: Pid::from_raw(8102).unwrap(),
        },
        mode: HelperMode::WaitWithoutReading,
    };
    sink.sync_action(SyncAction::Fail(
        ErrorKind::Other,
        "helper enrollment sync failed",
    ));
    let failure = journal
        .append(&JournalRecord::HelperEnrolled {
            identity: helper,
            owner: RunnerChildOwner::NativeChild,
        })
        .unwrap_err();

    assert_eq!(failure.record, JournalRecordKind::HelperEnrolled);
    assert_eq!(failure.stage, JournalFailureStage::Sync);
    assert_eq!(failure.committed_records, 4);
    assert_eq!(
        open_cursor(&journal).admission,
        HelperAdmission::SpawnPending {
            mode: HelperMode::WaitWithoutReading,
            owner: RunnerChildOwner::NativeChild,
        }
    );
    assert_eq!(first_append_failure(&journal), &failure);
}

#[test]
fn descendant_enrollment_requires_a_unique_admitted_spawn_intent() {
    let (mut journal, sink) = scripted_journal();
    let helper_pid = Pid::from_raw(8201).unwrap();
    let helper_identity = HelperIdentity {
        process: ProcessIdentity {
            pid: helper_pid,
            pgid: helper_pid,
        },
        mode: HelperMode::WaitWithDescendant,
    };
    let descendant = ProcessIdentity {
        pid: Pid::from_raw(8202).unwrap(),
        pgid: helper_pid,
    };
    append_records(&mut journal, &[
        JournalRecord::Started(identity()),
        JournalRecord::Phase(FixturePhase::RunnerStartup),
        JournalRecord::Phase(FixturePhase::HelperStartup),
        JournalRecord::HelperAdmission(HelperAdmission::SpawnPending {
            mode: helper_identity.mode,
            owner: RunnerChildOwner::NativeChild,
        }),
        JournalRecord::HelperEnrolled {
            identity: helper_identity,
            owner: RunnerChildOwner::NativeChild,
        },
    ]);
    let writes_before = sink.0.borrow().write_calls;
    let failure = journal
        .append(&JournalRecord::DescendantEnrolled {
            helper: helper_identity,
            descendant,
        })
        .unwrap_err();
    assert_eq!(failure.stage, JournalFailureStage::Validate);
    assert!(
        failure
            .cause
            .detail
            .contains("descendant enrollment differs from its admitted spawn intent")
    );
    assert_eq!(sink.0.borrow().write_calls, writes_before);
}

#[test]
fn a_second_helper_enrollment_fails_before_it_can_be_acknowledged() {
    let (mut journal, sink) = scripted_journal();
    let pid = Pid::from_raw(8301).unwrap();
    let helper_identity = HelperIdentity {
        process: ProcessIdentity { pid, pgid: pid },
        mode: HelperMode::WaitWithoutReading,
    };
    append_records(&mut journal, &[
        JournalRecord::Started(identity()),
        JournalRecord::Phase(FixturePhase::RunnerStartup),
        JournalRecord::Phase(FixturePhase::HelperStartup),
        JournalRecord::HelperAdmission(HelperAdmission::SpawnPending {
            mode: helper_identity.mode,
            owner: RunnerChildOwner::RawControl,
        }),
        JournalRecord::HelperEnrolled {
            identity: helper_identity,
            owner: RunnerChildOwner::RawControl,
        },
    ]);
    let writes_before = sink.0.borrow().write_calls;
    let failure = journal
        .append(&JournalRecord::HelperEnrolled {
            identity: helper_identity,
            owner: RunnerChildOwner::RawControl,
        })
        .unwrap_err();
    assert_eq!(failure.stage, JournalFailureStage::Validate);
    assert!(
        failure
            .cause
            .detail
            .contains("invalid helper-admission transition")
    );
    assert_eq!(sink.0.borrow().write_calls, writes_before);
}

fn append_records(journal: &mut ReportJournal, records: &[JournalRecord]) {
    for record in records {
        journal.append(record).expect("scripted journal append");
    }
}

#[test]
fn valid_started_phase_observation_rescue_terminal_and_delivery_failure_round_trip() {
    let records = valid_records();
    let (mut journal, sink) = scripted_journal();
    append_records(&mut journal, &records);

    let state = sink.0.borrow();
    assert_eq!(state.sync_calls, records.len());
    assert_eq!(state.bytes, framed_records(&records));
    drop(state);
    let decoded = decode_journal(&sink.0.borrow().bytes).unwrap();
    assert_eq!(decoded.identity, identity());
    assert_eq!(decoded.before_rescue, before_rescue());
    assert_eq!(decoded.terminal, terminal_report());
    assert!(decoded.delivery_failure.is_some());
    assert_eq!(
        journal.terminal_outcome().0,
        JournalOutcome::TerminalCommitted
    );
}

#[test]
fn positive_short_writes_finish_the_frame_before_sync_and_publish_cursor() {
    let record = JournalRecord::Started(identity());
    let expected = encode_frame(&encode_journal_record(&record).unwrap()).unwrap();
    assert!(expected.len() > 14);
    let (mut journal, sink) = scripted_journal();
    for count in [1, 6, 7, expected.len() - 14] {
        sink.write_action(WriteAction::Accept(count));
    }

    journal.append(&record).unwrap();

    let state = sink.0.borrow();
    assert_eq!(state.bytes, expected);
    assert_eq!(state.write_calls, 4);
    assert_eq!(state.sync_calls, 1);
    drop(state);
    assert_eq!(open_cursor(&journal), JournalCursor {
        state: JournalState::Started,
        records: 1,
        last_phase: None,
        admission: HelperAdmission::NotRequested,
    });
}

#[test]
fn started_failure_returns_no_writer_and_each_record_boundary_latches_no_write() {
    let started_sink = ScriptedSink::default();
    started_sink.write_action(WriteAction::Fail(
        ErrorKind::Interrupted,
        "scripted interrupted Started write",
    ));
    let started = ReportJournal::start_with_sink(Box::new(started_sink.clone()), &identity());
    match started {
        Err(failure) => {
            assert_eq!(failure.record, JournalRecordKind::Started);
            assert_eq!(failure.stage, JournalFailureStage::Write);
            assert_eq!(failure.progress, JournalProgress::NoWrite);
        },
        Ok(_) => panic!("Started failure unexpectedly published a journal"),
    }
    assert!(started_sink.0.borrow().bytes.is_empty());
    assert_eq!(started_sink.0.borrow().write_calls, 1);
    assert_eq!(started_sink.0.borrow().sync_calls, 0);

    let records = valid_records();
    let target_indexes = [1, 4, 6, 7];
    for target_index in target_indexes {
        let (mut journal, sink) = scripted_journal();
        append_records(&mut journal, &records[..target_index]);
        let before_cursor = open_cursor(&journal);
        let (before_bytes, before_writes, before_syncs) = {
            let state = sink.0.borrow();
            (state.bytes.clone(), state.write_calls, state.sync_calls)
        };
        sink.write_action(WriteAction::Fail(
            ErrorKind::Other,
            "scripted pre-write failure",
        ));

        let first = journal.append(&records[target_index]).unwrap_err();
        assert_eq!(first.stage, JournalFailureStage::Write);
        assert_eq!(first.progress, JournalProgress::NoWrite);
        assert_eq!(
            first.record,
            JournalRecordKind::from_record(&records[target_index])
        );
        assert_eq!(first.committed_records, before_cursor.records);
        assert_eq!(open_cursor(&journal), before_cursor);
        {
            let state = sink.0.borrow();
            assert_eq!(state.bytes, before_bytes);
            assert_eq!(state.write_calls, before_writes + 1);
            assert_eq!(state.sync_calls, before_syncs);
        }

        let later = journal
            .append(&JournalRecord::Phase(FixturePhase::HelperStartup))
            .unwrap_err();
        assert_eq!(later, first);
        assert_eq!(first_append_failure(&journal), &first);
        let state = sink.0.borrow();
        assert_eq!(state.write_calls, before_writes + 1);
        assert_eq!(state.sync_calls, before_syncs);
    }
}

#[test]
fn acknowledged_prefix_then_error_reports_exact_partial_progress_and_seals_writer() {
    let record = JournalRecord::Started(identity());
    let frame = encode_frame(&encode_journal_record(&record).unwrap()).unwrap();
    let frame_len = u32::try_from(frame.len()).unwrap();
    for prefix in [1, 6, 7, frame.len() - 1] {
        let (mut journal, sink) = scripted_journal();
        sink.write_action(WriteAction::Accept(prefix));
        sink.write_action(WriteAction::Fail(
            ErrorKind::Other,
            "scripted partial write failure",
        ));
        let before = open_cursor(&journal);

        let failure = journal.append(&record).unwrap_err();

        assert_eq!(failure.stage, JournalFailureStage::Write);
        assert_eq!(failure.progress, JournalProgress::Partial {
            written: prefix as u32,
            frame_len,
        });
        assert_eq!(open_cursor(&journal), before);
        {
            let state = sink.0.borrow();
            assert_eq!(state.bytes, frame[..prefix]);
            assert_eq!(state.write_calls, 2);
            assert_eq!(state.sync_calls, 0);
        }
        let later = journal
            .append(&JournalRecord::Phase(FixturePhase::RunnerStartup))
            .unwrap_err();
        assert_eq!(later, failure);
        let state = sink.0.borrow();
        assert_eq!(state.write_calls, 2);
        assert_eq!(state.sync_calls, 0);
    }
}

#[test]
fn write_zero_before_and_after_progress_has_distinct_progress_states() {
    for prefix in [0, 7] {
        let (mut journal, sink) = scripted_journal();
        if prefix > 0 {
            sink.write_action(WriteAction::Accept(prefix));
        }
        sink.write_action(WriteAction::Zero);
        let record = JournalRecord::Started(identity());
        let frame_len = encode_frame(&encode_journal_record(&record).unwrap())
            .unwrap()
            .len() as u32;
        let failure = journal.append(&record).unwrap_err();

        assert_eq!(failure.stage, JournalFailureStage::Write);
        assert_eq!(
            failure.progress,
            if prefix == 0 {
                JournalProgress::NoWrite
            } else {
                JournalProgress::Partial {
                    written: prefix as u32,
                    frame_len,
                }
            }
        );
        let state = sink.0.borrow();
        assert_eq!(state.bytes.len(), prefix);
        assert_eq!(state.sync_calls, 0);
    }
}

#[test]
fn actual_record_encoding_and_frame_bound_fail_before_any_sink_call() {
    let mut oversized_field = identity();
    oversized_field.case = "x".repeat(u16::MAX as usize + 1);
    let record_encoding = JournalRecord::Started(oversized_field);
    let mut oversized_payload = identity();
    oversized_payload.case = "x".repeat(MAX_FRAME_BYTES + 100);
    let frame_encoding = JournalRecord::Started(oversized_payload);

    for (record, stage) in [
        (record_encoding, JournalFailureStage::EncodeRecord),
        (frame_encoding, JournalFailureStage::EncodeFrame),
    ] {
        let (mut journal, sink) = scripted_journal();
        let before = open_cursor(&journal);
        let failure = journal.append(&record).unwrap_err();
        assert_eq!(failure.stage, stage);
        assert_eq!(failure.progress, JournalProgress::NoWrite);
        assert_eq!(open_cursor(&journal), before);
        let state = sink.0.borrow();
        assert!(state.bytes.is_empty());
        assert_eq!(state.write_calls, 0);
        assert_eq!(state.sync_calls, 0);
        drop(state);
        let later = journal
            .append(&JournalRecord::Phase(FixturePhase::RunnerStartup))
            .unwrap_err();
        assert_eq!(later, failure);
        let state = sink.0.borrow();
        assert_eq!(state.write_calls, 0);
        assert_eq!(state.sync_calls, 0);
    }
}

#[test]
fn full_write_then_sync_error_is_full_unsynced_even_if_bytes_decode() {
    let records = [
        JournalRecord::Started(identity()),
        JournalRecord::BeforeRescue(before_rescue()),
    ];
    let (mut journal, sink) = scripted_journal();
    append_records(&mut journal, &records);
    let committed = open_cursor(&journal);
    sink.sync_action(SyncAction::Fail(ErrorKind::Other, "scripted sync failure"));
    sink.sync_action(SyncAction::Success);
    let terminal = JournalRecord::Terminal(terminal_report());
    let frame_len = encode_frame(&encode_journal_record(&terminal).unwrap())
        .unwrap()
        .len() as u32;

    let failure = journal.append(&terminal).unwrap_err();

    assert_eq!(failure.stage, JournalFailureStage::Sync);
    assert_eq!(failure.progress, JournalProgress::FullUnsynced {
        frame_len
    });
    assert_eq!(open_cursor(&journal), committed);
    let bytes = sink.0.borrow().bytes.clone();
    assert!(decode_journal(&bytes).is_ok());
    assert_eq!(journal.terminal_outcome().0, JournalOutcome::Failed {
        record: JournalRecordKind::Terminal,
        stage: JournalFailureStage::Sync,
        progress: JournalProgress::FullUnsynced { frame_len },
        committed_records: committed.records,
    });

    let later = journal
        .append(&JournalRecord::DeliveryFailed(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Transport,
            "later failure",
        )))
        .unwrap_err();
    assert_eq!(later, failure);
    let state = sink.0.borrow();
    assert_eq!(state.sync_calls, records.len() + 1);
    assert_eq!(state.syncs.len(), 1);
    assert_eq!(state.bytes, bytes);
}

#[test]
fn writer_and_decoder_reject_the_same_invalid_phase_sequences_before_write() {
    let invalid_sequences = [
        (
            "repeated phase",
            vec![
                JournalRecord::Started(identity()),
                JournalRecord::Phase(FixturePhase::RunnerStartup),
                JournalRecord::Phase(FixturePhase::RunnerStartup),
                JournalRecord::BeforeRescue(before_rescue()),
                JournalRecord::Terminal(terminal_report()),
            ],
            2,
        ),
        (
            "phase regression",
            vec![
                JournalRecord::Started(identity()),
                JournalRecord::Phase(FixturePhase::Running),
                JournalRecord::Phase(FixturePhase::HelperStartup),
                JournalRecord::BeforeRescue(before_rescue()),
                JournalRecord::Terminal(terminal_report()),
            ],
            2,
        ),
        (
            "Rescue before BeforeRescue",
            vec![
                JournalRecord::Started(identity()),
                JournalRecord::Phase(FixturePhase::Rescue),
                JournalRecord::BeforeRescue(before_rescue()),
                JournalRecord::Terminal(terminal_report()),
            ],
            1,
        ),
        (
            "nonjournal phase",
            vec![
                JournalRecord::Started(identity()),
                JournalRecord::Phase(FixturePhase::Admission),
                JournalRecord::BeforeRescue(before_rescue()),
                JournalRecord::Terminal(terminal_report()),
            ],
            1,
        ),
    ];
    for (name, records, invalid_index) in invalid_sequences {
        let (mut journal, sink) = scripted_journal();
        append_records(&mut journal, &records[..invalid_index]);
        let before_cursor = open_cursor(&journal);
        let (before_bytes, before_writes, before_syncs) = {
            let state = sink.0.borrow();
            (state.bytes.clone(), state.write_calls, state.sync_calls)
        };
        let failure = journal.append(&records[invalid_index]).unwrap_err();
        assert_eq!(failure.stage, JournalFailureStage::Validate, "{name}");
        assert_eq!(failure.progress, JournalProgress::NoWrite, "{name}");
        assert_eq!(open_cursor(&journal), before_cursor, "{name}");
        {
            let state = sink.0.borrow();
            assert_eq!(state.bytes, before_bytes, "{name}");
            assert_eq!(state.write_calls, before_writes, "{name}");
            assert_eq!(state.sync_calls, before_syncs, "{name}");
        }
        assert_eq!(
            decode_journal(&framed_records(&records)).unwrap_err(),
            "guardian journal phase is invalid: guardian journal phase is out of lifecycle order",
            "{name}"
        );
    }
}

#[test]
fn record_bound_failure_is_prewrite_and_strict_reader_rejects_one_past() {
    let (mut journal, sink) = scripted_journal();
    journal.state = JournalWriteState::Open(JournalCursor {
        state: JournalState::Started,
        records: MAX_JOURNAL_RECORDS,
        last_phase: None,
        admission: HelperAdmission::NotRequested,
    });
    let before_cursor = open_cursor(&journal);
    let failure = journal
        .append(&JournalRecord::Phase(FixturePhase::RunnerStartup))
        .unwrap_err();
    assert_eq!(failure.stage, JournalFailureStage::Validate);
    assert_eq!(failure.cause.class, FixtureFailureClass::Persistence);
    assert_eq!(open_cursor(&journal), before_cursor);
    let state = sink.0.borrow();
    assert_eq!(state.write_calls, 0);
    assert_eq!(state.sync_calls, 0);
    drop(state);

    let too_many_count = MAX_JOURNAL_RECORDS as usize + 1;
    let too_many_records = std::iter::once(JournalRecord::Started(identity()))
        .chain(std::iter::repeat_n(
            JournalRecord::Phase(FixturePhase::RunnerStartup),
            too_many_count - 1,
        ))
        .collect::<Vec<_>>();
    assert_eq!(
        decode_journal(&framed_records(&too_many_records)).unwrap_err(),
        format!(
            "guardian journal has {too_many_count} records, expected 3..={MAX_JOURNAL_RECORDS}"
        )
    );
}

#[test]
fn failed_before_rescue_uses_abort_without_erasing_received_observation() {
    let (mut journal, sink) = scripted_journal();
    append_records(&mut journal, &[
        JournalRecord::Started(identity()),
        JournalRecord::Phase(FixturePhase::Running),
    ]);
    let actual_observation = before_rescue();
    sink.write_action(WriteAction::Fail(
        ErrorKind::Other,
        "scripted BeforeRescue failure",
    ));
    let failure = journal
        .append(&JournalRecord::BeforeRescue(actual_observation.clone()))
        .unwrap_err()
        .to_fixture_failure();

    assert_eq!(
        runner_acknowledgment(true, journal.before_rescue_committed()),
        CONTROLLER_ABORT
    );
    assert_eq!(actual_observation.observation.verdict, CaseVerdict::Passed);
    assert!(failure.detail.contains("BeforeRescue"));
    let state = sink.0.borrow();
    assert_eq!(state.sync_calls, 2);
    drop(state);

    let mut terminal = terminal_report();
    terminal.runner = WaitResult::Reaped(Some(ObservedExit::Code(17)));
    terminal.cgroup_pids = vec![7001, 7008];
    let outcome = append_terminal_record(&mut journal, &mut terminal, &mut Some(failure));
    assert!(matches!(outcome, JournalOutcome::Failed { .. }));
    assert_eq!(
        terminal.runner,
        WaitResult::Reaped(Some(ObservedExit::Code(17)))
    );
    assert_eq!(terminal.cgroup_pids, [7001, 7008]);
    assert!(terminal.failure.is_some());
    let completion = GuardianCompletion {
        run_id: identity().run_id,
        journal: outcome,
        terminal: TerminalDelivery::Report(terminal.clone()),
    };
    let completion_bytes = prepare_completion_frame(&completion).unwrap();
    let frame = decode_encoded_frames(&completion_bytes).unwrap();
    let decoded = decode_guardian_completion(&frame[0].payload, "run-23", 7001).unwrap();
    assert_eq!(decoded.terminal, TerminalDelivery::Report(terminal));
    assert!(matches!(decoded.journal, JournalOutcome::Failed { .. }));
}

#[test]
fn terminal_append_failure_refreshes_socket_error_and_seals_delivery_record_path() {
    let (mut journal, sink) = scripted_journal();
    append_records(&mut journal, &[
        JournalRecord::Started(identity()),
        JournalRecord::BeforeRescue(before_rescue()),
    ]);
    let mut primary = Some(FixtureFailure::new(
        FixturePhase::Running,
        FixtureFailureClass::Protocol,
        "runner supplied an invalid frame",
    ));
    let mut report = terminal_report();
    report.cgroup_pids = vec![7001, 7004];
    sink.write_action(WriteAction::Fail(
        ErrorKind::Other,
        "scripted Terminal write failure",
    ));

    let outcome = append_terminal_record(&mut journal, &mut report, &mut primary);

    assert!(matches!(outcome, JournalOutcome::Failed { .. }));
    assert_eq!(report.cgroup_pids, [7001, 7004]);
    assert_eq!(
        report.failure.as_ref().unwrap().phase,
        FixturePhase::Running
    );
    assert!(
        report
            .failure
            .as_ref()
            .unwrap()
            .detail
            .contains("Terminal append failed")
    );
    let before_calls = {
        let state = sink.0.borrow();
        (state.write_calls, state.sync_calls)
    };
    append_delivery_failure(
        &mut journal,
        FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Transport,
            "controller stream failed",
        ),
        &mut primary,
    );
    let state = sink.0.borrow();
    assert_eq!((state.write_calls, state.sync_calls), before_calls);
    assert!(matches!(journal.state, JournalWriteState::Failed { .. }));
}

#[test]
fn terminal_commit_then_delivery_failure_appends_delivery_record_only_while_open() {
    let records = [
        JournalRecord::Started(identity()),
        JournalRecord::BeforeRescue(before_rescue()),
        JournalRecord::Terminal(terminal_report()),
    ];
    let (mut journal, sink) = scripted_journal();
    append_records(&mut journal, &records);
    let delivery_failure = FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::Transport,
        "controller stream reset after terminal frame",
    );
    let mut primary = None;
    append_delivery_failure(&mut journal, delivery_failure.clone(), &mut primary);
    let decoded = decode_journal(&sink.0.borrow().bytes).unwrap();
    assert_eq!(decoded.terminal, terminal_report());
    assert_eq!(decoded.delivery_failure, Some(delivery_failure));
    assert_eq!(primary.unwrap().class, FixtureFailureClass::Transport);

    let (mut failed_journal, failed_sink) = scripted_journal();
    append_records(&mut failed_journal, &records);
    failed_sink.write_action(WriteAction::Accept(7));
    failed_sink.write_action(WriteAction::Fail(
        ErrorKind::Other,
        "scripted DeliveryFailed partial write",
    ));
    let mut primary = None;
    append_delivery_failure(
        &mut failed_journal,
        FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Transport,
            "controller stream reset",
        ),
        &mut primary,
    );
    let failure = first_append_failure(&failed_journal).clone();
    assert_eq!(failure.record, JournalRecordKind::DeliveryFailed);
    assert!(matches!(failure.progress, JournalProgress::Partial {
        written: 7,
        ..
    }));
    assert_eq!(
        primary.as_ref().unwrap().class,
        FixtureFailureClass::Transport
    );
    assert!(primary.as_ref().unwrap().detail.contains("DeliveryFailed"));
    let before = {
        let state = failed_sink.0.borrow();
        (state.write_calls, state.sync_calls)
    };
    assert_eq!(
        failed_journal.append(&JournalRecord::Phase(FixturePhase::Rescue)),
        Err(failure)
    );
    let state = failed_sink.0.borrow();
    assert_eq!((state.write_calls, state.sync_calls), before);

    let (mut sync_failed_journal, sync_failed_sink) = scripted_journal();
    append_records(&mut sync_failed_journal, &records);
    sync_failed_sink.sync_action(SyncAction::Fail(
        ErrorKind::Other,
        "scripted DeliveryFailed sync failure",
    ));
    let mut sync_failure_primary = None;
    append_delivery_failure(
        &mut sync_failed_journal,
        FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Transport,
            "controller stream reset before completion",
        ),
        &mut sync_failure_primary,
    );
    let sync_failure = first_append_failure(&sync_failed_journal).clone();
    assert_eq!(sync_failure.record, JournalRecordKind::DeliveryFailed);
    assert_eq!(sync_failure.stage, JournalFailureStage::Sync);
    assert!(matches!(
        sync_failure.progress,
        JournalProgress::FullUnsynced { .. }
    ));
    assert_eq!(
        sync_failure_primary.as_ref().unwrap().class,
        FixtureFailureClass::Transport
    );
    assert!(
        sync_failure_primary
            .as_ref()
            .unwrap()
            .detail
            .contains("DeliveryFailed append failed at Sync")
    );
    assert!(decode_journal(&sync_failed_sink.0.borrow().bytes).is_ok());
    let before = {
        let state = sync_failed_sink.0.borrow();
        (state.write_calls, state.sync_calls)
    };
    assert_eq!(
        sync_failed_journal.append(&JournalRecord::Phase(FixturePhase::Rescue)),
        Err(sync_failure)
    );
    let state = sync_failed_sink.0.borrow();
    assert_eq!((state.write_calls, state.sync_calls), before);
}
