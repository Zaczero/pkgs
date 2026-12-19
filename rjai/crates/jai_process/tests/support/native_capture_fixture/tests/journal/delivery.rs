#[test]
fn compact_completion_is_prepared_before_delivery_and_never_invents_terminal_facts() {
    let mut large_terminal = terminal_report();
    large_terminal.failure = Some(FixtureFailure::new(
        FixturePhase::Running,
        FixtureFailureClass::Protocol,
        "x".repeat(MAX_FRAME_BYTES + 100),
    ));
    let completion = GuardianCompletion {
        run_id: identity().run_id,
        journal: JournalOutcome::TerminalCommitted,
        terminal: TerminalDelivery::Report(large_terminal),
    };

    let (bytes, preparation_failure) = prepare_completion_delivery(&completion).unwrap();

    assert!(preparation_failure.is_some());
    assert!(!bytes.is_empty());
    let frame = decode_encoded_frames(&bytes).unwrap();
    assert_eq!(frame.len(), 1);
    assert_eq!(frame[0].kind, GUARDIAN_FINISHED);
    let compact = decode_guardian_completion(&frame[0].payload, "run-23", 7001).unwrap();
    assert_eq!(compact.journal, JournalOutcome::TerminalCommitted);
    assert_eq!(compact.terminal, TerminalDelivery::Unavailable {
        guardian_pid: 7001,
        primary_phase: FixturePhase::Running,
        primary_class: FixtureFailureClass::Protocol,
        reason: TerminalUnavailableReason::Encoding,
    });

    let mut impossible_run = completion;
    impossible_run.run_id = "r".repeat(u16::MAX as usize + 1);
    let compact_preparation_failure = prepare_completion_delivery(&impossible_run).unwrap_err();

    let (mut journal, sink) = scripted_journal();
    append_records(&mut journal, &[
        JournalRecord::Started(identity()),
        JournalRecord::BeforeRescue(before_rescue()),
        JournalRecord::Terminal(terminal_report()),
    ]);
    let mut primary = None;
    append_delivery_failure(&mut journal, compact_preparation_failure, &mut primary);
    let decoded = decode_journal(&sink.0.borrow().bytes).unwrap();
    assert!(decoded.delivery_failure.is_some());
    assert!(primary.is_some());
}

#[test]
fn completion_decoder_checks_identity_pid_tags_progress_and_full_consumption() {
    let report = terminal_report();
    let completion = GuardianCompletion {
        run_id: identity().run_id,
        journal: JournalOutcome::TerminalCommitted,
        terminal: TerminalDelivery::Report(report.clone()),
    };
    let valid = encode_completion_payload(&completion).unwrap();
    assert_eq!(
        decode_guardian_completion(&valid, "run-23", 7001).unwrap(),
        completion
    );
    assert!(decode_guardian_completion(&valid, "other-run", 7001).is_err());
    assert!(decode_guardian_completion(&valid, "run-23", 7002).is_err());
    let mut trailing = valid.clone();
    trailing.push(0);
    assert!(decode_guardian_completion(&trailing, "run-23", 7001).is_err());

    for (stage, progress) in [
        (JournalFailureStage::Sync, JournalProgress::NoWrite),
        (
            JournalFailureStage::EncodeRecord,
            JournalProgress::Partial {
                written: 1,
                frame_len: 12,
            },
        ),
        (JournalFailureStage::Write, JournalProgress::Partial {
            written: 12,
            frame_len: 12,
        }),
        (JournalFailureStage::Write, JournalProgress::Partial {
            written: 0,
            frame_len: 12,
        }),
        (JournalFailureStage::Write, JournalProgress::Partial {
            written: 1,
            frame_len: 6,
        }),
        (JournalFailureStage::Write, JournalProgress::Partial {
            written: 1,
            frame_len: MAX_FRAME_BYTES as u32 + 8,
        }),
        (JournalFailureStage::Sync, JournalProgress::FullUnsynced {
            frame_len: 0,
        }),
    ] {
        let mut malformed = Encoder::default();
        malformed.string("run-23").unwrap();
        encode_journal_outcome(&mut malformed, &JournalOutcome::Failed {
            record: JournalRecordKind::Terminal,
            stage,
            progress,
            committed_records: 2,
        });
        malformed.byte(0);
        let terminal_frame =
            encode_frame(&encode_journal_record(&JournalRecord::Terminal(report.clone())).unwrap())
                .unwrap();
        malformed.bytes(&terminal_frame).unwrap();
        assert!(
            decode_guardian_completion(&malformed.0, "run-23", 7001).is_err(),
            "stage={stage:?} progress={progress:?}"
        );
    }

    let mut unknown_outcome = Encoder::default();
    unknown_outcome.string("run-23").unwrap();
    unknown_outcome.byte(9);
    assert!(decode_guardian_completion(&unknown_outcome.0, "run-23", 7001).is_err());

    let mut unknown_record = Encoder::default();
    unknown_record.string("run-23").unwrap();
    unknown_record.byte(1);
    unknown_record.byte(99);
    assert!(decode_guardian_completion(&unknown_record.0, "run-23", 7001).is_err());

    let mut unknown_stage = Encoder::default();
    unknown_stage.string("run-23").unwrap();
    unknown_stage.byte(1);
    unknown_stage.byte(JOURNAL_TERMINAL);
    unknown_stage.byte(99);
    assert!(decode_guardian_completion(&unknown_stage.0, "run-23", 7001).is_err());

    let mut unknown_progress = Encoder::default();
    unknown_progress.string("run-23").unwrap();
    unknown_progress.byte(1);
    unknown_progress.byte(JOURNAL_TERMINAL);
    unknown_progress.byte(JournalFailureStage::Write.code());
    unknown_progress.byte(99);
    assert!(decode_guardian_completion(&unknown_progress.0, "run-23", 7001).is_err());

    let mut too_many_committed = Encoder::default();
    too_many_committed.string("run-23").unwrap();
    too_many_committed.byte(1);
    too_many_committed.byte(JOURNAL_TERMINAL);
    too_many_committed.byte(JournalFailureStage::Write.code());
    too_many_committed.byte(0);
    too_many_committed.byte(13);
    assert!(decode_guardian_completion(&too_many_committed.0, "run-23", 7001).is_err());

    let mut unknown_terminal = Encoder::default();
    unknown_terminal.string("run-23").unwrap();
    unknown_terminal.byte(0);
    unknown_terminal.byte(99);
    assert!(decode_guardian_completion(&unknown_terminal.0, "run-23", 7001).is_err());

    let mut unknown_unavailable_reason = Encoder::default();
    unknown_unavailable_reason.string("run-23").unwrap();
    unknown_unavailable_reason.byte(0);
    unknown_unavailable_reason.byte(1);
    unknown_unavailable_reason.u32(7001);
    unknown_unavailable_reason.byte(fixture_phase_code(FixturePhase::Terminal));
    unknown_unavailable_reason.byte(failure_class_code(FixtureFailureClass::Persistence));
    unknown_unavailable_reason.byte(99);
    assert!(decode_guardian_completion(&unknown_unavailable_reason.0, "run-23", 7001).is_err());

    let mut missing_failure = terminal_report();
    missing_failure.failure = None;
    let mut invalid = Encoder::default();
    invalid.string("run-23").unwrap();
    encode_journal_outcome(&mut invalid, &JournalOutcome::Failed {
        record: JournalRecordKind::Terminal,
        stage: JournalFailureStage::Sync,
        progress: JournalProgress::FullUnsynced { frame_len: 7 },
        committed_records: 2,
    });
    invalid.byte(0);
    let terminal_frame =
        encode_frame(&encode_journal_record(&JournalRecord::Terminal(missing_failure)).unwrap())
            .unwrap();
    invalid.bytes(&terminal_frame).unwrap();
    assert!(decode_guardian_completion(&invalid.0, "run-23", 7001).is_err());

    let mut invalid_phase = terminal_report();
    invalid_phase.phase = FixturePhase::Running;
    let mut invalid = Encoder::default();
    invalid.string("run-23").unwrap();
    encode_journal_outcome(&mut invalid, &JournalOutcome::TerminalCommitted);
    invalid.byte(0);
    let terminal_frame =
        encode_frame(&encode_journal_record(&JournalRecord::Terminal(invalid_phase)).unwrap())
            .unwrap();
    invalid.bytes(&terminal_frame).unwrap();
    assert!(decode_guardian_completion(&invalid.0, "run-23", 7001).is_err());
}
