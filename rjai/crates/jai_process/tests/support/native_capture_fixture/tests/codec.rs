use super::*;

fn helper_info(pid: u32, mode: HelperMode, descendant: Option<u32>) -> HelperInfo {
    let closed = mode == HelperMode::WaitWithClosedStdin;
    fixture_helper_info(
        pid,
        mode,
        RunnerChildOwner::NativeChild,
        HelperMetadata {
            streams: StreamCapabilities {
                stdin: if closed {
                    StreamCapability::NonPipe
                } else {
                    StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap())
                },
                stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
                stderr: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
            },
            stdin_pipe_released: closed,
        },
        descendant,
    )
}

fn valid_child_observation() -> RunnerObservation {
    let helper = helper_info(71, HelperMode::WaitWithoutReading, None);
    RunnerObservation::from_parts(
        CaseVerdict::Passed,
        ObservationOperation::Drop,
        "",
        Some(ChildObservation {
            admission: helper.installed_admission(),
            helper_settlement: ChildSettlement::Unsettled(Availability::NotWaitable),
            descendant_settlement: ChildSettlement::Absent,
        }),
    )
}

#[test]
fn absent_helper_encodes_only_the_option_tag() {
    let observation = RunnerObservation::no_child(true, "");
    let bytes = encode_observation(&observation).unwrap();
    assert_eq!(bytes, [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(decode_observation(&bytes).unwrap(), observation);
}

#[test]
fn absent_helper_rejects_a_trailing_field() {
    let mut bytes = encode_observation(&RunnerObservation::no_child(true, "")).unwrap();
    bytes.extend_from_slice(&0_u32.to_le_bytes());
    assert_eq!(
        decode_observation(&bytes).unwrap_err(),
        format!("fixture frame has {} trailing bytes", 4)
    );
}

#[test]
fn stream_probe_failure_keeps_the_operation_and_os_error_detail() {
    let failure = FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Io,
        "inspect helper stdin descriptor: Bad file descriptor (os error 9)",
    );
    let mut encoder = Encoder::default();
    encode_failure(&mut encoder, &failure).unwrap();
    assert_eq!(
        decode_failure(&mut Decoder::new(&encoder.0)).unwrap(),
        failure
    );
}

#[test]
fn pipe_capacity_query_errno_is_not_reported_as_nonpipe() {
    use std::os::fd::AsRawFd;

    let stat_failure =
        stream_capability_from_stat(Err(rustix::io::Errno::BADF), "stdin", || Ok(4096))
            .unwrap_err();
    assert_eq!(stat_failure.class, FixtureFailureClass::Io);
    assert!(
        stat_failure
            .detail
            .starts_with("inspect helper stdin descriptor:")
    );
    assert!(stat_failure.detail.contains("os error"));

    let null = File::open("/dev/null").unwrap();
    assert_eq!(
        stream_capability(&null, "stdin").unwrap(),
        StreamCapability::NonPipe
    );

    let (pipe_read, _pipe_write) = rustix::pipe::pipe().unwrap();
    let path = format!("/proc/self/fd/{}", pipe_read.as_raw_fd());
    let path_fd = rustix::fs::open(
        path,
        rustix::fs::OFlags::PATH | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .unwrap();
    let failure = stream_capability(&path_fd, "stdin").unwrap_err();
    assert_eq!(failure.phase, FixturePhase::HelperStartup);
    assert_eq!(failure.class, FixtureFailureClass::Io);
    assert!(
        failure
            .detail
            .starts_with("read helper stdin pipe capacity:")
    );
    assert!(failure.detail.contains("os error"));
}

#[test]
fn present_helper_preserves_each_optional_field() {
    let helper = helper_info(41, HelperMode::WaitWithDescendant, Some(43));
    let observation = RunnerObservation {
        diagnostics: ObservationDiagnostics::default(),
        verdict: CaseVerdict::Failed,
        operation: ObservationOperation::Stdin,
        detail: "stdin write failed".to_owned(),
        child: Some(ChildObservation {
            admission: helper.installed_admission(),
            helper_settlement: ChildSettlement::Unsettled(Availability::NotWaitable),
            descendant_settlement: ChildSettlement::Unsettled(Availability::Alive),
        }),
        native_child_failure: None,
    };
    let bytes = encode_observation(&observation).unwrap();
    assert_eq!(&bytes[..5], &[1, 4, 18, 0, b's']);
    assert_eq!(&bytes[22..33], &[1, 41, 0, 0, 0, 41, 0, 0, 0, 8, 0]);
    assert_eq!(&bytes[33..42], &[3, 43, 0, 0, 0, 41, 0, 0, 0]);
    assert_eq!(&bytes[42..60], &[
        1, 1, 0, 16, 0, 0, 1, 0, 32, 0, 0, 1, 0, 16, 0, 0, 0, 0
    ]);
    assert_eq!(&bytes[60..66], &[2, 1, 2, 2, 0, 0]);
    assert_eq!(decode_observation(&bytes).unwrap(), observation);
}

#[test]
fn absent_descendant_and_exit_remain_absent() {
    let helper = helper_info(51, HelperMode::WaitWithoutReading, None);
    let observation = RunnerObservation {
        diagnostics: ObservationDiagnostics::default(),
        verdict: CaseVerdict::Passed,
        operation: ObservationOperation::Drop,
        detail: "drop before capture".to_owned(),
        child: Some(ChildObservation {
            admission: helper.installed_admission(),
            helper_settlement: ChildSettlement::Unsettled(Availability::NotWaitable),
            descendant_settlement: ChildSettlement::Absent,
        }),
        native_child_failure: None,
    };
    assert_eq!(
        decode_observation(&encode_observation(&observation).unwrap()).unwrap(),
        observation
    );
}

#[test]
fn native_child_failure_facts_roundtrip_as_typed_primary_and_cleanup() {
    let mut observation = RunnerObservation::no_child(false, "display is diagnostic only");
    observation.operation = ObservationOperation::Stdin;
    observation.native_child_failure = Some(NativeChildFailureFacts {
        primary: super::super::NativeChildFailureDetailFacts {
            operation: super::super::NativeChildOperation::Stdin,
            label: "stdin-case".to_owned(),
            cause: super::super::NativeChildCauseFacts::TimedOut {
                duration: Duration::from_millis(250),
            },
        },
        cleanup: vec![
            super::super::NativeChildFailureDetailFacts {
                operation: super::super::NativeChildOperation::Observe,
                label: "cleanup-one".to_owned(),
                cause: super::super::NativeChildCauseFacts::Io {
                    error_kind: super::super::NativeChildIoErrorKindFacts::BrokenPipe,
                },
            },
            super::super::NativeChildFailureDetailFacts {
                operation: super::super::NativeChildOperation::Observe,
                label: "cleanup-two".to_owned(),
                cause: super::super::NativeChildCauseFacts::OutputLimitExceeded {
                    stream: super::super::NativeChildStream::Stderr,
                    limit: 8193,
                },
            },
        ],
    });
    assert_eq!(
        decode_observation(&encode_observation(&observation).unwrap()).unwrap(),
        observation
    );
}

#[test]
fn present_helper_rejects_mode_zero_independently_of_absence_encoding() {
    let helper = helper_info(61, HelperMode::WaitWithoutReading, None);
    let mut bytes = encode_helper(&helper).unwrap();
    bytes[8] = 0;
    assert_eq!(
        decode_helper(&bytes).unwrap_err(),
        "invalid fixture helper mode 0"
    );
}

#[test]
fn helper_pid_and_descendant_presence_tags_are_validated() {
    let helper = helper_info(81, HelperMode::WaitWithoutReading, None);
    let mut invalid_pid = encode_helper(&helper).unwrap();
    invalid_pid[..4].copy_from_slice(&0_u32.to_le_bytes());
    assert_eq!(
        decode_helper(&invalid_pid).unwrap_err(),
        "fixture PID must be positive"
    );

    let mut invalid_descendant_presence = encode_helper(&helper).unwrap();
    invalid_descendant_presence[26] = 2;
    assert_eq!(
        decode_helper(&invalid_descendant_presence).unwrap_err(),
        "invalid fixture boolean 2"
    );
}

#[test]
fn observation_settlement_and_availability_tags_are_validated() {
    let mut invalid_waitability = encode_observation(&valid_child_observation()).unwrap();
    invalid_waitability[35] = 255;
    assert_eq!(
        decode_observation(&invalid_waitability).unwrap_err(),
        "invalid fixture availability code 255"
    );

    let mut invalid_descendant_presence = encode_observation(&valid_child_observation()).unwrap();
    invalid_descendant_presence[36] = 255;
    assert_eq!(
        decode_observation(&invalid_descendant_presence).unwrap_err(),
        "invalid child settlement tag"
    );

    let mut invalid_exit = encode_observation(&valid_child_observation()).unwrap();
    invalid_exit[34] = 255;
    assert_eq!(
        decode_observation(&invalid_exit).unwrap_err(),
        "invalid child settlement tag"
    );
}

#[test]
fn fixture_frame_size_accepts_the_limit_and_rejects_one_past() {
    let maximum = Frame {
        kind: RUNNER_OBSERVATION,
        payload: vec![0; 2048],
    };
    assert_eq!(encode_frame(&maximum).unwrap().len(), 2055);

    let oversized = Frame {
        kind: RUNNER_OBSERVATION,
        payload: vec![0; 2049],
    };
    assert_eq!(
        encode_frame(&oversized).unwrap_err(),
        "fixture frame too large: 2049 bytes"
    );

    let mut oversized_header = FRAME_MAGIC.to_vec();
    oversized_header.push(RUNNER_OBSERVATION);
    oversized_header.extend_from_slice(&2049_u16.to_le_bytes());
    assert_eq!(
        decode_encoded_frames(&oversized_header).unwrap_err(),
        "fixture report frame exceeds 2048 bytes"
    );
}

#[test]
fn nonblocking_transfer_preserves_a_prefix_across_interrupt_and_readiness() {
    let mut progress = TransferProgress::new(5);
    assert_eq!(
        progress
            .record(Ok(2), "read fixture frame", "unexpected eof")
            .unwrap(),
        TransferStep::Progress
    );
    assert_eq!(progress.offset, 2);
    assert_eq!(
        progress
            .record(
                Err(io::ErrorKind::Interrupted.into()),
                "read fixture frame",
                "unexpected eof"
            )
            .unwrap(),
        TransferStep::Interrupted
    );
    assert_eq!(progress.offset, 2);
    assert_eq!(
        progress
            .record(
                Err(io::ErrorKind::WouldBlock.into()),
                "read fixture frame",
                "unexpected eof"
            )
            .unwrap(),
        TransferStep::WouldBlock
    );
    assert_eq!(progress.offset, 2);
    assert!(poll_ready(PollFlags::IN, PollFlags::IN).unwrap());
    assert!(!poll_ready(PollFlags::OUT, PollFlags::IN).unwrap());
    assert!(poll_ready(PollFlags::HUP, PollFlags::IN).unwrap());
    assert!(poll_ready(PollFlags::ERR, PollFlags::OUT).unwrap());
    assert_eq!(
        poll_ready(PollFlags::NVAL, PollFlags::IN).unwrap_err(),
        "fixture control descriptor became invalid"
    );
    assert_eq!(
        progress
            .record(Ok(3), "read fixture frame", "unexpected eof")
            .unwrap(),
        TransferStep::Progress
    );
    assert!(progress.is_complete());
}

#[test]
fn nonblocking_poll_deadline_rounds_up_and_stops_at_zero() {
    assert_eq!(
        poll_timeout_millis(Duration::ZERO).unwrap_err(),
        "fixture control deadline expired"
    );
    assert_eq!(poll_timeout_millis(Duration::from_nanos(1)).unwrap(), 1);
    assert_eq!(poll_timeout_millis(Duration::from_millis(1)).unwrap(), 1);
    assert_eq!(
        poll_timeout_millis(Duration::from_millis(i32::MAX as u64 + 1)).unwrap(),
        i32::MAX
    );
}

#[test]
fn malformed_option_tags_and_truncated_helper_fields_fail() {
    let mut absent = encode_observation(&RunnerObservation::no_child(true, "")).unwrap();
    absent[4] = 2;
    assert_eq!(
        decode_observation(&absent).unwrap_err(),
        "invalid fixture boolean 2"
    );

    let mut truncated = encode_observation(&RunnerObservation {
        diagnostics: ObservationDiagnostics::default(),
        verdict: CaseVerdict::Passed,
        operation: ObservationOperation::Drop,
        detail: String::new(),
        child: Some(ChildObservation {
            admission: helper_info(71, HelperMode::WaitWithoutReading, None).installed_admission(),
            helper_settlement: ChildSettlement::Unsettled(Availability::NotWaitable),
            descendant_settlement: ChildSettlement::Absent,
        }),
        native_child_failure: None,
    })
    .unwrap();
    truncated.truncate(truncated.len() - 1);
    assert_eq!(
        decode_observation(&truncated).unwrap_err(),
        "truncated fixture frame"
    );
}

#[test]
fn observation_truncation_at_each_field_boundary_is_rejected() {
    let bytes = encode_observation(&valid_child_observation()).unwrap();
    assert_eq!(bytes.len(), 45);
    let boundaries = [
        ("verdict", 0),
        ("operation", 1),
        ("string length low byte", 2),
        ("string length high byte", 3),
        ("child option", 4),
        ("helper pid byte 1", 5),
        ("helper pid byte 2", 6),
        ("helper pid byte 3", 7),
        ("helper pid byte 4", 8),
        ("helper pgid byte 1", 9),
        ("helper pgid byte 2", 10),
        ("helper pgid byte 3", 11),
        ("helper pgid byte 4", 12),
        ("helper mode", 13),
        ("runner child owner", 14),
        ("descendant admission", 15),
        ("metadata option", 16),
        ("stdin capability", 17),
        ("stdin capacity byte 1", 18),
        ("stdin capacity byte 2", 19),
        ("stdin capacity byte 3", 20),
        ("stdin capacity byte 4", 21),
        ("stdout capability", 22),
        ("stdout capacity byte 1", 23),
        ("stdout capacity byte 2", 24),
        ("stdout capacity byte 3", 25),
        ("stdout capacity byte 4", 26),
        ("stderr capability", 27),
        ("stderr capacity byte 1", 28),
        ("stderr capacity byte 2", 29),
        ("stderr capacity byte 3", 30),
        ("stderr capacity byte 4", 31),
        ("stdin release state", 32),
        ("startup failure option", 33),
        ("helper settlement tag", 34),
        ("helper availability tag", 35),
        ("descendant settlement tag", 36),
        ("custody diagnostics option", 37),
        ("process diagnostic option", 38),
        ("private evidence count byte 1", 39),
        ("private evidence count byte 2", 40),
        ("private evidence count byte 3", 41),
        ("private evidence count byte 4", 42),
        ("startup failure option", 43),
        ("native child failure option", 44),
    ];
    for (field, length) in boundaries {
        assert_eq!(
            decode_observation(&bytes[..length]).unwrap_err(),
            "truncated fixture frame",
            "truncation at {field}"
        );
    }
}

#[test]
fn fixture_frame_header_and_payload_truncation_are_rejected() {
    let frame = encode_frame(&Frame {
        kind: RUNNER_OBSERVATION,
        payload: [0x12, 0x34, 0x56].to_vec(),
    })
    .unwrap();
    for length in [1, 2, 3, 4, 5, 6] {
        assert_eq!(
            decode_encoded_frames(&frame[..length]).unwrap_err(),
            "truncated fixture report header",
            "header truncated at {length}"
        );
    }
    for length in [7, 8, 9] {
        assert_eq!(
            decode_encoded_frames(&frame[..length]).unwrap_err(),
            "truncated fixture report payload",
            "payload truncated at {length}"
        );
    }
}

#[test]
fn process_pid_lists_reject_zero_and_the_one_past_bound() {
    assert_eq!(
        encode_pids(&mut Encoder::default(), &[0]).unwrap_err(),
        "fixture cgroup contains PID 0"
    );
    assert_eq!(
        decode_pids(&mut Decoder::new(&[1, 0, 0, 0, 0])).unwrap_err(),
        "fixture cgroup contains PID 0"
    );
    assert_eq!(
        encode_pids(&mut Encoder::default(), &[1; 65]).unwrap_err(),
        "fixture cgroup has too many processes: 65"
    );
    assert_eq!(
        decode_pids(&mut Decoder::new(&[65])).unwrap_err(),
        "fixture process count exceeds bound: 65"
    );
}

#[test]
fn expired_frame_deadline_is_a_typed_deadline_failure() {
    let failure =
        ensure_deadline(Instant::now(), FixturePhase::Running, "read fixture frame").unwrap_err();
    assert_eq!(failure.phase, FixturePhase::Running);
    assert_eq!(failure.class, FixtureFailureClass::Deadline);
}

#[test]
fn controller_loss_keeps_its_first_failure() {
    let mut controller = ControllerLink::default();
    let first = controller.lose(FixturePhase::Running, "peer closed");
    let repeated = controller.lose(FixturePhase::Terminal, "later socket error");
    assert_eq!(first.class, FixtureFailureClass::Transport);
    assert_eq!(repeated.detail, first.detail);
    assert_eq!(controller.failure.as_deref(), Some("peer closed"));
    assert!(controller.stream.is_none());
}

#[test]
fn cgroup_paths_stay_inside_the_authenticated_user_slice() {
    assert_eq!(
        cgroup_path("/user.slice/user-1000.slice/user@1000.service/app.slice/jai-test.service")
            .unwrap(),
        PathBuf::from(
            "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/jai-test.service"
        )
    );
    for invalid in [
        "user.slice/user-1000.slice/app.slice/jai-test.service",
        "/system.slice/jai-test.service",
        "/user.slice/../system.slice/jai-test.service",
    ] {
        assert!(cgroup_path(invalid).is_err(), "{invalid}");
    }
}

fn journal_identity() -> FixtureIdentity {
    FixtureIdentity {
        run_id: "run-7001-42".to_owned(),
        case: "drop-omission".to_owned(),
        unit: "jai-native-capture-7001-42.service".to_owned(),
        root: "/tmp/native-capture-7001-42".to_owned(),
        executable: "/tmp/native-capture-test".to_owned(),
        entry: "native_capture_fixture_process".to_owned(),
    }
}

fn journal_authority() -> ServiceAuthority {
    ServiceAuthority {
            unit: "jai-native-capture-7001-42.service".to_owned(),
            unit_path:
                "/org/freedesktop/systemd1/unit/jai_2dnative_2dcapture_2d7001_2d42_2eservice"
                    .to_owned(),
            manager_owner: ":1.42".to_owned(),
            invocation_id: vec![0x2a; 16],
            control_group:
                "/user.slice/user-1000.slice/user@1000.service/app.slice/jai-native-capture-7001-42.service"
                    .to_owned(),
            main_pid: 7001,
        }
}

fn failed_helper_observation() -> RunnerObservation {
    let helper = fixture_helper_info(
        7002,
        HelperMode::WaitWithDescendant,
        RunnerChildOwner::RawControl,
        HelperMetadata {
            streams: StreamCapabilities {
                stdin: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
                stderr: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
            },
            stdin_pipe_released: false,
        },
        Some(7003),
    );
    RunnerObservation::from_parts(
        CaseVerdict::Failed,
        ObservationOperation::DropOmission,
        "helper was alive before guardian rescue",
        Some(ChildObservation {
            admission: helper.installed_admission(),
            helper_settlement: ChildSettlement::Unsettled(Availability::Alive),
            descendant_settlement: ChildSettlement::Unsettled(Availability::Alive),
        }),
    )
}

fn terminal_report() -> TerminalReport {
    TerminalReport {
        phase: FixturePhase::Terminal,
        failure: None,
        guardian_pid: 7001,
        runner: WaitResult::Reaped(Some(ObservedExit::Code(0))),
        helper: ChildSettlement::GuardianConsumed(capture_custody::GroupExit {
            pid: 7002,
            code: 1,
            status: 0,
        }),
        descendant: ChildSettlement::GuardianConsumed(capture_custody::GroupExit {
            pid: 7003,
            code: 1,
            status: 0,
        }),
        all_children: ChildSetResult::Echild,
        cgroup_pids: vec![7001],
        cgroup_error: None,
    }
}

fn complete_journal_records(observation: RunnerObservation) -> Vec<JournalRecord> {
    let admission = observation
        .child
        .as_ref()
        .map_or(HelperAdmission::NotRequested, |child| {
            HelperAdmission::Installed(child.admission.clone())
        });
    let before = BeforeRescueReport {
        observation,
        authority: Some(journal_authority()),
        admission: admission.clone(),
        cgroup_pids: vec![7001, 7002, 7003],
        cgroup_error: None,
    };
    let mut records = vec![
        JournalRecord::Started(journal_identity()),
        JournalRecord::Phase(FixturePhase::RunnerStartup),
        JournalRecord::Phase(FixturePhase::HelperStartup),
    ];
    records.extend(journal_admission_records(&admission));
    records.push(JournalRecord::Phase(FixturePhase::Running));
    records.push(JournalRecord::BeforeRescue(before));
    records.push(JournalRecord::Phase(FixturePhase::Rescue));
    records.push(JournalRecord::Terminal(terminal_report()));
    records
}

fn framed_journal(records: &[JournalRecord]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for record in records {
        let frame = encode_journal_record(record).expect("encode chosen journal record");
        bytes.extend(encode_frame(&frame).expect("frame chosen journal record"));
    }
    bytes
}

#[test]
fn observed_failure_survives_successful_independent_reaping() {
    let observation = failed_helper_observation();
    let records = complete_journal_records(observation.clone());
    let journal = decode_journal(&framed_journal(&records)).unwrap();
    assert_eq!(journal.before_rescue.observation, observation);
    assert_eq!(journal.before_rescue.authority, Some(journal_authority()));
    assert_eq!(journal.terminal, terminal_report());
    assert!(journal.terminal.rescue_complete());
}

#[test]
fn journal_requires_a_terminal_record_after_before_rescue() {
    let mut records = complete_journal_records(failed_helper_observation());
    records.pop();
    assert_eq!(
        decode_journal(&framed_journal(&records)).unwrap_err(),
        "guardian journal is missing Terminal"
    );
}

#[test]
fn journal_rejects_duplicate_terminal_records() {
    let mut records = complete_journal_records(failed_helper_observation());
    records.push(JournalRecord::Terminal(terminal_report()));
    assert_eq!(
        decode_journal(&framed_journal(&records)).unwrap_err(),
        "guardian journal record violates its lifecycle"
    );
}

#[test]
fn journal_rejects_terminal_before_observation() {
    let identity = JournalRecord::Started(journal_identity());
    let terminal = JournalRecord::Terminal(terminal_report());
    let before_rescue = JournalRecord::BeforeRescue(BeforeRescueReport {
        observation: failed_helper_observation(),
        authority: Some(journal_authority()),
        admission: HelperAdmission::Installed(failed_helper_observation().child.unwrap().admission),
        cgroup_pids: vec![7001, 7002, 7003],
        cgroup_error: None,
    });
    assert_eq!(
        decode_journal(&framed_journal(&[identity, terminal, before_rescue])).unwrap_err(),
        "guardian journal record violates its lifecycle"
    );
}

#[test]
fn journal_rejects_wrong_identity_and_phase_order() {
    let records = complete_journal_records(failed_helper_observation());
    let bytes = framed_journal(&records);
    let mut wrong_identity = journal_identity();
    wrong_identity.run_id = "another-run".to_owned();
    assert_eq!(
        decode_journal_for_identity(&bytes, &wrong_identity).unwrap_err(),
        "guardian journal identity differs from the admitted request"
    );

    let mut rescue_before_observation = complete_journal_records(failed_helper_observation());
    rescue_before_observation.insert(1, JournalRecord::Phase(FixturePhase::Rescue));
    assert_eq!(
        decode_journal(&framed_journal(&rescue_before_observation)).unwrap_err(),
        "guardian journal phase is invalid: guardian journal phase is out of lifecycle order"
    );

    let mut phase_regression = complete_journal_records(failed_helper_observation());
    phase_regression.insert(1, JournalRecord::Phase(FixturePhase::Running));
    phase_regression.insert(2, JournalRecord::Phase(FixturePhase::HelperStartup));
    assert_eq!(
        decode_journal(&framed_journal(&phase_regression)).unwrap_err(),
        "guardian journal phase is invalid: guardian journal phase is out of lifecycle order"
    );
}

#[test]
fn truncated_terminal_frame_is_not_a_completed_journal() {
    let records = complete_journal_records(failed_helper_observation());
    let mut bytes = framed_journal(&records);
    bytes.pop();
    assert_eq!(
        decode_journal(&bytes).unwrap_err(),
        "truncated fixture report payload"
    );
}

#[test]
fn delivery_failure_does_not_replace_the_terminal_record() {
    let mut records = complete_journal_records(failed_helper_observation());
    let terminal = terminal_report();
    records.push(JournalRecord::DeliveryFailed(FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::Transport,
        "controller stream closed after terminal persistence",
    )));
    let journal = decode_journal(&framed_journal(&records)).unwrap();
    assert_eq!(journal.terminal, terminal);
    assert_eq!(
        journal.delivery_failure,
        Some(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Transport,
            "controller stream closed after terminal persistence",
        ))
    );
}

#[test]
fn secondary_error_preserves_storage_reserved_for_a_consuming_wait() {
    let mut primary = FixtureFailure::new(
        FixturePhase::HelperStartup,
        FixtureFailureClass::Persistence,
        "enrollment sync failed",
    );
    primary.private_evidence.try_reserve(2).unwrap();
    let mut retained = Some(primary);
    append_fixture_failure(
        &mut retained,
        FixtureFailure::new(
            FixturePhase::Rescue,
            FixtureFailureClass::Reap,
            "later cleanup error without wait evidence",
        ),
        "cleanup",
    );
    let retained = retained.as_mut().unwrap();
    assert!(retained.private_evidence.capacity() >= 2);
    retained
        .private_evidence
        .push(capture_custody::PrivateChildEvidence::GuardianWait(
            capture_custody::GroupExit {
                pid: 7017,
                code: 2,
                status: 9,
            },
        ));
    assert_eq!(retained.class, FixtureFailureClass::Persistence);
    assert!(retained.detail.starts_with("enrollment sync failed; "));
    assert_eq!(retained.private_evidence.len(), 1);
}

#[test]
fn failure_append_keeps_the_initiating_phase_class_and_detail_first() {
    let mut failure = FixtureFailure::new(
        FixturePhase::Running,
        FixtureFailureClass::Protocol,
        "invalid runner frame",
    );
    failure.append("runner cleanup failed");
    assert_eq!(failure.phase, FixturePhase::Running);
    assert_eq!(failure.class, FixtureFailureClass::Protocol);
    assert_eq!(
        failure.detail,
        "invalid runner frame; runner cleanup failed"
    );
}

#[test]
fn observation_accessors_preserve_optional_child_facts() {
    let observation = failed_helper_observation();
    assert!(!observation.passed());
    assert_eq!(
        observation.helper_settlement(),
        Some(&ChildSettlement::Unsettled(Availability::Alive))
    );
    assert_eq!(
        observation.descendant_settlement(),
        Some(&ChildSettlement::Unsettled(Availability::Alive))
    );
    assert_eq!(observation.exit_code(), None);
    assert_eq!(
        observation
            .helper()
            .unwrap()
            .identity
            .process
            .pid
            .as_raw_nonzero()
            .get() as u32,
        7002
    );
}
