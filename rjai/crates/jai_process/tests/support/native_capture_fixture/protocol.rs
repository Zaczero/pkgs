use super::*;

#[derive(Debug)]
pub(super) struct Frame {
    pub(super) kind: u8,
    pub(super) payload: Vec<u8>,
}

#[derive(Default)]
pub(super) struct Encoder(pub(super) Vec<u8>);

pub(super) struct Decoder<'a> {
    pub(super) bytes: &'a [u8],
    pub(super) cursor: usize,
}

pub(super) fn encode_journal_record(record: &JournalRecord) -> Result<Frame, String> {
    let mut encoder = Encoder::default();
    let kind = match record {
        JournalRecord::Started(identity) => {
            encode_identity(&mut encoder, identity)?;
            JOURNAL_STARTED
        },
        JournalRecord::Phase(phase) => {
            encoder.byte(fixture_phase_code(*phase));
            JOURNAL_PHASE
        },
        JournalRecord::HelperAdmission(admission) => {
            settlement::encode_helper_admission(&mut encoder, admission)?;
            JOURNAL_HELPER_ADMISSION
        },
        JournalRecord::HelperEnrolled { identity, owner } => {
            settlement::encode_helper_identity(&mut encoder, *identity);
            encoder.byte(settlement::runner_child_owner_code(*owner));
            JOURNAL_HELPER_ENROLLED
        },
        JournalRecord::DescendantEnrolled { helper, descendant } => {
            settlement::encode_helper_identity(&mut encoder, *helper);
            settlement::encode_process_identity(&mut encoder, *descendant);
            JOURNAL_DESCENDANT_ENROLLED
        },
        JournalRecord::BeforeRescue(report) => {
            encode_optional_authority(&mut encoder, report.authority.as_ref())?;
            settlement::encode_helper_admission(&mut encoder, &report.admission)?;
            encoder.bytes(&encode_observation(&report.observation)?)?;
            encode_pids(&mut encoder, &report.cgroup_pids)?;
            encode_optional_string(&mut encoder, report.cgroup_error.as_deref())?;
            JOURNAL_BEFORE_RESCUE
        },
        JournalRecord::Terminal(report) => {
            encoder.byte(fixture_phase_code(report.phase));
            encoder.u32(report.guardian_pid);
            encode_optional_failure(&mut encoder, report.failure.as_ref())?;
            encode_wait_result(&mut encoder, &report.runner)?;
            settlement::encode(&mut encoder, &report.helper)?;
            settlement::encode(&mut encoder, &report.descendant)?;
            encode_child_set(&mut encoder, &report.all_children)?;
            encode_pids(&mut encoder, &report.cgroup_pids)?;
            encode_optional_string(&mut encoder, report.cgroup_error.as_deref())?;
            JOURNAL_TERMINAL
        },
        JournalRecord::DeliveryFailed(failure) => {
            encode_failure(&mut encoder, failure)?;
            JOURNAL_DELIVERY_FAILED
        },
    };
    Ok(Frame {
        kind,
        payload: encoder.0,
    })
}

pub(super) fn encode_journal_outcome(encoder: &mut Encoder, outcome: &JournalOutcome) {
    match outcome {
        JournalOutcome::TerminalCommitted => encoder.byte(0),
        JournalOutcome::Failed {
            record,
            stage,
            progress,
            committed_records,
        } => {
            encoder.byte(1);
            encoder.byte(record.code());
            encoder.byte(stage.code());
            match progress {
                JournalProgress::NoWrite => encoder.byte(0),
                JournalProgress::Partial { written, frame_len } => {
                    encoder.byte(1);
                    encoder.u32(*written);
                    encoder.u32(*frame_len);
                },
                JournalProgress::FullUnsynced { frame_len } => {
                    encoder.byte(2);
                    encoder.u32(*frame_len);
                },
            }
            encoder.byte(*committed_records);
        },
    }
}

pub(super) fn decode_journal_outcome(decoder: &mut Decoder<'_>) -> Result<JournalOutcome, String> {
    let outcome = match decoder.byte()? {
        0 => JournalOutcome::TerminalCommitted,
        1 => {
            let record = JournalRecordKind::from_code(decoder.byte()?)?;
            let stage = JournalFailureStage::from_code(decoder.byte()?)?;
            let progress = match decoder.byte()? {
                0 => JournalProgress::NoWrite,
                1 => JournalProgress::Partial {
                    written: decoder.u32()?,
                    frame_len: decoder.u32()?,
                },
                2 => JournalProgress::FullUnsynced {
                    frame_len: decoder.u32()?,
                },
                value => {
                    return Err(format!(
                        "invalid guardian journal write-progress kind {value}"
                    ));
                },
            };
            let committed_records = decoder.byte()?;
            JournalOutcome::Failed {
                record,
                stage,
                progress,
                committed_records,
            }
        },
        value => return Err(format!("invalid guardian journal outcome {value}")),
    };
    validate_journal_outcome(&outcome)?;
    Ok(outcome)
}

pub(super) fn validate_journal_outcome(outcome: &JournalOutcome) -> Result<(), String> {
    let JournalOutcome::Failed {
        record,
        stage,
        progress,
        committed_records,
    } = outcome
    else {
        return Ok(());
    };
    if *record == JournalRecordKind::Started {
        return Err("guardian completion cannot follow a failed Started append".to_owned());
    }
    if *committed_records > MAX_JOURNAL_RECORDS {
        return Err(format!(
            "guardian journal committed record count exceeds bound: {committed_records}"
        ));
    }
    match (stage, progress) {
        (
            JournalFailureStage::Validate
            | JournalFailureStage::EncodeRecord
            | JournalFailureStage::EncodeFrame
            | JournalFailureStage::Write,
            JournalProgress::NoWrite,
        ) => Ok(()),
        (JournalFailureStage::Write, JournalProgress::Partial { written, frame_len })
            if *written > 0
                && *written < *frame_len
                && (7..=MAX_FRAME_BYTES as u32 + 7).contains(frame_len) =>
        {
            Ok(())
        },
        (JournalFailureStage::Sync, JournalProgress::FullUnsynced { frame_len })
            if (7..=MAX_FRAME_BYTES as u32 + 7).contains(frame_len) =>
        {
            Ok(())
        },
        _ => Err(format!(
            "guardian journal failure stage {stage:?} contradicts progress {progress:?}"
        )),
    }
}

pub(super) fn encode_completion_payload(
    completion: &GuardianCompletion,
) -> Result<Vec<u8>, String> {
    validate_journal_outcome(&completion.journal)?;
    let mut encoder = Encoder::default();
    encoder.string(&completion.run_id)?;
    encode_journal_outcome(&mut encoder, &completion.journal);
    match &completion.terminal {
        TerminalDelivery::Report(report) => {
            if report.phase != FixturePhase::Terminal {
                return Err("guardian completion report has a nonterminal phase".to_owned());
            }
            if report.guardian_pid == 0 {
                return Err("guardian completion has PID 0".to_owned());
            }
            if matches!(completion.journal, JournalOutcome::Failed { .. })
                && report.failure.is_none()
            {
                return Err(
                    "failed guardian journal completion omits its terminal error".to_owned(),
                );
            }
            encoder.byte(0);
            let record = encode_journal_record(&JournalRecord::Terminal(report.clone()))?;
            encoder.bytes(&encode_frame(&record)?)?;
        },
        TerminalDelivery::Unavailable {
            guardian_pid,
            primary_phase,
            primary_class,
            reason,
        } => {
            if *guardian_pid == 0 {
                return Err("guardian completion has PID 0".to_owned());
            }
            encoder.byte(1);
            encoder.u32(*guardian_pid);
            encoder.byte(fixture_phase_code(*primary_phase));
            encoder.byte(failure_class_code(*primary_class));
            encoder.byte(match reason {
                TerminalUnavailableReason::Encoding => 0,
            });
        },
    }
    Ok(encoder.0)
}

pub(super) fn prepare_completion_frame(completion: &GuardianCompletion) -> Result<Vec<u8>, String> {
    let payload = encode_completion_payload(completion)?;
    encode_frame(&Frame {
        kind: GUARDIAN_FINISHED,
        payload,
    })
}

pub(super) fn prepare_completion_delivery(
    completion: &GuardianCompletion,
) -> Result<(Vec<u8>, Option<FixtureFailure>), FixtureFailure> {
    let encoding_error = match prepare_completion_frame(completion) {
        Ok(bytes) => return Ok((bytes, None)),
        Err(error) => error,
    };
    let encoding_failure = FixtureFailure::new(
        FixturePhase::Terminal,
        FixtureFailureClass::Persistence,
        format!("encode guardian terminal completion: {encoding_error}"),
    );
    let (guardian_pid, primary_phase, primary_class) = match &completion.terminal {
        TerminalDelivery::Report(report) => {
            let primary = report.failure.as_ref().unwrap_or(&encoding_failure);
            (report.guardian_pid, primary.phase, primary.class)
        },
        TerminalDelivery::Unavailable {
            guardian_pid,
            primary_phase,
            primary_class,
            ..
        } => (*guardian_pid, *primary_phase, *primary_class),
    };
    let compact = GuardianCompletion {
        run_id: completion.run_id.clone(),
        journal: completion.journal.clone(),
        terminal: TerminalDelivery::Unavailable {
            guardian_pid,
            primary_phase,
            primary_class,
            reason: TerminalUnavailableReason::Encoding,
        },
    };
    match prepare_completion_frame(&compact) {
        Ok(bytes) => Ok((bytes, Some(encoding_failure))),
        Err(compact_error) => {
            let mut failure = encoding_failure;
            failure.append(format!(
                "encode compact guardian terminal completion: {compact_error}"
            ));
            Err(failure)
        },
    }
}

pub(super) fn decode_guardian_completion(
    payload: &[u8],
    expected_run_id: &str,
    expected_guardian_pid: u32,
) -> Result<GuardianCompletion, String> {
    let mut decoder = Decoder::new(payload);
    let run_id = decoder.string()?;
    if run_id != expected_run_id {
        return Err("guardian completion has a different run identity".to_owned());
    }
    let journal = decode_journal_outcome(&mut decoder)?;
    let terminal = match decoder.byte()? {
        0 => {
            let record_bytes = decoder.bytes(MAX_FRAME_BYTES + 7)?;
            let mut frames = decode_encoded_frames(&record_bytes)?;
            if frames.len() != 1 {
                return Err(format!(
                    "guardian completion contains {} terminal records, expected one",
                    frames.len()
                ));
            }
            if frames[0].kind != JOURNAL_TERMINAL {
                return Err("guardian completion nested record is not Terminal".to_owned());
            }
            let record = decode_journal_record(&frames.remove(0))?;
            let JournalRecord::Terminal(report) = record else {
                return Err("guardian completion nested record is not Terminal".to_owned());
            };
            if report.phase != FixturePhase::Terminal {
                return Err("guardian completion report has a nonterminal phase".to_owned());
            }
            if report.guardian_pid != expected_guardian_pid {
                return Err("guardian completion PID differs from the admitted service".to_owned());
            }
            if matches!(journal, JournalOutcome::Failed { .. }) && report.failure.is_none() {
                return Err(
                    "failed guardian journal completion omits its terminal error".to_owned(),
                );
            }
            TerminalDelivery::Report(report)
        },
        1 => {
            let guardian_pid = decoder.u32()?;
            if guardian_pid == 0 || guardian_pid != expected_guardian_pid {
                return Err("guardian completion PID differs from the admitted service".to_owned());
            }
            let primary_phase = fixture_phase_from_code(decoder.byte()?)?;
            let primary_class = failure_class_from_code(decoder.byte()?)?;
            let reason = match decoder.byte()? {
                0 => TerminalUnavailableReason::Encoding,
                value => {
                    return Err(format!(
                        "invalid guardian terminal-unavailable reason {value}"
                    ));
                },
            };
            TerminalDelivery::Unavailable {
                guardian_pid,
                primary_phase,
                primary_class,
                reason,
            }
        },
        value => return Err(format!("invalid guardian terminal-delivery kind {value}")),
    };
    decoder.finish()?;
    Ok(GuardianCompletion {
        run_id,
        journal,
        terminal,
    })
}

pub(super) fn decode_journal_record(frame: &Frame) -> Result<JournalRecord, String> {
    let mut decoder = Decoder::new(&frame.payload);
    let record = match frame.kind {
        JOURNAL_STARTED => JournalRecord::Started(decode_identity(&mut decoder)?),
        JOURNAL_PHASE => JournalRecord::Phase(fixture_phase_from_code(decoder.byte()?)?),
        JOURNAL_HELPER_ADMISSION => {
            JournalRecord::HelperAdmission(settlement::decode_helper_admission(&mut decoder)?)
        },
        JOURNAL_HELPER_ENROLLED => JournalRecord::HelperEnrolled {
            identity: settlement::decode_helper_identity(&mut decoder)?,
            owner: settlement::runner_child_owner_from_code(decoder.byte()?)?,
        },
        JOURNAL_DESCENDANT_ENROLLED => JournalRecord::DescendantEnrolled {
            helper: settlement::decode_helper_identity(&mut decoder)?,
            descendant: settlement::decode_process_identity(&mut decoder)?,
        },
        JOURNAL_BEFORE_RESCUE => {
            let authority = decode_optional_authority(&mut decoder)?;
            let admission = settlement::decode_helper_admission(&mut decoder)?;
            let observation = decode_observation(&decoder.bytes(MAX_FRAME_BYTES)?)?;
            let cgroup_pids = decode_pids(&mut decoder)?;
            let cgroup_error = decode_optional_string(&mut decoder)?;
            JournalRecord::BeforeRescue(BeforeRescueReport {
                observation,
                authority,
                admission,
                cgroup_pids,
                cgroup_error,
            })
        },
        JOURNAL_TERMINAL => {
            let phase = fixture_phase_from_code(decoder.byte()?)?;
            let guardian_pid = decoder.u32()?;
            let failure = decode_optional_failure(&mut decoder)?;
            let runner = decode_wait_result(&mut decoder)?;
            let helper = settlement::decode(&mut decoder)?;
            let descendant = settlement::decode(&mut decoder)?;
            let all_children = decode_child_set(&mut decoder)?;
            let cgroup_pids = decode_pids(&mut decoder)?;
            let cgroup_error = decode_optional_string(&mut decoder)?;
            if guardian_pid == 0 {
                return Err("guardian terminal record has PID 0".to_owned());
            }
            JournalRecord::Terminal(TerminalReport {
                phase,
                failure,
                guardian_pid,
                runner,
                helper,
                descendant,
                all_children,
                cgroup_pids,
                cgroup_error,
            })
        },
        JOURNAL_DELIVERY_FAILED => JournalRecord::DeliveryFailed(decode_failure(&mut decoder)?),
        kind => return Err(format!("unknown guardian journal record {kind}")),
    };
    decoder.finish()?;
    Ok(record)
}

pub(super) fn decode_journal(bytes: &[u8]) -> Result<GuardianJournal, String> {
    let frames = decode_encoded_frames(bytes)?;
    if !(3..=MAX_JOURNAL_RECORDS as usize).contains(&frames.len()) {
        return Err(format!(
            "guardian journal has {} records, expected 3..={MAX_JOURNAL_RECORDS}",
            frames.len(),
        ));
    }
    let mut records = frames
        .iter()
        .map(decode_journal_record)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter();
    let Some(JournalRecord::Started(identity)) = records.next() else {
        return Err("guardian journal must start with Started".to_owned());
    };

    let mut cursor = JournalCursor {
        state: JournalState::Started,
        records: 1,
        last_phase: None,
        admission: HelperAdmission::NotRequested,
    };
    let mut before_rescue = None;
    let mut terminal = None;
    let mut delivery_failure = None;
    for record in records {
        let candidate = cursor
            .candidate(&record)
            .map_err(|failure| failure.detail)?;
        match record {
            JournalRecord::Phase(_)
            | JournalRecord::HelperAdmission(_)
            | JournalRecord::HelperEnrolled { .. }
            | JournalRecord::DescendantEnrolled { .. } => {},
            JournalRecord::BeforeRescue(report) => {
                if report.admission != candidate.admission {
                    return Err(
                        "BeforeRescue helper admission differs from the committed journal state"
                            .to_owned(),
                    );
                }
                if report
                    .authority
                    .as_ref()
                    .is_some_and(|authority| authority.unit != identity.unit)
                {
                    return Err("BeforeRescue authority names another unit".to_owned());
                }
                before_rescue = Some(report);
            },
            JournalRecord::Terminal(report) => {
                if report.phase != FixturePhase::Terminal {
                    return Err("Terminal record has a nonterminal phase".to_owned());
                }
                terminal = Some(report);
            },
            JournalRecord::DeliveryFailed(failure) => {
                delivery_failure = Some(failure);
            },
            JournalRecord::Started(_) => {
                return Err("guardian journal contains duplicate Started".to_owned());
            },
        }
        cursor = candidate;
    }
    Ok(GuardianJournal {
        identity,
        before_rescue: before_rescue
            .ok_or_else(|| "guardian journal is missing BeforeRescue".to_owned())?,
        terminal: terminal.ok_or_else(|| "guardian journal is missing Terminal".to_owned())?,
        delivery_failure,
    })
}

pub(super) fn decode_journal_for_identity(
    bytes: &[u8],
    expected: &FixtureIdentity,
) -> Result<GuardianJournal, String> {
    let journal = decode_journal(bytes)?;
    if &journal.identity != expected {
        return Err("guardian journal identity differs from the admitted request".to_owned());
    }
    settlement::validate_terminal(
        &journal.before_rescue.observation,
        &journal.terminal,
        &expected.run_id,
        &journal.before_rescue.admission,
    )?;
    Ok(journal)
}

pub(super) fn validate_journal_phase(
    state: JournalState,
    previous: Option<FixturePhase>,
    phase: FixturePhase,
) -> Result<(), String> {
    let rank = |phase| {
        JOURNAL_PHASE_SEQUENCE
            .iter()
            .position(|known| *known == phase)
    };
    let current_rank = rank(phase);
    let state_accepts_phase = match state {
        JournalState::Started => current_rank.is_some_and(|value| value < 3),
        JournalState::BeforeRescue => current_rank == Some(3),
        JournalState::Created | JournalState::Terminal | JournalState::DeliveryFailed => false,
    };
    if !state_accepts_phase
        || previous
            .and_then(rank)
            .zip(current_rank)
            .is_some_and(|(before, current)| current <= before)
    {
        return Err("guardian journal phase is out of lifecycle order".to_owned());
    }
    Ok(())
}

pub(super) fn next_journal_state(state: JournalState, record: &JournalRecord) -> JournalState {
    match record {
        JournalRecord::Started(_) => JournalState::Started,
        JournalRecord::Phase(_)
        | JournalRecord::HelperAdmission(_)
        | JournalRecord::HelperEnrolled { .. }
        | JournalRecord::DescendantEnrolled { .. } => state,
        JournalRecord::BeforeRescue(_) => JournalState::BeforeRescue,
        JournalRecord::Terminal(_) => JournalState::Terminal,
        JournalRecord::DeliveryFailed(_) => JournalState::DeliveryFailed,
    }
}

pub(super) fn fixture_phase_code(phase: FixturePhase) -> u8 {
    match phase {
        FixturePhase::Startup => 0,
        FixturePhase::Admission => 1,
        FixturePhase::RunnerStartup => 2,
        FixturePhase::HelperStartup => 3,
        FixturePhase::Running => 4,
        FixturePhase::ObservationRecorded => 5,
        FixturePhase::Rescue => 6,
        FixturePhase::Terminal => 7,
    }
}

pub(super) fn fixture_phase_from_code(code: u8) -> Result<FixturePhase, String> {
    match code {
        0 => Ok(FixturePhase::Startup),
        1 => Ok(FixturePhase::Admission),
        2 => Ok(FixturePhase::RunnerStartup),
        3 => Ok(FixturePhase::HelperStartup),
        4 => Ok(FixturePhase::Running),
        5 => Ok(FixturePhase::ObservationRecorded),
        6 => Ok(FixturePhase::Rescue),
        7 => Ok(FixturePhase::Terminal),
        _ => Err(format!("invalid fixture phase {code}")),
    }
}

pub(super) fn failure_class_code(class: FixtureFailureClass) -> u8 {
    match class {
        FixtureFailureClass::Io => 0,
        FixtureFailureClass::Protocol => 1,
        FixtureFailureClass::Deadline => 2,
        FixtureFailureClass::Admission => 3,
        FixtureFailureClass::Identity => 4,
        FixtureFailureClass::Panic => 5,
        FixtureFailureClass::Reap => 6,
        FixtureFailureClass::Persistence => 7,
        FixtureFailureClass::Transport => 8,
        FixtureFailureClass::AuthorityLost => 9,
        FixtureFailureClass::Collision => 10,
    }
}

pub(super) fn failure_class_from_code(code: u8) -> Result<FixtureFailureClass, String> {
    match code {
        0 => Ok(FixtureFailureClass::Io),
        1 => Ok(FixtureFailureClass::Protocol),
        2 => Ok(FixtureFailureClass::Deadline),
        3 => Ok(FixtureFailureClass::Admission),
        4 => Ok(FixtureFailureClass::Identity),
        5 => Ok(FixtureFailureClass::Panic),
        6 => Ok(FixtureFailureClass::Reap),
        7 => Ok(FixtureFailureClass::Persistence),
        8 => Ok(FixtureFailureClass::Transport),
        9 => Ok(FixtureFailureClass::AuthorityLost),
        10 => Ok(FixtureFailureClass::Collision),
        _ => Err(format!("invalid fixture failure class {code}")),
    }
}

pub(super) fn encode_identity(
    encoder: &mut Encoder,
    identity: &FixtureIdentity,
) -> Result<(), String> {
    encoder.string(&identity.run_id)?;
    encoder.string(&identity.case)?;
    encoder.string(&identity.unit)?;
    encoder.string(&identity.root)?;
    encoder.string(&identity.executable)?;
    encoder.string(&identity.entry)
}

pub(super) fn decode_identity(decoder: &mut Decoder<'_>) -> Result<FixtureIdentity, String> {
    Ok(FixtureIdentity {
        run_id: decoder.string()?,
        case: decoder.string()?,
        unit: decoder.string()?,
        root: decoder.string()?,
        executable: decoder.string()?,
        entry: decoder.string()?,
    })
}

pub(super) fn encode_optional_string(
    encoder: &mut Encoder,
    value: Option<&str>,
) -> Result<(), String> {
    if let Some(value) = value {
        encoder.byte(1);
        encoder.string(value)
    } else {
        encoder.byte(0);
        Ok(())
    }
}

pub(super) fn decode_optional_string(decoder: &mut Decoder<'_>) -> Result<Option<String>, String> {
    if decoder.boolean()? {
        decoder.string().map(Some)
    } else {
        Ok(None)
    }
}

pub(super) fn encode_optional_authority(
    encoder: &mut Encoder,
    authority: Option<&ServiceAuthority>,
) -> Result<(), String> {
    let Some(authority) = authority else {
        encoder.byte(0);
        return Ok(());
    };
    encoder.byte(1);
    encoder.string(&authority.unit)?;
    encoder.string(&authority.unit_path)?;
    encoder.string(&authority.manager_owner)?;
    encoder.bytes(&authority.invocation_id)?;
    encoder.string(&authority.control_group)?;
    encoder.u32(authority.main_pid);
    Ok(())
}

pub(super) fn decode_optional_authority(
    decoder: &mut Decoder<'_>,
) -> Result<Option<ServiceAuthority>, String> {
    if !decoder.boolean()? {
        return Ok(None);
    }
    let authority = ServiceAuthority {
        unit: decoder.string()?,
        unit_path: decoder.string()?,
        manager_owner: decoder.string()?,
        invocation_id: decoder.bytes(16)?,
        control_group: decoder.string()?,
        main_pid: decoder.u32()?,
    };
    if authority.invocation_id.len() != 16 || authority.main_pid == 0 {
        return Err("invalid service authority identity in guardian journal".to_owned());
    }
    Ok(Some(authority))
}

pub(super) fn encode_failure(
    encoder: &mut Encoder,
    failure: &FixtureFailure,
) -> Result<(), String> {
    encoder.byte(fixture_phase_code(failure.phase));
    encoder.byte(failure_class_code(failure.class));
    encoder.string(&failure.detail)?;
    diagnostics::encode_private_evidence(encoder, &failure.private_evidence)
}

pub(super) fn decode_failure(decoder: &mut Decoder<'_>) -> Result<FixtureFailure, String> {
    Ok(FixtureFailure {
        phase: fixture_phase_from_code(decoder.byte()?)?,
        class: failure_class_from_code(decoder.byte()?)?,
        detail: decoder.string()?,
        private_evidence: diagnostics::decode_private_evidence(decoder)?,
    })
}

pub(super) fn encode_optional_failure(
    encoder: &mut Encoder,
    failure: Option<&FixtureFailure>,
) -> Result<(), String> {
    if let Some(failure) = failure {
        encoder.byte(1);
        encode_failure(encoder, failure)
    } else {
        encoder.byte(0);
        Ok(())
    }
}

pub(super) fn decode_optional_failure(
    decoder: &mut Decoder<'_>,
) -> Result<Option<FixtureFailure>, String> {
    if decoder.boolean()? {
        decode_failure(decoder).map(Some)
    } else {
        Ok(None)
    }
}

pub(super) fn encode_wait_result(encoder: &mut Encoder, result: &WaitResult) -> Result<(), String> {
    match result {
        WaitResult::NotApplicable => encoder.byte(0),
        WaitResult::Reaped(exit) => {
            encoder.byte(1);
            encode_exit(encoder, *exit);
        },
        WaitResult::Alive => encoder.byte(2),
        WaitResult::ExitedUnreaped(exit) => {
            encoder.byte(3);
            encode_exit(encoder, *exit);
        },
        WaitResult::Error(error) => {
            encoder.byte(4);
            encoder.string(error)?;
        },
    }
    Ok(())
}

pub(super) fn decode_wait_result(decoder: &mut Decoder<'_>) -> Result<WaitResult, String> {
    match decoder.byte()? {
        0 => Ok(WaitResult::NotApplicable),
        1 => decode_exit(decoder).map(WaitResult::Reaped),
        2 => Ok(WaitResult::Alive),
        3 => decode_exit(decoder).map(WaitResult::ExitedUnreaped),
        4 => decoder.string().map(WaitResult::Error),
        value => Err(format!("invalid child wait result {value}")),
    }
}

pub(super) fn encode_child_set(
    encoder: &mut Encoder,
    result: &ChildSetResult,
) -> Result<(), String> {
    match result {
        ChildSetResult::Echild => encoder.byte(0),
        ChildSetResult::Remaining(pids) => {
            encoder.byte(1);
            encode_pids(encoder, pids)?;
        },
        ChildSetResult::Error(error) => {
            encoder.byte(2);
            encoder.string(error)?;
        },
    }
    Ok(())
}

pub(super) fn decode_child_set(decoder: &mut Decoder<'_>) -> Result<ChildSetResult, String> {
    match decoder.byte()? {
        0 => Ok(ChildSetResult::Echild),
        1 => decode_pids(decoder).map(ChildSetResult::Remaining),
        2 => decoder.string().map(ChildSetResult::Error),
        value => Err(format!("invalid child set result {value}")),
    }
}

pub(super) fn encode_exit(encoder: &mut Encoder, exit: Option<ObservedExit>) {
    match exit {
        None => encoder.byte(0),
        Some(ObservedExit::Code(code)) => {
            encoder.byte(1);
            encoder.i32(code);
        },
        Some(ObservedExit::Signal(signal)) => {
            encoder.byte(2);
            encoder.i32(signal);
        },
    }
}

pub(super) fn decode_exit(decoder: &mut Decoder<'_>) -> Result<Option<ObservedExit>, String> {
    match decoder.byte()? {
        0 => Ok(None),
        1 => Ok(Some(ObservedExit::Code(decoder.i32()?))),
        2 => Ok(Some(ObservedExit::Signal(decoder.i32()?))),
        value => Err(format!("invalid fixture exit tag {value}")),
    }
}

impl Encoder {
    pub(super) fn byte(&mut self, value: u8) {
        self.0.push(value);
    }

    pub(super) fn u32(&mut self, value: u32) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(super) fn u64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(super) fn i32(&mut self, value: i32) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(super) fn string(&mut self, value: &str) -> Result<(), String> {
        let bytes = value.as_bytes();
        if bytes.len() > u16::MAX as usize {
            return Err(format!("fixture field is too long: {} bytes", bytes.len()));
        }
        self.0
            .extend_from_slice(&(bytes.len() as u16).to_le_bytes());
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    pub(super) fn bytes(&mut self, value: &[u8]) -> Result<(), String> {
        let length = u32::try_from(value.len())
            .map_err(|_| format!("fixture byte field is too large: {} bytes", value.len()))?;
        self.u32(length);
        self.0.extend_from_slice(value);
        Ok(())
    }
}

impl<'a> Decoder<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, cursor: 0 }
    }

    pub(super) fn take(&mut self, length: usize) -> Result<&'a [u8], String> {
        let end = self
            .cursor
            .checked_add(length)
            .ok_or_else(|| "fixture frame length overflow".to_owned())?;
        let bytes = self
            .bytes
            .get(self.cursor..end)
            .ok_or_else(|| "truncated fixture frame".to_owned())?;
        self.cursor = end;
        Ok(bytes)
    }

    pub(super) fn byte(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    pub(super) fn boolean(&mut self) -> Result<bool, String> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            value => Err(format!("invalid fixture boolean {value}")),
        }
    }

    pub(super) fn u32(&mut self) -> Result<u32, String> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(super) fn u64(&mut self) -> Result<u64, String> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    pub(super) fn i32(&mut self) -> Result<i32, String> {
        let bytes = self.take(4)?;
        Ok(i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(super) fn string(&mut self) -> Result<String, String> {
        let bytes = self.take(2)?;
        let length = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
        String::from_utf8(self.take(length)?.to_vec())
            .map_err(|error| format!("fixture string is not UTF-8: {error}"))
    }

    pub(super) fn bytes(&mut self, max: usize) -> Result<Vec<u8>, String> {
        let length = self.u32()? as usize;
        if length > max {
            return Err(format!(
                "fixture byte field length {length} exceeds bound {max}"
            ));
        }
        Ok(self.take(length)?.to_vec())
    }

    pub(super) fn finish(self) -> Result<(), String> {
        if self.cursor == self.bytes.len() {
            Ok(())
        } else {
            Err(format!(
                "fixture frame has {} trailing bytes",
                self.bytes.len() - self.cursor
            ))
        }
    }
}
