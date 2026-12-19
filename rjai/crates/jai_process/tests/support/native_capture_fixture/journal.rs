use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "a bounded record is encoded immediately; boxing would add an allocation to rescue failure publication"
)]
pub(in crate::native::capture) enum JournalRecord {
    Started(FixtureIdentity),
    Phase(FixturePhase),
    HelperAdmission(HelperAdmission),
    HelperEnrolled {
        identity: HelperIdentity,
        owner: RunnerChildOwner,
    },
    DescendantEnrolled {
        helper: HelperIdentity,
        descendant: ProcessIdentity,
    },
    BeforeRescue(BeforeRescueReport),
    Terminal(TerminalReport),
    DeliveryFailed(FixtureFailure),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum JournalRecordKind {
    Started,
    Phase,
    HelperAdmission,
    HelperEnrolled,
    DescendantEnrolled,
    BeforeRescue,
    Terminal,
    DeliveryFailed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum JournalFailureStage {
    Validate,
    EncodeRecord,
    EncodeFrame,
    Write,
    Sync,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum JournalProgress {
    NoWrite,
    Partial { written: u32, frame_len: u32 },
    FullUnsynced { frame_len: u32 },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct JournalAppendFailure {
    pub(super) record: JournalRecordKind,
    pub(super) stage: JournalFailureStage,
    pub(super) progress: JournalProgress,
    pub(super) committed_records: u8,
    pub(super) cause: FixtureFailure,
}

pub(super) struct ReportJournal {
    pub(super) sink: Box<dyn JournalSink>,
    pub(super) state: JournalWriteState,
}

pub(super) trait JournalSink: Write {
    fn sync_data(&mut self) -> io::Result<()>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum JournalState {
    Created,
    Started,
    BeforeRescue,
    Terminal,
    DeliveryFailed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct JournalCursor {
    pub(super) state: JournalState,
    pub(super) records: u8,
    pub(super) last_phase: Option<FixturePhase>,
    pub(super) admission: HelperAdmission,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum JournalWriteState {
    Open(JournalCursor),
    Failed {
        committed: JournalCursor,
        first: JournalAppendFailure,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum JournalOutcome {
    TerminalCommitted,
    Failed {
        record: JournalRecordKind,
        stage: JournalFailureStage,
        progress: JournalProgress,
        committed_records: u8,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TerminalUnavailableReason {
    Encoding,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "one completion is retained inline before bounded encoding; boxing would add an allocation to terminal failure publication"
)]
pub(super) enum TerminalDelivery {
    Report(TerminalReport),
    Unavailable {
        guardian_pid: u32,
        primary_phase: FixturePhase,
        primary_class: FixtureFailureClass,
        reason: TerminalUnavailableReason,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct GuardianCompletion {
    pub(super) run_id: String,
    pub(super) journal: JournalOutcome,
    pub(super) terminal: TerminalDelivery,
}

pub(super) fn journal_write_progress(written: usize, frame_len: u32) -> JournalProgress {
    if written == 0 {
        JournalProgress::NoWrite
    } else {
        JournalProgress::Partial {
            written: written as u32,
            frame_len,
        }
    }
}

pub(super) fn journal_record_phase(record: &JournalRecord) -> FixturePhase {
    match record {
        JournalRecord::Started(_) => FixturePhase::Startup,
        JournalRecord::Phase(phase) => *phase,
        JournalRecord::HelperAdmission(_)
        | JournalRecord::HelperEnrolled { .. }
        | JournalRecord::DescendantEnrolled { .. } => FixturePhase::HelperStartup,
        JournalRecord::BeforeRescue(_) => FixturePhase::ObservationRecorded,
        JournalRecord::Terminal(_) | JournalRecord::DeliveryFailed(_) => FixturePhase::Terminal,
    }
}

pub(super) fn journal_encoding_failure(record: &JournalRecord, error: String) -> FixtureFailure {
    FixtureFailure::new(
        journal_record_phase(record),
        FixtureFailureClass::Persistence,
        error,
    )
}

pub(super) fn append_fixture_failure(
    primary: &mut Option<FixtureFailure>,
    mut secondary: FixtureFailure,
    label: &str,
) {
    if let Some(primary) = primary {
        let already_reported = secondary.phase == primary.phase
            && secondary.class == primary.class
            && secondary.detail_prefix_of(&primary.detail);
        primary.retain_private_evidence(std::mem::take(&mut secondary.private_evidence));
        if already_reported {
            return;
        }
        primary.append(format!(
            "{label} {:?} {:?}: {}",
            secondary.phase, secondary.class, secondary.detail
        ));
    } else {
        *primary = Some(secondary);
    }
}

pub(super) fn runner_acknowledgment(
    observation_received: bool,
    before_rescue_committed: bool,
) -> u8 {
    if observation_received && before_rescue_committed {
        OBSERVATION_ACK
    } else {
        CONTROLLER_ABORT
    }
}

pub(super) fn append_terminal_record(
    journal: &mut ReportJournal,
    report: &mut TerminalReport,
    failure: &mut Option<FixtureFailure>,
) -> JournalOutcome {
    if journal.is_open()
        && let Err(append_failure) = journal.append(&JournalRecord::Terminal(report.clone()))
    {
        append_fixture_failure(failure, append_failure.to_fixture_failure(), "journal");
    }
    let (outcome, invariant_failure) = journal.terminal_outcome();
    if let Some(invariant_failure) = invariant_failure {
        append_fixture_failure(failure, invariant_failure.to_fixture_failure(), "journal");
    }
    report.failure = failure.clone();
    outcome
}

pub(super) fn append_delivery_failure(
    journal: &mut ReportJournal,
    delivery_failure: FixtureFailure,
    failure: &mut Option<FixtureFailure>,
) {
    append_fixture_failure(failure, delivery_failure.clone(), "delivery");
    if journal.can_append_delivery_failure()
        && let Err(append_failure) =
            journal.append(&JournalRecord::DeliveryFailed(delivery_failure))
    {
        append_fixture_failure(failure, append_failure.to_fixture_failure(), "journal");
    }
}

pub(super) fn journal_transition(state: JournalState, record: &JournalRecord) -> bool {
    matches!(
        (state, record),
        (JournalState::Created, JournalRecord::Started(_))
            | (JournalState::Started, JournalRecord::Phase(_))
            | (JournalState::Started, JournalRecord::HelperAdmission(_))
            | (JournalState::Started, JournalRecord::HelperEnrolled { .. })
            | (
                JournalState::Started,
                JournalRecord::DescendantEnrolled { .. }
            )
            | (JournalState::Started, JournalRecord::BeforeRescue(_))
            | (JournalState::BeforeRescue, JournalRecord::Phase(_))
            | (JournalState::BeforeRescue, JournalRecord::Terminal(_))
            | (JournalState::Terminal, JournalRecord::DeliveryFailed(_))
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct GuardianJournal {
    pub(super) identity: FixtureIdentity,
    pub(super) before_rescue: BeforeRescueReport,
    pub(super) terminal: TerminalReport,
    pub(super) delivery_failure: Option<FixtureFailure>,
}

impl JournalRecordKind {
    pub(super) fn from_record(record: &JournalRecord) -> Self {
        match record {
            JournalRecord::Started(_) => Self::Started,
            JournalRecord::Phase(_) => Self::Phase,
            JournalRecord::HelperAdmission(_) => Self::HelperAdmission,
            JournalRecord::HelperEnrolled { .. } => Self::HelperEnrolled,
            JournalRecord::DescendantEnrolled { .. } => Self::DescendantEnrolled,
            JournalRecord::BeforeRescue(_) => Self::BeforeRescue,
            JournalRecord::Terminal(_) => Self::Terminal,
            JournalRecord::DeliveryFailed(_) => Self::DeliveryFailed,
        }
    }

    pub(super) fn code(self) -> u8 {
        match self {
            Self::Started => JOURNAL_STARTED,
            Self::Phase => JOURNAL_PHASE,
            Self::HelperAdmission => JOURNAL_HELPER_ADMISSION,
            Self::HelperEnrolled => JOURNAL_HELPER_ENROLLED,
            Self::DescendantEnrolled => JOURNAL_DESCENDANT_ENROLLED,
            Self::BeforeRescue => JOURNAL_BEFORE_RESCUE,
            Self::Terminal => JOURNAL_TERMINAL,
            Self::DeliveryFailed => JOURNAL_DELIVERY_FAILED,
        }
    }

    pub(super) fn from_code(code: u8) -> Result<Self, String> {
        match code {
            JOURNAL_STARTED => Ok(Self::Started),
            JOURNAL_PHASE => Ok(Self::Phase),
            JOURNAL_HELPER_ADMISSION => Ok(Self::HelperAdmission),
            JOURNAL_HELPER_ENROLLED => Ok(Self::HelperEnrolled),
            JOURNAL_DESCENDANT_ENROLLED => Ok(Self::DescendantEnrolled),
            JOURNAL_BEFORE_RESCUE => Ok(Self::BeforeRescue),
            JOURNAL_TERMINAL => Ok(Self::Terminal),
            JOURNAL_DELIVERY_FAILED => Ok(Self::DeliveryFailed),
            _ => Err(format!("invalid guardian journal record kind {code}")),
        }
    }
}

impl JournalFailureStage {
    pub(super) fn code(self) -> u8 {
        match self {
            Self::Validate => 0,
            Self::EncodeRecord => 1,
            Self::EncodeFrame => 2,
            Self::Write => 3,
            Self::Sync => 4,
        }
    }

    pub(super) fn from_code(code: u8) -> Result<Self, String> {
        match code {
            0 => Ok(Self::Validate),
            1 => Ok(Self::EncodeRecord),
            2 => Ok(Self::EncodeFrame),
            3 => Ok(Self::Write),
            4 => Ok(Self::Sync),
            _ => Err(format!("invalid guardian journal failure stage {code}")),
        }
    }
}

impl JournalAppendFailure {
    pub(super) fn to_fixture_failure(&self) -> FixtureFailure {
        let progress = match self.progress {
            JournalProgress::NoWrite => "no bytes written".to_owned(),
            JournalProgress::Partial { written, frame_len } => {
                format!("wrote {written} of {frame_len} bytes")
            },
            JournalProgress::FullUnsynced { frame_len } => {
                format!("wrote {frame_len} bytes; sync failed")
            },
        };
        FixtureFailure::new(
            self.cause.phase,
            self.cause.class,
            format!(
                "guardian journal {:?} append failed at {:?}: {}; {}; {} records committed",
                self.record, self.stage, self.cause.detail, progress, self.committed_records
            ),
        )
    }
}

impl ReportJournal {
    pub(super) fn create(path: &Path, identity: &FixtureIdentity) -> Result<Self, FixtureFailure> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::Startup,
                    FixtureFailureClass::Persistence,
                    format!("create guardian journal {}: {error}", path.display()),
                )
            })?;
        Self::start_with_sink(Box::new(file), identity)
            .map_err(|failure| failure.to_fixture_failure())
    }

    pub(super) fn with_sink(sink: Box<dyn JournalSink>) -> Self {
        Self {
            sink,
            state: JournalWriteState::Open(JournalCursor {
                state: JournalState::Created,
                records: 0,
                last_phase: None,
                admission: HelperAdmission::NotRequested,
            }),
        }
    }

    pub(super) fn start_with_sink(
        sink: Box<dyn JournalSink>,
        identity: &FixtureIdentity,
    ) -> Result<Self, JournalAppendFailure> {
        let mut journal = Self::with_sink(sink);
        journal.append(&JournalRecord::Started(identity.clone()))?;
        Ok(journal)
    }

    pub(super) fn append(&mut self, record: &JournalRecord) -> Result<(), JournalAppendFailure> {
        let candidate = match &self.state {
            JournalWriteState::Open(cursor) => cursor.candidate(record),
            JournalWriteState::Failed { committed, first } => {
                debug_assert_eq!(committed.records, first.committed_records);
                return Err(first.clone());
            },
        };
        let record_kind = JournalRecordKind::from_record(record);
        let candidate = match candidate {
            Ok(candidate) => candidate,
            Err(cause) => {
                return Err(self.latch_current_failure(
                    record_kind,
                    JournalFailureStage::Validate,
                    JournalProgress::NoWrite,
                    cause,
                ));
            },
        };
        let frame = match encode_journal_record(record) {
            Ok(frame) => frame,
            Err(error) => {
                return Err(self.latch_current_failure(
                    record_kind,
                    JournalFailureStage::EncodeRecord,
                    JournalProgress::NoWrite,
                    journal_encoding_failure(record, error),
                ));
            },
        };
        let bytes = match encode_frame(&frame) {
            Ok(bytes) => bytes,
            Err(error) => {
                return Err(self.latch_current_failure(
                    record_kind,
                    JournalFailureStage::EncodeFrame,
                    JournalProgress::NoWrite,
                    journal_encoding_failure(record, error),
                ));
            },
        };
        let frame_len = bytes.len() as u32;
        let mut written = 0;
        while written < bytes.len() {
            match self.sink.write(&bytes[written..]) {
                Ok(0) => {
                    let progress = journal_write_progress(written, frame_len);
                    return Err(self.latch_current_failure(
                        record_kind,
                        JournalFailureStage::Write,
                        progress,
                        FixtureFailure::new(
                            journal_record_phase(record),
                            FixtureFailureClass::Persistence,
                            "journal writer returned zero before the frame was complete",
                        ),
                    ));
                },
                Ok(count) if count <= bytes.len() - written => written += count,
                Ok(count) => {
                    let progress = journal_write_progress(written, frame_len);
                    return Err(self.latch_current_failure(
                        record_kind,
                        JournalFailureStage::Write,
                        progress,
                        FixtureFailure::new(
                            journal_record_phase(record),
                            FixtureFailureClass::Persistence,
                            format!(
                                "journal writer reported {count} bytes for a {} byte slice",
                                bytes.len() - written
                            ),
                        ),
                    ));
                },
                Err(error) => {
                    let progress = journal_write_progress(written, frame_len);
                    return Err(self.latch_current_failure(
                        record_kind,
                        JournalFailureStage::Write,
                        progress,
                        FixtureFailure::new(
                            journal_record_phase(record),
                            FixtureFailureClass::Persistence,
                            format!("write guardian journal frame: {error}"),
                        ),
                    ));
                },
            }
        }
        if let Err(error) = self.sink.sync_data() {
            return Err(self.latch_current_failure(
                record_kind,
                JournalFailureStage::Sync,
                JournalProgress::FullUnsynced { frame_len },
                FixtureFailure::new(
                    journal_record_phase(record),
                    FixtureFailureClass::Persistence,
                    format!("sync guardian journal frame: {error}"),
                ),
            ));
        }
        self.state = JournalWriteState::Open(candidate);
        Ok(())
    }

    pub(super) fn latch_current_failure(
        &mut self,
        record: JournalRecordKind,
        stage: JournalFailureStage,
        progress: JournalProgress,
        cause: FixtureFailure,
    ) -> JournalAppendFailure {
        let committed = match &self.state {
            JournalWriteState::Open(cursor) => cursor.clone(),
            JournalWriteState::Failed { committed, first } => {
                debug_assert_eq!(committed.records, first.committed_records);
                return first.clone();
            },
        };
        self.latch_failure(committed, record, stage, progress, cause)
    }

    pub(super) fn latch_failure(
        &mut self,
        committed: JournalCursor,
        record: JournalRecordKind,
        stage: JournalFailureStage,
        progress: JournalProgress,
        cause: FixtureFailure,
    ) -> JournalAppendFailure {
        let first = JournalAppendFailure {
            record,
            stage,
            progress,
            committed_records: committed.records,
            cause,
        };
        self.state = JournalWriteState::Failed {
            committed,
            first: first.clone(),
        };
        first
    }

    pub(super) fn is_open(&self) -> bool {
        matches!(&self.state, JournalWriteState::Open(_))
    }

    pub(super) fn before_rescue_committed(&self) -> bool {
        matches!(&self.state, JournalWriteState::Open(cursor) if matches!(
            cursor.state,
            JournalState::BeforeRescue | JournalState::Terminal | JournalState::DeliveryFailed
        ))
    }

    pub(super) fn can_append_delivery_failure(&self) -> bool {
        matches!(&self.state, JournalWriteState::Open(cursor) if matches!(
            cursor.state,
            JournalState::Terminal
        ))
    }

    pub(super) fn committed_admission(&self) -> HelperAdmission {
        match &self.state {
            JournalWriteState::Open(cursor) => cursor.admission.clone(),
            JournalWriteState::Failed { committed, .. } => committed.admission.clone(),
        }
    }

    pub(super) fn terminal_outcome(&mut self) -> (JournalOutcome, Option<JournalAppendFailure>) {
        match &self.state {
            JournalWriteState::Failed { committed, first } => (
                JournalOutcome::Failed {
                    record: first.record,
                    stage: first.stage,
                    progress: first.progress,
                    committed_records: committed.records,
                },
                None,
            ),
            JournalWriteState::Open(cursor)
                if matches!(
                    cursor.state,
                    JournalState::Terminal | JournalState::DeliveryFailed
                ) =>
            {
                (JournalOutcome::TerminalCommitted, None)
            },
            JournalWriteState::Open(cursor) => {
                let cursor = cursor.clone();
                let failure = self.latch_failure(
                    cursor,
                    JournalRecordKind::Terminal,
                    JournalFailureStage::Validate,
                    JournalProgress::NoWrite,
                    FixtureFailure::new(
                        FixturePhase::Terminal,
                        FixtureFailureClass::Protocol,
                        "guardian finalized without a committed Terminal record",
                    ),
                );
                let outcome = JournalOutcome::Failed {
                    record: failure.record,
                    stage: failure.stage,
                    progress: failure.progress,
                    committed_records: failure.committed_records,
                };
                (outcome, Some(failure))
            },
        }
    }
}

impl JournalCursor {
    pub(super) fn candidate(&self, record: &JournalRecord) -> Result<Self, FixtureFailure> {
        if self.records >= MAX_JOURNAL_RECORDS {
            return Err(FixtureFailure::new(
                journal_record_phase(record),
                FixtureFailureClass::Persistence,
                format!("guardian journal reached its {MAX_JOURNAL_RECORDS}-record bound"),
            ));
        }
        if !journal_transition(self.state, record) {
            return Err(FixtureFailure::new(
                journal_record_phase(record),
                FixtureFailureClass::Protocol,
                "guardian journal record violates its lifecycle",
            ));
        }
        if let JournalRecord::Phase(phase) = record {
            validate_journal_phase(self.state, self.last_phase, *phase).map_err(|error| {
                FixtureFailure::new(
                    *phase,
                    FixtureFailureClass::Protocol,
                    format!("guardian journal phase is invalid: {error}"),
                )
            })?;
        }
        let admission_update = match record {
            JournalRecord::HelperAdmission(next) => Some(next.clone()),
            JournalRecord::HelperEnrolled { identity, owner } => {
                Some(HelperAdmission::Installed(InstalledHelperAdmission {
                    identity: *identity,
                    owner: *owner,
                    descendant: DescendantAdmission::NotPermitted,
                    metadata: None,
                    startup_failure: None,
                }))
            },
            JournalRecord::DescendantEnrolled { helper, descendant } => {
                let HelperAdmission::Installed(installed) = &self.admission else {
                    return Err(FixtureFailure::new(
                        FixturePhase::HelperStartup,
                        FixtureFailureClass::Protocol,
                        "descendant enrollment has no installed helper",
                    ));
                };
                if installed.identity != *helper
                    || installed.descendant != DescendantAdmission::Installing
                {
                    return Err(FixtureFailure::new(
                        FixturePhase::HelperStartup,
                        FixtureFailureClass::Protocol,
                        "descendant enrollment differs from its admitted spawn intent",
                    ));
                }
                let mut next = installed.clone();
                next.descendant = DescendantAdmission::Installed(*descendant);
                Some(HelperAdmission::Installed(next))
            },
            _ => None,
        };
        if let Some(next) = &admission_update {
            if self.last_phase != Some(FixturePhase::HelperStartup) {
                return Err(FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Protocol,
                    "helper admission changed outside HelperStartup",
                ));
            }
            settlement::validate_admission_transition(&self.admission, next).map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Protocol,
                    error,
                )
            })?;
        }
        if let JournalRecord::BeforeRescue(report) = record
            && report.admission != self.admission
        {
            return Err(FixtureFailure::new(
                FixturePhase::ObservationRecorded,
                FixtureFailureClass::Protocol,
                "BeforeRescue helper admission differs from the committed journal state",
            ));
        }
        let mut candidate = self.clone();
        candidate.records += 1;
        candidate.state = next_journal_state(self.state, record);
        if let Some(admission) = admission_update {
            candidate.admission = admission;
        }
        if let JournalRecord::Phase(phase) = record {
            candidate.last_phase = Some(*phase);
        }
        Ok(candidate)
    }
}
