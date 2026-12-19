use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Availability {
    NotWaitable,
    Alive,
    Exited,
    Error,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservationOperation {
    None,
    Capture,
    HelperStartup,
    Drop,
    DropOmission,
    Stdin,
    Observe,
    Output,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CaseVerdict {
    Passed,
    Failed,
    CooperativeTransfer,
    NotObserved,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservedExit {
    Code(i32),
    Signal(i32),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HelperMode {
    WaitWithClosedStdin,
    WaitWithoutReading,
    WaitWithDescendant,
    ReadEmpty,
    ReadAll,
    Duplex,
    ExitAfterFirstByte,
    ExitNonzero,
    ExitSuccessWithDescendant,
    FloodOutput,
    CloseBeforeIdentity,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessIdentity {
    pub pid: Pid,
    pub pgid: Pid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HelperIdentity {
    pub process: ProcessIdentity,
    pub mode: HelperMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamCapability {
    NonPipe,
    Pipe(NonZeroUsize),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StreamCapabilities {
    pub stdin: StreamCapability,
    pub stdout: StreamCapability,
    pub stderr: StreamCapability,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HelperMetadata {
    pub streams: StreamCapabilities,
    pub stdin_pipe_released: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HelperInfo {
    pub identity: HelperIdentity,
    pub owner: RunnerChildOwner,
    pub metadata: HelperMetadata,
    pub descendant: Option<ProcessIdentity>,
}

#[cfg(test)]
pub(in crate::native::capture) fn fixture_helper_info(
    pid: u32,
    mode: HelperMode,
    owner: RunnerChildOwner,
    metadata: HelperMetadata,
    descendant_pid: Option<u32>,
) -> HelperInfo {
    let pid = Pid::from_raw(pid as i32).expect("test helper PID is positive");
    HelperInfo {
        identity: HelperIdentity {
            process: ProcessIdentity { pid, pgid: pid },
            mode,
        },
        owner,
        metadata,
        descendant: descendant_pid.map(|raw| ProcessIdentity {
            pid: Pid::from_raw(raw as i32).expect("test descendant PID is positive"),
            pgid: pid,
        }),
    }
}

#[cfg(test)]
pub(super) fn journal_admission_records(admission: &HelperAdmission) -> Vec<JournalRecord> {
    match admission {
        HelperAdmission::NotRequested => Vec::new(),
        HelperAdmission::SpawnPending { mode, owner } => {
            vec![JournalRecord::HelperAdmission(
                HelperAdmission::SpawnPending {
                    mode: *mode,
                    owner: *owner,
                },
            )]
        },
        HelperAdmission::NotSpawned {
            mode,
            owner,
            failure,
        } => vec![
            JournalRecord::HelperAdmission(HelperAdmission::SpawnPending {
                mode: *mode,
                owner: *owner,
            }),
            JournalRecord::HelperAdmission(HelperAdmission::NotSpawned {
                mode: *mode,
                owner: *owner,
                failure: failure.clone(),
            }),
        ],
        HelperAdmission::Installed(installed) => {
            let mut records = vec![
                JournalRecord::HelperAdmission(HelperAdmission::SpawnPending {
                    mode: installed.identity.mode,
                    owner: installed.owner,
                }),
                JournalRecord::HelperEnrolled {
                    identity: installed.identity,
                    owner: installed.owner,
                },
            ];
            let mut cursor = InstalledHelperAdmission {
                identity: installed.identity,
                owner: installed.owner,
                descendant: DescendantAdmission::NotPermitted,
                metadata: None,
                startup_failure: None,
            };
            if let Some(metadata) = installed.metadata {
                cursor.metadata = Some(metadata);
                records.push(JournalRecord::HelperAdmission(HelperAdmission::Installed(
                    cursor.clone(),
                )));
            }
            match installed.descendant {
                DescendantAdmission::Installing => {
                    cursor.descendant = DescendantAdmission::Installing;
                    records.push(JournalRecord::HelperAdmission(HelperAdmission::Installed(
                        cursor.clone(),
                    )));
                },
                DescendantAdmission::Installed(descendant) => {
                    cursor.descendant = DescendantAdmission::Installing;
                    records.push(JournalRecord::HelperAdmission(HelperAdmission::Installed(
                        cursor.clone(),
                    )));
                    records.push(JournalRecord::DescendantEnrolled {
                        helper: installed.identity,
                        descendant,
                    });
                    cursor.descendant = DescendantAdmission::Installed(descendant);
                },
                DescendantAdmission::NotPermitted | DescendantAdmission::Absent => {},
            }
            if &cursor != installed {
                records.push(JournalRecord::HelperAdmission(HelperAdmission::Installed(
                    installed.clone(),
                )));
            }
            records
        },
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChildObservation {
    pub admission: InstalledHelperAdmission,
    pub helper_settlement: ChildSettlement,
    pub descendant_settlement: ChildSettlement,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunnerObservation {
    pub verdict: CaseVerdict,
    pub operation: ObservationOperation,
    pub detail: String,
    pub child: Option<ChildObservation>,
    pub diagnostics: ObservationDiagnostics,
    pub native_child_failure: Option<NativeChildFailureFacts>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::native::capture) enum ExpectedCaptureCause {
    Io(std::io::ErrorKind),
    WorkerPanicked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::native::capture) struct NamedCaptureFault {
    pub(in crate::native::capture) case: &'static str,
    pub(in crate::native::capture) input: Option<&'static [u8]>,
    pub(in crate::native::capture) capture_fault: super::CaptureFault,
    pub(in crate::native::capture) expected_operation: ObservationOperation,
    pub(in crate::native::capture) expected_cause: ExpectedCaptureCause,
}

pub(in crate::native::capture) fn named_capture_fault(
    case: &str,
) -> Option<&'static NamedCaptureFault> {
    NAMED_CAPTURE_FAULTS.iter().find(|fault| fault.case == case)
}

pub(in crate::native::capture) fn named_capture_fault_matches(
    fault: &NamedCaptureFault,
    cause: &super::NativeChildCause,
) -> bool {
    fault.expected_cause.matches(cause)
}

pub(in crate::native::capture) fn named_capture_observation_matches(
    fault: &NamedCaptureFault,
    observation: &RunnerObservation,
) -> bool {
    let Some(failure) = &observation.native_child_failure else {
        return false;
    };
    let expected_operation = match fault.expected_operation {
        ObservationOperation::Stdin => super::NativeChildOperation::Stdin,
        ObservationOperation::Observe => super::NativeChildOperation::Observe,
        _ => return false,
    };
    observation.operation == fault.expected_operation
        && failure.primary.operation == expected_operation
        && failure.primary.label == fault.case
        && fault.expected_cause.matches_facts(&failure.primary.cause)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FixturePhase {
    Startup,
    Admission,
    RunnerStartup,
    HelperStartup,
    Running,
    ObservationRecorded,
    Rescue,
    Terminal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FixtureFailureClass {
    Io,
    Protocol,
    Deadline,
    Admission,
    Identity,
    Panic,
    Reap,
    Persistence,
    Transport,
    AuthorityLost,
    Collision,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FixtureFailure {
    pub phase: FixturePhase,
    pub class: FixtureFailureClass,
    pub detail: String,
    pub private_evidence: Vec<capture_custody::PrivateChildEvidence>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WaitResult {
    NotApplicable,
    Reaped(Option<ObservedExit>),
    Alive,
    ExitedUnreaped(Option<ObservedExit>),
    Error(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChildSetResult {
    Echild,
    Remaining(Vec<u32>),
    Error(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BeforeRescueReport {
    pub observation: RunnerObservation,
    pub authority: Option<ServiceAuthority>,
    pub admission: HelperAdmission,
    pub cgroup_pids: Vec<u32>,
    pub cgroup_error: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalReport {
    pub phase: FixturePhase,
    pub failure: Option<FixtureFailure>,
    pub guardian_pid: u32,
    pub runner: WaitResult,
    pub helper: ChildSettlement,
    pub descendant: ChildSettlement,
    pub all_children: ChildSetResult,
    pub cgroup_pids: Vec<u32>,
    pub cgroup_error: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ServiceSpec {
    pub(super) identity: FixtureIdentity,
    pub(super) environment: Vec<String>,
}

#[derive(Default)]
pub(super) struct ControllerLink {
    pub(super) stream: Option<UnixStream>,
    pub(super) failure: Option<String>,
}

#[derive(Clone, Debug)]
pub struct FixtureReport {
    pub case: String,
    pub service: ServiceTerminal,
    pub before_rescue: BeforeRescueReport,
    pub terminal: TerminalReport,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::native::capture) struct FixtureIdentity {
    pub(super) run_id: String,
    pub(super) case: String,
    pub(super) unit: String,
    pub(super) root: String,
    pub(super) executable: String,
    pub(super) entry: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceAuthority {
    pub unit: String,
    pub unit_path: String,
    pub manager_owner: String,
    pub invocation_id: Vec<u8>,
    pub control_group: String,
    pub main_pid: u32,
}

impl Availability {
    pub(super) fn code(self) -> u8 {
        match self {
            Self::NotWaitable => 1,
            Self::Alive => 2,
            Self::Exited => 3,
            Self::Error => 4,
        }
    }

    pub(super) fn from_code(code: u8) -> Result<Self, String> {
        match code {
            1 => Ok(Self::NotWaitable),
            2 => Ok(Self::Alive),
            3 => Ok(Self::Exited),
            4 => Ok(Self::Error),
            _ => Err(format!("invalid fixture availability code {code}")),
        }
    }
}

impl ObservationOperation {
    pub(super) fn from_native_child_operation(operation: super::NativeChildOperation) -> Self {
        match operation {
            super::NativeChildOperation::Prepare | super::NativeChildOperation::Spawn => {
                Self::HelperStartup
            },
            super::NativeChildOperation::Stdin => Self::Stdin,
            super::NativeChildOperation::Observe => Self::Observe,
        }
    }

    pub fn from_label(label: &str) -> Self {
        match label {
            "Drop" => Self::Drop,
            "omitted NativeChild cleanup" => Self::DropOmission,
            "HelperStartup" => Self::HelperStartup,
            "Stdin" => Self::Stdin,
            "Observe" => Self::Observe,
            "Output" => Self::Output,
            "" => Self::None,
            _ => Self::Capture,
        }
    }

    pub(super) fn code(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Capture => 1,
            Self::Drop => 2,
            Self::DropOmission => 3,
            Self::Stdin => 4,
            Self::Observe => 5,
            Self::Output => 6,
            Self::HelperStartup => 7,
        }
    }

    pub(super) fn from_code(code: u8) -> Result<Self, String> {
        match code {
            0 => Ok(Self::None),
            1 => Ok(Self::Capture),
            2 => Ok(Self::Drop),
            3 => Ok(Self::DropOmission),
            4 => Ok(Self::Stdin),
            5 => Ok(Self::Observe),
            6 => Ok(Self::Output),
            7 => Ok(Self::HelperStartup),
            _ => Err(format!("invalid fixture operation {code}")),
        }
    }
}

impl PartialEq<&str> for ObservationOperation {
    fn eq(&self, other: &&str) -> bool {
        *self == Self::from_label(other)
    }
}

impl CaseVerdict {
    pub(super) fn code(&self) -> u8 {
        match self {
            Self::Passed => 0,
            Self::Failed => 1,
            Self::CooperativeTransfer => 2,
            Self::NotObserved => 3,
        }
    }

    pub(super) fn from_code(code: u8) -> Result<Self, String> {
        match code {
            0 => Ok(Self::Passed),
            1 => Ok(Self::Failed),
            2 => Ok(Self::CooperativeTransfer),
            3 => Ok(Self::NotObserved),
            _ => Err(format!("invalid fixture case verdict {code}")),
        }
    }

    pub fn passed(&self) -> bool {
        matches!(self, Self::Passed)
    }
}

impl HelperMode {
    pub(super) fn descendant_expected(self) -> bool {
        matches!(
            self,
            Self::WaitWithDescendant | Self::ExitSuccessWithDescendant
        )
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::WaitWithClosedStdin => "closed-stdin",
            Self::WaitWithoutReading => "blocked-stdin",
            Self::WaitWithDescendant => "wait-with-descendant",
            Self::ReadEmpty => "read-empty",
            Self::ReadAll => "read-all",
            Self::Duplex => "duplex",
            Self::ExitAfterFirstByte => "exit-after-first-byte",
            Self::ExitNonzero => "exit-nonzero",
            Self::ExitSuccessWithDescendant => "exit-success-with-descendant",
            Self::FloodOutput => "flood-output",
            Self::CloseBeforeIdentity => "close-before-identity",
        }
    }

    pub(super) fn from_name(name: &str) -> Result<Self, String> {
        match name {
            "closed-stdin" => Ok(Self::WaitWithClosedStdin),
            "blocked-stdin" => Ok(Self::WaitWithoutReading),
            "wait-with-descendant" => Ok(Self::WaitWithDescendant),
            "read-empty" => Ok(Self::ReadEmpty),
            "read-all" => Ok(Self::ReadAll),
            "duplex" => Ok(Self::Duplex),
            "exit-after-first-byte" => Ok(Self::ExitAfterFirstByte),
            "exit-nonzero" => Ok(Self::ExitNonzero),
            "exit-success-with-descendant" => Ok(Self::ExitSuccessWithDescendant),
            "flood-output" => Ok(Self::FloodOutput),
            "close-before-identity" => Ok(Self::CloseBeforeIdentity),
            _ => Err(format!("unknown fixture helper mode {name:?}")),
        }
    }
}

impl StreamCapability {
    pub fn pipe_capacity(&self) -> Option<NonZeroUsize> {
        match self {
            Self::NonPipe => None,
            Self::Pipe(capacity) => Some(*capacity),
        }
    }
}

impl HelperInfo {
    pub fn stdin_pipe_capacity(&self) -> Option<NonZeroUsize> {
        self.metadata.streams.stdin.pipe_capacity()
    }

    pub fn stdout_pipe_capacity(&self) -> Option<NonZeroUsize> {
        self.metadata.streams.stdout.pipe_capacity()
    }

    pub(super) fn installed_admission(&self) -> InstalledHelperAdmission {
        InstalledHelperAdmission {
            identity: self.identity,
            owner: self.owner,
            descendant: self
                .descendant
                .map_or(DescendantAdmission::Absent, DescendantAdmission::Installed),
            metadata: Some(self.metadata),
            startup_failure: None,
        }
    }
}

impl RunnerObservation {
    pub fn passed(&self) -> bool {
        self.verdict.passed()
    }

    pub fn no_child(passed: bool, detail: impl Into<String>) -> Self {
        Self {
            verdict: if passed {
                CaseVerdict::Passed
            } else {
                CaseVerdict::Failed
            },
            operation: ObservationOperation::None,
            detail: detail.into(),
            child: None,
            diagnostics: ObservationDiagnostics::default(),
            native_child_failure: None,
        }
    }

    pub fn not_observed(detail: impl Into<String>) -> Self {
        Self {
            verdict: CaseVerdict::NotObserved,
            operation: ObservationOperation::None,
            detail: detail.into(),
            child: None,
            diagnostics: ObservationDiagnostics::default(),
            native_child_failure: None,
        }
    }

    pub fn from_parts(
        verdict: CaseVerdict,
        operation: ObservationOperation,
        detail: impl Into<String>,
        child: Option<ChildObservation>,
    ) -> Self {
        Self {
            verdict,
            operation,
            detail: detail.into(),
            child,
            diagnostics: ObservationDiagnostics::default(),
            native_child_failure: None,
        }
    }

    pub fn from_native_child_failure(
        passed: bool,
        failure: &super::NativeChildFailure,
        child: Option<ChildObservation>,
    ) -> Self {
        Self {
            verdict: if passed {
                CaseVerdict::Passed
            } else {
                CaseVerdict::Failed
            },
            operation: ObservationOperation::from_native_child_operation(failure.operation()),
            detail: failure.to_string(),
            child,
            diagnostics: ObservationDiagnostics::default(),
            native_child_failure: Some(failure.facts()),
        }
    }

    pub fn helper(&self) -> Option<&InstalledHelperAdmission> {
        self.child.as_ref().map(|child| &child.admission)
    }

    pub fn helper_settlement(&self) -> Option<&ChildSettlement> {
        self.child.as_ref().map(|child| &child.helper_settlement)
    }

    pub fn descendant_settlement(&self) -> Option<&ChildSettlement> {
        self.child
            .as_ref()
            .map(|child| &child.descendant_settlement)
    }

    pub fn exit_code(&self) -> Option<i32> {
        match self.helper_settlement().and_then(ChildSettlement::exit) {
            Some(ObservedExit::Code(code)) => Some(code),
            Some(ObservedExit::Signal(_)) | None => None,
        }
    }
}

impl ExpectedCaptureCause {
    pub(super) fn matches(self, cause: &super::NativeChildCause) -> bool {
        match (self, cause) {
            (Self::Io(kind), super::NativeChildCause::Io { source, .. }) => source.kind() == kind,
            (Self::WorkerPanicked, super::NativeChildCause::WorkerPanicked(_)) => true,
            _ => false,
        }
    }

    pub(super) fn matches_facts(self, cause: &super::NativeChildCauseFacts) -> bool {
        match (self, cause) {
            (Self::Io(kind), super::NativeChildCauseFacts::Io { error_kind }) => {
                *error_kind == kind.into()
            },
            (Self::WorkerPanicked, super::NativeChildCauseFacts::WorkerPanicked) => true,
            _ => false,
        }
    }
}

impl FixtureFailure {
    pub(super) fn new(
        phase: FixturePhase,
        class: FixtureFailureClass,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            phase,
            class,
            detail: detail.into(),
            private_evidence: Vec::new(),
        }
    }

    pub(super) fn append(&mut self, detail: impl AsRef<str>) {
        self.detail.push_str("; ");
        self.detail.push_str(detail.as_ref());
    }

    pub(super) fn detail_prefix_of(&self, detail: &str) -> bool {
        detail == self.detail
            || detail
                .strip_prefix(&self.detail)
                .is_some_and(|suffix| suffix.starts_with("; "))
    }

    pub(super) fn is_prefix_of(&self, other: &Self) -> bool {
        self.phase == other.phase
            && self.class == other.class
            && self.detail_prefix_of(&other.detail)
            && self
                .private_evidence
                .iter()
                .all(|entry| other.private_evidence.contains(entry))
    }

    pub(super) fn retain_private_evidence(
        &mut self,
        mut evidence: Vec<capture_custody::PrivateChildEvidence>,
    ) {
        if evidence.is_empty() {
            return;
        }
        if self.private_evidence.is_empty() {
            self.private_evidence = evidence;
            let mut index = 0;
            while index < self.private_evidence.len() {
                if self.private_evidence[..index].contains(&self.private_evidence[index]) {
                    self.private_evidence.remove(index);
                } else {
                    index += 1;
                }
            }
            return;
        }
        evidence.retain(|entry| !self.private_evidence.contains(entry));
        for entry in evidence {
            if !self.private_evidence.contains(&entry) {
                self.private_evidence.push(entry);
            }
        }
    }
}

impl TerminalReport {
    pub fn rescue_complete(&self) -> bool {
        matches!(self.runner, WaitResult::Reaped(_))
            && self.helper.complete_or_absent()
            && self.descendant.complete_or_absent()
            && self.all_children == ChildSetResult::Echild
            && self.cgroup_error.is_none()
            && self.cgroup_pids.as_slice() == [self.guardian_pid]
    }
}

impl ControllerLink {
    pub(super) fn lose(
        &mut self,
        phase: FixturePhase,
        detail: impl Into<String>,
    ) -> FixtureFailure {
        let detail = detail.into();
        let retained = self.failure.get_or_insert(detail).clone();
        self.stream.take();
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Transport,
            format!("controller connection lost: {retained}"),
        )
    }
}

impl FixtureReport {
    pub fn service_snapshot(&self) -> &ServiceSnapshot {
        &self.service.snapshot
    }

    pub fn rescue_complete(&self) -> bool {
        self.terminal.rescue_complete()
    }

    pub fn guardian_error(&self) -> Option<&FixtureFailure> {
        self.terminal.failure.as_ref()
    }

    pub fn cgroup_empty_after_service(&self) -> bool {
        self.service.cgroup_empty
    }

    pub fn observation(&self) -> &RunnerObservation {
        &self.before_rescue.observation
    }

    pub fn cgroup_pids_before_rescue(&self) -> &[u32] {
        &self.before_rescue.cgroup_pids
    }

    pub fn cgroup_pids_after_rescue(&self) -> &[u32] {
        &self.terminal.cgroup_pids
    }

    pub fn service_exit_code(&self) -> Option<i32> {
        match self.service.snapshot.exec_main_code {
            1 => Some(self.service.snapshot.exec_main_status),
            _ => None,
        }
    }
}

impl HelperMode {
    pub(super) fn code(self) -> u8 {
        match self {
            Self::WaitWithClosedStdin => 1,
            Self::WaitWithoutReading => 2,
            Self::ReadAll => 3,
            Self::Duplex => 4,
            Self::ExitAfterFirstByte => 5,
            Self::ExitNonzero => 6,
            Self::FloodOutput => 7,
            Self::WaitWithDescendant => 8,
            Self::ExitSuccessWithDescendant => 9,
            Self::ReadEmpty => 10,
            Self::CloseBeforeIdentity => 11,
        }
    }

    pub(super) fn from_code(code: u8) -> Result<Self, String> {
        match code {
            1 => Ok(Self::WaitWithClosedStdin),
            2 => Ok(Self::WaitWithoutReading),
            3 => Ok(Self::ReadAll),
            4 => Ok(Self::Duplex),
            5 => Ok(Self::ExitAfterFirstByte),
            6 => Ok(Self::ExitNonzero),
            7 => Ok(Self::FloodOutput),
            8 => Ok(Self::WaitWithDescendant),
            9 => Ok(Self::ExitSuccessWithDescendant),
            10 => Ok(Self::ReadEmpty),
            11 => Ok(Self::CloseBeforeIdentity),
            _ => Err(format!("invalid fixture helper mode {code}")),
        }
    }
}
