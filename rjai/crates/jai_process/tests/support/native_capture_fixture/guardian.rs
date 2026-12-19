use std::os::fd::OwnedFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::panic::{self, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use rustix::event::PollFlags;
use rustix::process::{
    Pid, PidfdFlags, Signal, WaitId, WaitIdOptions, WaitOptions, getpgid, pidfd_open,
    pidfd_send_signal, set_child_subreaper, waitid, waitpid,
};

use super::*;

const RESCUE_RESERVE: Duration = Duration::from_secs(3);

struct RunnerSlot {
    child: Option<Child>,
    pid: u32,
    exit: Option<OwnedFd>,
}

struct InstalledHelper {
    admission: InstalledHelperAdmission,
    exit: OwnedFd,
    descendant_exit: Option<OwnedFd>,
    uncommitted_descendant: Option<(ProcessIdentity, OwnedFd)>,
    stream: Option<UnixStream>,
}

enum HelperOwnerState {
    NotRequested,
    SpawnPending {
        mode: HelperMode,
        owner: RunnerChildOwner,
    },
    NotSpawned,
    Installed(InstalledHelper),
}

struct Guardian {
    identity: FixtureIdentity,
    root: PathBuf,
    entry: String,
    listener: Option<UnixListener>,
    controller: ControllerLink,
    control_group: String,
    guardian_pid: u32,
    subreaper_ready: bool,
    subreaper_detail: String,
    journal: ReportJournal,
    deadline: Instant,
    case_deadline: Instant,
    phase: FixturePhase,
    failure: Option<FixtureFailure>,
    authority: Option<ServiceAuthority>,
    runner: Option<RunnerSlot>,
    runner_stream: Option<UnixStream>,
    helper: HelperOwnerState,
    observation: Option<RunnerObservation>,
    observation_received: bool,
    before_rescue: Option<BeforeRescueReport>,
    runner_result: Option<WaitResult>,
    terminal: bool,
}

pub(super) fn run() -> Result<(), String> {
    let mut guardian = Guardian::create(Instant::now())?;
    let result = panic::catch_unwind(AssertUnwindSafe(|| guardian.drive()));
    let drive_result = match result {
        Ok(result) => result,
        Err(payload) => Err(FixtureFailure::new(
            guardian.phase,
            FixtureFailureClass::Panic,
            format!(
                "private guardian panicked: {}",
                panic_message(payload.as_ref())
            ),
        )),
    };
    guardian.finish(drive_result).map_err(|failure| {
        format!(
            "guardian ended in {:?} ({:?}): {}",
            failure.phase, failure.class, failure.detail
        )
    })
}

impl Guardian {
    fn create(entry_time: Instant) -> Result<Self, String> {
        let root = PathBuf::from(fixture_env(ROOT)?);
        let entry = fixture_env(ENTRY)?;
        let case = fixture_env(CASE)?;
        let unit = fixture_env(UNIT)?;
        let run_id = fixture_env(RUN_ID)?;
        let report_path = PathBuf::from(fixture_env(REPORT_FILE)?);
        let controller_path = PathBuf::from(fixture_env(CONTROLLER_SOCKET)?);
        let listener_path = PathBuf::from(fixture_env(GUARDIAN_SOCKET)?);
        let executable = std::env::current_exe()
            .map_err(|error| format!("resolve guardian executable: {error}"))?;
        let identity = FixtureIdentity {
            run_id,
            case,
            unit,
            root: root.to_string_lossy().into_owned(),
            executable: executable.to_string_lossy().into_owned(),
            entry: entry.clone(),
        };
        let journal =
            ReportJournal::create(&report_path, &identity).map_err(|failure| failure.detail)?;
        let guardian_pid = std::process::id();
        let guardian_id = Pid::from_raw(guardian_pid as i32)
            .ok_or_else(|| "guardian PID is invalid".to_owned())?;
        let subreaper = set_child_subreaper(Some(guardian_id));
        let (subreaper_ready, subreaper_detail) = match subreaper {
            Ok(()) => (true, String::new()),
            Err(error) => (false, format!("enable guardian child subreaper: {error}")),
        };
        let control_group = process_control_group(guardian_pid);
        let mut guardian = Self {
            identity,
            root,
            entry,
            listener: None,
            controller: ControllerLink::default(),
            control_group: control_group.clone().unwrap_or_default(),
            guardian_pid,
            subreaper_ready,
            subreaper_detail,
            journal,
            deadline: entry_time + FIXTURE_DEADLINE,
            case_deadline: entry_time + FIXTURE_DEADLINE - RESCUE_RESERVE,
            phase: FixturePhase::Startup,
            failure: None,
            authority: None,
            runner: None,
            runner_stream: None,
            helper: HelperOwnerState::NotRequested,
            observation: None,
            observation_received: false,
            before_rescue: None,
            runner_result: None,
            terminal: false,
        };
        if let Err(error) = control_group {
            guardian.record_failure(FixtureFailure::new(
                FixturePhase::Startup,
                FixtureFailureClass::Identity,
                error,
            ));
        }
        if !guardian.subreaper_ready {
            guardian.record_failure(FixtureFailure::new(
                FixturePhase::Startup,
                FixtureFailureClass::Admission,
                guardian.subreaper_detail.clone(),
            ));
        }
        if guardian.control_group.is_empty() {
            guardian.record_failure(FixtureFailure::new(
                FixturePhase::Startup,
                FixtureFailureClass::Identity,
                "guardian has no unified cgroup identity",
            ));
        }
        match UnixListener::bind(&listener_path).and_then(|listener| {
            listener.set_nonblocking(true)?;
            Ok(listener)
        }) {
            Ok(listener) => guardian.listener = Some(listener),
            Err(error) => guardian.record_failure(FixtureFailure::new(
                FixturePhase::Startup,
                FixtureFailureClass::Io,
                format!("bind guardian socket: {error}"),
            )),
        }
        guardian.controller.stream =
            match manager::connect_private_socket(&controller_path, guardian.startup_deadline()) {
                Ok(stream) => Some(stream),
                Err(error) => {
                    guardian.controller.failure = Some(error.detail.clone());
                    guardian.record_failure(error);
                    None
                },
            };
        Ok(guardian)
    }

    fn drive(&mut self) -> Result<RunnerObservation, FixtureFailure> {
        self.send_ready()?;
        let authority = self.receive_admission()?;
        self.authority = Some(authority);
        self.set_phase(FixturePhase::RunnerStartup)?;
        self.spawn_runner()?;
        self.receive_runner()
    }

    fn set_phase(&mut self, phase: FixturePhase) -> Result<(), FixtureFailure> {
        if self.phase == phase || self.terminal {
            return Ok(());
        }
        self.phase = phase;
        let record = JournalRecord::Phase(phase);
        self.journal
            .append(&record)
            .map_err(|failure| failure.to_fixture_failure())
    }

    fn set_rescue_phase(&mut self) {
        if self.phase == FixturePhase::Rescue || self.terminal {
            return;
        }
        self.phase = FixturePhase::Rescue;
        if self.journal.is_open()
            && let Err(failure) = self
                .journal
                .append(&JournalRecord::Phase(FixturePhase::Rescue))
        {
            self.record_failure(failure.to_fixture_failure());
        }
    }

    fn record_failure(&mut self, failure: FixtureFailure) {
        append_fixture_failure(&mut self.failure, failure, "guardian");
    }

    fn finish(
        &mut self,
        result: Result<RunnerObservation, FixtureFailure>,
    ) -> Result<(), FixtureFailure> {
        if self.terminal {
            return self.failure.clone().map_or(Ok(()), Err);
        }
        if let Err(failure) = result {
            self.record_failure(failure);
        }
        if self.observation.is_none() {
            let detail = self
                .failure
                .as_ref()
                .map_or("runner did not report an observation", |failure| {
                    failure.detail.as_str()
                });
            self.observation = Some(RunnerObservation::not_observed(detail));
        }
        let observation =
            self.observation.as_ref().cloned().unwrap_or_else(|| {
                RunnerObservation::not_observed("runner observation unavailable")
            });
        let cooperative_transfer = observation.verdict == CaseVerdict::CooperativeTransfer;
        if observation.verdict == CaseVerdict::NotObserved && self.failure.is_none() {
            self.record_failure(FixtureFailure::new(
                self.phase,
                FixtureFailureClass::Protocol,
                format!("runner did not observe its case: {}", observation.detail),
            ));
        }
        if self.before_rescue.is_none() {
            let (cgroup_pids, cgroup_error) = match cgroup_processes(&self.control_group) {
                Ok(pids) => (pids, None),
                Err(error) => {
                    let error = error.to_string();
                    self.record_failure(FixtureFailure::new(
                        FixturePhase::ObservationRecorded,
                        FixtureFailureClass::Io,
                        error.clone(),
                    ));
                    (Vec::new(), Some(error))
                },
            };
            let report = BeforeRescueReport {
                observation,
                authority: self.authority.clone(),
                admission: self.journal.committed_admission(),
                cgroup_pids,
                cgroup_error,
            };
            self.before_rescue = Some(report.clone());
            if self.journal.is_open()
                && let Err(failure) = self.journal.append(&JournalRecord::BeforeRescue(report))
            {
                self.record_failure(failure.to_fixture_failure());
            }
        }

        if cooperative_transfer {
            let deadline = self.rescue_operation_deadline();
            let stop_error = match &mut self.helper {
                HelperOwnerState::Installed(helper) => {
                    let result = match helper.stream.as_mut() {
                        Some(stream) => write_frame(
                            stream,
                            Frame {
                                kind: HELPER_STOP,
                                payload: Vec::new(),
                            },
                            deadline,
                            FixturePhase::Rescue,
                            Some(&mut self.controller),
                        ),
                        None => Err(protocol_failure(
                            FixturePhase::Rescue,
                            "cooperative helper has no control stream",
                        )),
                    };
                    helper.stream.take();
                    result.err()
                },
                HelperOwnerState::NotRequested
                | HelperOwnerState::SpawnPending { .. }
                | HelperOwnerState::NotSpawned => Some(protocol_failure(
                    FixturePhase::Rescue,
                    "cooperative transfer has no installed helper",
                )),
            };
            if let Some(error) = stop_error {
                self.record_failure(error);
                let signal_errors = if let HelperOwnerState::Installed(helper) = &self.helper {
                    [
                        signal_installed_helper(helper).err(),
                        signal_installed_descendant(helper).err(),
                    ]
                } else {
                    [None, None]
                };
                for error in signal_errors.into_iter().flatten() {
                    self.record_failure(error);
                }
            }
        }

        let acknowledgment_deadline = self.rescue_operation_deadline();
        let acknowledgment_error = if let Some(stream) = self.runner_stream.as_mut() {
            let kind = runner_acknowledgment(
                self.observation_received,
                self.journal.before_rescue_committed(),
            );
            let mut payload = super::Encoder::default();
            payload
                .string(&self.identity.run_id)
                .map_err(|error| protocol_failure(FixturePhase::ObservationRecorded, error))?;
            write_frame(
                stream,
                Frame {
                    kind,
                    payload: payload.0,
                },
                acknowledgment_deadline,
                FixturePhase::ObservationRecorded,
                Some(&mut self.controller),
            )
            .err()
        } else {
            None
        };
        if let Some(error) = acknowledgment_error {
            self.record_failure(error);
        }
        self.set_rescue_phase();

        let runner_result = self.reap_runner();
        self.runner_result = Some(runner_result.clone());
        if !matches!(runner_result, WaitResult::Reaped(_)) {
            self.record_failure(wait_failure(
                FixturePhase::Rescue,
                "runner was not reaped",
                &runner_result,
            ));
        }

        if let Some(observation) = self.observation.as_mut() {
            let evidence = std::mem::take(&mut observation.diagnostics.private_evidence);
            if !evidence.is_empty() {
                let failure = self.failure.get_or_insert_with(|| {
                    FixtureFailure::new(
                        FixturePhase::Rescue,
                        FixtureFailureClass::Reap,
                        "capture consumed an unregistered child",
                    )
                });
                failure.retain_private_evidence(evidence);
            }
        }
        let committed_admission = self.journal.committed_admission();
        let needs_private_evidence =
            matches!(committed_admission, HelperAdmission::SpawnPending { .. });
        let private_evidence_ready = !needs_private_evidence || self.reserve_private_evidence(2);
        let (helper, descendant) = if private_evidence_ready {
            self.rescue_helper()
        } else {
            (
                ChildSettlement::Unavailable("private cleanup evidence cannot be retained".into()),
                ChildSettlement::Unavailable("private cleanup evidence cannot be retained".into()),
            )
        };
        let (helper, descendant) = super::settlement::classify_terminal_settlement(
            &committed_admission,
            helper,
            descendant,
            self.failure
                .as_mut()
                .map(|failure| &mut failure.private_evidence),
        );
        let all_children = self.inspect_all_children();
        if all_children != ChildSetResult::Echild {
            self.record_failure(FixtureFailure::new(
                FixturePhase::Terminal,
                FixtureFailureClass::Reap,
                format!("guardian child set is not empty: {all_children:?}"),
            ));
        }
        let (cgroup_pids, cgroup_error) = match cgroup_processes(&self.control_group) {
            Ok(pids) => (pids, None),
            Err(error) => {
                let error = error.to_string();
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Terminal,
                    FixtureFailureClass::Io,
                    error.clone(),
                ));
                (Vec::new(), Some(error))
            },
        };
        if cgroup_error.is_none() && cgroup_pids.as_slice() != [self.guardian_pid] {
            self.record_failure(FixtureFailure::new(
                FixturePhase::Terminal,
                FixtureFailureClass::Reap,
                format!("unexpected terminal service cgroup members: {cgroup_pids:?}"),
            ));
        }
        let mut terminal_report = TerminalReport {
            phase: FixturePhase::Terminal,
            failure: self.failure.clone(),
            guardian_pid: self.guardian_pid,
            runner: runner_result,
            helper,
            descendant,
            all_children,
            cgroup_pids,
            cgroup_error,
        };
        self.phase = FixturePhase::Terminal;
        self.terminal = true;
        let journal_outcome =
            append_terminal_record(&mut self.journal, &mut terminal_report, &mut self.failure);
        let completion = GuardianCompletion {
            run_id: self.identity.run_id.clone(),
            journal: journal_outcome.clone(),
            terminal: TerminalDelivery::Report(terminal_report),
        };
        let completion_bytes = match prepare_completion_delivery(&completion) {
            Ok((bytes, preparation_failure)) => {
                if let Some(failure) = preparation_failure {
                    self.record_failure(failure);
                }
                Some(bytes)
            },
            Err(failure) => {
                append_delivery_failure(&mut self.journal, failure, &mut self.failure);
                None
            },
        };
        let delivery_failure = match completion_bytes {
            Some(bytes) => match self.controller.stream.as_mut() {
                Some(controller) => write_exact_deadline(
                    controller,
                    &bytes,
                    self.deadline,
                    FixturePhase::Terminal,
                    None,
                )
                .err(),
                None => Some(FixtureFailure::new(
                    FixturePhase::Terminal,
                    FixtureFailureClass::Transport,
                    self.controller
                        .failure
                        .clone()
                        .unwrap_or_else(|| "controller stream is unavailable".to_owned()),
                )),
            },
            None => None,
        };
        match delivery_failure {
            Some(failure) => {
                let report_failure = failure.clone();
                append_delivery_failure(&mut self.journal, failure, &mut self.failure);
                Err(self.failure.clone().unwrap_or(report_failure))
            },
            None => Ok(()),
        }
    }

    fn startup_deadline(&self) -> Instant {
        self.deadline.min(Instant::now() + CONTROLLER_READY)
    }

    fn operation_deadline(&self) -> Instant {
        self.case_deadline.min(Instant::now() + CONTROLLER_READY)
    }

    fn rescue_operation_deadline(&self) -> Instant {
        self.deadline.min(Instant::now() + CONTROLLER_READY)
    }
}

impl Drop for Guardian {
    #[expect(
        clippy::let_underscore_must_use,
        reason = "fallback finalization records the failure in the journal and cannot unwind from Drop"
    )]
    fn drop(&mut self) {
        if self.terminal {
            return;
        }
        let fallback = self.failure.clone().unwrap_or_else(|| {
            FixtureFailure::new(
                self.phase,
                FixtureFailureClass::Panic,
                "guardian owner dropped before explicit finalization",
            )
        });
        let _ = panic::catch_unwind(AssertUnwindSafe(|| self.finish(Err(fallback))));
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ChildObservationState {
    NotChild,
    Alive,
    Exited,
    Error(String),
}

fn observe_child(pid: u32) -> ChildObservationState {
    let pid = match valid_pid(pid, FixturePhase::Rescue) {
        Ok(pid) => pid,
        Err(error) => return ChildObservationState::Error(error.detail),
    };
    match waitid(
        WaitId::Pid(pid),
        WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
    ) {
        Ok(None) => ChildObservationState::Alive,
        Ok(Some(_)) => ChildObservationState::Exited,
        Err(error) if error == rustix::io::Errno::CHILD => ChildObservationState::NotChild,
        Err(error) => ChildObservationState::Error(error.to_string()),
    }
}

fn signal_installed_helper(helper: &InstalledHelper) -> Result<(), FixtureFailure> {
    signal_installed_process(&helper.exit, helper.admission.identity.process, "helper")
}

fn signal_installed_descendant(helper: &InstalledHelper) -> Result<(), FixtureFailure> {
    let (identity, pidfd) = match helper.admission.descendant {
        super::DescendantAdmission::Installed(identity) => (
            identity,
            helper.descendant_exit.as_ref().ok_or_else(|| {
                FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Identity,
                    "installed descendant has no retained pidfd",
                )
            })?,
        ),
        super::DescendantAdmission::Installing => helper
            .uncommitted_descendant
            .as_ref()
            .map(|(identity, pidfd)| (*identity, pidfd))
            .ok_or_else(|| {
                FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Identity,
                    "uncommitted descendant has no retained pidfd",
                )
            })?,
        super::DescendantAdmission::NotPermitted | super::DescendantAdmission::Absent => {
            return Ok(());
        },
    };
    signal_installed_process(pidfd, identity, "descendant")
}

fn signal_installed_process(
    pidfd: &OwnedFd,
    identity: ProcessIdentity,
    role: &str,
) -> Result<(), FixtureFailure> {
    match pidfd_send_signal(pidfd, Signal::KILL) {
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(FixtureFailure::new(
            FixturePhase::Rescue,
            FixtureFailureClass::Reap,
            format!(
                "terminate authenticated {role} {} through its pidfd: {error}",
                identity.pid.as_raw_nonzero()
            ),
        )),
    }
}

fn wait_and_reap(
    pid: u32,
    pidfd: &OwnedFd,
    deadline: Instant,
    phase: FixturePhase,
    failure: &mut Option<FixtureFailure>,
    controller: &mut ControllerLink,
) -> ChildSettlement {
    if let Err(mut error) = super::wait_fd(pidfd, PollFlags::IN, deadline, phase, Some(controller))
    {
        error.append(format!("waiting for child {pid} exit readiness"));
        append_failure(failure, error.clone());
        if let Err(signal_error) = pidfd_send_signal(pidfd, Signal::KILL)
            && signal_error != rustix::io::Errno::SRCH
        {
            append_failure(
                failure,
                FixtureFailure::new(
                    phase,
                    FixtureFailureClass::Reap,
                    format!("terminate exact child {pid}: {signal_error}"),
                ),
            );
        }
        if let Err(mut final_error) =
            super::wait_fd(pidfd, PollFlags::IN, deadline, phase, Some(controller))
        {
            final_error.append(format!("child {pid} did not exit after termination"));
            append_failure(failure, final_error);
            return ChildSettlement::Unavailable(
                "child exit readiness unavailable after termination".to_owned(),
            );
        }
    }
    let pid_number = pid;
    let pid = match valid_pid(pid_number, phase) {
        Ok(pid) => pid,
        Err(error) => {
            append_failure(failure, error.clone());
            return ChildSettlement::Failed(error.detail);
        },
    };
    loop {
        match waitpid(Some(pid), WaitOptions::empty()) {
            Ok(Some((waited_pid, status))) => {
                let result = super::capture_custody::copy_wait_child(waited_pid, status)
                    .map_err(|error| error.to_string())
                    .and_then(|exit| super::settlement::guardian_consumed(pid_number, exit));
                match result {
                    Ok(consumed) => return consumed,
                    Err(detail) => {
                        append_failure(
                            failure,
                            FixtureFailure::new(phase, FixtureFailureClass::Reap, detail.clone()),
                        );
                        return ChildSettlement::Failed(detail);
                    },
                }
            },
            Ok(None) => {
                let detail = format!("waitid returned no exit status for ready child {pid_number}");
                append_failure(
                    failure,
                    FixtureFailure::new(phase, FixtureFailureClass::Reap, detail.clone()),
                );
                return ChildSettlement::Failed(detail);
            },
            Err(error) if error == rustix::io::Errno::INTR => continue,
            Err(error) => {
                let detail = format!("reap exact child {pid_number}: {error}");
                append_failure(
                    failure,
                    FixtureFailure::new(phase, FixtureFailureClass::Reap, detail.clone()),
                );
                return ChildSettlement::Failed(detail);
            },
        }
    }
}

fn append_failure(failure: &mut Option<FixtureFailure>, mut secondary: FixtureFailure) {
    if let Some(primary) = failure {
        primary.retain_private_evidence(std::mem::take(&mut secondary.private_evidence));
        primary.append(format!(
            "{:?} {:?}: {}",
            secondary.phase, secondary.class, secondary.detail
        ));
    } else {
        *failure = Some(secondary);
    }
}

fn valid_pid(pid: u32, phase: FixturePhase) -> Result<Pid, FixtureFailure> {
    i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or_else(|| {
            FixtureFailure::new(
                phase,
                FixtureFailureClass::Identity,
                format!("invalid process identity {pid}"),
            )
        })
}

fn verify_process_group(
    pid: u32,
    expected_group: u32,
    expected_leader: u32,
) -> Result<(), FixtureFailure> {
    let actual = getpgid(Some(valid_pid(pid, FixturePhase::HelperStartup)?))
        .map_err(|error| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                format!("read process group for {pid}: {error}"),
            )
        })?
        .as_raw_nonzero()
        .get() as u32;
    if actual != expected_group || expected_group != expected_leader {
        return Err(FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Identity,
            format!(
                "process {pid} has group {actual}, expected authenticated group {expected_group}"
            ),
        ));
    }
    Ok(())
}

fn exit_from_status(status: std::process::ExitStatus) -> Option<super::ObservedExit> {
    use std::os::unix::process::ExitStatusExt;
    if let Some(code) = status.code() {
        Some(super::ObservedExit::Code(code))
    } else {
        status.signal().map(super::ObservedExit::Signal)
    }
}

fn retain_runner_startup_cause(
    observation: &RunnerObservation,
    failure: &mut Option<FixtureFailure>,
) {
    if let Some(cause) = &observation.diagnostics.startup_failure {
        append_fixture_failure(failure, cause.clone(), "runner startup");
    }
}

pub(super) fn prepare_startup_settlement(
    run_id: &str,
    admission: &HelperAdmission,
    primary: FixtureFailure,
    failure: &mut Option<FixtureFailure>,
) -> Result<Vec<u8>, FixtureFailure> {
    append_fixture_failure(failure, primary, "startup");
    let result = (|| {
        let mut payload = super::Encoder::default();
        payload.string(run_id)?;
        super::settlement::encode_helper_admission(&mut payload, admission)?;
        super::encode_failure(
            &mut payload,
            failure.as_ref().expect("startup cause is retained"),
        )?;
        Ok::<_, String>(payload.0)
    })();
    result.map_err(|detail| {
        append_fixture_failure(
            failure,
            protocol_failure(FixturePhase::HelperStartup, detail),
            "startup settlement encoding",
        );
        failure.as_ref().expect("startup cause is retained").clone()
    })
}

fn protocol_failure(phase: FixturePhase, detail: impl Into<String>) -> FixtureFailure {
    FixtureFailure::new(phase, FixtureFailureClass::Protocol, detail)
}

fn protocol_decode_startup(detail: String) -> FixtureFailure {
    protocol_failure(FixturePhase::HelperStartup, detail)
}

fn verify_peer_pid(
    stream: &UnixStream,
    expected: u32,
    phase: FixturePhase,
    role: &str,
) -> Result<(), FixtureFailure> {
    let credentials = rustix::net::sockopt::socket_peercred(stream).map_err(|error| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Identity,
            format!("read {role} socket peer credentials: {error}"),
        )
    })?;
    let actual = credentials.pid.as_raw_nonzero().get() as u32;
    if actual != expected {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Identity,
            format!("{role} socket peer PID {actual} differs from installed PID {expected}"),
        ));
    }
    Ok(())
}

fn decode_helper_start_failure(
    payload: &[u8],
) -> Result<(String, super::HelperIdentity, FixtureFailure), FixtureFailure> {
    let mut decoder = super::Decoder::new(payload);
    let run_id = decoder.string().map_err(protocol_decode_startup)?;
    let identity =
        super::settlement::decode_helper_identity(&mut decoder).map_err(protocol_decode_startup)?;
    let failure = super::decode_failure(&mut decoder).map_err(protocol_decode_startup)?;
    decoder.finish().map_err(protocol_decode_startup)?;
    if failure.phase != FixturePhase::HelperStartup {
        return Err(protocol_failure(
            FixturePhase::HelperStartup,
            "helper startup failure has the wrong phase",
        ));
    }
    Ok((run_id, identity, failure))
}

fn decode_helper_metadata_envelope(
    payload: &[u8],
) -> Result<(String, super::HelperIdentity, HelperMetadata), FixtureFailure> {
    let mut decoder = super::Decoder::new(payload);
    let run_id = decoder.string().map_err(protocol_decode_startup)?;
    let identity =
        super::settlement::decode_helper_identity(&mut decoder).map_err(protocol_decode_startup)?;
    let metadata =
        super::settlement::decode_helper_metadata(&mut decoder).map_err(protocol_decode_startup)?;
    decoder.finish().map_err(protocol_decode_startup)?;
    Ok((run_id, identity, metadata))
}

fn decode_descendant_spawn_failure(
    payload: &[u8],
) -> Result<(String, super::HelperIdentity, FixtureFailure), FixtureFailure> {
    decode_helper_start_failure(payload)
}

fn decode_descendant_identity_envelope(
    payload: &[u8],
) -> Result<(String, super::HelperIdentity, ProcessIdentity), FixtureFailure> {
    super::decode_descendant_identity_envelope(payload).map_err(protocol_decode_startup)
}

fn encode_descendant_identity_envelope(
    run_id: &str,
    helper: super::HelperIdentity,
    descendant: ProcessIdentity,
) -> Result<Vec<u8>, String> {
    let mut encoder = super::Encoder::default();
    encoder.string(run_id)?;
    super::settlement::encode_helper_identity(&mut encoder, helper);
    super::settlement::encode_process_identity(&mut encoder, descendant);
    Ok(encoder.0)
}

fn wait_failure(phase: FixturePhase, subject: &str, result: &WaitResult) -> FixtureFailure {
    FixtureFailure::new(
        phase,
        FixtureFailureClass::Reap,
        format!("{subject}: {result:?}"),
    )
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_owned()
    } else {
        "non-string panic payload".to_owned()
    }
}

#[path = "guardian/cleanup.rs"]
mod cleanup;
#[path = "guardian/helper_startup.rs"]
mod helper_startup;
#[path = "guardian/observation.rs"]
mod observation;
#[path = "guardian/runner_admission.rs"]
mod runner_admission;
#[cfg(test)]
#[path = "guardian/tests.rs"]
mod tests;
