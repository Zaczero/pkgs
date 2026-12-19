use std::any::Any;
use std::fs;
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::time::{Duration, Instant};

use tokio::net::UnixListener;
use tokio::runtime::Builder;

use super::manager::{self, ManagerSession, ServiceSnapshot, ServiceTerminal};
use super::{
    ADMISSION, CASE, CONTROLLER_READY, CONTROLLER_SOCKET, ENTRY, FIXTURE_SEQUENCE, FixtureFailure,
    FixtureFailureClass, FixtureIdentity, FixturePhase, FixtureReport, Frame, GUARDIAN_FINISHED,
    GUARDIAN_READY, GUARDIAN_SOCKET, GuardianCompletion, GuardianJournal, HelperAdmission,
    JournalOutcome, JournalRecord, REPORT_FILE, ROLE, ROOT, RUN_ID, ServiceAuthority, ServiceSpec,
    TerminalDelivery, TestRoot, UNIT, decode_guardian_completion, decode_journal_for_identity,
    process_control_group,
};

const CONTROLLER_TOTAL: Duration = Duration::from_secs(27);
const GUARDIAN_TOTAL: Duration = Duration::from_secs(25);

struct ControllerEvidence {
    service: Option<ServiceSnapshot>,
    service_terminal: Option<ServiceTerminal>,
    completion: Option<GuardianCompletion>,
    failure: Option<FixtureFailure>,
}

#[derive(Clone, Debug)]
struct GuardianReady {
    run_id: String,
    pid: u32,
    subreaper_ready: bool,
    subreaper_detail: String,
    control_group: String,
    startup_error: String,
}

pub(super) fn run_controller(case: &str, entry: &str) -> Result<FixtureReport, String> {
    run_controller_with_mode(case, entry, false)
}

#[allow(
    dead_code,
    reason = "called through the shared fixture entry point in jai_driver tests"
)]
pub(super) fn run_controller_failure_report(
    case: &str,
    entry: &str,
) -> Result<FixtureReport, String> {
    run_controller_with_mode(case, entry, true)
}

fn run_controller_with_mode(
    case: &str,
    entry: &str,
    return_failure_report: bool,
) -> Result<FixtureReport, String> {
    let root = TestRoot::new_in(Path::new("/tmp"), &format!("native-capture-{case}"));
    let root_path = root.path().to_owned();
    match run_controller_in_root(&root, case, entry, return_failure_report) {
        Ok(report) => Ok(report),
        Err(error) => {
            eprintln!(
                "native capture fixture evidence retained at {}",
                root_path.display()
            );
            std::mem::forget(root);
            Err(format!(
                "{error}; fixture evidence retained at {}",
                root_path.display()
            ))
        },
    }
}

fn run_controller_in_root(
    root: &TestRoot,
    case: &str,
    entry: &str,
    return_failure_report: bool,
) -> Result<FixtureReport, String> {
    let started = Instant::now();
    let startup_deadline = started + CONTROLLER_READY;
    let guardian_deadline = started + GUARDIAN_TOTAL;
    let cleanup_deadline = started + CONTROLLER_TOTAL;
    let root_path = root.path();
    let home = root_path.join("home");
    let temp = root_path.join("tmp");
    fs::create_dir(&home).map_err(|error| format!("create fixture home: {error}"))?;
    fs::create_dir(&temp).map_err(|error| format!("create fixture temp: {error}"))?;
    let controller_socket = root_path.join("controller.sock");
    let guardian_socket = root_path.join("guardian.sock");
    let report_path = root_path.join("guardian-report.bin");
    let sequence = FIXTURE_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let unit = format!(
        "jai-native-capture-{}-{sequence}.service",
        std::process::id()
    );
    let executable =
        std::env::current_exe().map_err(|error| format!("resolve fixture executable: {error}"))?;
    let run_id = format!("{}-{sequence}", std::process::id());
    let executable = executable
        .to_str()
        .ok_or_else(|| "fixture executable path is not valid UTF-8".to_owned())?
        .to_owned();
    let root_identity = root_path
        .to_str()
        .ok_or_else(|| "fixture root path is not valid UTF-8".to_owned())?
        .to_owned();
    let identity = FixtureIdentity {
        run_id,
        case: case.to_owned(),
        unit: unit.clone(),
        root: root_identity,
        executable,
        entry: entry.to_owned(),
    };
    let spec = ServiceSpec {
        identity: identity.clone(),
        environment: fixture_environment(
            &identity,
            &home,
            &temp,
            &controller_socket,
            &guardian_socket,
            &report_path,
        ),
    };
    let runtime = Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| format!("build current-thread manager runtime: {error}"))?;
    let runtime_result = panic::catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(run_with_manager(
            &spec,
            &controller_socket,
            startup_deadline,
            guardian_deadline,
            cleanup_deadline,
        ))
    }));
    drop(runtime);
    let evidence = match runtime_result {
        Ok(Ok(evidence)) => evidence,
        Ok(Err(error)) => {
            return Err(controller_failure_report(
                &identity, None, None, None, &error,
            ));
        },
        Err(payload) => ControllerEvidence {
            service: None,
            service_terminal: None,
            completion: None,
            failure: Some(FixtureFailure::new(
                FixturePhase::Terminal,
                FixtureFailureClass::Panic,
                format!(
                    "native capture controller panicked for unit {} run {}: {}",
                    identity.unit,
                    identity.run_id,
                    panic_message(payload.as_ref())
                ),
            )),
        },
    };

    let journal_bytes = fs::read(&report_path)
        .map_err(|error| format!("read guardian journal {}: {error}", report_path.display()));
    let expected_guardian_pid = evidence.service.as_ref().map(|service| service.main_pid);
    let journal = reconcile_postmortem_with_report(
        &identity,
        expected_guardian_pid,
        evidence.completion.as_ref(),
        journal_bytes.as_deref().map_err(String::as_str),
        evidence.failure,
    )
    .map_err(|failure| {
        controller_failure_report(
            &identity,
            evidence.service.as_ref(),
            evidence.service_terminal.as_ref(),
            evidence.completion.as_ref(),
            &failure,
        )
    })?;
    let service = evidence.service.as_ref().ok_or_else(|| {
        "guardian report completed without an admitted service identity".to_owned()
    })?;
    let service_terminal = evidence
        .service_terminal
        .as_ref()
        .ok_or_else(|| "guardian report completed without a service terminal state".to_owned())?;
    if journal
        .before_rescue
        .authority
        .as_ref()
        .is_none_or(|authority| {
            authority.unit != service.unit
                || authority.unit_path != service.unit_path.to_string()
                || authority.manager_owner != service.manager_owner
                || authority.invocation_id != service.invocation_id
                || authority.control_group != service.control_group
                || authority.main_pid != service.main_pid
        })
    {
        return Err("guardian journal authority differs from the admitted service".to_owned());
    }
    if !journal.terminal.rescue_complete() {
        return Err(format!(
            "guardian did not complete exact child reconciliation: {:?}",
            journal.terminal
        ));
    }
    if !return_failure_report && let Some(failure) = journal.terminal.failure.as_ref() {
        return Err(controller_failure_report(
            &identity,
            evidence.service.as_ref(),
            evidence.service_terminal.as_ref(),
            evidence.completion.as_ref(),
            failure,
        ));
    }
    if journal.terminal.guardian_pid != service.main_pid {
        return Err("guardian terminal PID differs from systemd MainPID".to_owned());
    }
    if !service_terminal.cgroup_empty {
        return Err(format!(
            "service cgroup {} remained populated after terminal state",
            service.control_group
        ));
    }
    if service_terminal.snapshot.result != "success"
        || service_terminal.snapshot.exec_main_code != 1
        || service_terminal.snapshot.exec_main_status != 0
    {
        return Err(format!(
            "guardian service did not exit successfully: {:?}",
            service_terminal.snapshot
        ));
    }
    if !matches!(
        service_terminal.snapshot.active_state.as_str(),
        "inactive" | "failed"
    ) {
        return Err(format!(
            "service did not reach terminal state: {:?}",
            service_terminal.snapshot
        ));
    }

    Ok(FixtureReport {
        case: identity.case,
        service: service_terminal.clone(),
        before_rescue: journal.before_rescue,
        terminal: journal.terminal,
    })
}

fn controller_failure_report(
    identity: &FixtureIdentity,
    service: Option<&ServiceSnapshot>,
    terminal: Option<&ServiceTerminal>,
    completion: Option<&GuardianCompletion>,
    failure: &FixtureFailure,
) -> String {
    let service = service.map_or_else(|| "unavailable".to_owned(), |value| format!("{value:?}"));
    let terminal = terminal.map_or_else(|| "unavailable".to_owned(), |value| format!("{value:?}"));
    let outcome = completion.map_or_else(
        || "unavailable".to_owned(),
        |value| format!("{:?}", value.journal),
    );
    let completion =
        completion.map_or_else(|| "unavailable".to_owned(), |value| format!("{value:?}"));
    format!(
        "native capture controller failed in {:?} ({:?}): {}; fixture identity={identity:?}; admitted service={service}; terminal service={terminal}; decoded guardian completion={completion}; decoded journal outcome={outcome}; raw completion bytes=unavailable",
        failure.phase, failure.class, failure.detail
    )
}

async fn run_with_manager(
    spec: &ServiceSpec,
    controller_socket: &Path,
    startup_deadline: Instant,
    guardian_deadline: Instant,
    cleanup_deadline: Instant,
) -> Result<ControllerEvidence, FixtureFailure> {
    let listener = UnixListener::bind(controller_socket).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("bind fixture controller socket: {error}"),
        )
    })?;
    let mut manager = ManagerSession::connect(spec.identity.unit.clone(), startup_deadline).await?;
    let mut service = None;
    let mut service_terminal = None;
    let mut completion = None;
    let mut failure = drive_controller(
        &mut manager,
        &listener,
        spec,
        ControllerDeadlines {
            startup: startup_deadline,
            guardian: guardian_deadline,
            cleanup: cleanup_deadline,
        },
        &mut service,
        &mut service_terminal,
        &mut completion,
    )
    .await
    .err();

    if service_terminal.is_none()
        && let Some(service) = service.as_ref()
        && manager.is_usable()
    {
        if let Err(error) = manager.stop_owned(service, cleanup_deadline).await {
            append_failure(&mut failure, error);
        }
        if manager.is_usable() {
            match manager.wait_for_terminal(service, cleanup_deadline).await {
                Ok(terminal) => service_terminal = Some(terminal),
                Err(error) => append_failure(&mut failure, error),
            }
        }
    }

    if let Err(error) = manager.close(cleanup_deadline).await {
        append_failure(&mut failure, error);
    }
    Ok(ControllerEvidence {
        service,
        service_terminal,
        completion,
        failure,
    })
}

/// Independent deadlines for admitting, observing and cleaning up the service.
struct ControllerDeadlines {
    startup: Instant,
    guardian: Instant,
    cleanup: Instant,
}

async fn drive_controller(
    manager: &mut ManagerSession,
    listener: &UnixListener,
    spec: &ServiceSpec,
    deadlines: ControllerDeadlines,
    service: &mut Option<ServiceSnapshot>,
    service_terminal: &mut Option<ServiceTerminal>,
    completion: &mut Option<GuardianCompletion>,
) -> Result<(), FixtureFailure> {
    let ControllerDeadlines {
        startup: startup_deadline,
        guardian: guardian_deadline,
        cleanup: cleanup_deadline,
    } = deadlines;
    let admitted_service = match manager.start_service(spec, startup_deadline).await {
        Ok(service) => service,
        Err(mut failure) => {
            if matches!(
                manager.start_evidence(),
                manager::StartEvidence::Accepted { .. }
            ) && manager.is_usable()
            {
                match manager.reconcile_accepted_start(cleanup_deadline).await {
                    Ok(reconciled) => *service = Some(reconciled),
                    Err(error) => failure.append(format!(
                        "accepted start reconciliation failed: {}",
                        error.detail
                    )),
                }
            }
            return Err(failure);
        },
    };
    *service = Some(admitted_service.clone());
    manager::verify_service_spec(&admitted_service, spec)?;
    manager::verify_effective_cgroup(&admitted_service)?;
    if admitted_service.active_state != "active" {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Admission,
            format!(
                "fixture service is not active after its start job: {}",
                admitted_service.active_state
            ),
        ));
    }

    let mut controller = manager
        .accept_controller(listener, startup_deadline)
        .await?;
    let ready_frame = manager
        .read_frame(&mut controller, startup_deadline, FixturePhase::Admission)
        .await?;
    if ready_frame.kind != GUARDIAN_READY {
        return Err(protocol_failure(
            FixturePhase::Admission,
            format!(
                "expected guardian readiness, received frame {}",
                ready_frame.kind
            ),
        ));
    }
    let ready = decode_guardian_ready(&ready_frame.payload)?;
    let admitted_service = manager
        .revalidate_before_admission(&admitted_service, startup_deadline)
        .await?;
    manager::verify_effective_cgroup(&admitted_service)?;
    *service = Some(admitted_service.clone());
    let authority = service_authority(&admitted_service);
    let admission = verify_guardian_ready(&ready, &spec.identity, &admitted_service);
    let mut admission_payload = super::Encoder::default();
    admission_payload.byte(u8::from(admission.is_ok()));
    let admission_detail = admission
        .as_ref()
        .map_or_else(|failure| failure.detail.as_str(), |_| "");
    admission_payload
        .string(admission_detail)
        .map_err(|error| protocol_failure(FixturePhase::Admission, error))?;
    super::encode_optional_authority(
        &mut admission_payload,
        admission.is_ok().then_some(&authority),
    )
    .map_err(|error| protocol_failure(FixturePhase::Admission, error))?;
    manager
        .write_frame(
            &mut controller,
            &Frame {
                kind: ADMISSION,
                payload: admission_payload.0,
            },
            startup_deadline,
            FixturePhase::Admission,
        )
        .await?;
    if let Err(mut failure) = admission {
        match read_terminal(
            manager,
            &mut controller,
            &spec.identity,
            admitted_service.main_pid,
            guardian_deadline,
        )
        .await
        {
            Ok(guardian_completion) => *completion = Some(guardian_completion),
            Err(terminal_error) => failure.append(format!(
                "guardian completion {:?} {:?}: {}",
                terminal_error.phase, terminal_error.class, terminal_error.detail
            )),
        }
        return Err(failure);
    }

    let guardian_completion = read_terminal(
        manager,
        &mut controller,
        &spec.identity,
        admitted_service.main_pid,
        guardian_deadline,
    )
    .await?;
    *completion = Some(guardian_completion);
    if let Some(failure) = completion.as_ref().and_then(guardian_completion_failure) {
        return Err(failure);
    }
    *service_terminal = Some(
        manager
            .wait_for_terminal(&admitted_service, cleanup_deadline)
            .await?,
    );
    Ok(())
}

async fn read_terminal(
    manager: &mut ManagerSession,
    controller: &mut tokio::net::UnixStream,
    identity: &FixtureIdentity,
    expected_guardian_pid: u32,
    deadline: Instant,
) -> Result<GuardianCompletion, FixtureFailure> {
    let frame = manager
        .read_frame(controller, deadline, FixturePhase::Terminal)
        .await?;
    if frame.kind != GUARDIAN_FINISHED {
        return Err(protocol_failure(
            FixturePhase::Terminal,
            format!(
                "expected guardian terminal record, received frame {}",
                frame.kind
            ),
        ));
    }
    decode_guardian_completion(&frame.payload, &identity.run_id, expected_guardian_pid).map_err(
        |error| {
            protocol_failure(
                FixturePhase::Terminal,
                format!("decode guardian completion: {error}"),
            )
        },
    )
}

fn reconcile_postmortem(
    identity: &FixtureIdentity,
    expected_guardian_pid: Option<u32>,
    completion: Option<&GuardianCompletion>,
    journal_bytes: Result<&[u8], &str>,
    failure: Option<FixtureFailure>,
) -> Result<GuardianJournal, FixtureFailure> {
    let journal = reconcile_postmortem_with_report(
        identity,
        expected_guardian_pid,
        completion,
        journal_bytes,
        failure,
    )?;
    if let Some(failure) = journal.terminal.failure.as_ref() {
        return Err(failure.clone());
    }
    Ok(journal)
}

fn reconcile_postmortem_with_report(
    identity: &FixtureIdentity,
    expected_guardian_pid: Option<u32>,
    completion: Option<&GuardianCompletion>,
    journal_bytes: Result<&[u8], &str>,
    mut failure: Option<FixtureFailure>,
) -> Result<GuardianJournal, FixtureFailure> {
    let authenticated_completion = if let Some(completion) = completion {
        match validate_completion(identity, expected_guardian_pid, completion) {
            Ok(()) => {
                if let Some(guardian_failure) = guardian_completion_failure(completion) {
                    record_postmortem_failure(&mut failure, guardian_failure, "guardian");
                }
                true
            },
            Err(completion_error) => {
                record_postmortem_failure(&mut failure, completion_error, "completion");
                false
            },
        }
    } else {
        false
    };

    let journal = match journal_bytes {
        Ok(bytes) => match decode_journal_for_identity(bytes, identity) {
            Ok(journal) => Some(journal),
            Err(error) => {
                record_postmortem_failure(
                    &mut failure,
                    FixtureFailure::new(
                        FixturePhase::Terminal,
                        FixtureFailureClass::Persistence,
                        format!("decode guardian journal: {error}"),
                    ),
                    "journal",
                );
                None
            },
        },
        Err(error) => {
            record_postmortem_failure(
                &mut failure,
                FixtureFailure::new(
                    FixturePhase::Terminal,
                    FixtureFailureClass::Persistence,
                    format!("read guardian journal: {error}"),
                ),
                "journal",
            );
            None
        },
    };

    if let Some(completion) = completion {
        if authenticated_completion && let Some(journal) = journal.as_ref() {
            if let TerminalDelivery::Report(report) = &completion.terminal
                && journal.terminal != *report
            {
                record_postmortem_failure(
                    &mut failure,
                    protocol_failure(
                        FixturePhase::Terminal,
                        "guardian socket Terminal differs from the journal Terminal",
                    ),
                    "completion",
                );
            }
            if let Some(delivery_failure) = journal.delivery_failure.as_ref() {
                record_postmortem_failure(
                    &mut failure,
                    delivery_failure.clone(),
                    "journal delivery",
                );
            }
        }
    } else {
        if let Some(journal) = journal.as_ref() {
            if let Some(guardian_failure) = journal.terminal.failure.clone() {
                record_postmortem_failure(
                    &mut failure,
                    guardian_failure,
                    "recovered guardian Terminal",
                );
            }
            if let Some(delivery_failure) = journal.delivery_failure.clone() {
                record_postmortem_failure(
                    &mut failure,
                    delivery_failure,
                    "recovered journal delivery",
                );
            }
        }
        record_postmortem_failure(
            &mut failure,
            protocol_failure(
                FixturePhase::Terminal,
                "controller received no authenticated guardian completion",
            ),
            "completion",
        );
    }

    match (failure, journal) {
        (None, Some(journal)) => Ok(journal),
        (Some(mut failure), Some(mut journal)) => {
            let diagnostics = &journal.before_rescue.observation.diagnostics;
            if diagnostics.custody.is_some() || diagnostics.descendant_error.is_some() {
                failure.append(format!("recorded capture diagnostics={diagnostics:?}"));
            }
            journal.terminal.failure = Some(failure);
            Ok(journal)
        },
        (Some(failure), None) => Err(failure),
        (None, None) => Err(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Persistence,
            "guardian journal is unavailable",
        )),
    }
}

fn validate_completion(
    identity: &FixtureIdentity,
    expected_guardian_pid: Option<u32>,
    completion: &GuardianCompletion,
) -> Result<(), FixtureFailure> {
    if completion.run_id != identity.run_id {
        return Err(protocol_failure(
            FixturePhase::Terminal,
            "guardian completion has a different run identity",
        ));
    }
    super::validate_journal_outcome(&completion.journal)
        .map_err(|error| protocol_failure(FixturePhase::Terminal, error))?;
    let completion_pid = match &completion.terminal {
        TerminalDelivery::Report(report) => {
            if report.phase != FixturePhase::Terminal {
                return Err(protocol_failure(
                    FixturePhase::Terminal,
                    "guardian completion report has a nonterminal phase",
                ));
            }
            if matches!(&completion.journal, JournalOutcome::Failed { .. })
                && report.failure.is_none()
            {
                return Err(protocol_failure(
                    FixturePhase::Terminal,
                    "failed guardian journal completion omits its terminal error",
                ));
            }
            report.guardian_pid
        },
        TerminalDelivery::Unavailable { guardian_pid, .. } => *guardian_pid,
    };
    match expected_guardian_pid {
        Some(expected) if completion_pid == expected && completion_pid != 0 => Ok(()),
        Some(_) => Err(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Identity,
            "guardian completion PID differs from the admitted service",
        )),
        None => Err(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Identity,
            "guardian completion arrived without an admitted service identity",
        )),
    }
}

fn guardian_completion_failure(completion: &GuardianCompletion) -> Option<FixtureFailure> {
    match (&completion.journal, &completion.terminal) {
        (JournalOutcome::TerminalCommitted, TerminalDelivery::Report(report)) => {
            report.failure.clone()
        },
        (
            JournalOutcome::Failed {
                record,
                stage,
                progress,
                committed_records,
            },
            TerminalDelivery::Report(report),
        ) => {
            let mut failure = report.failure.clone().unwrap_or_else(|| {
                protocol_failure(
                    FixturePhase::Terminal,
                    "failed guardian journal completion omits its terminal error",
                )
            });
            let summary = format!("guardian journal {record:?} append failed at {stage:?}");
            if !failure.detail.contains(&summary) {
                failure.append(format!(
                    "{summary} with {progress:?}; {committed_records} records committed"
                ));
            }
            Some(failure)
        },
        (
            outcome,
            TerminalDelivery::Unavailable {
                primary_phase,
                primary_class,
                ..
            },
        ) => {
            let detail = match outcome {
                JournalOutcome::TerminalCommitted => {
                    "guardian terminal details are unavailable after completion encoding failed"
                        .to_owned()
                },
                JournalOutcome::Failed {
                    record,
                    stage,
                    progress,
                    committed_records,
                } => format!(
                    "guardian terminal details are unavailable after completion encoding failed; \
                     journal {record:?} append failed at {stage:?} with {progress:?}; \
                     {committed_records} records committed"
                ),
            };
            Some(FixtureFailure::new(*primary_phase, *primary_class, detail))
        },
    }
}

fn record_postmortem_failure(
    primary: &mut Option<FixtureFailure>,
    secondary: FixtureFailure,
    label: &str,
) {
    super::append_fixture_failure(primary, secondary, label);
}

fn decode_guardian_ready(payload: &[u8]) -> Result<GuardianReady, FixtureFailure> {
    let mut decoder = super::Decoder::new(payload);
    let run_id = decoder.string().map_err(protocol_decode)?;
    let pid = decoder.u32().map_err(protocol_decode)?;
    let subreaper_ready = decoder.boolean().map_err(protocol_decode)?;
    let subreaper_detail = decoder.string().map_err(protocol_decode)?;
    let control_group = decoder.string().map_err(protocol_decode)?;
    let startup_error = decoder.string().map_err(protocol_decode)?;
    decoder.finish().map_err(protocol_decode)?;
    if pid == 0 {
        return Err(protocol_failure(
            FixturePhase::Admission,
            "guardian announced PID 0",
        ));
    }
    Ok(GuardianReady {
        run_id,
        pid,
        subreaper_ready,
        subreaper_detail,
        control_group,
        startup_error,
    })
}

fn verify_guardian_ready(
    ready: &GuardianReady,
    identity: &FixtureIdentity,
    service: &ServiceSnapshot,
) -> Result<(), FixtureFailure> {
    if !ready.startup_error.is_empty() {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Admission,
            format!("guardian startup failed: {}", ready.startup_error),
        ));
    }
    if ready.run_id != identity.run_id {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Identity,
            "guardian announced another run identity",
        ));
    }
    if ready.pid != service.main_pid {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Identity,
            format!(
                "guardian PID {} differs from manager MainPID {}",
                ready.pid, service.main_pid
            ),
        ));
    }
    if !ready.subreaper_ready {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Admission,
            format!(
                "guardian could not become a child subreaper: {}",
                ready.subreaper_detail
            ),
        ));
    }
    if ready.control_group != service.control_group
        || process_control_group(ready.pid).map_err(|error| {
            FixtureFailure::new(
                FixturePhase::Admission,
                FixtureFailureClass::Identity,
                error,
            )
        })? != service.control_group
    {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Identity,
            "guardian is outside the admitted service cgroup",
        ));
    }
    Ok(())
}

fn service_authority(service: &ServiceSnapshot) -> ServiceAuthority {
    ServiceAuthority {
        unit: service.unit.clone(),
        unit_path: service.unit_path.to_string(),
        manager_owner: service.manager_owner.clone(),
        invocation_id: service.invocation_id.clone(),
        control_group: service.control_group.clone(),
        main_pid: service.main_pid,
    }
}

fn fixture_environment(
    identity: &FixtureIdentity,
    home: &Path,
    temp: &Path,
    controller_socket: &Path,
    guardian_socket: &Path,
    report_path: &Path,
) -> Vec<String> {
    let mut environment = vec![
        format!("{ROLE}=guardian"),
        format!("{CASE}={}", identity.case),
        format!("{RUN_ID}={}", identity.run_id),
        format!("{UNIT}={}", identity.unit),
        format!("{ROOT}={}", identity.root),
        format!("{CONTROLLER_SOCKET}={}", controller_socket.display()),
        format!("{GUARDIAN_SOCKET}={}", guardian_socket.display()),
        format!("{REPORT_FILE}={}", report_path.display()),
        format!("{ENTRY}={}", identity.entry),
        format!("HOME={}", home.display()),
        format!("TMPDIR={}", temp.display()),
        "LC_ALL=C".to_owned(),
        "NO_COLOR=1".to_owned(),
    ];
    for name in ["PATH", "LD_LIBRARY_PATH", "RUST_BACKTRACE"] {
        if let Some(value) = std::env::var_os(name) {
            environment.push(format!("{name}={}", value.to_string_lossy()));
        }
    }
    if !environment.iter().any(|entry| entry.starts_with("PATH=")) {
        environment.push("PATH=/usr/bin:/bin".to_owned());
    }
    environment
}

fn append_failure(failure: &mut Option<FixtureFailure>, mut secondary: FixtureFailure) {
    if let Some(primary) = failure {
        primary.retain_private_evidence(std::mem::take(&mut secondary.private_evidence));
        primary.append(format!(
            "cleanup {:?} failure: {}",
            secondary.class, secondary.detail
        ));
    } else {
        *failure = Some(secondary);
    }
}

fn protocol_failure(phase: FixturePhase, detail: impl Into<String>) -> FixtureFailure {
    FixtureFailure::new(phase, FixtureFailureClass::Protocol, detail)
}

fn protocol_decode(error: String) -> FixtureFailure {
    protocol_failure(FixturePhase::Admission, error)
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_owned()
    } else {
        "non-string panic payload".to_owned()
    }
}

#[path = "controller/journal_tests.rs"]
#[cfg(test)]
mod journal_tests;
