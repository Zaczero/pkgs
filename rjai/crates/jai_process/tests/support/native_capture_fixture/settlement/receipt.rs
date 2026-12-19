use super::*;

impl ChildSettlement {
    pub fn is_consumed(&self) -> bool {
        matches!(self, Self::RunnerConsumed(_) | Self::GuardianConsumed(_))
    }

    pub fn is_runner_consumed(&self) -> bool {
        matches!(self, Self::RunnerConsumed(_))
    }

    pub fn is_guardian_consumed(&self) -> bool {
        matches!(self, Self::GuardianConsumed(_))
    }

    pub fn complete_or_absent(&self) -> bool {
        self.is_consumed() || *self == Self::Absent
    }

    pub fn exit(&self) -> Option<ObservedExit> {
        match self {
            Self::RunnerConsumed(ConsumedWait::DirectChild { status, .. }) => status
                .code()
                .map(ObservedExit::Code)
                .or_else(|| status.signal().map(ObservedExit::Signal)),
            Self::RunnerConsumed(ConsumedWait::GroupExit(exit)) | Self::GuardianConsumed(exit) => {
                Some(if exit.code == 1 {
                    ObservedExit::Code(exit.status)
                } else {
                    ObservedExit::Signal(exit.status)
                })
            },
            _ => None,
        }
    }
}

pub(in crate::native::capture::native_capture_fixture) fn project_capture_receipt(
    snapshot: &ReceiptSnapshot,
    run_id: &str,
    installed: &InstalledHelperAdmission,
) -> Result<CaptureReceiptProjection, String> {
    if snapshot.run_id.as_ref() != run_id {
        return Err("runner settlement belongs to a different run".to_owned());
    }
    let helper_pid = installed.identity.process.pid.as_raw_nonzero().get() as u32;
    let CaptureRecord::Owned {
        helper, descendant, ..
    } = snapshot.record
    else {
        return Err("NativeChild admission has no installed capture receipt".to_owned());
    };
    let helper = project_member(helper, helper_pid, "helper")?;
    let descendant = match (installed.descendant, descendant) {
        (
            DescendantAdmission::NotPermitted,
            DescendantSlot::NotPermitted | DescendantSlot::Absent,
        )
        | (DescendantAdmission::Absent, DescendantSlot::Absent) => ReceiptMemberProjection::Absent,
        (
            DescendantAdmission::Absent,
            DescendantSlot::NotPermitted | DescendantSlot::Installing,
        ) if installed.startup_failure.is_some() => ReceiptMemberProjection::Absent,
        (DescendantAdmission::Installing, DescendantSlot::Installing) => {
            ReceiptMemberProjection::Installing
        },
        (DescendantAdmission::Installing, DescendantSlot::NotPermitted)
        | (
            DescendantAdmission::Installed(_),
            DescendantSlot::NotPermitted | DescendantSlot::Installing,
        ) if installed.startup_failure.is_some() => ReceiptMemberProjection::Installing,
        (DescendantAdmission::Installed(identity), DescendantSlot::Registered(slot))
            if slot.pid() == identity.pid.as_raw_nonzero().get() as u32 =>
        {
            project_member(
                slot,
                identity.pid.as_raw_nonzero().get() as u32,
                "descendant",
            )?
        },
        _ => {
            return Err(
                "runner settlement descendant differs from authenticated admission".to_owned(),
            );
        },
    };
    Ok(CaptureReceiptProjection { helper, descendant })
}

fn project_member(
    slot: ChildSlot,
    expected_pid: u32,
    member: &str,
) -> Result<ReceiptMemberProjection, String> {
    match slot {
        ChildSlot::Pending(pid) if pid == expected_pid => Ok(ReceiptMemberProjection::Pending(pid)),
        ChildSlot::Consumed(wait) if wait.pid() == expected_pid => {
            validate_wait(wait)?;
            Ok(ReceiptMemberProjection::Consumed(wait))
        },
        _ => Err(format!(
            "runner settlement {member} differs from authenticated admission"
        )),
    }
}

pub(in crate::native::capture::native_capture_fixture) fn admit_runner(
    snapshot: Option<&ReceiptSnapshot>,
    run_id: &str,
    installed: &InstalledHelperAdmission,
) -> Result<Option<RunnerSettlement>, String> {
    let Some(record) = runner_receipt(snapshot, run_id, installed)? else {
        return Ok(None);
    };
    let CaptureRecord::Owned {
        helper,
        descendant,
        teardown,
        fault,
    } = record
    else {
        return Ok(None);
    };
    if fault.is_some() {
        return Err("runner settlement has a retention fault".to_owned());
    }
    if teardown != Teardown::Finished(DrainEnd::Echild) {
        return Err("runner settlement group drainage is incomplete".to_owned());
    }
    let ChildSlot::Consumed(helper) = helper else {
        return Err("runner settlement helper has no consuming receipt".to_owned());
    };
    validate_wait(helper)?;
    let descendant = match (installed.descendant, descendant) {
        (DescendantAdmission::Absent, DescendantSlot::Absent) => None,
        (
            DescendantAdmission::Installed(_),
            DescendantSlot::Registered(ChildSlot::Consumed(wait)),
        ) => {
            validate_wait(wait)?;
            Some(wait)
        },
        (DescendantAdmission::NotPermitted | DescendantAdmission::Installing, _) => {
            return Err("runner settlement descendant admission is incomplete".to_owned());
        },
        _ => return Err("runner settlement descendant has no consuming receipt".to_owned()),
    };
    Ok(Some(RunnerSettlement { helper, descendant }))
}

pub(in crate::native::capture::native_capture_fixture) fn runner_receipt(
    snapshot: Option<&ReceiptSnapshot>,
    run_id: &str,
    installed: &InstalledHelperAdmission,
) -> Result<Option<CaptureRecord>, String> {
    let Some(snapshot) = snapshot else {
        return Ok(None);
    };
    if installed.owner != RunnerChildOwner::NativeChild {
        return match snapshot.record {
            CaptureRecord::NotSpawned => Ok(None),
            CaptureRecord::Owned { .. } => {
                Err("raw-control helper has a NativeChild custody receipt".to_owned())
            },
        };
    }
    project_capture_receipt(snapshot, run_id, installed)?;
    Ok(Some(snapshot.record))
}

pub(in crate::native::capture::native_capture_fixture) fn validate_startup_admission_prefix(
    runner: &InstalledHelperAdmission,
    guardian: &InstalledHelperAdmission,
) -> Result<(), String> {
    if runner.identity != guardian.identity || runner.owner != guardian.owner {
        return Err("runner startup admission differs from guardian identity".to_owned());
    }
    let descendant_prefix = match (runner.descendant, guardian.descendant) {
        (runner, guardian) if runner == guardian => true,
        (DescendantAdmission::NotPermitted, _) => true,
        (DescendantAdmission::Installing, DescendantAdmission::Absent)
        | (DescendantAdmission::Installing, DescendantAdmission::Installed(_)) => true,
        (DescendantAdmission::Absent, DescendantAdmission::Installed(_)) => false,
        _ => false,
    };
    let metadata_prefix = match (runner.metadata, guardian.metadata) {
        (None, _) => true,
        (Some(runner), Some(guardian)) => runner == guardian,
        (Some(_), None) => false,
    };
    let failure_prefix = match (&runner.startup_failure, &guardian.startup_failure) {
        (None, _) => true,
        (Some(runner), Some(guardian)) => runner.is_prefix_of(guardian),
        (Some(_), None) => false,
    };
    if descendant_prefix && metadata_prefix && failure_prefix {
        Ok(())
    } else {
        Err("runner startup admission is not a committed prefix of guardian admission".to_owned())
    }
}

pub(super) fn validate_wait(wait: ConsumedWait) -> Result<(), String> {
    match wait {
        ConsumedWait::DirectChild { pid, status }
            if pid > 0
                && pid <= i32::MAX as u32
                && (status.code().is_some() || status.signal().is_some()) =>
        {
            Ok(())
        },
        ConsumedWait::GroupExit(exit) if exit.valid() => Ok(()),
        _ => Err("settlement consuming receipt has an invalid PID or terminal status".to_owned()),
    }
}

pub(in crate::native::capture::native_capture_fixture) fn guardian_consumed(
    expected: u32,
    exit: GroupExit,
) -> Result<ChildSettlement, String> {
    if expected != exit.pid || !exit.valid() {
        return Err("guardian consuming result differs from the registered child".to_owned());
    }
    Ok(ChildSettlement::GuardianConsumed(exit))
}

pub(in crate::native::capture::native_capture_fixture) fn validate_observation(
    observation: &super::RunnerObservation,
    run_id: &str,
    admission: &HelperAdmission,
) -> Result<(), String> {
    if let Some(failure) = &observation.diagnostics.startup_failure
        && (observation.operation != super::ObservationOperation::HelperStartup
            || observation.verdict != super::CaseVerdict::Failed
            || failure.phase != super::FixturePhase::HelperStartup
            || !failure.detail_prefix_of(&observation.detail))
    {
        return Err("runner startup cause differs from its failed observation".to_owned());
    }
    let Some(child) = &observation.child else {
        return match admission {
            HelperAdmission::NotRequested => {
                if observation
                    .diagnostics
                    .custody
                    .as_ref()
                    .is_some_and(|snapshot| matches!(snapshot.record, CaptureRecord::Owned { .. }))
                {
                    Err("no-child observation has an installed NativeChild receipt".to_owned())
                } else {
                    Ok(())
                }
            },
            HelperAdmission::NotSpawned { failure, .. } => {
                if observation.operation != super::ObservationOperation::HelperStartup
                    || observation.detail != failure.detail
                    || observation
                        .diagnostics
                        .custody
                        .as_ref()
                        .is_some_and(|snapshot| snapshot.record != CaptureRecord::NotSpawned)
                {
                    Err("not-spawned observation differs from its producer failure".to_owned())
                } else {
                    Ok(())
                }
            },
            HelperAdmission::SpawnPending { .. } => {
                if observation.verdict.passed() {
                    Err("spawn-pending helper cannot produce a passed observation".to_owned())
                } else {
                    Ok(())
                }
            },
            HelperAdmission::Installed(_) => match admission {
                HelperAdmission::Installed(_)
                    if observation.verdict == super::CaseVerdict::NotObserved
                        && observation.operation == super::ObservationOperation::None =>
                {
                    Ok(())
                },
                HelperAdmission::Installed(installed)
                    if observation.verdict == super::CaseVerdict::Failed
                        && observation.operation == super::ObservationOperation::HelperStartup =>
                {
                    if let Some(snapshot) = observation.diagnostics.custody.as_ref()
                        && snapshot.run_id.as_ref() != run_id
                    {
                        return Err("capture receipt belongs to a different run".to_owned());
                    }
                    if installed.owner == RunnerChildOwner::NativeChild {
                        let _receipt = runner_receipt(
                            observation.diagnostics.custody.as_ref(),
                            run_id,
                            installed,
                        )?;
                    } else {
                        runner_receipt(
                            observation.diagnostics.custody.as_ref(),
                            run_id,
                            installed,
                        )?;
                    }
                    Ok(())
                },
                _ => {
                    Err("installed helper observation omits its authenticated identity".to_owned())
                },
            },
        };
    };
    let guardian_admission = match admission {
        HelperAdmission::Installed(installed) => installed,
        HelperAdmission::NotRequested => {
            return Err("child observation has no admitted helper".to_owned());
        },
        HelperAdmission::SpawnPending { .. } => {
            return Err("child observation has no completed helper enrollment".to_owned());
        },
        HelperAdmission::NotSpawned { .. } => {
            return Err("child observation contradicts the helper spawn result".to_owned());
        },
    };
    validate_installed_admission(guardian_admission)?;
    validate_installed_admission(&child.admission)?;
    if &child.admission != guardian_admission {
        if observation.operation == super::ObservationOperation::HelperStartup
            && observation.verdict == super::CaseVerdict::Failed
        {
            validate_startup_admission_prefix(&child.admission, guardian_admission)?;
        } else {
            return Err("child observation differs from authenticated helper admission".to_owned());
        }
    }
    let registered = &child.admission;
    match &registered.startup_failure {
        Some(failure)
            if observation.operation == super::ObservationOperation::HelperStartup
                && failure.detail_prefix_of(&observation.detail) => {},
        Some(_) => {
            return Err(
                "helper startup observation differs from its initiating failure".to_owned(),
            );
        },
        None if observation.operation == super::ObservationOperation::HelperStartup
            && observation.verdict == super::CaseVerdict::Failed => {},
        None if observation.operation == super::ObservationOperation::HelperStartup => {
            return Err("helper startup observation has no recorded initiating failure".to_owned());
        },
        None => {},
    }
    if registered.owner == RunnerChildOwner::RawControl
        && observation
            .diagnostics
            .custody
            .as_ref()
            .is_some_and(|snapshot| matches!(snapshot.record, CaptureRecord::Owned { .. }))
    {
        return Err("raw-control helper cannot claim NativeChild custody".to_owned());
    }
    if child.helper_settlement == ChildSettlement::Absent {
        return Err("an installed helper cannot be reported absent".to_owned());
    }
    match registered.descendant {
        DescendantAdmission::NotPermitted | DescendantAdmission::Absent => {
            if child.descendant_settlement != ChildSettlement::Absent {
                return Err("descendant settlement differs from its absent admission".to_owned());
            }
        },
        DescendantAdmission::Installing => {
            if child.descendant_settlement.is_consumed()
                || child.descendant_settlement == ChildSettlement::Absent
            {
                return Err(
                    "installing descendant has neither a consuming identity nor proven absence"
                        .to_owned(),
                );
            }
        },
        DescendantAdmission::Installed(_) => {
            if child.descendant_settlement == ChildSettlement::Absent {
                return Err("installed descendant cannot be reported absent".to_owned());
            }
        },
    }
    if registered.owner == RunnerChildOwner::NativeChild {
        let receipt = runner_receipt(observation.diagnostics.custody.as_ref(), run_id, registered)?;
        if receipt.is_none() && observation.verdict == super::CaseVerdict::Failed {
            if child.helper_settlement.is_runner_consumed()
                || child.descendant_settlement.is_runner_consumed()
            {
                return Err("NativeChild observation has no matching custody receipt".to_owned());
            }
            return Ok(());
        }
        let Some(CaptureRecord::Owned { .. }) = receipt else {
            return Err("NativeChild observation has no matching custody receipt".to_owned());
        };
        let projection = project_capture_receipt(
            observation
                .diagnostics
                .custody
                .as_ref()
                .expect("receipt was admitted"),
            run_id,
            registered,
        )?;
        match projection.helper {
            ReceiptMemberProjection::Consumed(wait) => {
                if child.helper_settlement != ChildSettlement::RunnerConsumed(wait) {
                    return Err(
                        "runner helper receipt differs from its reported settlement".to_owned()
                    );
                }
            },
            ReceiptMemberProjection::Pending(_) if child.helper_settlement.is_runner_consumed() => {
                return Err(
                    "runner claims a helper wait absent from its custody receipt".to_owned(),
                );
            },
            ReceiptMemberProjection::Pending(_) => {},
            ReceiptMemberProjection::Absent | ReceiptMemberProjection::Installing => {
                return Err("installed helper receipt is unavailable".to_owned());
            },
        }
        match projection.descendant {
            ReceiptMemberProjection::Absent => {
                if child.descendant_settlement != ChildSettlement::Absent {
                    return Err("receipt proves no descendant, but observation does not".to_owned());
                }
            },
            ReceiptMemberProjection::Installing => {
                if child.descendant_settlement == ChildSettlement::Absent
                    || child.descendant_settlement.is_consumed()
                {
                    return Err("incomplete descendant install has a fabricated result".to_owned());
                }
            },
            ReceiptMemberProjection::Consumed(wait) => {
                if child.descendant_settlement != ChildSettlement::RunnerConsumed(wait) {
                    return Err(
                        "runner descendant receipt differs from its reported settlement".to_owned(),
                    );
                }
            },
            ReceiptMemberProjection::Pending(_)
                if child.descendant_settlement.is_runner_consumed() =>
            {
                return Err(
                    "runner claims a descendant wait absent from its custody receipt".to_owned(),
                );
            },
            ReceiptMemberProjection::Pending(_) => {},
        }
        if observation.verdict.passed()
            && admit_runner(observation.diagnostics.custody.as_ref(), run_id, registered)?.is_none()
        {
            return Err("passed NativeChild observation has no complete runner receipt".to_owned());
        }
    } else if child.helper_settlement.is_runner_consumed()
        || child.descendant_settlement.is_runner_consumed()
    {
        return Err("raw-control helper cannot claim runner receipt consumption".to_owned());
    }
    if child.helper_settlement.is_guardian_consumed()
        || child.descendant_settlement.is_guardian_consumed()
    {
        return Err("runner observation cannot issue guardian consuming receipts".to_owned());
    }
    if registered.owner == RunnerChildOwner::RawControl
        && observation.verdict.passed()
        && (observation.verdict != super::CaseVerdict::CooperativeTransfer
            || !matches!(
                child.helper_settlement,
                ChildSettlement::Unsettled(Availability::Alive | Availability::Exited)
            ))
    {
        return Err("raw-control success must report cooperative transfer".to_owned());
    }
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn classify_terminal_settlement(
    committed: &HelperAdmission,
    helper: ChildSettlement,
    descendant: ChildSettlement,
    private_evidence: Option<&mut Vec<PrivateChildEvidence>>,
) -> (ChildSettlement, ChildSettlement) {
    match committed {
        HelperAdmission::SpawnPending { mode, .. } => {
            let evidence =
                private_evidence.expect("pending admission retains its failure evidence");
            for settlement in [helper, descendant] {
                match settlement {
                    ChildSettlement::RunnerConsumed(wait) => {
                        evidence.push(PrivateChildEvidence::RunnerWait(wait));
                    },
                    ChildSettlement::GuardianConsumed(exit) => {
                        evidence.push(PrivateChildEvidence::GuardianWait(exit));
                    },
                    _ => {},
                }
            }
            (
                ChildSettlement::Unavailable("helper enrollment was not committed".into()),
                if mode.descendant_expected() {
                    ChildSettlement::Unavailable("descendant enrollment was not committed".into())
                } else {
                    ChildSettlement::Absent
                },
            )
        },
        HelperAdmission::Installed(installed)
            if matches!(
                installed.descendant,
                DescendantAdmission::NotPermitted | DescendantAdmission::Absent
            ) =>
        {
            (helper, ChildSettlement::Absent)
        },
        HelperAdmission::NotRequested | HelperAdmission::NotSpawned { .. } => {
            (ChildSettlement::Absent, ChildSettlement::Absent)
        },
        HelperAdmission::Installed(_) => (helper, descendant),
    }
}

pub(in crate::native::capture::native_capture_fixture) fn validate_terminal(
    observation: &super::RunnerObservation,
    terminal: &super::TerminalReport,
    run_id: &str,
    admission: &HelperAdmission,
) -> Result<(), String> {
    let startup_failed = observation.operation == super::ObservationOperation::HelperStartup
        && observation.verdict == super::CaseVerdict::Failed;
    let guardian_installed = match admission {
        HelperAdmission::Installed(installed) => Some(installed),
        _ => None,
    };
    let observation_admission = match (guardian_installed, observation.child.as_ref()) {
        (Some(guardian), Some(child)) if startup_failed => {
            validate_startup_admission_prefix(&child.admission, guardian)?;
            HelperAdmission::Installed(child.admission.clone())
        },
        (Some(guardian), Some(child)) if child.admission == *guardian => {
            HelperAdmission::Installed(child.admission.clone())
        },
        (Some(_), Some(_)) => {
            return Err("child observation differs from authenticated helper admission".to_owned());
        },
        (Some(guardian), None) if startup_failed => {
            let mut acknowledged = guardian.clone();
            if acknowledged.startup_failure.is_none() {
                acknowledged.startup_failure = Some(super::FixtureFailure::new(
                    super::FixturePhase::HelperStartup,
                    super::FixtureFailureClass::Protocol,
                    observation.detail.clone(),
                ));
            }
            HelperAdmission::Installed(acknowledged)
        },
        _ => admission.clone(),
    };
    validate_observation(observation, run_id, &observation_admission)?;
    if observation.verdict == super::CaseVerdict::NotObserved && terminal.failure.is_none() {
        return Err("not-observed runner outcome omits its failure".to_owned());
    }
    let installed = match admission {
        HelperAdmission::NotRequested | HelperAdmission::NotSpawned { .. } => {
            let not_spawned = observation
                .diagnostics
                .custody
                .as_ref()
                .is_none_or(|receipt| receipt.record == CaptureRecord::NotSpawned);
            if !not_spawned
                || terminal.helper != ChildSettlement::Absent
                || terminal.descendant != ChildSettlement::Absent
            {
                return Err("terminal child settlement contradicts a no-spawn admission".to_owned());
            }
            return Ok(());
        },
        HelperAdmission::SpawnPending { mode, .. } => {
            let descendant_outcome = if mode.descendant_expected() {
                matches!(
                    terminal.descendant,
                    ChildSettlement::Unavailable(_) | ChildSettlement::Failed(_)
                )
            } else {
                terminal.descendant == ChildSettlement::Absent
            };
            if terminal.failure.is_none()
                || !matches!(
                    terminal.helper,
                    ChildSettlement::Unavailable(_) | ChildSettlement::Failed(_)
                )
                || !descendant_outcome
            {
                return Err(format!(
                    "terminal child outcome invents a result for spawn-pending helper mode {mode:?}"
                ));
            }
            return Ok(());
        },
        HelperAdmission::Installed(installed) => installed,
    };
    let runner_installed = match &observation_admission {
        HelperAdmission::Installed(installed) => installed,
        HelperAdmission::NotRequested
        | HelperAdmission::SpawnPending { .. }
        | HelperAdmission::NotSpawned { .. } => installed,
    };
    let receipt = runner_receipt(
        observation.diagnostics.custody.as_ref(),
        run_id,
        runner_installed,
    )?;
    let receipt = match receipt {
        Some(CaptureRecord::Owned { .. }) => receipt,
        Some(CaptureRecord::NotSpawned) | None
            if installed.owner == RunnerChildOwner::RawControl =>
        {
            None
        },
        None if matches!(
            observation.verdict,
            super::CaseVerdict::NotObserved | super::CaseVerdict::Failed
        ) && terminal.failure.is_some() =>
        {
            None
        },
        Some(CaptureRecord::NotSpawned) | None => {
            return Err("NativeChild terminal outcome has no runner custody receipt".to_owned());
        },
    };
    let runner_helper = match receipt {
        Some(CaptureRecord::Owned {
            helper: ChildSlot::Consumed(wait),
            ..
        }) => Some(wait),
        _ => None,
    };
    if installed.owner == RunnerChildOwner::NativeChild
        && runner_helper.is_none()
        && terminal.failure.is_none()
    {
        return Err("NativeChild terminal outcome has no runner helper receipt".to_owned());
    }
    let helper_pid = installed.identity.process.pid.as_raw_nonzero().get() as u32;
    validate_terminal_member(&terminal.helper, Some(helper_pid), runner_helper)?;
    if installed.owner == RunnerChildOwner::NativeChild
        && runner_helper.is_none()
        && terminal.helper.is_guardian_consumed()
        && terminal.failure.is_none()
    {
        return Err("guardian consumption cannot replace a missing NativeChild receipt".to_owned());
    }
    let runner_descendant = match (runner_installed.descendant, receipt) {
        (
            DescendantAdmission::Installed(identity),
            Some(CaptureRecord::Owned {
                descendant: DescendantSlot::Registered(ChildSlot::Consumed(wait)),
                ..
            }),
        ) if wait.pid() == identity.pid.as_raw_nonzero().get() as u32 => Some(wait),
        _ => None,
    };
    let descendant_validation = match installed.descendant {
        DescendantAdmission::NotPermitted | DescendantAdmission::Absent => {
            validate_terminal_member(&terminal.descendant, None, None)
        },
        DescendantAdmission::Installing => {
            if matches!(
                terminal.descendant,
                ChildSettlement::Unavailable(_) | ChildSettlement::Failed(_)
            ) {
                Ok(())
            } else {
                Err("installing descendant has no completed registered identity".to_owned())
            }
        },
        DescendantAdmission::Installed(identity) => validate_terminal_member(
            &terminal.descendant,
            Some(identity.pid.as_raw_nonzero().get() as u32),
            runner_descendant,
        ),
    };
    descendant_validation?;
    if (!terminal.helper.complete_or_absent() || !terminal.descendant.complete_or_absent())
        && terminal.failure.is_none()
    {
        return Err("incomplete terminal child settlement omits its failure".to_owned());
    }
    Ok(())
}

pub(super) fn validate_installed_admission(
    installed: &InstalledHelperAdmission,
) -> Result<(), String> {
    if installed.identity.process.pid != installed.identity.process.pgid {
        return Err("helper process is not its process-group leader".to_owned());
    }
    let descendant_expected = installed.identity.mode.descendant_expected();
    match installed.descendant {
        DescendantAdmission::NotPermitted => {},
        DescendantAdmission::Installing if descendant_expected => {},
        DescendantAdmission::Installing => {
            return Err("non-descendant helper has an installing descendant".to_owned());
        },
        DescendantAdmission::Absent => {
            if descendant_expected && installed.startup_failure.is_none() {
                return Err(
                    "descendant helper reports absence without a startup failure".to_owned(),
                );
            }
        },
        DescendantAdmission::Installed(descendant) => {
            if !descendant_expected {
                return Err("non-descendant helper has a descendant identity".to_owned());
            }
            if descendant.pid == installed.identity.process.pid
                || descendant.pgid != installed.identity.process.pgid
            {
                return Err("descendant identity differs from its helper process group".to_owned());
            }
        },
    }
    if let Some(metadata) = installed.metadata {
        validate_metadata(installed.identity.mode, metadata)?;
    }
    if let Some(failure) = &installed.startup_failure
        && failure.phase != super::FixturePhase::HelperStartup
    {
        return Err("helper startup failure is outside HelperStartup".to_owned());
    }
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn validate_metadata(
    mode: HelperMode,
    metadata: HelperMetadata,
) -> Result<(), String> {
    let streams = metadata.streams;
    let stdin_released = mode == HelperMode::WaitWithClosedStdin;
    if metadata.stdin_pipe_released != stdin_released
        || (stdin_released && streams.stdin != StreamCapability::NonPipe)
    {
        return Err("helper metadata has an inconsistent stdin release state".to_owned());
    }
    let require_pipe = |capability: StreamCapability, stream: &str| {
        capability
            .pipe_capacity()
            .ok_or_else(|| format!("helper metadata requires {stream} to be a pipe"))
    };
    match mode {
        HelperMode::ReadEmpty | HelperMode::ReadAll | HelperMode::ExitAfterFirstByte => {
            require_pipe(streams.stdin, "stdin")?;
        },
        HelperMode::Duplex => {
            require_pipe(streams.stdin, "stdin")?;
            require_pipe(streams.stdout, "stdout")?;
        },
        HelperMode::ExitNonzero
        | HelperMode::ExitSuccessWithDescendant
        | HelperMode::FloodOutput => {
            require_pipe(streams.stdout, "stdout")?;
        },
        HelperMode::WaitWithClosedStdin
        | HelperMode::WaitWithoutReading
        | HelperMode::WaitWithDescendant => {},
        HelperMode::CloseBeforeIdentity => {
            return Err("close-before-identity helper cannot publish metadata".to_owned());
        },
    }
    Ok(())
}

fn validate_terminal_member(
    settlement: &ChildSettlement,
    expected: Option<u32>,
    runner: Option<ConsumedWait>,
) -> Result<(), String> {
    match (settlement, expected) {
        (ChildSettlement::Absent, None) => Ok(()),
        (ChildSettlement::RunnerConsumed(wait), Some(pid))
            if wait.pid() == pid && runner == Some(*wait) =>
        {
            Ok(())
        },
        (ChildSettlement::GuardianConsumed(exit), Some(pid))
            if exit.pid == pid && exit.valid() && runner.is_none() =>
        {
            Ok(())
        },
        (
            ChildSettlement::Failed(_)
            | ChildSettlement::Unavailable(_)
            | ChildSettlement::Unsettled(_),
            Some(_),
        ) => Ok(()),
        _ => {
            Err("terminal child settlement differs from registered consuming authority".to_owned())
        },
    }
}
