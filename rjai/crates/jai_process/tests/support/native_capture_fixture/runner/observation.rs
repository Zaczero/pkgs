use super::*;

impl RunnerContext {
    pub fn await_owned_helper(&mut self) -> Result<(super::NativeChild, HelperInfo), String> {
        let result = self.await_owned_helper_inner();
        self.remember_startup_result(result)
    }

    pub(super) fn await_owned_helper_inner(
        &mut self,
    ) -> Result<(super::NativeChild, HelperInfo), String> {
        if !matches!(
            &self.admission,
            HelperAdmission::Installed(InstalledHelperAdmission {
                owner: RunnerChildOwner::NativeChild,
                ..
            })
        ) {
            return Err("NativeChild helper has not been enrolled".to_owned());
        }
        let helper = self.await_helper_ready()?;
        let child = self
            .pending_owned
            .take()
            .ok_or_else(|| "ready helper has no retained NativeChild owner".to_owned())?;
        Ok((child, helper))
    }

    pub fn observe_child(&mut self, helper: &HelperInfo) -> ChildObservation {
        let snapshot = self.receipt.snapshot();
        let admission = helper.installed_admission();
        let diagnostics = ObservationDiagnostics {
            custody: Some(snapshot.clone()),
            descendant_error: None,
            private_evidence: Vec::new(),
            startup_failure: None,
        };
        if let Err(reason) = diagnostics::validate_identity(
            &diagnostics,
            &self.run_id,
            &HelperAdmission::Installed(admission.clone()),
        ) {
            return ChildObservation {
                admission: admission.clone(),
                helper_settlement: ChildSettlement::Failed(reason.clone()),
                descendant_settlement: ChildSettlement::Failed(reason),
            };
        }
        match (admission.owner, snapshot.record) {
            (RunnerChildOwner::NativeChild, capture_custody::CaptureRecord::Owned { .. }) => {
                self.child_observation_from_receipt(&admission, &snapshot)
            },
            (RunnerChildOwner::RawControl, capture_custody::CaptureRecord::NotSpawned) => {
                self.raw_startup_child_observation(&admission)
            },
            (RunnerChildOwner::NativeChild, capture_custody::CaptureRecord::NotSpawned) => {
                ChildObservation {
                    admission,
                    helper_settlement: ChildSettlement::Failed(
                        "NativeChild admission has no installed capture receipt".to_owned(),
                    ),
                    descendant_settlement: ChildSettlement::Unavailable(
                        "descendant receipt is unavailable".to_owned(),
                    ),
                }
            },
            (RunnerChildOwner::RawControl, capture_custody::CaptureRecord::Owned { .. }) => {
                let reason = "raw-control helper has a NativeChild custody receipt".to_owned();
                ChildObservation {
                    admission,
                    helper_settlement: ChildSettlement::Failed(reason.clone()),
                    descendant_settlement: ChildSettlement::Failed(reason),
                }
            },
        }
    }

    pub fn helper_command(&self, mode: HelperMode) -> Result<Command, String> {
        let executable = std::env::current_exe()
            .map_err(|error| format!("resolve fixture executable: {error}"))?;
        let mut command = child_command(&executable, &self.root);
        command
            .args([
                "--ignored",
                "--exact",
                &self.entry,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ROLE, "helper")
            .env(CASE, &self.case)
            .env(RUN_ID, &self.run_id)
            .env(HELPER_MODE, mode.name())
            .env(ROOT, &self.root)
            .env(GUARDIAN_SOCKET, self.root.join("guardian.sock"))
            .env(ENTRY, &self.entry);
        Ok(command)
    }

    pub fn await_helper(&mut self) -> Result<HelperInfo, String> {
        let result = self.await_helper_inner();
        self.remember_startup_result(result)
    }

    pub(super) fn await_helper_inner(&mut self) -> Result<HelperInfo, String> {
        if !matches!(
            &self.admission,
            HelperAdmission::Installed(InstalledHelperAdmission {
                owner: RunnerChildOwner::RawControl,
                ..
            })
        ) {
            return Err("raw-control helper has not been enrolled".to_owned());
        }
        self.write_startup_frame(AWAIT_HELPER, Vec::new())?;
        self.helper_startup_requested = true;
        self.await_helper_frame()
    }

    pub(super) fn await_helper_ready(&mut self) -> Result<HelperInfo, String> {
        self.write_startup_frame(AWAIT_HELPER, Vec::new())?;
        self.helper_startup_requested = true;
        self.await_helper_frame()
    }

    pub(super) fn await_helper_frame(&mut self) -> Result<HelperInfo, String> {
        let frame = self.read_startup_frame()?;
        if frame.kind == GUARDIAN_RUNNER_SETTLE {
            let (run_id, admission, failure) = decode_runner_settlement(&frame.payload)?;
            if run_id != self.run_id {
                return Err("startup settlement belongs to a different fixture run".to_owned());
            }
            let expected = self.admission.clone();
            let expected_identity = match &expected {
                HelperAdmission::Installed(installed) => Some(installed.identity),
                HelperAdmission::NotRequested
                | HelperAdmission::SpawnPending { .. }
                | HelperAdmission::NotSpawned { .. } => None,
            };
            self.accept_startup_settlement(
                admission,
                failure.clone(),
                expected,
                expected_identity,
            )?;
            return Err(failure.detail);
        }
        if frame.kind != HELPER_READY {
            return Err(format!(
                "expected helper readiness, received {}",
                frame.kind
            ));
        }
        let helper = decode_helper(&frame.payload)?;
        let expected = match &self.admission {
            HelperAdmission::Installed(installed) => (installed.identity, installed.owner),
            _ => return Err("helper readiness has no installed runner admission".to_owned()),
        };
        let installed = helper.installed_admission();
        if installed.identity != expected.0 || installed.owner != expected.1 {
            return Err("helper readiness differs from its early enrolled identity".to_owned());
        }
        settlement::validate_admission_transition(
            &self.admission,
            &HelperAdmission::Installed(installed.clone()),
        )?;
        if let Some(mut child) = self.pending_owned.take() {
            let result = self.apply_owned_admission(&mut child, installed.clone());
            self.pending_owned = Some(child);
            result?;
        }
        self.admission = HelperAdmission::Installed(installed);
        self.write_startup_frame(
            RUNNER_READY,
            encode_helper_identity_envelope(&self.run_id, helper.identity)?,
        )?;
        let acknowledgment = self.read_startup_frame()?;
        if acknowledgment.kind == GUARDIAN_RUNNER_SETTLE {
            let (run_id, installed, failure) = decode_runner_settlement(&acknowledgment.payload)?;
            if run_id != self.run_id {
                return Err("startup settlement belongs to a different fixture run".to_owned());
            }
            let expected = self.admission.clone();
            self.accept_startup_settlement(
                installed,
                failure.clone(),
                expected,
                Some(helper.identity),
            )?;
            return Err(failure.detail);
        }
        if acknowledgment.kind != GUARDIAN_RUNNER_READY_ACK {
            return Err(format!(
                "expected runner readiness acknowledgement, received {}",
                acknowledgment.kind
            ));
        }
        let (run_id, identity) = decode_helper_identity_envelope(&acknowledgment.payload)?;
        if run_id != self.run_id || identity != helper.identity {
            return Err(
                "runner readiness acknowledgement differs from enrolled identity".to_owned(),
            );
        }
        Ok(helper)
    }

    pub(super) fn read_startup_frame(&mut self) -> Result<Frame, String> {
        match read_frame(
            &mut self.control,
            self.deadline,
            FixturePhase::HelperStartup,
            None,
        ) {
            Ok(Some(frame)) => Ok(frame),
            Ok(None) => {
                let failure = FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Protocol,
                    "fixture control stream reached EOF during helper startup",
                );
                let detail = failure.detail.clone();
                self.record_startup_failure(failure);
                Err(detail)
            },
            Err(failure) => {
                let detail = failure.detail.clone();
                self.record_startup_failure(failure);
                Err(detail)
            },
        }
    }

    pub(super) fn write_startup_frame(&mut self, kind: u8, payload: Vec<u8>) -> Result<(), String> {
        match write_frame(
            &mut self.control,
            Frame { kind, payload },
            self.deadline,
            FixturePhase::HelperStartup,
            None,
        ) {
            Ok(()) => Ok(()),
            Err(failure) => {
                let detail = failure.detail.clone();
                self.record_startup_failure(failure);
                Err(detail)
            },
        }
    }

    pub(super) fn apply_owned_admission(
        &mut self,
        child: &mut super::NativeChild,
        installed: InstalledHelperAdmission,
    ) -> Result<(), String> {
        let snapshot = self.receipt.snapshot();
        let current = match snapshot.record {
            capture_custody::CaptureRecord::Owned { descendant, .. } => descendant,
            capture_custody::CaptureRecord::NotSpawned => {
                return Err("NativeChild receipt lost its installed helper".to_owned());
            },
        };
        match (current, installed.descendant) {
            (capture_custody::DescendantSlot::NotPermitted, DescendantAdmission::NotPermitted)
            | (capture_custody::DescendantSlot::NotPermitted, DescendantAdmission::Installing) => {
                if installed.descendant == DescendantAdmission::Installing {
                    child
                        .fixture_descendant_installing()
                        .map_err(|error| error.to_string())?;
                }
            },
            (capture_custody::DescendantSlot::NotPermitted, DescendantAdmission::Absent) => child
                .fixture_no_descendant()
                .map_err(|error| error.to_string())?,
            (capture_custody::DescendantSlot::Installing, DescendantAdmission::Absent) => child
                .fixture_descendant_not_spawned()
                .map_err(|error| error.to_string())?,
            (
                capture_custody::DescendantSlot::NotPermitted,
                DescendantAdmission::Installed(identity),
            ) => {
                child
                    .fixture_descendant_installing()
                    .map_err(|error| error.to_string())?;
                child
                    .fixture_register_descendant(identity.pid.as_raw_nonzero().get() as u32)
                    .map_err(|error| error.to_string())?;
            },
            (
                capture_custody::DescendantSlot::Installing,
                DescendantAdmission::Installed(identity),
            ) => child
                .fixture_register_descendant(identity.pid.as_raw_nonzero().get() as u32)
                .map_err(|error| error.to_string())?,
            (capture_custody::DescendantSlot::Absent, DescendantAdmission::Absent) => {},
            (
                capture_custody::DescendantSlot::Registered(slot),
                DescendantAdmission::Installed(identity),
            ) if slot.pid() == identity.pid.as_raw_nonzero().get() as u32 => {},
            _ => return Err("runner receipt differs from guardian descendant admission".to_owned()),
        }
        Ok(())
    }

    pub(super) fn accept_startup_settlement(
        &mut self,
        admission: HelperAdmission,
        failure: FixtureFailure,
        expected: HelperAdmission,
        expected_identity: Option<HelperIdentity>,
    ) -> Result<(), String> {
        if failure.phase != FixturePhase::HelperStartup {
            return Err("startup settlement failure is outside HelperStartup".to_owned());
        }
        let valid = match (&expected, &admission) {
            (HelperAdmission::SpawnPending { .. }, HelperAdmission::NotRequested) => true,
            (
                HelperAdmission::SpawnPending {
                    mode: expected_mode,
                    owner: expected_owner,
                },
                HelperAdmission::SpawnPending { mode, owner },
            ) => expected_mode == mode && expected_owner == owner,
            (
                HelperAdmission::SpawnPending {
                    mode: expected_mode,
                    owner: expected_owner,
                },
                HelperAdmission::NotSpawned {
                    mode,
                    owner,
                    failure: no_spawn_failure,
                },
            ) => expected_mode == mode && expected_owner == owner && no_spawn_failure == &failure,
            (
                HelperAdmission::SpawnPending { mode, owner },
                HelperAdmission::Installed(installed),
            ) => {
                mode == &installed.identity.mode
                    && owner == &installed.owner
                    && expected_identity == Some(installed.identity)
                    && settlement::validate_admission_transition(&expected, &admission).is_ok()
            },
            (
                HelperAdmission::Installed(expected_installed),
                HelperAdmission::Installed(installed),
            ) if expected_installed.identity == installed.identity
                && expected_installed.owner == installed.owner =>
            {
                settlement::validate_startup_admission_prefix(expected_installed, installed).is_ok()
            },
            (
                HelperAdmission::NotSpawned {
                    mode: expected_mode,
                    owner: expected_owner,
                    failure: expected_failure,
                },
                HelperAdmission::NotSpawned {
                    mode,
                    owner,
                    failure: no_spawn_failure,
                },
            ) => {
                expected_mode == mode
                    && expected_owner == owner
                    && expected_failure == no_spawn_failure
                    && no_spawn_failure == &failure
            },
            _ => false,
        };
        if !valid {
            return Err("startup settlement differs from the committed admission".to_owned());
        }
        if let (Some(expected_identity), HelperAdmission::Installed(installed)) =
            (expected_identity, &admission)
            && installed.identity != expected_identity
        {
            return Err(
                "startup settlement identity differs from the runner's installed claim".to_owned(),
            );
        }
        if let HelperAdmission::Installed(installed) = &admission
            && installed
                .startup_failure
                .as_ref()
                .is_some_and(|registered| !registered.is_prefix_of(&failure))
        {
            return Err("startup settlement does not retain its initiating failure".to_owned());
        }
        self.record_startup_failure(failure.clone());
        let first_failure = self.startup_failure.clone().unwrap_or(failure);
        self.admission = admission.clone();
        match admission {
            HelperAdmission::Installed(installed) => {
                if let Some(mut child) = self.pending_owned.take() {
                    if let Err(detail) = self.apply_owned_admission(&mut child, installed.clone()) {
                        self.record_startup_failure(FixtureFailure::new(
                            FixturePhase::HelperStartup,
                            FixtureFailureClass::Reap,
                            format!("update local custody receipt: {detail}"),
                        ));
                        drop(child);
                        return Err(detail);
                    }
                    drop(child);
                    let snapshot = self.receipt.snapshot();
                    let child_observation =
                        self.child_observation_from_receipt(&installed, &snapshot);
                    self.startup_failure_observation = Some(RunnerObservation::from_parts(
                        CaseVerdict::Failed,
                        ObservationOperation::HelperStartup,
                        first_failure.detail.clone(),
                        Some(child_observation),
                    ));
                } else if installed.owner == RunnerChildOwner::RawControl {
                    let child_observation = self.raw_startup_child_observation(&installed);
                    self.startup_failure_observation = Some(RunnerObservation::from_parts(
                        CaseVerdict::Failed,
                        ObservationOperation::HelperStartup,
                        first_failure.detail.clone(),
                        Some(child_observation),
                    ));
                } else {
                    self.startup_failure_observation =
                        Some(self.no_child_startup_failure(first_failure));
                }
            },
            HelperAdmission::NotRequested
            | HelperAdmission::SpawnPending { .. }
            | HelperAdmission::NotSpawned { .. } => {
                if let Some(child) = self.pending_owned.take() {
                    drop(child);
                }
                self.startup_failure_observation =
                    Some(self.no_child_startup_failure(first_failure));
            },
        }
        Ok(())
    }

    pub(super) fn record_unenrolled_startup_failure(&mut self, failure: FixtureFailure) {
        self.record_startup_failure(failure.clone());
        let mut observation = self.no_child_startup_failure(failure);
        observation.verdict = CaseVerdict::Failed;
        self.startup_failure_observation = Some(observation);
    }

    pub(super) fn raw_startup_child_observation(
        &mut self,
        installed: &InstalledHelperAdmission,
    ) -> ChildObservation {
        let helper_settlement = ChildSettlement::Unsettled(runner_child_availability(
            installed.identity.process.pid.as_raw_nonzero().get() as u32,
        ));
        let descendant_settlement = match installed.descendant {
            DescendantAdmission::Absent | DescendantAdmission::NotPermitted => {
                ChildSettlement::Absent
            },
            DescendantAdmission::Installing => {
                ChildSettlement::Unavailable("descendant installation outcome is unknown".into())
            },
            DescendantAdmission::Installed(identity) => {
                let pid = identity.pid.as_raw_nonzero().get() as u32;
                let (availability, error) = process_availability_diagnostic(pid);
                self.descendant_error = error;
                ChildSettlement::Unsettled(availability)
            },
        };
        ChildObservation {
            admission: installed.clone(),
            helper_settlement,
            descendant_settlement,
        }
    }

    pub(super) fn child_observation_from_receipt(
        &mut self,
        installed: &InstalledHelperAdmission,
        snapshot: &capture_custody::ReceiptSnapshot,
    ) -> ChildObservation {
        let projection = settlement::project_capture_receipt(snapshot, &self.run_id, installed);
        let (helper_settlement, descendant_settlement) = match projection {
            Ok(projection) => {
                let helper = self.project_receipt_member(
                    projection.helper,
                    Some(installed.identity.process.pid.as_raw_nonzero().get() as u32),
                    false,
                );
                let descendant_pid = installed
                    .descendant
                    .installed_identity()
                    .map(|identity| identity.pid.as_raw_nonzero().get() as u32);
                let descendant =
                    self.project_receipt_member(projection.descendant, descendant_pid, true);
                (helper, descendant)
            },
            Err(reason) => (
                ChildSettlement::Failed(reason.clone()),
                ChildSettlement::Failed(reason),
            ),
        };
        ChildObservation {
            admission: installed.clone(),
            helper_settlement,
            descendant_settlement,
        }
    }

    pub(super) fn project_receipt_member(
        &mut self,
        projection: settlement::ReceiptMemberProjection,
        expected_pid: Option<u32>,
        record_diagnostic: bool,
    ) -> ChildSettlement {
        match projection {
            settlement::ReceiptMemberProjection::Absent => ChildSettlement::Absent,
            settlement::ReceiptMemberProjection::Installing => {
                ChildSettlement::Unavailable("descendant installation outcome is unknown".into())
            },
            settlement::ReceiptMemberProjection::Consumed(wait) => {
                ChildSettlement::RunnerConsumed(wait)
            },
            settlement::ReceiptMemberProjection::Pending(pid) => {
                if expected_pid != Some(pid) {
                    return ChildSettlement::Failed(
                        "capture receipt member differs from its admitted identity".to_owned(),
                    );
                }
                let (availability, error) = process_availability_diagnostic(pid);
                if record_diagnostic {
                    self.descendant_error = error;
                }
                ChildSettlement::Unsettled(availability)
            },
        }
    }

    pub(super) fn no_child_startup_failure(&self, failure: FixtureFailure) -> RunnerObservation {
        let mut observation = RunnerObservation::from_parts(
            CaseVerdict::Failed,
            ObservationOperation::HelperStartup,
            failure.detail,
            None,
        );
        observation.diagnostics.custody = Some(self.receipt.snapshot());
        observation
    }

    pub fn finish(mut self, observation: &RunnerObservation) -> Result<(), String> {
        if self.pending_owned.is_some() && self.startup_failure.is_none() {
            self.record_startup_failure(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "runner ended helper startup before readiness",
            ));
        }
        if self.startup_failure_observation.is_none()
            && let Some(mut failure) = self.startup_failure.clone()
        {
            let admission = self.admission.clone();
            match admission {
                HelperAdmission::Installed(installed) => {
                    if let Some(mut child) = self.pending_owned.take() {
                        if let Err(detail) =
                            self.apply_owned_admission(&mut child, installed.clone())
                        {
                            failure.append(format!("update local custody receipt: {detail}"));
                        }
                        drop(child);
                    }
                    if self.helper_startup_requested && installed.metadata.is_none() {
                        self.startup_failure_observation =
                            Some(self.no_child_startup_failure(failure));
                    } else {
                        let child = if installed.owner == RunnerChildOwner::NativeChild {
                            let snapshot = self.receipt.snapshot();
                            self.child_observation_from_receipt(&installed, &snapshot)
                        } else {
                            self.raw_startup_child_observation(&installed)
                        };
                        self.startup_failure_observation = Some(RunnerObservation::from_parts(
                            CaseVerdict::Failed,
                            ObservationOperation::HelperStartup,
                            failure.detail,
                            Some(child),
                        ));
                    }
                },
                HelperAdmission::NotRequested
                | HelperAdmission::SpawnPending { .. }
                | HelperAdmission::NotSpawned { .. } => {
                    if let Some(child) = self.pending_owned.take() {
                        drop(child);
                    }
                    self.startup_failure_observation = Some(self.no_child_startup_failure(failure));
                },
            }
        }
        let mut observation = self
            .startup_failure_observation
            .take()
            .unwrap_or_else(|| observation.clone());
        observation.diagnostics.custody = Some(self.receipt.snapshot());
        observation.diagnostics.descendant_error = self.descendant_error;
        observation.diagnostics.private_evidence = self.receipt.take_private_evidence();
        if observation.operation == ObservationOperation::HelperStartup {
            observation.diagnostics.startup_failure = self.startup_failure.take();
            if let Some(failure) = &observation.diagnostics.startup_failure {
                observation.detail = failure.detail.clone();
            }
        }
        write_frame(
            &mut self.control,
            Frame {
                kind: RUNNER_OBSERVATION,
                payload: encode_observation(&observation)?,
            },
            self.deadline,
            FixturePhase::Running,
            None,
        )
        .map_err(|failure| failure.detail)?;
        let frame = read_frame(
            &mut self.control,
            self.deadline,
            FixturePhase::Running,
            None,
        )
        .map_err(|failure| failure.detail)?
        .ok_or_else(|| "fixture control stream reached EOF between frames".to_owned())?;
        if frame.kind == CONTROLLER_ABORT {
            let mut decoder = Decoder::new(&frame.payload);
            let run_id = decoder.string()?;
            decoder.finish()?;
            if run_id != self.run_id {
                return Err("guardian abort belongs to a different fixture run".to_owned());
            }
            return Err("guardian aborted runner observation reconciliation".to_owned());
        }
        if frame.kind != OBSERVATION_ACK {
            return Err(format!(
                "expected fixture observation acknowledgement, received {}",
                frame.kind
            ));
        }
        let mut decoder = Decoder::new(&frame.payload);
        let run_id = decoder.string()?;
        decoder.finish()?;
        if run_id != self.run_id {
            return Err(
                "fixture observation acknowledgement belongs to a different run".to_owned(),
            );
        }
        Ok(())
    }
}
