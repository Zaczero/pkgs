use super::*;

impl RunnerContext {
    pub fn spawn_owned_helper(
        &mut self,
        command: &mut Command,
        mode: HelperMode,
    ) -> Result<(), String> {
        let result = self.spawn_owned_helper_inner(command, mode);
        self.remember_startup_result(result)
    }

    pub(super) fn spawn_owned_helper_inner(
        &mut self,
        command: &mut Command,
        mode: HelperMode,
    ) -> Result<(), String> {
        self.begin_helper_spawn(mode, RunnerChildOwner::NativeChild)?;
        let prepared = self
            .prepared
            .take()
            .ok_or_else(|| "capture fixture already used its prepared owner".to_owned())?;
        let child = match prepared.spawn(command) {
            Ok(child) => child,
            Err(error) => {
                let mut failure = FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Io,
                    format!("{:?}: {error}", error.operation()),
                );
                failure
                    .private_evidence
                    .push(capture_custody::PrivateChildEvidence::NotSpawned);
                self.record_startup_failure(failure.clone());
                self.report_helper_not_spawned(
                    mode,
                    RunnerChildOwner::NativeChild,
                    failure.clone(),
                )?;
                self.startup_failure_observation =
                    Some(self.no_child_startup_failure(failure.clone()));
                return Err(failure.detail);
            },
        };
        self.install_owned_helper(child, mode)
    }

    pub fn spawn_raw_helper(
        &mut self,
        command: &mut Command,
        mode: HelperMode,
    ) -> Result<Child, String> {
        let result = self.spawn_raw_helper_inner(command, mode);
        self.remember_startup_result(result)
    }

    pub(super) fn spawn_raw_helper_inner(
        &mut self,
        command: &mut Command,
        mode: HelperMode,
    ) -> Result<Child, String> {
        self.begin_helper_spawn(mode, RunnerChildOwner::RawControl)?;
        std::os::unix::process::CommandExt::process_group(command, 0);
        // SAFETY: the isolated raw-control helper receives only a parent-death
        // signal and the closure does not access parent state after fork.
        unsafe {
            std::os::unix::process::CommandExt::pre_exec(command, || {
                rustix::process::set_parent_process_death_signal(Some(
                    rustix::process::Signal::KILL,
                ))
                .map_err(std::io::Error::from)
            });
        }
        let child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                let mut failure = FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Io,
                    format!("spawn raw-control helper: {error}"),
                );
                failure
                    .private_evidence
                    .push(capture_custody::PrivateChildEvidence::NotSpawned);
                self.record_startup_failure(failure.clone());
                self.report_helper_not_spawned(
                    mode,
                    RunnerChildOwner::RawControl,
                    failure.clone(),
                )?;
                self.startup_failure_observation =
                    Some(self.no_child_startup_failure(failure.clone()));
                return Err(failure.detail);
            },
        };
        let identity = helper_identity_for_child(&child, mode).map_err(|failure| {
            self.record_startup_failure(failure.clone());
            failure.detail
        })?;
        self.enroll_helper(identity, RunnerChildOwner::RawControl)?;
        Ok(child)
    }

    pub(super) fn record_startup_failure(&mut self, mut failure: FixtureFailure) {
        if let Some(first) = &mut self.startup_failure {
            first.retain_private_evidence(std::mem::take(&mut failure.private_evidence));
            if first.detail == failure.detail {
                return;
            }
            if let Some(secondary) = failure
                .detail
                .strip_prefix(&first.detail)
                .and_then(|rest| rest.strip_prefix("; "))
            {
                first.append(secondary);
            } else {
                first.append(format!(
                    "{:?} {:?}: {}",
                    failure.phase, failure.class, failure.detail
                ));
            }
        } else {
            self.startup_failure = Some(failure);
        }
    }

    pub(super) fn remember_startup_result<T>(
        &mut self,
        result: Result<T, String>,
    ) -> Result<T, String> {
        if let Err(detail) = &result {
            self.record_startup_failure(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                detail.clone(),
            ));
        }
        result
    }

    pub(super) fn install_owned_helper(
        &mut self,
        child: super::NativeChild,
        mode: HelperMode,
    ) -> Result<(), String> {
        self.pending_owned = Some(child);
        let child = self
            .pending_owned
            .as_ref()
            .ok_or_else(|| "NativeChild owner disappeared during helper installation".to_owned())?;
        let pid = child.fixture_pid().map_err(|error| error.to_string())?;
        let pgid = child.fixture_process_group()?;
        let helper_identity = HelperIdentity {
            process: ProcessIdentity {
                pid: Pid::from_raw(pid as i32)
                    .ok_or_else(|| "NativeChild has an invalid process ID".to_owned())?,
                pgid,
            },
            mode,
        };
        self.enroll_helper(helper_identity, RunnerChildOwner::NativeChild)
    }

    pub(super) fn begin_helper_spawn(
        &mut self,
        mode: HelperMode,
        owner: RunnerChildOwner,
    ) -> Result<(), String> {
        if self.admission != HelperAdmission::NotRequested {
            return Err("capture fixture already admitted a helper".to_owned());
        }
        let mut payload = Encoder::default();
        payload.string(&self.run_id)?;
        payload.byte(mode.code());
        payload.byte(settlement::runner_child_owner_code(owner));
        self.write_startup_frame(RUNNER_HELPER_SPAWN_BEGIN, payload.0)?;
        let frame = self.read_startup_frame()?;
        if frame.kind == GUARDIAN_RUNNER_SETTLE {
            let (run_id, admission, failure) = decode_runner_settlement(&frame.payload)?;
            if run_id != self.run_id {
                return Err("startup settlement belongs to a different fixture run".to_owned());
            }
            self.accept_startup_settlement(
                admission,
                failure.clone(),
                HelperAdmission::SpawnPending { mode, owner },
                None,
            )?;
            return Err(failure.detail);
        }
        if frame.kind == GUARDIAN_HELPER_SPAWN_REJECTED {
            let (run_id, rejected_mode, rejected_owner, failure) =
                decode_helper_spawn_rejection(&frame.payload)?;
            if run_id != self.run_id || rejected_mode != mode || rejected_owner != owner {
                return Err("helper spawn rejection differs from runner request".to_owned());
            }
            self.record_unenrolled_startup_failure(failure.clone());
            return Err(failure.detail);
        }
        if frame.kind != GUARDIAN_HELPER_SPAWN_BEGIN_ACK {
            return Err(format!(
                "expected helper spawn admission, received frame {}",
                frame.kind
            ));
        }
        let (run_id, admitted_mode, admitted_owner) = decode_spawn_admission(&frame.payload)?;
        if run_id != self.run_id || admitted_mode != mode || admitted_owner != owner {
            return Err("guardian helper spawn admission differs from runner request".to_owned());
        }
        self.admission = HelperAdmission::SpawnPending { mode, owner };
        Ok(())
    }

    pub(super) fn report_helper_not_spawned(
        &mut self,
        mode: HelperMode,
        owner: RunnerChildOwner,
        failure: FixtureFailure,
    ) -> Result<(), String> {
        self.record_startup_failure(failure.clone());
        let mut payload = Encoder::default();
        payload.string(&self.run_id)?;
        payload.byte(mode.code());
        payload.byte(settlement::runner_child_owner_code(owner));
        encode_failure(&mut payload, &failure)?;
        self.write_startup_frame(RUNNER_HELPER_NOT_SPAWNED, payload.0)
            .map_err(|secondary| format!("{}; {secondary}", failure.detail))?;
        let frame = self.read_startup_frame()?;
        if frame.kind == GUARDIAN_RUNNER_SETTLE {
            let (run_id, admission, settlement_failure) = decode_runner_settlement(&frame.payload)?;
            if run_id != self.run_id {
                return Err("startup settlement belongs to a different fixture run".to_owned());
            }
            let expected = self.admission.clone();
            self.accept_startup_settlement(admission, settlement_failure.clone(), expected, None)?;
            return Err(settlement_failure.detail);
        }
        if frame.kind != GUARDIAN_HELPER_NOT_SPAWNED_ACK {
            return Err(format!(
                "{}; expected no-spawn acknowledgement, received frame {}",
                failure.detail, frame.kind
            ));
        }
        let (run_id, admitted_mode, admitted_owner) = decode_spawn_admission(&frame.payload)?;
        if run_id != self.run_id || admitted_mode != mode || admitted_owner != owner {
            return Err(format!(
                "{}; no-spawn acknowledgement identity mismatch",
                failure.detail
            ));
        }
        self.admission = HelperAdmission::NotSpawned {
            mode,
            owner,
            failure: failure.clone(),
        };
        Ok(())
    }

    pub(super) fn enroll_helper(
        &mut self,
        identity: HelperIdentity,
        owner: RunnerChildOwner,
    ) -> Result<(), String> {
        let expected = HelperAdmission::SpawnPending {
            mode: identity.mode,
            owner,
        };
        if self.admission != expected {
            return Err("installed helper does not match a pending spawn admission".to_owned());
        }
        self.write_startup_frame(
            RUNNER_HELPER_INSTALLED,
            encode_helper_identity_envelope(&self.run_id, identity)?,
        )?;
        let frame = self.read_startup_frame()?;
        if frame.kind == GUARDIAN_RUNNER_SETTLE {
            let (run_id, admission, failure) = decode_runner_settlement(&frame.payload)?;
            if run_id != self.run_id {
                return Err("startup settlement belongs to a different fixture run".to_owned());
            }
            self.accept_startup_settlement(admission, failure.clone(), expected, Some(identity))?;
            return Err(failure.detail);
        }
        if frame.kind == GUARDIAN_HELPER_ENROLLMENT_REJECTED {
            let (run_id, rejected_identity, rejected_owner, failure) =
                decode_helper_enrollment_rejection(&frame.payload)?;
            if run_id != self.run_id || rejected_identity != identity || rejected_owner != owner {
                return Err(
                    "helper enrollment rejection differs from the installed claim".to_owned(),
                );
            }
            if let Some(child) = self.pending_owned.take() {
                drop(child);
            }
            self.record_unenrolled_startup_failure(failure.clone());
            return Err(failure.detail);
        }
        if frame.kind != GUARDIAN_HELPER_ENROLLED {
            return Err(format!(
                "expected helper enrollment acknowledgement, received frame {}",
                frame.kind
            ));
        }
        let (run_id, enrolled) = decode_helper_identity_envelope(&frame.payload)?;
        if run_id != self.run_id || enrolled != identity {
            return Err("guardian enrolled a different helper identity".to_owned());
        }
        self.admission = HelperAdmission::Installed(InstalledHelperAdmission {
            identity,
            owner,
            descendant: DescendantAdmission::NotPermitted,
            metadata: None,
            startup_failure: None,
        });
        Ok(())
    }
}
