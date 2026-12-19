use super::*;

impl Guardian {
    pub(super) fn settle_startup_failure(
        &mut self,
        primary: FixtureFailure,
    ) -> Result<RunnerObservation, FixtureFailure> {
        self.record_failure(primary.clone());
        let primary = self.failure.clone().unwrap_or(primary);
        if let HelperAdmission::Installed(current) = self.journal.committed_admission()
            && current.startup_failure.as_ref() != Some(&primary)
            && self.phase == FixturePhase::HelperStartup
            && self.journal.is_open()
        {
            let mut candidate = current;
            if candidate.descendant == super::DescendantAdmission::NotPermitted {
                candidate.descendant = super::DescendantAdmission::Absent;
            }
            candidate.startup_failure = Some(primary.clone());
            if let Err(error) = self.record_admission(candidate) {
                if self.failure.is_none() {
                    self.failure = Some(primary.clone());
                }
                append_fixture_failure(
                    &mut self.failure,
                    error,
                    "helper startup settlement journal",
                );
            }
        }
        let admission = self.journal.committed_admission();
        let payload = prepare_startup_settlement(
            &self.identity.run_id,
            &admission,
            primary,
            &mut self.failure,
        )?;
        self.write_runner_frame(GUARDIAN_RUNNER_SETTLE, payload)?;
        self.read_runner_observation()
    }

    pub(super) fn read_runner_observation(&mut self) -> Result<RunnerObservation, FixtureFailure> {
        let frame = self.read_runner_frame()?.ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "runner closed before cooperative startup observation",
            )
        })?;
        if frame.kind != RUNNER_OBSERVATION {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                format!(
                    "expected cooperative runner observation, received {}",
                    frame.kind
                ),
            ));
        }
        let observation = decode_observation(&frame.payload)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        self.accept_runner_observation(&observation)?;
        Ok(observation)
    }

    pub(super) fn accept_runner_observation(
        &mut self,
        observation: &RunnerObservation,
    ) -> Result<(), FixtureFailure> {
        retain_runner_startup_cause(observation, &mut self.failure);
        self.observation = Some(observation.clone());
        self.observation_received = false;
        let phase = if observation.operation == super::ObservationOperation::HelperStartup {
            FixturePhase::HelperStartup
        } else {
            FixturePhase::Running
        };
        if matches!(
            self.journal.committed_admission(),
            HelperAdmission::SpawnPending { .. }
        ) && observation.diagnostics.startup_failure.is_none()
        {
            self.record_failure(protocol_failure(
                phase,
                format!(
                    "runner startup failure omitted its typed cause: {}",
                    observation.detail
                ),
            ));
        }
        let admission = self.observation_admission(observation)?;
        super::diagnostics::validate_identity(
            &observation.diagnostics,
            &self.identity.run_id,
            &admission,
        )
        .map_err(|error| FixtureFailure::new(phase, FixtureFailureClass::Identity, error))?;
        super::settlement::validate_observation(observation, &self.identity.run_id, &admission)
            .map_err(|error| FixtureFailure::new(phase, FixtureFailureClass::Reap, error))?;
        self.observation_received = true;
        Ok(())
    }

    pub(super) fn observation_admission(
        &self,
        observation: &RunnerObservation,
    ) -> Result<HelperAdmission, FixtureFailure> {
        let guardian_admission = self.journal.committed_admission();
        let startup_failed = observation.operation == super::ObservationOperation::HelperStartup
            && observation.verdict == CaseVerdict::Failed;
        let HelperAdmission::Installed(guardian_installed) = &guardian_admission else {
            return Ok(guardian_admission);
        };
        if let Some(child) = &observation.child {
            if startup_failed {
                super::settlement::validate_startup_admission_prefix(
                    &child.admission,
                    guardian_installed,
                )
                .map_err(|error| {
                    FixtureFailure::new(
                        FixturePhase::HelperStartup,
                        FixtureFailureClass::Identity,
                        error,
                    )
                })?;
            } else if child.admission != *guardian_installed {
                return Err(FixtureFailure::new(
                    FixturePhase::Running,
                    FixtureFailureClass::Identity,
                    "runner observation differs from guardian helper admission",
                ));
            }
            return Ok(HelperAdmission::Installed(child.admission.clone()));
        }
        if startup_failed {
            let mut admission = guardian_installed.clone();
            if admission.startup_failure.is_none() {
                admission.startup_failure = Some(FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Protocol,
                    observation.detail.clone(),
                ));
            }
            return Ok(HelperAdmission::Installed(admission));
        }
        Ok(guardian_admission)
    }

    pub(super) fn current_installed_admission(
        &self,
    ) -> Result<&InstalledHelperAdmission, FixtureFailure> {
        match &self.helper {
            HelperOwnerState::Installed(helper) => Ok(&helper.admission),
            _ => Err(protocol_failure(
                FixturePhase::HelperStartup,
                "installed helper owner is unavailable",
            )),
        }
    }

    pub(super) fn installed_helper_mut(&mut self) -> Result<&mut InstalledHelper, FixtureFailure> {
        match &mut self.helper {
            HelperOwnerState::Installed(helper) => Ok(helper),
            _ => Err(protocol_failure(
                FixturePhase::HelperStartup,
                "installed helper owner is unavailable",
            )),
        }
    }

    pub(super) fn ready_helper_info(&self) -> Result<HelperInfo, FixtureFailure> {
        let installed = self.current_installed_admission()?;
        let metadata = installed.metadata.ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "ready helper has no stream metadata",
            )
        })?;
        Ok(HelperInfo {
            identity: installed.identity,
            owner: installed.owner,
            metadata,
            descendant: installed.descendant.installed_identity(),
        })
    }

    pub(super) fn record_admission(
        &mut self,
        admission: InstalledHelperAdmission,
    ) -> Result<(), FixtureFailure> {
        let current = self.journal.committed_admission();
        let next = HelperAdmission::Installed(admission.clone());
        super::settlement::validate_admission_transition(&current, &next)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        self.journal
            .append(&JournalRecord::HelperAdmission(next))
            .map_err(|failure| failure.to_fixture_failure())?;
        self.installed_helper_mut()?.admission = admission;
        Ok(())
    }
}
