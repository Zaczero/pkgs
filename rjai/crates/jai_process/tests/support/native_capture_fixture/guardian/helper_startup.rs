use super::*;

impl Guardian {
    pub(super) fn begin_helper_spawn(
        &mut self,
        payload: &[u8],
    ) -> Result<Option<RunnerObservation>, FixtureFailure> {
        let mut decoder = super::Decoder::new(payload);
        let run_id = decoder
            .string()
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        let mode = HelperMode::from_code(
            decoder
                .byte()
                .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?,
        )
        .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        let owner = super::settlement::runner_child_owner_from_code(
            decoder
                .byte()
                .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?,
        )
        .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        decoder
            .finish()
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        if run_id != self.identity.run_id || !matches!(&self.helper, HelperOwnerState::NotRequested)
        {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "helper spawn request has a wrong run or duplicate owner",
            ));
        }
        if let Err(failure) = self.set_phase(FixturePhase::HelperStartup) {
            return self.reject_spawn_request(mode, owner, failure);
        }
        let admission = HelperAdmission::SpawnPending { mode, owner };
        if let Err(failure) = self
            .journal
            .append(&JournalRecord::HelperAdmission(admission.clone()))
        {
            return self.reject_spawn_request(mode, owner, failure.to_fixture_failure());
        }
        self.helper = HelperOwnerState::SpawnPending { mode, owner };
        let mut acknowledgment = super::Encoder::default();
        acknowledgment
            .string(&self.identity.run_id)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        acknowledgment.byte(mode.code());
        acknowledgment.byte(super::settlement::runner_child_owner_code(owner));
        let deadline = self.operation_deadline();
        let stream = self.runner_stream.as_mut().ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "runner control stream is unavailable",
            )
        })?;
        write_frame(
            stream,
            Frame {
                kind: GUARDIAN_HELPER_SPAWN_BEGIN_ACK,
                payload: acknowledgment.0,
            },
            deadline,
            FixturePhase::HelperStartup,
            Some(&mut self.controller),
        )?;
        Ok(None)
    }

    pub(super) fn reject_spawn_request(
        &mut self,
        mode: HelperMode,
        owner: RunnerChildOwner,
        failure: FixtureFailure,
    ) -> Result<Option<RunnerObservation>, FixtureFailure> {
        self.record_failure(failure.clone());
        let mut payload = super::Encoder::default();
        payload
            .string(&self.identity.run_id)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        payload.byte(mode.code());
        payload.byte(super::settlement::runner_child_owner_code(owner));
        super::encode_failure(&mut payload, &failure)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        self.write_runner_frame(GUARDIAN_HELPER_SPAWN_REJECTED, payload.0)?;
        self.read_runner_observation().map(Some)
    }

    pub(super) fn record_helper_not_spawned(
        &mut self,
        payload: &[u8],
    ) -> Result<Option<RunnerObservation>, FixtureFailure> {
        let mut decoder = super::Decoder::new(payload);
        let run_id = decoder.string().map_err(protocol_decode_startup)?;
        let mode = HelperMode::from_code(decoder.byte().map_err(protocol_decode_startup)?)
            .map_err(protocol_decode_startup)?;
        let owner = super::settlement::runner_child_owner_from_code(
            decoder.byte().map_err(protocol_decode_startup)?,
        )
        .map_err(protocol_decode_startup)?;
        let failure = super::decode_failure(&mut decoder).map_err(protocol_decode_startup)?;
        decoder.finish().map_err(protocol_decode_startup)?;
        if run_id != self.identity.run_id
            || !matches!(
                &self.helper,
                HelperOwnerState::SpawnPending {
                    mode: pending_mode,
                    owner: pending_owner,
                } if *pending_mode == mode && *pending_owner == owner
            )
            || failure.phase != FixturePhase::HelperStartup
        {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "no-spawn result differs from its admitted helper request",
            ));
        }
        let admission = HelperAdmission::NotSpawned {
            mode,
            owner,
            failure: failure.clone(),
        };
        let producer_failure = failure.clone();
        self.record_failure(producer_failure.clone());
        let journal_failure = self
            .journal
            .append(&JournalRecord::HelperAdmission(admission))
            .err()
            .map(|failure| failure.to_fixture_failure());
        self.helper = HelperOwnerState::NotSpawned;
        if let Some(journal_failure) = journal_failure {
            self.record_failure(journal_failure);
            return self.settle_startup_failure(producer_failure).map(Some);
        }
        let mut acknowledgment = super::Encoder::default();
        acknowledgment
            .string(&self.identity.run_id)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        acknowledgment.byte(mode.code());
        acknowledgment.byte(super::settlement::runner_child_owner_code(owner));
        let deadline = self.operation_deadline();
        let stream = self.runner_stream.as_mut().ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "runner control stream is unavailable",
            )
        })?;
        write_frame(
            stream,
            Frame {
                kind: GUARDIAN_HELPER_NOT_SPAWNED_ACK,
                payload: acknowledgment.0,
            },
            deadline,
            FixturePhase::HelperStartup,
            Some(&mut self.controller),
        )?;
        Ok(None)
    }

    pub(super) fn enroll_helper(
        &mut self,
        payload: &[u8],
    ) -> Result<Option<RunnerObservation>, FixtureFailure> {
        let (run_id, identity) =
            super::decode_helper_identity_envelope(payload).map_err(protocol_decode_startup)?;
        let (mode, owner) = match &self.helper {
            HelperOwnerState::SpawnPending { mode, owner } => (*mode, *owner),
            _ => {
                return Err(protocol_failure(
                    FixturePhase::HelperStartup,
                    "installed helper has no pending spawn admission",
                ));
            },
        };
        if run_id != self.identity.run_id || mode != identity.mode {
            let failure = FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "installed helper differs from its admitted spawn request",
            );
            return self.reject_helper_enrollment(identity, owner, failure);
        }
        let runner_pid = self
            .runner
            .as_ref()
            .map(|runner| runner.pid)
            .ok_or_else(|| {
                protocol_failure(FixturePhase::HelperStartup, "runner is unavailable")
            })?;
        let installed_exit = (|| {
            verify_role_process(
                identity.process.pid.as_raw_nonzero().get() as u32,
                runner_pid,
                &self.control_group,
            )
            .map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Identity,
                    error,
                )
            })?;
            verify_process_group(
                identity.process.pid.as_raw_nonzero().get() as u32,
                identity.process.pgid.as_raw_nonzero().get() as u32,
                identity.process.pid.as_raw_nonzero().get() as u32,
            )?;
            let pid = valid_pid(
                identity.process.pid.as_raw_nonzero().get() as u32,
                FixturePhase::HelperStartup,
            )?;
            let exit = pidfd_open(pid, PidfdFlags::empty()).map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Identity,
                    format!("open installed helper pidfd: {error}"),
                )
            })?;
            verify_role_process(
                identity.process.pid.as_raw_nonzero().get() as u32,
                runner_pid,
                &self.control_group,
            )
            .map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Identity,
                    error,
                )
            })?;
            verify_process_group(
                identity.process.pid.as_raw_nonzero().get() as u32,
                identity.process.pgid.as_raw_nonzero().get() as u32,
                identity.process.pid.as_raw_nonzero().get() as u32,
            )?;
            Ok::<_, FixtureFailure>(exit)
        })();
        let exit = match installed_exit {
            Ok(exit) => exit,
            Err(failure) => return self.reject_helper_enrollment(identity, owner, failure),
        };
        self.helper = HelperOwnerState::Installed(InstalledHelper {
            admission: InstalledHelperAdmission {
                identity,
                owner,
                descendant: super::DescendantAdmission::NotPermitted,
                metadata: None,
                startup_failure: None,
            },
            exit,
            descendant_exit: None,
            uncommitted_descendant: None,
            stream: None,
        });
        if let Err(failure) = self
            .journal
            .append(&JournalRecord::HelperEnrolled { identity, owner })
        {
            let primary = failure.to_fixture_failure();
            let observation = self.settle_startup_failure(primary)?;
            return Ok(Some(observation));
        }
        let deadline = self.operation_deadline();
        let stream = self.runner_stream.as_mut().ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "runner control stream is unavailable",
            )
        })?;
        write_frame(
            stream,
            Frame {
                kind: GUARDIAN_HELPER_ENROLLED,
                payload: super::encode_helper_identity_envelope(&self.identity.run_id, identity)
                    .map_err(protocol_decode_startup)?,
            },
            deadline,
            FixturePhase::HelperStartup,
            Some(&mut self.controller),
        )?;
        Ok(None)
    }

    pub(super) fn reject_helper_enrollment(
        &mut self,
        identity: super::HelperIdentity,
        owner: RunnerChildOwner,
        failure: FixtureFailure,
    ) -> Result<Option<RunnerObservation>, FixtureFailure> {
        self.record_failure(failure.clone());
        let mut payload = super::Encoder::default();
        payload
            .string(&self.identity.run_id)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        super::settlement::encode_helper_identity(&mut payload, identity);
        payload.byte(super::settlement::runner_child_owner_code(owner));
        super::encode_failure(&mut payload, &failure)
            .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
        self.write_runner_frame(GUARDIAN_HELPER_ENROLLMENT_REJECTED, payload.0)?;
        self.read_runner_observation().map(Some)
    }

    pub(super) fn accept_helper(&mut self) -> Result<Option<RunnerObservation>, FixtureFailure> {
        if !matches!(&self.helper, HelperOwnerState::Installed(_)) {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                "runner requested readiness before helper enrollment",
            ));
        }
        self.set_phase(FixturePhase::HelperStartup)?;
        match self.complete_helper_startup() {
            Ok(Some(observation)) => Ok(Some(observation)),
            Ok(None) => Ok(None),
            Err(primary) => {
                let observation = self.settle_startup_failure(primary)?;
                Ok(Some(observation))
            },
        }
    }

    pub(super) fn complete_helper_startup(
        &mut self,
    ) -> Result<Option<RunnerObservation>, FixtureFailure> {
        let deadline = self.operation_deadline();
        let listener = self.listener.as_ref().ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Io,
                "guardian listener is unavailable",
            )
        })?;
        let stream = accept_deadline(
            listener,
            deadline,
            FixturePhase::HelperStartup,
            Some(&mut self.controller),
        )?;
        let identity = match &self.helper {
            HelperOwnerState::Installed(helper) => helper.admission.identity,
            _ => {
                return Err(protocol_failure(
                    FixturePhase::HelperStartup,
                    "helper owner is absent",
                ));
            },
        };
        verify_peer_pid(
            &stream,
            identity.process.pid.as_raw_nonzero().get() as u32,
            FixturePhase::HelperStartup,
            "helper",
        )?;
        self.installed_helper_mut()?.stream = Some(stream);
        let challenge = super::encode_helper_identity_envelope(&self.identity.run_id, identity)
            .map_err(protocol_decode_startup)?;
        self.write_helper_frame(GUARDIAN_HELPER_IDENTITY_START, challenge)?;
        let hello = self.read_helper_frame()?.ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "helper closed before its metadata-free identity HELLO",
            )
        })?;
        if hello.kind == HELPER_START_FAILED {
            let (run_id, failed_identity, failure) = decode_helper_start_failure(&hello.payload)?;
            if run_id != self.identity.run_id || failed_identity != identity {
                return Err(FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Identity,
                    "helper identity failure differs from its early enrollment",
                ));
            }
            return Err(failure);
        }
        if hello.kind != HELPER_HELLO {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                format!(
                    "expected helper identity HELLO, received frame {}",
                    hello.kind
                ),
            ));
        }
        let (run_id, announced) = super::decode_helper_identity_envelope(&hello.payload)
            .map_err(protocol_decode_startup)?;
        if run_id != self.identity.run_id || announced != identity {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "helper HELLO differs from its early enrolled identity",
            ));
        }
        let metadata_challenge =
            super::encode_helper_identity_envelope(&self.identity.run_id, identity)
                .map_err(protocol_decode_startup)?;
        self.write_helper_frame(GUARDIAN_HELPER_METADATA_START, metadata_challenge)?;
        let metadata_frame = self.read_helper_frame()?.ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "helper closed before publishing stream metadata",
            )
        })?;
        if metadata_frame.kind == HELPER_START_FAILED {
            let (run_id, failed_identity, failure) =
                decode_helper_start_failure(&metadata_frame.payload)?;
            if run_id != self.identity.run_id || failed_identity != identity {
                return Err(FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Identity,
                    "helper startup failure differs from its enrolled identity",
                ));
            }
            return Err(failure);
        }
        if metadata_frame.kind != HELPER_METADATA {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                format!(
                    "expected helper metadata, received frame {}",
                    metadata_frame.kind
                ),
            ));
        }
        let (run_id, metadata_identity, metadata) =
            decode_helper_metadata_envelope(&metadata_frame.payload)?;
        if run_id != self.identity.run_id || metadata_identity != identity {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "helper metadata differs from its enrolled identity",
            ));
        }
        super::settlement::validate_metadata(identity.mode, metadata)
            .map_err(|detail| protocol_failure(FixturePhase::HelperStartup, detail))?;
        let mut installed = self.current_installed_admission()?.clone();
        installed.metadata = Some(metadata);
        self.record_admission(installed)?;
        if identity.mode.descendant_expected() {
            if let Some(failure) = self.install_helper_descendant(identity)? {
                self.record_failure(failure.clone());
                let mut failed = self.current_installed_admission()?.clone();
                failed.descendant = super::DescendantAdmission::Absent;
                failed.startup_failure = Some(failure.clone());
                self.record_admission(failed)?;
                return Err(failure);
            }
        } else {
            let mut installed = self.current_installed_admission()?.clone();
            installed.descendant = super::DescendantAdmission::Absent;
            self.record_admission(installed)?;
        }
        let info = self.ready_helper_info()?;
        let payload = super::encode_helper(&info).map_err(protocol_decode_startup)?;
        self.write_runner_frame(HELPER_READY, payload)?;
        let ready = self.read_runner_frame()?.ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "runner closed before acknowledging helper readiness",
            )
        })?;
        if ready.kind == RUNNER_OBSERVATION {
            let observation = decode_observation(&ready.payload)
                .map_err(|error| protocol_failure(FixturePhase::HelperStartup, error))?;
            if observation.operation != super::ObservationOperation::HelperStartup
                || observation.verdict != CaseVerdict::Failed
            {
                return Err(protocol_failure(
                    FixturePhase::HelperStartup,
                    "runner reported before readiness without a startup failure",
                ));
            }
            self.accept_runner_observation(&observation)?;
            return Ok(Some(observation));
        }
        if ready.kind != RUNNER_READY {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                format!("expected runner readiness, received frame {}", ready.kind),
            ));
        }
        let (run_id, ready_identity) = super::decode_helper_identity_envelope(&ready.payload)
            .map_err(protocol_decode_startup)?;
        if run_id != self.identity.run_id || ready_identity != identity {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "runner readiness differs from enrolled helper identity",
            ));
        }
        self.set_phase(FixturePhase::Running)?;
        self.write_helper_frame(
            HELPER_READY_ACK,
            super::encode_helper_identity_envelope(&self.identity.run_id, identity)
                .map_err(protocol_decode_startup)?,
        )?;
        self.write_runner_frame(
            GUARDIAN_RUNNER_READY_ACK,
            super::encode_helper_identity_envelope(&self.identity.run_id, identity)
                .map_err(protocol_decode_startup)?,
        )?;
        Ok(None)
    }

    pub(super) fn install_helper_descendant(
        &mut self,
        identity: super::HelperIdentity,
    ) -> Result<Option<FixtureFailure>, FixtureFailure> {
        let begin = self.read_helper_frame()?.ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "helper closed before descendant spawn admission",
            )
        })?;
        if begin.kind != HELPER_DESCENDANT_SPAWN_BEGIN {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                format!(
                    "expected descendant spawn intent, received frame {}",
                    begin.kind
                ),
            ));
        }
        let (run_id, requested) = super::decode_helper_identity_envelope(&begin.payload)
            .map_err(protocol_decode_startup)?;
        if run_id != self.identity.run_id || requested != identity {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "descendant spawn intent differs from its helper",
            ));
        }
        let mut installing = self.current_installed_admission()?.clone();
        installing.descendant = super::DescendantAdmission::Installing;
        self.record_admission(installing)?;
        self.write_helper_frame(
            GUARDIAN_DESCENDANT_SPAWN_ACK,
            super::encode_helper_identity_envelope(&self.identity.run_id, identity)
                .map_err(protocol_decode_startup)?,
        )?;
        let result = self.read_helper_frame()?.ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "helper closed before descendant spawn result",
            )
        })?;
        if result.kind == HELPER_DESCENDANT_NOT_SPAWNED {
            let (run_id, reported_helper, failure) =
                decode_descendant_spawn_failure(&result.payload)?;
            if run_id != self.identity.run_id || reported_helper != identity {
                return Err(FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Identity,
                    "descendant spawn failure differs from its helper",
                ));
            }
            return Ok(Some(failure));
        }
        if result.kind != HELPER_DESCENDANT_INSTALLED {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                format!(
                    "expected descendant identity, received frame {}",
                    result.kind
                ),
            ));
        }
        let (run_id, reported_helper, descendant) =
            decode_descendant_identity_envelope(&result.payload)?;
        if run_id != self.identity.run_id || reported_helper != identity {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "descendant identity differs from its helper",
            ));
        }
        verify_role_process(
            descendant.pid.as_raw_nonzero().get() as u32,
            identity.process.pid.as_raw_nonzero().get() as u32,
            &self.control_group,
        )
        .map_err(|error| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                error,
            )
        })?;
        verify_process_group(
            descendant.pid.as_raw_nonzero().get() as u32,
            descendant.pgid.as_raw_nonzero().get() as u32,
            identity.process.pid.as_raw_nonzero().get() as u32,
        )?;
        let pid = valid_pid(
            descendant.pid.as_raw_nonzero().get() as u32,
            FixturePhase::HelperStartup,
        )?;
        let descendant_exit = pidfd_open(pid, PidfdFlags::empty()).map_err(|error| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                format!("open installed descendant pidfd: {error}"),
            )
        })?;
        verify_role_process(
            descendant.pid.as_raw_nonzero().get() as u32,
            identity.process.pid.as_raw_nonzero().get() as u32,
            &self.control_group,
        )
        .map_err(|error| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                error,
            )
        })?;
        verify_process_group(
            descendant.pid.as_raw_nonzero().get() as u32,
            descendant.pgid.as_raw_nonzero().get() as u32,
            identity.process.pid.as_raw_nonzero().get() as u32,
        )?;
        self.installed_helper_mut()?.uncommitted_descendant = Some((descendant, descendant_exit));
        self.journal
            .append(&JournalRecord::DescendantEnrolled {
                helper: identity,
                descendant,
            })
            .map_err(|failure| failure.to_fixture_failure())?;
        let mut installed = self.current_installed_admission()?.clone();
        installed.descendant = super::DescendantAdmission::Installed(descendant);
        let helper = self.installed_helper_mut()?;
        let (committed_identity, committed_pidfd) =
            helper.uncommitted_descendant.take().ok_or_else(|| {
                protocol_failure(FixturePhase::HelperStartup, "descendant lease disappeared")
            })?;
        if committed_identity != descendant {
            helper.uncommitted_descendant = Some((committed_identity, committed_pidfd));
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Identity,
                "descendant lease differs from the committed journal identity",
            ));
        }
        helper.descendant_exit = Some(committed_pidfd);
        helper.admission = installed;
        self.write_helper_frame(
            GUARDIAN_HELPER_DESCENDANT_ENROLLED_ACK,
            encode_descendant_identity_envelope(&self.identity.run_id, identity, descendant)
                .map_err(protocol_decode_startup)?,
        )?;
        Ok(None)
    }

    pub(super) fn read_helper_frame(&mut self) -> Result<Option<Frame>, FixtureFailure> {
        let deadline = self.operation_deadline();
        let (helper, controller) = (&mut self.helper, &mut self.controller);
        let HelperOwnerState::Installed(helper) = helper else {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                "installed helper owner is unavailable",
            ));
        };
        let stream = helper.stream.as_mut().ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "helper control stream is unavailable",
            )
        })?;
        read_frame(
            stream,
            deadline,
            FixturePhase::HelperStartup,
            Some(controller),
        )
    }

    pub(super) fn write_helper_frame(
        &mut self,
        kind: u8,
        payload: Vec<u8>,
    ) -> Result<(), FixtureFailure> {
        let deadline = self.operation_deadline();
        let (helper, controller) = (&mut self.helper, &mut self.controller);
        let HelperOwnerState::Installed(helper) = helper else {
            return Err(protocol_failure(
                FixturePhase::HelperStartup,
                "installed helper owner is unavailable",
            ));
        };
        let stream = helper.stream.as_mut().ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "helper control stream is unavailable",
            )
        })?;
        write_frame(
            stream,
            Frame { kind, payload },
            deadline,
            FixturePhase::HelperStartup,
            Some(controller),
        )
    }

    pub(super) fn read_runner_frame(&mut self) -> Result<Option<Frame>, FixtureFailure> {
        let deadline = self.operation_deadline();
        let stream = self.runner_stream.as_mut().ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "runner control stream is unavailable",
            )
        })?;
        read_frame(
            stream,
            deadline,
            FixturePhase::HelperStartup,
            Some(&mut self.controller),
        )
    }

    pub(super) fn write_runner_frame(
        &mut self,
        kind: u8,
        payload: Vec<u8>,
    ) -> Result<(), FixtureFailure> {
        let deadline = self.operation_deadline();
        let stream = self.runner_stream.as_mut().ok_or_else(|| {
            protocol_failure(
                FixturePhase::HelperStartup,
                "runner control stream is unavailable",
            )
        })?;
        write_frame(
            stream,
            Frame { kind, payload },
            deadline,
            FixturePhase::HelperStartup,
            Some(&mut self.controller),
        )
    }
}
