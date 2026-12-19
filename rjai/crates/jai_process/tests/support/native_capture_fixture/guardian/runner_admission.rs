use super::*;

impl Guardian {
    pub(super) fn send_ready(&mut self) -> Result<(), FixtureFailure> {
        let deadline = self.startup_deadline();
        let startup_error = self
            .failure
            .as_ref()
            .map_or("", |failure| failure.detail.as_str());
        let mut encoder = super::Encoder::default();
        encoder
            .string(&self.identity.run_id)
            .map_err(|error| protocol_failure(FixturePhase::Startup, error))?;
        encoder.u32(self.guardian_pid);
        encoder.byte(u8::from(self.subreaper_ready));
        encoder
            .string(&self.subreaper_detail)
            .map_err(|error| protocol_failure(FixturePhase::Startup, error))?;
        encoder
            .string(&self.control_group)
            .map_err(|error| protocol_failure(FixturePhase::Startup, error))?;
        encoder
            .string(startup_error)
            .map_err(|error| protocol_failure(FixturePhase::Startup, error))?;
        let controller = self.controller.stream.as_mut().ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::Startup,
                FixtureFailureClass::Transport,
                self.controller
                    .failure
                    .clone()
                    .unwrap_or_else(|| "controller connection is unavailable".to_owned()),
            )
        })?;
        write_frame(
            controller,
            Frame {
                kind: GUARDIAN_READY,
                payload: encoder.0,
            },
            deadline,
            FixturePhase::Startup,
            None,
        )
    }

    pub(super) fn receive_admission(&mut self) -> Result<ServiceAuthority, FixtureFailure> {
        let deadline = self.startup_deadline();
        let controller = self.controller.stream.as_mut().ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::Admission,
                FixtureFailureClass::Transport,
                "controller connection is unavailable",
            )
        })?;
        let frame =
            read_frame(controller, deadline, FixturePhase::Admission, None)?.ok_or_else(|| {
                FixtureFailure::new(
                    FixturePhase::Admission,
                    FixtureFailureClass::Protocol,
                    "controller closed before sending admission",
                )
            })?;
        if frame.kind != ADMISSION {
            return Err(protocol_failure(
                FixturePhase::Admission,
                format!("expected admission, received frame {}", frame.kind),
            ));
        }
        let mut decoder = super::Decoder::new(&frame.payload);
        let admitted = decoder
            .boolean()
            .map_err(|error| protocol_failure(FixturePhase::Admission, error))?;
        let detail = decoder
            .string()
            .map_err(|error| protocol_failure(FixturePhase::Admission, error))?;
        let authority = super::decode_optional_authority(&mut decoder)
            .map_err(|error| protocol_failure(FixturePhase::Admission, error))?;
        decoder
            .finish()
            .map_err(|error| protocol_failure(FixturePhase::Admission, error))?;
        if !admitted {
            return Err(FixtureFailure::new(
                FixturePhase::Admission,
                FixtureFailureClass::Admission,
                if detail.is_empty() {
                    "controller rejected fixture admission"
                } else {
                    &detail
                },
            ));
        }
        let authority = authority.ok_or_else(|| {
            protocol_failure(
                FixturePhase::Admission,
                "admission omitted service authority",
            )
        })?;
        if authority.unit != self.identity.unit
            || authority.manager_owner.is_empty()
            || !authority.manager_owner.starts_with(':')
            || authority.invocation_id.len() != 16
            || authority.control_group != self.control_group
            || authority.main_pid != self.guardian_pid
        {
            return Err(FixtureFailure::new(
                FixturePhase::Admission,
                FixtureFailureClass::Identity,
                "admission authority differs from the guardian process identity",
            ));
        }
        Ok(authority)
    }

    pub(super) fn spawn_runner(&mut self) -> Result<(), FixtureFailure> {
        let executable = std::env::current_exe().map_err(|error| {
            FixtureFailure::new(
                FixturePhase::RunnerStartup,
                FixtureFailureClass::Io,
                format!("resolve runner executable: {error}"),
            )
        })?;
        let mut command = super::child_command(&executable, &self.root);
        command
            .args([
                "--ignored",
                "--exact",
                &self.entry,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ROLE, "runner")
            .env(CASE, &self.identity.case)
            .env(ROOT, &self.root)
            .env(RUN_ID, &self.identity.run_id)
            .env(GUARDIAN_SOCKET, self.root.join("guardian.sock"))
            .env(ENTRY, &self.entry)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        let child = command.spawn().map_err(|error| {
            FixtureFailure::new(
                FixturePhase::RunnerStartup,
                FixtureFailureClass::Io,
                format!("spawn contained runner: {error}"),
            )
        })?;
        let pid = child.id();
        self.runner = Some(RunnerSlot {
            child: Some(child),
            pid,
            exit: None,
        });
        let pid = valid_pid(pid, FixturePhase::RunnerStartup)?;
        let pidfd = pidfd_open(pid, PidfdFlags::empty()).map_err(|error| {
            FixtureFailure::new(
                FixturePhase::RunnerStartup,
                FixtureFailureClass::Reap,
                format!("open runner pidfd: {error}"),
            )
        })?;
        self.runner
            .as_mut()
            .ok_or_else(|| {
                protocol_failure(FixturePhase::RunnerStartup, "runner owner disappeared")
            })?
            .exit = Some(pidfd);
        Ok(())
    }

    pub(super) fn receive_runner(&mut self) -> Result<RunnerObservation, FixtureFailure> {
        let startup_deadline = self.startup_deadline();
        let listener = self.listener.as_ref().ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::RunnerStartup,
                FixtureFailureClass::Io,
                "guardian listener is unavailable",
            )
        })?;
        let mut stream = accept_deadline(
            listener,
            startup_deadline,
            FixturePhase::RunnerStartup,
            Some(&mut self.controller),
        )?;
        let hello = read_frame(
            &mut stream,
            startup_deadline,
            FixturePhase::RunnerStartup,
            Some(&mut self.controller),
        )?
        .ok_or_else(|| {
            FixtureFailure::new(
                FixturePhase::RunnerStartup,
                FixtureFailureClass::Protocol,
                "runner closed before sending its identity",
            )
        })?;
        if hello.kind != RUNNER_HELLO {
            return Err(protocol_failure(
                FixturePhase::RunnerStartup,
                format!("expected runner identity, received frame {}", hello.kind),
            ));
        }
        let mut decoder = super::Decoder::new(&hello.payload);
        let run_id = decoder
            .string()
            .map_err(|error| protocol_failure(FixturePhase::RunnerStartup, error))?;
        let reported_pid = decoder
            .u32()
            .map_err(|error| protocol_failure(FixturePhase::RunnerStartup, error))?;
        decoder
            .finish()
            .map_err(|error| protocol_failure(FixturePhase::RunnerStartup, error))?;
        let runner = self.runner.as_ref().ok_or_else(|| {
            protocol_failure(FixturePhase::RunnerStartup, "runner was not spawned")
        })?;
        if run_id != self.identity.run_id || reported_pid != runner.pid {
            return Err(FixtureFailure::new(
                FixturePhase::RunnerStartup,
                FixtureFailureClass::Identity,
                format!(
                    "runner announced run {run_id:?}, PID {reported_pid}; expected {:?}, {}",
                    self.identity.run_id, runner.pid
                ),
            ));
        }
        verify_peer_pid(&stream, runner.pid, FixturePhase::RunnerStartup, "runner")?;
        verify_role_process(runner.pid, self.guardian_pid, &self.control_group).map_err(
            |error| {
                FixtureFailure::new(
                    FixturePhase::RunnerStartup,
                    FixtureFailureClass::Identity,
                    error,
                )
            },
        )?;
        let runner_group = getpgid(Some(valid_pid(runner.pid, FixturePhase::RunnerStartup)?))
            .map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::RunnerStartup,
                    FixtureFailureClass::Identity,
                    format!("read runner process group: {error}"),
                )
            })?
            .as_raw_nonzero()
            .get() as u32;
        if runner_group != runner.pid || runner_group == self.guardian_pid {
            return Err(FixtureFailure::new(
                FixturePhase::RunnerStartup,
                FixtureFailureClass::Identity,
                "runner does not own a distinct process group",
            ));
        }
        self.runner_stream = Some(stream);
        let case_deadline = self.case_deadline;
        loop {
            let runner_stream = self.runner_stream.as_mut().ok_or_else(|| {
                protocol_failure(
                    FixturePhase::Running,
                    "runner control stream is unavailable",
                )
            })?;
            let frame = read_frame(
                runner_stream,
                case_deadline,
                FixturePhase::Running,
                Some(&mut self.controller),
            )?
            .ok_or_else(|| {
                FixtureFailure::new(
                    FixturePhase::Running,
                    FixtureFailureClass::Protocol,
                    "runner closed before sending an observation",
                )
            })?;
            match frame.kind {
                RUNNER_HELPER_SPAWN_BEGIN => {
                    if let Some(observation) = self.begin_helper_spawn(&frame.payload)? {
                        return Ok(observation);
                    }
                },
                RUNNER_HELPER_INSTALLED => {
                    if let Some(observation) = self.enroll_helper(&frame.payload)? {
                        return Ok(observation);
                    }
                },
                RUNNER_HELPER_NOT_SPAWNED => {
                    if let Some(observation) = self.record_helper_not_spawned(&frame.payload)? {
                        return Ok(observation);
                    }
                },
                AWAIT_HELPER => {
                    if !frame.payload.is_empty() {
                        return Err(protocol_failure(
                            FixturePhase::HelperStartup,
                            "helper request must not carry a payload",
                        ));
                    }
                    if let Some(observation) = self.accept_helper()? {
                        return Ok(observation);
                    }
                },
                RUNNER_OBSERVATION => {
                    let observation = decode_observation(&frame.payload)
                        .map_err(|error| protocol_failure(FixturePhase::Running, error))?;
                    self.accept_runner_observation(&observation)?;
                    return Ok(observation);
                },
                CONTROLLER_ABORT => {
                    return Err(FixtureFailure::new(
                        FixturePhase::Running,
                        FixtureFailureClass::Transport,
                        "runner received an unexpected controller abort",
                    ));
                },
                other => {
                    return Err(protocol_failure(
                        FixturePhase::Running,
                        format!("unexpected runner frame {other}"),
                    ));
                },
            }
        }
    }
}
