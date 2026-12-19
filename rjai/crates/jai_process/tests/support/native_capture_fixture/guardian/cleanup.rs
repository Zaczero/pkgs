use super::*;

impl Guardian {
    pub(super) fn reap_runner(&mut self) -> WaitResult {
        if let Some(result) = self.runner_result.as_ref() {
            return result.clone();
        }
        let Some(_) = self.runner.as_ref() else {
            return WaitResult::NotApplicable;
        };
        let wait_deadline = if self.observation_received {
            self.case_deadline
        } else {
            Instant::now()
        };
        let final_deadline = self.deadline;
        let mut failures = Vec::new();
        let result = {
            let controller = &mut self.controller;
            let Some(runner) = self.runner.as_mut() else {
                return WaitResult::NotApplicable;
            };
            let mut exit_ready = false;
            if let Some(pidfd) = runner.exit.as_ref() {
                match super::wait_fd(
                    pidfd,
                    PollFlags::IN,
                    wait_deadline,
                    FixturePhase::Rescue,
                    Some(controller),
                ) {
                    Ok(()) => exit_ready = true,
                    Err(mut failure) => {
                        failure.append("runner did not exit before rescue");
                        failures.push(failure);
                        if let Err(error) = pidfd_send_signal(pidfd, Signal::KILL)
                            && error != rustix::io::Errno::SRCH
                        {
                            failures.push(FixtureFailure::new(
                                FixturePhase::Rescue,
                                FixtureFailureClass::Reap,
                                format!("terminate exact runner: {error}"),
                            ));
                        }
                        exit_ready = super::wait_fd(
                            pidfd,
                            PollFlags::IN,
                            final_deadline,
                            FixturePhase::Rescue,
                            Some(controller),
                        )
                        .is_ok();
                    },
                }
            } else if let Some(child) = runner.child.as_mut() {
                if let Err(error) = child.kill() {
                    failures.push(FixtureFailure::new(
                        FixturePhase::Rescue,
                        FixtureFailureClass::Reap,
                        format!("terminate runner without pidfd: {error}"),
                    ));
                }
                match valid_pid(runner.pid, FixturePhase::Rescue) {
                    Ok(pid) => match waitid(
                        WaitId::Pid(pid),
                        WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
                    ) {
                        Ok(Some(_)) => exit_ready = true,
                        Ok(None) => {},
                        Err(error) => failures.push(FixtureFailure::new(
                            FixturePhase::Rescue,
                            FixtureFailureClass::Reap,
                            format!("inspect runner after pidfd acquisition failed: {error}"),
                        )),
                    },
                    Err(error) => failures.push(error),
                }
            }
            if !exit_ready {
                WaitResult::Alive
            } else if runner.child.is_some() {
                let waited = runner.child.as_mut().map(Child::wait);
                match waited {
                    Some(Ok(status)) => {
                        runner.child.take();
                        WaitResult::Reaped(exit_from_status(status))
                    },
                    Some(Err(error)) => {
                        let detail = format!("wait for runner after exit readiness: {error}");
                        failures.push(FixtureFailure::new(
                            FixturePhase::Rescue,
                            FixtureFailureClass::Reap,
                            detail.clone(),
                        ));
                        WaitResult::Error(detail)
                    },
                    None => WaitResult::Error("runner Child owner is missing".to_owned()),
                }
            } else {
                WaitResult::Error("runner Child owner is missing".to_owned())
            }
        };
        for failure in failures {
            self.record_failure(failure);
        }
        result
    }

    pub(super) fn rescue_helper(&mut self) -> (ChildSettlement, ChildSettlement) {
        let runner_reaped = matches!(self.runner_result, Some(WaitResult::Reaped(_)));
        let mut helper = match std::mem::replace(&mut self.helper, HelperOwnerState::NotRequested) {
            HelperOwnerState::Installed(helper) => helper,
            HelperOwnerState::NotRequested | HelperOwnerState::NotSpawned => {
                return (ChildSettlement::Absent, ChildSettlement::Absent);
            },
            HelperOwnerState::SpawnPending { mode, .. } => {
                return (
                    ChildSettlement::Unavailable("helper spawn outcome is unknown".to_owned()),
                    if mode.descendant_expected() {
                        ChildSettlement::Unavailable(
                            "descendant spawn outcome is unknown".to_owned(),
                        )
                    } else {
                        ChildSettlement::Absent
                    },
                );
            },
        };
        if !runner_reaped {
            let descendant = match helper.admission.descendant {
                super::DescendantAdmission::Absent => ChildSettlement::Absent,
                super::DescendantAdmission::NotPermitted
                | super::DescendantAdmission::Installing
                | super::DescendantAdmission::Installed(_) => {
                    ChildSettlement::Unavailable("runner custody was not reconciled".to_owned())
                },
            };
            self.helper = HelperOwnerState::Installed(helper);
            return (
                ChildSettlement::Unavailable("runner custody was not reconciled".to_owned()),
                descendant,
            );
        }

        let snapshot = self
            .observation
            .as_ref()
            .filter(|_| self.observation_received)
            .and_then(|o| o.diagnostics.custody.as_ref());
        let runner_admission = self
            .observation
            .as_ref()
            .filter(|_| self.observation_received)
            .map_or_else(
                || helper.admission.clone(),
                |observation| {
                    if let Some(child) = &observation.child {
                        return child.admission.clone();
                    }
                    let mut admission = helper.admission.clone();
                    if observation.operation == super::ObservationOperation::HelperStartup
                        && observation.verdict == CaseVerdict::Failed
                        && admission.startup_failure.is_none()
                    {
                        admission.startup_failure = Some(FixtureFailure::new(
                            FixturePhase::HelperStartup,
                            FixtureFailureClass::Protocol,
                            observation.detail.clone(),
                        ));
                    }
                    admission
                },
            );
        let runner_receipt =
            super::settlement::runner_receipt(snapshot, &self.identity.run_id, &runner_admission);
        match super::settlement::admit_runner(snapshot, &self.identity.run_id, &runner_admission) {
            Ok(Some(completed)) => {
                return (
                    ChildSettlement::RunnerConsumed(completed.helper),
                    completed
                        .descendant
                        .map_or(ChildSettlement::Absent, ChildSettlement::RunnerConsumed),
                );
            },
            Ok(None) if helper.admission.owner == RunnerChildOwner::NativeChild => {
                if self.failure.is_none()
                    && let Some(observation) = self.observation.as_ref()
                    && !observation.detail.is_empty()
                {
                    self.record_failure(FixtureFailure::new(
                        if observation.operation == super::ObservationOperation::HelperStartup {
                            FixturePhase::HelperStartup
                        } else {
                            FixturePhase::Running
                        },
                        FixtureFailureClass::Reap,
                        observation.detail.clone(),
                    ));
                }
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Reap,
                    "NativeChild runner consuming receipt is unavailable",
                ));
            },
            Ok(None) => {},
            Err(reason) => {
                if self.failure.is_none()
                    && let Some(observation) = self.observation.as_ref()
                    && !observation.verdict.passed()
                    && !observation.detail.is_empty()
                {
                    self.record_failure(FixtureFailure::new(
                        if observation.operation == super::ObservationOperation::HelperStartup {
                            FixturePhase::HelperStartup
                        } else {
                            FixturePhase::Running
                        },
                        FixtureFailureClass::Reap,
                        observation.detail.clone(),
                    ));
                }
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Reap,
                    reason,
                ));
            },
        }
        if helper.admission.owner == RunnerChildOwner::NativeChild
            && let Ok(Some(super::capture_custody::CaptureRecord::Owned {
                helper: super::capture_custody::ChildSlot::Consumed(wait),
                descendant,
                ..
            })) = runner_receipt
        {
            let helper_settlement = ChildSettlement::RunnerConsumed(wait);
            let descendant_settlement = match (helper.admission.descendant, descendant) {
                (
                    super::DescendantAdmission::Absent,
                    super::capture_custody::DescendantSlot::Absent,
                ) => ChildSettlement::Absent,
                (
                    super::DescendantAdmission::Absent,
                    super::capture_custody::DescendantSlot::NotPermitted
                    | super::capture_custody::DescendantSlot::Installing,
                ) => ChildSettlement::Absent,
                (
                    super::DescendantAdmission::NotPermitted,
                    super::capture_custody::DescendantSlot::NotPermitted
                    | super::capture_custody::DescendantSlot::Absent,
                ) => ChildSettlement::Absent,
                (
                    super::DescendantAdmission::Installed(identity),
                    super::capture_custody::DescendantSlot::Registered(
                        super::capture_custody::ChildSlot::Consumed(wait),
                    ),
                ) if identity.pid.as_raw_nonzero().get() as u32 == wait.pid() => {
                    ChildSettlement::RunnerConsumed(wait)
                },
                (
                    super::DescendantAdmission::Installed(_),
                    super::capture_custody::DescendantSlot::Registered(
                        super::capture_custody::ChildSlot::Pending(_),
                    ),
                ) => self.rescue_descendant(&helper, &helper_settlement),
                (
                    super::DescendantAdmission::Installed(_),
                    super::capture_custody::DescendantSlot::NotPermitted
                    | super::capture_custody::DescendantSlot::Installing,
                ) => self.rescue_descendant(&helper, &helper_settlement),
                (
                    super::DescendantAdmission::Installing,
                    super::capture_custody::DescendantSlot::Installing,
                ) => self.cleanup_uncommitted_descendant(&helper, &helper_settlement),
                _ => ChildSettlement::Unavailable(
                    "runner descendant receipt differs from its admitted state".to_owned(),
                ),
            };
            return (helper_settlement, descendant_settlement);
        }
        let helper_result = {
            let helper_pid = helper.admission.identity.process.pid.as_raw_nonzero().get() as u32;
            match observe_child(helper_pid) {
                ChildObservationState::Alive | ChildObservationState::Exited => {
                    let cooperative = self
                        .observation
                        .as_ref()
                        .filter(|_| self.observation_received)
                        .is_some_and(|observation| {
                            observation.verdict == CaseVerdict::CooperativeTransfer
                        });
                    if cooperative {
                        let deadline = self.rescue_operation_deadline();
                        if let Some(stream) = helper.stream.as_mut()
                            && let Err(error) = write_frame(
                                stream,
                                Frame {
                                    kind: HELPER_STOP,
                                    payload: Vec::new(),
                                },
                                deadline,
                                FixturePhase::Rescue,
                                Some(&mut self.controller),
                            )
                        {
                            self.record_failure(error);
                            if let Err(error) = signal_installed_helper(&helper) {
                                self.record_failure(error);
                            }
                            if let Err(error) = signal_installed_descendant(&helper) {
                                self.record_failure(error);
                            }
                        }
                    } else {
                        if let Err(error) = signal_installed_helper(&helper) {
                            self.record_failure(error);
                        }
                        if let Err(error) = signal_installed_descendant(&helper) {
                            self.record_failure(error);
                        }
                    }
                    wait_and_reap(
                        helper_pid,
                        &helper.exit,
                        self.deadline,
                        FixturePhase::Rescue,
                        &mut self.failure,
                        &mut self.controller,
                    )
                },
                ChildObservationState::NotChild => {
                    let detail =
                        "helper is not a guardian child and has no admitted consuming receipt";
                    self.record_failure(FixtureFailure::new(
                        FixturePhase::Rescue,
                        FixtureFailureClass::Reap,
                        detail,
                    ));
                    ChildSettlement::Failed(detail.to_owned())
                },
                ChildObservationState::Error(error) => {
                    self.record_failure(FixtureFailure::new(
                        FixturePhase::Rescue,
                        FixtureFailureClass::Reap,
                        format!("inspect adopted helper: {error}"),
                    ));
                    ChildSettlement::Failed(error)
                },
            }
        };

        let descendant_result = match (helper.admission.descendant, helper.descendant_exit.as_ref())
        {
            (super::DescendantAdmission::Absent, None) => ChildSettlement::Absent,
            (super::DescendantAdmission::Absent, Some(_)) => {
                let detail = "descendant pidfd exists without a committed descendant identity";
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Identity,
                    detail,
                ));
                ChildSettlement::Failed(detail.to_owned())
            },
            (super::DescendantAdmission::NotPermitted, _) => ChildSettlement::Unavailable(
                "descendant creation was not conclusively closed".to_owned(),
            ),
            (super::DescendantAdmission::Installing, _) if helper_result.is_consumed() => {
                self.cleanup_uncommitted_descendant(&helper, &helper_result)
            },
            (super::DescendantAdmission::Installing, _) => ChildSettlement::Unavailable(
                "descendant installation outcome is unknown".to_owned(),
            ),
            (super::DescendantAdmission::Installed(identity), Some(pidfd))
                if helper_result.is_consumed() =>
            {
                let pid = identity.pid.as_raw_nonzero().get() as u32;
                match observe_child(pid) {
                    ChildObservationState::Alive => {
                        if let Err(error) = signal_installed_descendant(&helper) {
                            self.record_failure(error);
                        }
                        wait_and_reap(
                            pid,
                            pidfd,
                            self.deadline,
                            FixturePhase::Rescue,
                            &mut self.failure,
                            &mut self.controller,
                        )
                    },
                    ChildObservationState::Exited => wait_and_reap(
                        pid,
                        pidfd,
                        self.deadline,
                        FixturePhase::Rescue,
                        &mut self.failure,
                        &mut self.controller,
                    ),
                    ChildObservationState::NotChild => {
                        let detail = "descendant is not owned by the guardian after helper exit";
                        self.record_failure(FixtureFailure::new(
                            FixturePhase::Rescue,
                            FixtureFailureClass::Reap,
                            detail,
                        ));
                        ChildSettlement::Failed(detail.to_owned())
                    },
                    ChildObservationState::Error(error) => {
                        self.record_failure(FixtureFailure::new(
                            FixturePhase::Rescue,
                            FixtureFailureClass::Reap,
                            format!("inspect adopted descendant: {error}"),
                        ));
                        ChildSettlement::Failed(error)
                    },
                }
            },
            (super::DescendantAdmission::Installed(_), Some(_)) => {
                ChildSettlement::Unavailable("helper custody was not reconciled".to_owned())
            },
            (super::DescendantAdmission::Installed(_), None) => {
                let detail = "descendant identity has no pidfd owner";
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Identity,
                    detail,
                ));
                ChildSettlement::Failed(detail.to_owned())
            },
        };
        (helper_result, descendant_result)
    }

    pub(super) fn rescue_descendant(
        &mut self,
        helper: &InstalledHelper,
        helper_settlement: &ChildSettlement,
    ) -> ChildSettlement {
        let super::DescendantAdmission::Installed(identity) = helper.admission.descendant else {
            return ChildSettlement::Unavailable("descendant identity is unavailable".to_owned());
        };
        let Some(pidfd) = helper.descendant_exit.as_ref() else {
            return ChildSettlement::Failed("descendant pidfd owner is missing".to_owned());
        };
        if !helper_settlement.is_consumed() {
            return ChildSettlement::Unavailable("helper wait is not reconciled".to_owned());
        }
        let pid = identity.pid.as_raw_nonzero().get() as u32;
        match observe_child(pid) {
            ChildObservationState::Alive | ChildObservationState::Exited => wait_and_reap(
                pid,
                pidfd,
                self.deadline,
                FixturePhase::Rescue,
                &mut self.failure,
                &mut self.controller,
            ),
            ChildObservationState::NotChild => {
                let detail = "descendant is not owned by the guardian after helper exit";
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Reap,
                    detail,
                ));
                ChildSettlement::Failed(detail.to_owned())
            },
            ChildObservationState::Error(error) => {
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Reap,
                    format!("inspect adopted descendant: {error}"),
                ));
                ChildSettlement::Failed(error)
            },
        }
    }

    pub(super) fn cleanup_uncommitted_descendant(
        &mut self,
        helper: &InstalledHelper,
        helper_settlement: &ChildSettlement,
    ) -> ChildSettlement {
        let Some((identity, pidfd)) = helper.uncommitted_descendant.as_ref() else {
            return ChildSettlement::Unavailable(
                "descendant installation outcome is unknown".to_owned(),
            );
        };
        if !helper_settlement.is_consumed() {
            return ChildSettlement::Unavailable("helper wait is not reconciled".to_owned());
        }
        let pid = identity.pid.as_raw_nonzero().get() as u32;
        match observe_child(pid) {
            ChildObservationState::Alive | ChildObservationState::Exited => {
                if !self.reserve_private_evidence(1) {
                    return ChildSettlement::Unavailable(
                        "uncommitted descendant wait evidence cannot be retained".into(),
                    );
                }
                if let Err(error) =
                    signal_installed_process(pidfd, *identity, "uncommitted descendant")
                {
                    self.record_failure(error);
                }
                let result = wait_and_reap(
                    pid,
                    pidfd,
                    self.deadline,
                    FixturePhase::Rescue,
                    &mut self.failure,
                    &mut self.controller,
                );
                if let ChildSettlement::GuardianConsumed(exit) = result {
                    self.failure
                        .as_mut()
                        .expect("private evidence owner exists")
                        .private_evidence
                        .push(super::capture_custody::PrivateChildEvidence::GuardianWait(
                            exit,
                        ));
                }
                ChildSettlement::Unavailable(
                    "descendant identity was not committed to the journal".to_owned(),
                )
            },
            ChildObservationState::NotChild => {
                ChildSettlement::Unavailable("uncommitted descendant is not a child".to_owned())
            },
            ChildObservationState::Error(error) => {
                self.record_failure(FixtureFailure::new(
                    FixturePhase::Rescue,
                    FixtureFailureClass::Reap,
                    format!("inspect uncommitted descendant: {error}"),
                ));
                ChildSettlement::Failed(error)
            },
        }
    }

    pub(super) fn reserve_private_evidence(&mut self, count: usize) -> bool {
        let failure = self.failure.get_or_insert_with(|| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Reap,
                "child identity was not committed to the journal",
            )
        });
        if let Err(error) = failure.private_evidence.try_reserve(count) {
            failure.append(format!("reserve private consuming evidence: {error}"));
            false
        } else {
            true
        }
    }

    pub(super) fn inspect_all_children(&self) -> ChildSetResult {
        match waitid(
            WaitId::All,
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        ) {
            Err(error) if error == rustix::io::Errno::CHILD => ChildSetResult::Echild,
            Err(error) => ChildSetResult::Error(format!("waitid(all children): {error}")),
            Ok(Some(_)) => ChildSetResult::Error(
                "guardian has an unexpected waitable child after exact reconciliation".to_owned(),
            ),
            Ok(None) => ChildSetResult::Error(
                "guardian still has a live child after exact reconciliation".to_owned(),
            ),
        }
    }
}
