use super::*;

impl ManagerSession {
    pub async fn wait_for_terminal(
        &mut self,
        active: &ServiceSnapshot,
        deadline: Instant,
    ) -> Result<ServiceTerminal, FixtureFailure> {
        loop {
            let snapshot = self
                .snapshot(&active.unit_path, deadline, FixturePhase::Terminal)
                .await?;
            let spec = self.spec.as_ref().ok_or_else(|| {
                authority_error(
                    FixturePhase::Terminal,
                    "service definition authority is missing",
                )
            })?;
            if let Err(failure) =
                verify_owned_snapshot(&snapshot, active, spec, SnapshotUse::Terminal)
            {
                self.poison();
                return Err(failure);
            }
            if snapshot.has_terminal_state() {
                let cgroup_empty = cgroup_empty_after_terminal(&active.control_group)?;
                return Ok(ServiceTerminal {
                    snapshot,
                    cgroup_empty,
                });
            }
            self.wait_for_property_change(deadline, FixturePhase::Terminal)
                .await?;
        }
    }

    pub async fn stop_owned(
        &mut self,
        active: &ServiceSnapshot,
        deadline: Instant,
    ) -> Result<(), FixtureFailure> {
        if !can_stop(self.health, &self.start) {
            return Err(authority_error(
                FixturePhase::Rescue,
                "manager session has no usable accepted-start authority",
            ));
        }
        let current = self
            .snapshot(&active.unit_path, deadline, FixturePhase::Rescue)
            .await?;
        let spec = self.spec.as_ref().ok_or_else(|| {
            authority_error(
                FixturePhase::Rescue,
                "service definition authority is missing",
            )
        })?;
        let action = match owned_stop_action(&current, active, spec) {
            Ok(action) => action,
            Err(failure) => {
                self.poison();
                return Err(failure);
            },
        };
        if action == OwnedStopAction::AlreadyTerminal {
            return Ok(());
        }
        let owner = self.owner()?.to_owned();
        let unit = self.unit.clone();
        let response = self
            .call(
                &owner,
                MANAGER_PATH,
                MANAGER_INTERFACE,
                "StopUnit",
                &(unit.as_str(), "fail"),
                deadline,
                FixturePhase::Rescue,
            )
            .await?;
        let job: OwnedObjectPath = decode_return(response, FixturePhase::Rescue)?;
        self.wait_for_job(&job, deadline, FixturePhase::Rescue)
            .await
    }

    pub async fn reconcile_accepted_start(
        &mut self,
        deadline: Instant,
    ) -> Result<ServiceSnapshot, FixtureFailure> {
        if !can_stop(self.health, &self.start) {
            return Err(authority_error(
                FixturePhase::Admission,
                "manager session cannot reconcile an unaccepted start request",
            ));
        }
        let owner = self.owner()?.to_owned();
        let unit = self.unit.clone();
        let reply = self
            .call(
                &owner,
                MANAGER_PATH,
                MANAGER_INTERFACE,
                "GetUnit",
                &unit,
                deadline,
                FixturePhase::Admission,
            )
            .await?;
        let path: OwnedObjectPath = decode_return(reply, FixturePhase::Admission)?;
        if self.events.properties.is_none() {
            self.register_property_stream(&path, deadline).await?;
        }
        self.snapshot(&path, deadline, FixturePhase::Admission)
            .await
    }

    pub async fn close(mut self, deadline: Instant) -> Result<(), FixtureFailure> {
        let Some(connection) = self.connection.take() else {
            self.events.drop_streams();
            return Ok(());
        };
        let close_result = timeout_value(
            deadline,
            connection.clone().close(),
            FixturePhase::Terminal,
            "close manager connection",
        )
        .await;
        self.events.drop_streams();
        let shutdown_result =
            tokio::time::timeout_at(deadline.into(), connection.graceful_shutdown())
                .await
                .map_err(|_| {
                    FixtureFailure::new(
                        FixturePhase::Terminal,
                        FixtureFailureClass::Deadline,
                        "waiting for manager connection references exceeded its absolute deadline",
                    )
                });
        close_result.and(shutdown_result)
    }
}

pub(super) fn verify_owned_snapshot(
    current: &ServiceSnapshot,
    active: &ServiceSnapshot,
    spec: &ServiceSpec,
    usage: SnapshotUse,
) -> Result<(), FixtureFailure> {
    let phase = usage.phase();
    let identity_differences = current.identity_differences(active);
    if !identity_differences.is_empty() {
        let mut detail = "service invocation or manager authority changed".to_owned();
        for facet in identity_differences {
            let difference = match facet {
                ServiceIdentityFacet::Unit => {
                    format!(
                        "Unit: expected={:?}, observed={:?}",
                        active.unit, current.unit
                    )
                },
                ServiceIdentityFacet::UnitPath => format!(
                    "UnitPath: expected={:?}, observed={:?}",
                    active.unit_path, current.unit_path
                ),
                ServiceIdentityFacet::ManagerOwner => format!(
                    "ManagerOwner: expected={:?}, observed={:?}",
                    active.manager_owner, current.manager_owner
                ),
                ServiceIdentityFacet::InvocationId => format!(
                    "InvocationID: expected={:?}, observed={:?}",
                    active.invocation_id, current.invocation_id
                ),
            };
            detail.push_str("; ");
            detail.push_str(&difference);
        }
        if current.control_group != active.control_group {
            detail.push_str(&format!(
                "; ControlGroup: expected={:?}, observed={:?}",
                active.control_group, current.control_group
            ));
        }
        return Err(owned_snapshot_failure(current, active, phase, detail));
    }
    if let Err(reason) = verify_service_definition(current, spec, phase) {
        return Err(owned_snapshot_failure(
            current,
            active,
            phase,
            format!(
                "service definition changed after admission; {:?} {:?}: {}",
                reason.phase, reason.class, reason.detail
            ),
        ));
    }
    if !current.cgroup_resource_matches(active, usage) {
        return Err(owned_snapshot_failure(
            current,
            active,
            phase,
            format!(
                "service invocation or manager authority changed; ControlGroup: expected nonempty admitted path={:?}, observed={:?}, active_state={:?}, use={usage:?}",
                active.control_group, current.control_group, current.active_state
            ),
        ));
    }
    Ok(())
}

pub(super) fn owned_snapshot_failure(
    current: &ServiceSnapshot,
    active: &ServiceSnapshot,
    phase: FixturePhase,
    detail: String,
) -> FixtureFailure {
    authority_error(
        phase,
        format!("{detail}; admitted snapshot={active:?}; observed snapshot={current:?}"),
    )
}

pub(super) fn owned_stop_action(
    current: &ServiceSnapshot,
    active: &ServiceSnapshot,
    spec: &ServiceSpec,
) -> Result<OwnedStopAction, FixtureFailure> {
    verify_owned_snapshot(current, active, spec, SnapshotUse::Stop)?;
    Ok(if current.has_terminal_state() {
        OwnedStopAction::AlreadyTerminal
    } else {
        OwnedStopAction::StopActive
    })
}

pub(super) fn cgroup_empty_after_terminal(control_group: &str) -> Result<bool, FixtureFailure> {
    if control_group.is_empty() {
        return Err(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Identity,
            "terminal service has no authenticated cgroup",
        ));
    }
    match super::cgroup_processes(control_group) {
        Ok(pids) => Ok(pids.is_empty()),
        Err(super::CgroupProcessError::NotFound(_)) => Ok(true),
        Err(error) => Err(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Io,
            error.to_string(),
        )),
    }
}
