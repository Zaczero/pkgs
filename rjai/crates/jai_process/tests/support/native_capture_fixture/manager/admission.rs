use super::*;

pub(super) fn verify_admission_snapshot(
    current: &ServiceSnapshot,
    active: &ServiceSnapshot,
    spec: &ServiceSpec,
) -> Result<(), FixtureFailure> {
    verify_owned_snapshot(current, active, spec, SnapshotUse::Admission)?;
    require_main_pid(current, FixturePhase::Admission)?;
    if current.active_state != "active" || current.main_pid != active.main_pid {
        return Err(authority_error(
            FixturePhase::Admission,
            "service stopped or changed MainPID before guardian admission",
        ));
    }
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn verify_service_spec(
    snapshot: &ServiceSnapshot,
    spec: &ServiceSpec,
) -> Result<(), FixtureFailure> {
    verify_service_definition(snapshot, spec, FixturePhase::Admission)?;
    require_main_pid(snapshot, FixturePhase::Admission)
}

pub(super) fn verify_service_definition(
    snapshot: &ServiceSnapshot,
    spec: &ServiceSpec,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    let executable = spec.identity.executable.clone();
    let expected_exec = [ExecStart {
        path: executable.clone(),
        argv: vec![
            executable,
            "--ignored".to_owned(),
            "--exact".to_owned(),
            spec.identity.entry.clone(),
            "--nocapture".to_owned(),
            "--test-threads=1".to_owned(),
        ],
        ignore_failure: false,
    }];
    let environment_matches =
        service_environment_matches(&snapshot.environment, &spec.environment)?;
    if snapshot.unit != spec.identity.unit
        || snapshot.service_type != "exec"
        || snapshot.exec_start.as_slice() != expected_exec
        || snapshot.working_directory != spec.identity.root
        || !environment_matches
        || snapshot.kill_mode != "control-group"
        || !snapshot.send_sigkill
        || snapshot.restart != "no"
        || snapshot.timeout_start_usec != SERVICE_START_TIMEOUT_USEC
        || snapshot.timeout_stop_usec != SERVICE_STOP_TIMEOUT_USEC
        || snapshot.runtime_max_usec != SERVICE_RUNTIME_MAX_USEC
        || snapshot.memory_max != SERVICE_MEMORY_MAX
        || snapshot.memory_swap_max != SERVICE_MEMORY_SWAP_MAX
        || snapshot.tasks_max != SERVICE_TASKS_MAX
    {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Admission,
            format!("transient service definition differs from request: {snapshot:?}"),
        ));
    }
    if snapshot.invocation_id.len() != 16 {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Identity,
            "service has no valid invocation identity",
        ));
    }
    Ok(())
}

pub(super) fn require_main_pid(
    snapshot: &ServiceSnapshot,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    if snapshot.main_pid == 0 {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Identity,
            "admitted service has no MainPID",
        ));
    }
    Ok(())
}

pub(super) fn service_environment_matches(
    actual: &[String],
    expected: &[String],
) -> Result<bool, FixtureFailure> {
    fn parse<'a>(
        entries: &'a [String],
        source: &str,
    ) -> Result<HashMap<&'a str, &'a str>, FixtureFailure> {
        let mut values = HashMap::with_capacity(entries.len());
        for entry in entries {
            let (name, value) = entry.split_once('=').ok_or_else(|| {
                protocol_error(
                    FixturePhase::Admission,
                    format!("malformed {source} environment item {entry:?}"),
                )
            })?;
            if name.is_empty() || values.insert(name, value).is_some() {
                return Err(protocol_error(
                    FixturePhase::Admission,
                    format!("invalid or duplicate {source} environment key {name:?}"),
                ));
            }
        }
        Ok(values)
    }

    Ok(parse(actual, "systemd")? == parse(expected, "requested")?)
}

pub(in crate::native::capture::native_capture_fixture) fn verify_effective_cgroup(
    snapshot: &ServiceSnapshot,
) -> Result<(), FixtureFailure> {
    let path = super::cgroup_path(&snapshot.control_group).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Identity,
            error,
        )
    })?;
    let memory = read_cgroup_limit(&path.join("memory.max")).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Admission,
            error,
        )
    })?;
    let swap = read_cgroup_limit(&path.join("memory.swap.max")).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Admission,
            error,
        )
    })?;
    let tasks = read_cgroup_limit(&path.join("pids.max")).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Admission,
            error,
        )
    })?;
    if memory != SERVICE_MEMORY_MAX || swap != SERVICE_MEMORY_SWAP_MAX || tasks != SERVICE_TASKS_MAX
    {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Admission,
            format!(
                "effective limits differ: memory.max={memory}, memory.swap.max={swap}, pids.max={tasks}"
            ),
        ));
    }
    if process_control_group(snapshot.main_pid).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Identity,
            error,
        )
    })? != snapshot.control_group
    {
        return Err(FixtureFailure::new(
            FixturePhase::Admission,
            FixtureFailureClass::Identity,
            "service MainPID is outside its reported cgroup",
        ));
    }
    Ok(())
}
