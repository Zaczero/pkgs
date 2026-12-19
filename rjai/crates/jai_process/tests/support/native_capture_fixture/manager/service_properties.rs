use super::*;

#[derive(Debug, Eq, PartialEq)]
pub(super) struct UnitProperties {
    pub(super) invocation_id: Vec<u8>,
    pub(super) load_state: String,
    pub(super) active_state: String,
    pub(super) sub_state: String,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct ServiceProperties {
    pub(super) control_group: String,
    pub(super) result: String,
    pub(super) service_type: String,
    pub(super) exec_start: ExecStartProperty,
    pub(super) working_directory: String,
    pub(super) environment: Vec<String>,
    pub(super) kill_mode: String,
    pub(super) send_sigkill: bool,
    pub(super) restart: String,
    pub(super) timeout_start_usec: u64,
    pub(super) timeout_stop_usec: u64,
    pub(super) runtime_max_usec: u64,
    pub(super) memory_max: u64,
    pub(super) memory_swap_max: u64,
    pub(super) tasks_max: u64,
    pub(super) main_pid: u32,
    pub(super) exec_main_code: i32,
    pub(super) exec_main_status: i32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ServiceIdentityFacet {
    Unit,
    UnitPath,
    ManagerOwner,
    InvocationId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SnapshotUse {
    Admission,
    Stop,
    Terminal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OwnedStopAction {
    AlreadyTerminal,
    StopActive,
}

pub(super) fn take_property<T>(
    properties: &mut HashMap<String, OwnedValue>,
    interface: &str,
    name: &str,
    expected_signature: &str,
    phase: FixturePhase,
) -> Result<T, FixtureFailure>
where
    T: TryFrom<OwnedValue>,
    T::Error: std::fmt::Display,
{
    let value = take_property_value(properties, interface, name, expected_signature, phase)?;
    T::try_from(value).map_err(|error| {
        protocol_error(
            phase,
            format!(
                "systemd property {interface}.{name} has wrong wire type; expected {expected_signature}: {error}"
            ),
        )
    })
}

pub(super) fn take_property_value(
    properties: &mut HashMap<String, OwnedValue>,
    interface: &str,
    name: &str,
    expected_signature: &str,
    phase: FixturePhase,
) -> Result<OwnedValue, FixtureFailure> {
    let value = properties.remove(name).ok_or_else(|| {
        protocol_error(
            phase,
            format!("systemd omitted property {interface}.{name}; expected {expected_signature}"),
        )
    })?;
    let actual_signature = value.value_signature().to_string();
    if actual_signature != expected_signature {
        return Err(protocol_error(
            phase,
            format!(
                "systemd property {interface}.{name} has wrong wire type; expected {expected_signature}: got {actual_signature}"
            ),
        ));
    }
    Ok(value)
}

impl UnitProperties {
    pub(super) fn decode(
        mut properties: HashMap<String, OwnedValue>,
        phase: FixturePhase,
    ) -> Result<Self, FixtureFailure> {
        Ok(Self {
            invocation_id: take_property(
                &mut properties,
                UNIT_INTERFACE,
                "InvocationID",
                "ay",
                phase,
            )?,
            load_state: take_property(&mut properties, UNIT_INTERFACE, "LoadState", "s", phase)?,
            active_state: take_property(
                &mut properties,
                UNIT_INTERFACE,
                "ActiveState",
                "s",
                phase,
            )?,
            sub_state: take_property(&mut properties, UNIT_INTERFACE, "SubState", "s", phase)?,
        })
    }
}

impl ServiceProperties {
    pub(super) fn decode(
        mut properties: HashMap<String, OwnedValue>,
        phase: FixturePhase,
    ) -> Result<Self, FixtureFailure> {
        Ok(Self {
            control_group: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "ControlGroup",
                "s",
                phase,
            )?,
            result: take_property(&mut properties, SERVICE_INTERFACE, "Result", "s", phase)?,
            service_type: take_property(&mut properties, SERVICE_INTERFACE, "Type", "s", phase)?,
            exec_start: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "ExecStart",
                "a(sasbttttuii)",
                phase,
            )?,
            working_directory: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "WorkingDirectory",
                "s",
                phase,
            )?,
            environment: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "Environment",
                "as",
                phase,
            )?,
            kill_mode: take_property(&mut properties, SERVICE_INTERFACE, "KillMode", "s", phase)?,
            send_sigkill: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "SendSIGKILL",
                "b",
                phase,
            )?,
            restart: take_property(&mut properties, SERVICE_INTERFACE, "Restart", "s", phase)?,
            timeout_start_usec: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "TimeoutStartUSec",
                "t",
                phase,
            )?,
            timeout_stop_usec: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "TimeoutStopUSec",
                "t",
                phase,
            )?,
            runtime_max_usec: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "RuntimeMaxUSec",
                "t",
                phase,
            )?,
            memory_max: take_property(&mut properties, SERVICE_INTERFACE, "MemoryMax", "t", phase)?,
            memory_swap_max: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "MemorySwapMax",
                "t",
                phase,
            )?,
            tasks_max: take_property(&mut properties, SERVICE_INTERFACE, "TasksMax", "t", phase)?,
            main_pid: take_property(&mut properties, SERVICE_INTERFACE, "MainPID", "u", phase)?,
            exec_main_code: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "ExecMainCode",
                "i",
                phase,
            )?,
            exec_main_status: take_property(
                &mut properties,
                SERVICE_INTERFACE,
                "ExecMainStatus",
                "i",
                phase,
            )?,
        })
    }
}

impl SnapshotUse {
    pub(super) fn phase(self) -> FixturePhase {
        match self {
            Self::Admission => FixturePhase::Admission,
            Self::Stop => FixturePhase::Rescue,
            Self::Terminal => FixturePhase::Terminal,
        }
    }
}
