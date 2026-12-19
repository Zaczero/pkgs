use std::collections::HashMap;
use std::future::Future;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use futures_lite::StreamExt;
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with};
use tokio::net::{UnixListener, UnixStream};
use zbus::address::transport::UnixSocket;
use zbus::address::{Address, Transport};
use zbus::message::Type;
use zbus::zvariant::{OwnedObjectPath, OwnedValue, Value};
use zbus::{AuthMechanism, Connection, MatchRule, Message, MessageStream};

use super::*;

const MANAGER_NAME: &str = "org.freedesktop.systemd1";
const MANAGER_PATH: &str = "/org/freedesktop/systemd1";
const MANAGER_INTERFACE: &str = "org.freedesktop.systemd1.Manager";
const DBUS_NAME: &str = "org.freedesktop.DBus";
const DBUS_PATH: &str = "/org/freedesktop/DBus";
const DBUS_INTERFACE: &str = "org.freedesktop.DBus";
const PROPERTIES_INTERFACE: &str = "org.freedesktop.DBus.Properties";
const UNIT_INTERFACE: &str = "org.freedesktop.systemd1.Unit";
const SERVICE_INTERFACE: &str = "org.freedesktop.systemd1.Service";
const SERVICE_START_TIMEOUT_USEC: u64 = super::CONTROLLER_READY.as_secs() * 1_000_000;
const SERVICE_STOP_TIMEOUT_USEC: u64 = 2_000_000;
const SERVICE_RUNTIME_MAX_USEC: u64 = 45_000_000;
const SERVICE_MEMORY_MAX: u64 = 268_435_456;
const SERVICE_MEMORY_SWAP_MAX: u64 = 0;
const SERVICE_TASKS_MAX: u64 = 64;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Health {
    Usable,
    Poisoned,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum StartEvidence {
    NotPolled,
    MayHaveBeenSent,
    Accepted { job: OwnedObjectPath },
    Collision,
    FailedMayHaveCreated,
}

impl StartEvidence {
    fn authorizes_stop(&self) -> bool {
        matches!(self, Self::Accepted { .. })
    }

    fn note_request_poll(&mut self) {
        if matches!(self, Self::NotPolled) {
            *self = Self::MayHaveBeenSent;
        }
    }
}

fn can_stop(health: Health, start: &StartEvidence) -> bool {
    health == Health::Usable && start.authorizes_stop()
}

fn start_evidence_after_error(class: FixtureFailureClass) -> StartEvidence {
    match class {
        FixtureFailureClass::Collision => StartEvidence::Collision,
        FixtureFailureClass::Admission => StartEvidence::FailedMayHaveCreated,
        _ => StartEvidence::MayHaveBeenSent,
    }
}

fn poisons_connection(class: FixtureFailureClass) -> bool {
    matches!(
        class,
        FixtureFailureClass::Deadline
            | FixtureFailureClass::Transport
            | FixtureFailureClass::AuthorityLost
            | FixtureFailureClass::Io
    )
}

fn next_health(
    current: Health,
    event_poisoned: bool,
    owner_lost: bool,
    rpc_failure: Option<FixtureFailureClass>,
) -> Health {
    if current == Health::Poisoned
        || event_poisoned
        || owner_lost
        || rpc_failure.is_some_and(poisons_connection)
    {
        Health::Poisoned
    } else {
        Health::Usable
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct JobRemoved {
    path: OwnedObjectPath,
    unit: String,
    result: String,
}

#[derive(Default)]
struct ManagerAuthority {
    owner: Option<String>,
    lost: bool,
    initial_change: Option<(Option<String>, Option<String>)>,
}

#[derive(Default)]
struct Events {
    owner_changes: Option<MessageStream>,
    jobs: Option<MessageStream>,
    properties: Option<MessageStream>,
    properties_path: Option<String>,
    pending_job: Option<JobRemoved>,
    poisoned: bool,
    unit_changed: bool,
    poll_turn: usize,
}

impl Events {
    fn drop_streams(&mut self) {
        self.properties.take();
        self.jobs.take();
        self.owner_changes.take();
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ExecStart {
    pub path: String,
    pub argv: Vec<String>,
    pub ignore_failure: bool,
}

type ExecStartProperty = Vec<(String, Vec<String>, bool, u64, u64, u64, u64, u32, i32, i32)>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceSnapshot {
    pub unit: String,
    pub unit_path: OwnedObjectPath,
    pub manager_owner: String,
    pub invocation_id: Vec<u8>,
    pub control_group: String,
    pub load_state: String,
    pub active_state: String,
    pub sub_state: String,
    pub result: String,
    pub main_pid: u32,
    pub service_type: String,
    pub(super) exec_start: Vec<ExecStart>,
    pub working_directory: String,
    pub environment: Vec<String>,
    pub kill_mode: String,
    pub send_sigkill: bool,
    pub restart: String,
    pub timeout_start_usec: u64,
    pub timeout_stop_usec: u64,
    pub runtime_max_usec: u64,
    pub memory_max: u64,
    pub memory_swap_max: u64,
    pub tasks_max: u64,
    pub exec_main_code: i32,
    pub exec_main_status: i32,
}

impl ServiceSnapshot {
    fn from_properties(
        unit_name: String,
        unit_path: OwnedObjectPath,
        manager_owner: String,
        unit: UnitProperties,
        service: ServiceProperties,
    ) -> Self {
        Self {
            unit: unit_name,
            unit_path,
            manager_owner,
            invocation_id: unit.invocation_id,
            load_state: unit.load_state,
            active_state: unit.active_state,
            sub_state: unit.sub_state,
            control_group: service.control_group,
            result: service.result,
            main_pid: service.main_pid,
            service_type: service.service_type,
            exec_start: service
                .exec_start
                .into_iter()
                .map(|(path, argv, ignore_failure, ..)| ExecStart {
                    path,
                    argv,
                    ignore_failure,
                })
                .collect(),
            working_directory: service.working_directory,
            environment: service.environment,
            kill_mode: service.kill_mode,
            send_sigkill: service.send_sigkill,
            restart: service.restart,
            timeout_start_usec: service.timeout_start_usec,
            timeout_stop_usec: service.timeout_stop_usec,
            runtime_max_usec: service.runtime_max_usec,
            memory_max: service.memory_max,
            memory_swap_max: service.memory_swap_max,
            tasks_max: service.tasks_max,
            exec_main_code: service.exec_main_code,
            exec_main_status: service.exec_main_status,
        }
    }

    fn identity_differences(&self, admitted: &Self) -> Vec<ServiceIdentityFacet> {
        [
            (ServiceIdentityFacet::Unit, self.unit != admitted.unit),
            (
                ServiceIdentityFacet::UnitPath,
                self.unit_path != admitted.unit_path,
            ),
            (
                ServiceIdentityFacet::ManagerOwner,
                self.manager_owner != admitted.manager_owner,
            ),
            (
                ServiceIdentityFacet::InvocationId,
                self.invocation_id != admitted.invocation_id,
            ),
        ]
        .into_iter()
        .filter_map(|(facet, differs)| differs.then_some(facet))
        .collect()
    }

    fn has_terminal_state(&self) -> bool {
        matches!(self.active_state.as_str(), "inactive" | "failed")
    }

    fn cgroup_resource_matches(&self, admitted: &Self, usage: SnapshotUse) -> bool {
        // A stopped unit may release this property; the admitted path still owns the emptiness check.
        !admitted.control_group.is_empty()
            && (self.control_group == admitted.control_group
                || (matches!(usage, SnapshotUse::Stop | SnapshotUse::Terminal)
                    && self.has_terminal_state()
                    && self.control_group.is_empty()))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceTerminal {
    pub snapshot: ServiceSnapshot,
    pub cgroup_empty: bool,
}

pub(super) struct ManagerSession {
    connection: Option<Connection>,
    events: Events,
    authority: ManagerAuthority,
    unit: String,
    spec: Option<ServiceSpec>,
    health: Health,
    start: StartEvidence,
}

impl ManagerSession {
    fn owner(&self) -> Result<&str, FixtureFailure> {
        self.authority.owner.as_deref().ok_or_else(|| {
            authority_error(
                FixturePhase::Startup,
                "manager unique owner has not been established",
            )
        })
    }

    fn connection(&self) -> Result<&Connection, FixtureFailure> {
        self.connection
            .as_ref()
            .ok_or_else(|| authority_error(FixturePhase::Running, "manager connection is closed"))
    }

    async fn wait_for_job(
        &mut self,
        job: &OwnedObjectPath,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<(), FixtureFailure> {
        loop {
            if let Some(event) = self.events.pending_job.take() {
                return verify_job(&event, job, &self.unit, phase);
            }
            self.next_event(deadline, phase).await?;
        }
    }

    async fn wait_for_property_change(
        &mut self,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<(), FixtureFailure> {
        if self.events.unit_changed {
            self.events.unit_changed = false;
            return Ok(());
        }
        while !self.events.unit_changed {
            self.next_event(deadline, phase).await?;
        }
        self.events.unit_changed = false;
        Ok(())
    }

    async fn next_event(
        &mut self,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<(), FixtureFailure> {
        let signal = next_signal(&mut self.events, deadline, phase).await?;
        handle_signal(
            signal,
            &mut self.events,
            &mut self.authority,
            &self.unit,
            phase,
        )
    }

    async fn with_events<T, F, E>(
        &mut self,
        future: F,
        deadline: Instant,
        phase: FixturePhase,
        poison_on_error: bool,
    ) -> Result<T, FixtureFailure>
    where
        F: Future<Output = Result<T, E>>,
        E: IntoFixtureFailure,
    {
        self.ensure_usable(phase)?;
        let result = await_events(
            &mut self.events,
            &mut self.authority,
            &self.unit,
            future,
            deadline,
            phase,
        )
        .await;
        let rpc_failure = if poison_on_error {
            result.as_ref().err().map(|failure| failure.class)
        } else {
            None
        };
        self.health = next_health(
            self.health,
            self.events.poisoned,
            self.authority.lost,
            rpc_failure,
        );
        result
    }

    fn ensure_usable(&self, phase: FixturePhase) -> Result<(), FixtureFailure> {
        if self.health == Health::Poisoned || self.authority.lost || self.events.poisoned {
            Err(authority_error(
                phase,
                "manager session is poisoned or manager owner changed",
            ))
        } else {
            Ok(())
        }
    }

    pub fn is_usable(&self) -> bool {
        self.health == Health::Usable && !self.authority.lost && !self.events.poisoned
    }

    pub fn start_evidence(&self) -> StartEvidence {
        self.start.clone()
    }

    fn establish_owner(&mut self, owner: String) -> Result<(), FixtureFailure> {
        establish_manager_owner(&mut self.authority, owner, FixturePhase::Startup)
            .inspect_err(|_| self.poison())
    }

    fn poison(&mut self) {
        self.health = Health::Poisoned;
    }
}

impl IntoFixtureFailure for FixtureFailure {
    fn into_fixture_failure(self, _phase: FixturePhase) -> FixtureFailure {
        self
    }
}

impl IntoFixtureFailure for std::io::Error {
    fn into_fixture_failure(self, phase: FixturePhase) -> FixtureFailure {
        let class = if self.kind() == std::io::ErrorKind::TimedOut {
            FixtureFailureClass::Deadline
        } else {
            FixtureFailureClass::Io
        };
        FixtureFailure::new(phase, class, self.to_string())
    }
}

impl IntoFixtureFailure for zbus::Error {
    fn into_fixture_failure(self, phase: FixturePhase) -> FixtureFailure {
        match self {
            zbus::Error::MethodError(name, detail, _) => {
                let name = name.to_string();
                let class = if name.ends_with(".UnitExists") {
                    FixtureFailureClass::Collision
                } else {
                    FixtureFailureClass::Admission
                };
                FixtureFailure::new(
                    phase,
                    class,
                    format!(
                        "user-manager method error {name}: {}",
                        detail.unwrap_or_default()
                    ),
                )
            },
            error => FixtureFailure::new(
                phase,
                FixtureFailureClass::Transport,
                format!("user-manager D-Bus operation failed: {error}"),
            ),
        }
    }
}

fn start_nonblocking_connect(address: &SocketAddrUnix) -> Result<(OwnedFd, bool), FixtureFailure> {
    let socket = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("create nonblocking Unix socket: {error}"),
        )
    })?;
    match connect(&socket, address) {
        Ok(()) => Ok((socket, true)),
        Err(error)
            if error == rustix::io::Errno::INPROGRESS
                || error == rustix::io::Errno::ALREADY
                || error == rustix::io::Errno::INTR
                || error == rustix::io::Errno::AGAIN =>
        {
            Ok((socket, false))
        },
        Err(error) => Err(FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("connect nonblocking Unix socket: {error}"),
        )),
    }
}

pub(super) fn connect_private_socket(
    path: &Path,
    deadline: Instant,
) -> Result<StdUnixStream, FixtureFailure> {
    super::ensure_deadline(
        deadline,
        FixturePhase::Startup,
        "connect private fixture socket",
    )?;
    let address = SocketAddrUnix::new(path).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("prepare private socket address: {error}"),
        )
    })?;
    let (fd, connected) = start_nonblocking_connect(&address)?;
    if !connected {
        super::wait_fd(
            &fd,
            rustix::event::PollFlags::OUT,
            deadline,
            FixturePhase::Startup,
            None,
        )?;
        rustix::net::sockopt::socket_error(&fd)
            .map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::Startup,
                    FixtureFailureClass::Io,
                    error.to_string(),
                )
            })?
            .map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::Startup,
                    FixtureFailureClass::Io,
                    error.to_string(),
                )
            })?;
    }
    super::ensure_deadline(
        deadline,
        FixturePhase::Startup,
        "connect private fixture socket",
    )?;
    let stream = StdUnixStream::from(fd);
    stream.set_nonblocking(true).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("make private control stream nonblocking: {error}"),
        )
    })?;
    Ok(stream)
}

fn protocol_error(phase: FixturePhase, detail: impl Into<String>) -> FixtureFailure {
    FixtureFailure::new(phase, FixtureFailureClass::Protocol, detail)
}

fn authority_error(phase: FixturePhase, detail: impl Into<String>) -> FixtureFailure {
    FixtureFailure::new(phase, FixtureFailureClass::AuthorityLost, detail)
}

#[path = "manager/requests.rs"]
pub(super) mod requests;
#[path = "manager/signals.rs"]
pub(super) mod signals;
#[path = "manager/terminal.rs"]
pub(super) mod terminal;
#[path = "manager/tests.rs"]
#[cfg(test)]
mod tests;
use requests::*;
use signals::*;
use terminal::*;
#[path = "manager/admission.rs"]
pub(super) mod admission;

#[path = "manager/service_properties.rs"]
pub(super) mod service_properties;

#[path = "manager/wait.rs"]
pub(super) mod wait;
use admission::{
    service_environment_matches, verify_admission_snapshot, verify_service_definition,
};
pub(super) use admission::{verify_effective_cgroup, verify_service_spec};
use requests::StartServiceBody;
use service_properties::{
    OwnedStopAction, ServiceIdentityFacet, ServiceProperties, SnapshotUse, UnitProperties,
};
use signals::Signal;
use wait::{
    AwaitStep, IntoFixtureFailure, await_events, next_await_step, next_other_signal,
    next_owner_signal,
};
pub(super) use wait::{read_frame_async, write_frame_async};
