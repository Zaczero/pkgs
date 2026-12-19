//! A compilation-owned native thread keeps its `Machine` and live activation
//! local across start, resume, and observation commands. The thread handle
//! remains with `CompilationExecution`, which can reuse its terminal owner for
//! a later producer. Command responses carry results separately from readiness
//! notifications.

use std::sync::{Arc, Mutex, OnceLock, PoisonError, mpsc};

use super::{
    Activation, ActivationIdentity, ActivationObservation, ActivationStop, ExecutionArgument,
    Fault, Machine, ResumeRefusal, ResumeRequest, RetirementRefusal, StartRefusal,
    UnenteredActivation,
};
use crate::service_progress::preserving_native_errno;

mod segments;
use segments::GuestSegment;
pub(crate) use segments::GuestSegments;

/// Observe the Activation this native owner just commanded.
///
/// The owning thread installed the Activation on its own Machine and no
/// command is executing it, so a refusal here is an owner invariant breach.
fn observe_owned(machine: &Machine, activation: &Activation) -> ActivationObservation {
    activation
        .observe(machine)
        .expect("a native owner observes its installed, idle activation")
}

pub type NativeStartResult =
    Result<ActivationObservation, jai_engine::Refused<Vec<ExecutionArgument>, StartRefusal>>;
pub type NativeResumeResult =
    Result<ActivationObservation, jai_engine::Refused<ResumeRequest, ResumeRefusal>>;
pub type NativeRetireResult = Result<ActivationObservation, RetirementRefusal>;

/// A dropped wait abandons its response. Dispose refused payloads inside the
/// errno-preserving section, before notifying the scheduler.
struct Reply<T>(mpsc::Sender<T>);

impl<T> Reply<T> {
    fn channel() -> (Self, mpsc::Receiver<T>) {
        let (sender, receiver) = mpsc::channel();
        (Self(sender), receiver)
    }

    fn finish(self, value: T) {
        preserving_native_errno(move || drop(self.0.send(value)));
    }
}

enum Command {
    Install {
        entry: Arc<NativeEntry>,
        input: UnenteredActivation,
    },
    Start {
        entry: Arc<NativeEntry>,
        arguments: Vec<ExecutionArgument>,
        completed: Reply<NativeStartResult>,
    },
    Advance {
        entry: Arc<NativeEntry>,
        request: Box<ResumeRequest>,
        completed: Reply<NativeResumeResult>,
    },
    CheckHostReply {
        entry: Arc<NativeEntry>,
        reply: crate::HostEffectReply,
        completed: Reply<Result<(), ResumeRefusal>>,
    },
    Observe {
        entry: Arc<NativeEntry>,
        completed: Reply<ActivationObservation>,
    },
    Retire {
        entry: Arc<NativeEntry>,
        completed: Reply<NativeRetireResult>,
    },
    Shutdown,
}

#[derive(Clone)]
struct NativeCommands(Arc<NativeCommandRoute>);

struct NativeCommandRoute {
    sender: Mutex<Option<mpsc::Sender<Command>>>,
    /// A disconnected response can precede unwind reaching the worker boundary.
    /// Publish this terminal cause before waking the source pump on failure.
    stopped: OnceLock<Option<Fault>>,
}

impl NativeCommands {
    fn fault(&self, fallback: &str) -> Fault {
        self.0
            .stopped
            .get()
            .and_then(Option::as_ref)
            .cloned()
            .unwrap_or_else(|| Fault::new(fallback))
    }

    fn stop(&self, fault: Option<Fault>) {
        let mut sender =
            jai_ffi::lock_preserving_errno(&self.0.sender).unwrap_or_else(PoisonError::into_inner);
        drop(sender.take());
        self.0.stopped.set(fault).expect("one worker owns shutdown");
    }

    fn send(&self, command: Command) -> Result<(), Box<Command>> {
        preserving_native_errno(move || {
            let sender = jai_ffi::lock_preserving_errno(&self.0.sender)
                .unwrap_or_else(PoisonError::into_inner);
            match sender.as_ref() {
                Some(sender) => sender.send(command).map_err(|error| Box::new(error.0)),
                None => Err(Box::new(command)),
            }
        })
    }

    #[expect(
        clippy::let_underscore_must_use,
        reason = "a disconnected receiver has already stopped the native worker"
    )]
    fn close(&self) {
        // Every admitted command precedes Shutdown in this one sender's queue.
        let sender = jai_ffi::lock_preserving_errno(&self.0.sender)
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(sender) = sender {
            let _ = sender.send(Command::Shutdown);
        }
    }
}

impl std::fmt::Debug for NativeCommands {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NativeCommands")
            .finish_non_exhaustive()
    }
}

/// The compilation owns the native thread; a producer owns only its command route.
#[derive(Debug)]
pub struct NativeActivation {
    commands: NativeCommands,
    entry: Arc<NativeEntry>,
    source: Option<jai_jir::SourceSpan>,
}

/// Entry authority retained with the actual source execution. A callback
/// prerequisite borrows that admitted entry's scheduling class, not its provider.
#[derive(Clone, Debug)]
pub enum NativeExecutionContext {
    Scheduled(Arc<jai_engine::ExecutionCausalDomain>),
    CallbackPrerequisite(Arc<super::CompilationServiceActivation>),
}

impl NativeExecutionContext {
    fn belongs_to(&self, execution: &crate::CompilationExecution) -> bool {
        match self {
            Self::Scheduled(domain) => domain.belongs_to(execution.causal_clock()),
            Self::CallbackPrerequisite(entry) => entry.belongs_to(execution.causal_clock()),
        }
    }

    pub fn effect_domain(&self) -> &Arc<jai_engine::ExecutionCausalDomain> {
        match self {
            Self::Scheduled(domain) => domain,
            Self::CallbackPrerequisite(entry) => entry.effect_domain(),
        }
    }

    pub fn callback_entry(&self) -> Option<&Arc<super::CompilationServiceActivation>> {
        match self {
            Self::CallbackPrerequisite(entry) => Some(entry),
            Self::Scheduled(_) => None,
        }
    }

    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Scheduled(left), Self::Scheduled(right)) => Arc::ptr_eq(left, right),
            (Self::CallbackPrerequisite(left), Self::CallbackPrerequisite(right)) => {
                Arc::ptr_eq(left, right)
            },
            _ => false,
        }
    }

    fn inherited_segments(&self) -> Option<Arc<GuestSegments>> {
        match self {
            Self::Scheduled(_) => None,
            Self::CallbackPrerequisite(entry) => entry.scheduled_guest_segments(),
        }
    }

    fn explicit_native_thread(&self) -> bool {
        matches!(self, Self::CallbackPrerequisite(entry)
            if entry.scheduled_guest_segments().is_none())
    }
}

/// One command's owned response. Readiness notifications do not carry this result.
/// Dropping the wait abandons the response, including any refused input; the
/// compilation still owns the admitted command and its activation.
#[derive(Debug)]
pub struct NativeWait<T> {
    incoming: mpsc::Receiver<T>,
    commands: NativeCommands,
    source: Option<jai_jir::SourceSpan>,
}

impl<T> NativeWait<T> {
    pub fn try_complete(&self) -> Result<Option<T>, Fault> {
        preserving_native_errno(|| match self.incoming.try_recv() {
            Ok(result) => Ok(Some(result)),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => match self.commands.0.stopped.get() {
                Some(cause) => Err(self.stopped(cause.as_ref())),
                None => Ok(None),
            },
        })
    }

    pub fn wait(self) -> Result<T, Fault> {
        preserving_native_errno(move || {
            self.incoming
                .recv()
                .map_err(|_| self.stopped(self.commands.0.stopped.wait().as_ref()))
        })
    }

    fn stopped(&self, cause: Option<&Fault>) -> Fault {
        cause
            .cloned()
            .unwrap_or_else(|| {
                Fault::new(
                    "the native activation owner stopped before returning its command result",
                )
            })
            .at_source(self.source)
    }
}

pub(crate) struct NativeThread {
    owner: NativeOwner,
    world: Arc<super::MachineWorld>,
    thread: std::thread::JoinHandle<()>,
}

pub(crate) struct NativeEntry {
    identity: ActivationIdentity,
    workspace: Option<super::WorkspaceIdentity>,
    activation: OnceLock<Activation>,
    _route: crate::ExecutionProgressRoute,
    segments: Arc<GuestSegments>,
    segment: Mutex<NativeGuestSegment>,
    context: NativeExecutionContext,
    world: Arc<super::MachineWorld>,
}

impl std::fmt::Debug for NativeEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeEntry")
            .field("identity", &self.identity)
            .field("workspace", &self.workspace)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum NativeGuestAdmission {
    Scheduled { _segment: GuestSegment },
    ExplicitNativeThread,
}

#[derive(Debug)]
enum NativeGuestSegment {
    Idle,
    Running {
        _grant: NativeGuestAdmission,
    },
    Parked(Arc<GuestWaitTicket>),
    /// Its receiver is draining on the original native thread, without holding
    /// the entry lock while another root still owns guest access.
    Draining(Arc<GuestWaitTicket>),
}

/// Exact service stop of one already-entered native command. A reply retains
/// this ticket until the coordinator admits its next guest segment.
#[derive(Debug)]
pub(crate) struct GuestWaitTicket {
    entry: std::sync::Weak<NativeEntry>,
}

/// Native-side transport custody. Every return, error, disconnect and unwind
/// through the parked stack must first recover its execution segment.
pub(crate) struct GuestWaitGuard(Arc<GuestWaitTicket>);

impl GuestWaitGuard {
    pub(crate) fn new(ticket: &Arc<GuestWaitTicket>) -> Self {
        Self(Arc::clone(ticket))
    }
}

impl Drop for GuestWaitGuard {
    fn drop(&mut self) {
        preserving_native_errno(|| self.0.admit_terminal());
    }
}

impl GuestWaitTicket {
    fn admit_terminal(self: &Arc<Self>) {
        let Some(entry) = self.entry.upgrade() else {
            return;
        };
        {
            let mut segment = jai_ffi::lock_preserving_errno(&entry.segment)
                .unwrap_or_else(PoisonError::into_inner);
            if !matches!(&*segment, NativeGuestSegment::Parked(original) if Arc::ptr_eq(original, self))
            {
                // A delivered reply already owns Running. Idle or another
                // ticket means this old transport has no native continuation.
                return;
            }
            *segment = NativeGuestSegment::Draining(Arc::clone(self));
        }
        let grant = if entry.context.explicit_native_thread() {
            NativeGuestAdmission::ExplicitNativeThread
        } else {
            NativeGuestAdmission::Scheduled {
                _segment: entry.segments.enter_terminal(entry.identity),
            }
        };
        let mut segment =
            jai_ffi::lock_preserving_errno(&entry.segment).unwrap_or_else(PoisonError::into_inner);
        debug_assert!(
            matches!(&*segment, NativeGuestSegment::Draining(original) if Arc::ptr_eq(original, self))
        );
        *segment = NativeGuestSegment::Running { _grant: grant };
    }

    pub(crate) fn can_resume(&self) -> bool {
        let Some(entry) = self.entry.upgrade() else {
            // A terminal reply must be selected so its retained result can be
            // retired; it must not wait forever for execution permission.
            return true;
        };
        let segment =
            jai_ffi::lock_preserving_errno(&entry.segment).unwrap_or_else(PoisonError::into_inner);
        !matches!(&*segment, NativeGuestSegment::Parked(original) if std::ptr::eq(original.as_ref(), self))
            || entry.context.explicit_native_thread()
            || entry.segments.available()
    }

    pub(crate) fn try_resume(self: &Arc<Self>) -> Result<bool, Fault> {
        let Some(entry) = self.entry.upgrade() else {
            return Err(Fault::new("the parked native command has retired"));
        };
        let mut segment =
            jai_ffi::lock_preserving_errno(&entry.segment).unwrap_or_else(PoisonError::into_inner);
        if !matches!(&*segment, NativeGuestSegment::Parked(original) if Arc::ptr_eq(original, self))
        {
            return Err(Fault::new(
                "the native reply does not own this service stop",
            ));
        }
        let Some(grant) = entry.try_admit_guest() else {
            return Ok(false);
        };
        *segment = NativeGuestSegment::Running { _grant: grant };
        Ok(true)
    }
}

impl NativeEntry {
    fn try_admit_guest(&self) -> Option<NativeGuestAdmission> {
        if self.context.explicit_native_thread() {
            Some(NativeGuestAdmission::ExplicitNativeThread)
        } else {
            self.segments
                .try_enter(self.identity)
                .map(|_segment| NativeGuestAdmission::Scheduled { _segment })
        }
    }

    fn begin_segment(&self) -> Result<(), Fault> {
        let mut segment =
            jai_ffi::lock_preserving_errno(&self.segment).unwrap_or_else(PoisonError::into_inner);
        if !matches!(*segment, NativeGuestSegment::Idle) {
            return Err(Fault::new("native guest segment is not admitted"));
        }
        let Some(grant) = self.try_admit_guest() else {
            return Err(Fault::new("native guest segment is not admitted"));
        };
        self.context.effect_domain().enter().map_err(Fault::new)?;
        *segment = NativeGuestSegment::Running { _grant: grant };
        Ok(())
    }

    fn finish_segment(&self) {
        let previous = {
            let mut segment = jai_ffi::lock_preserving_errno(&self.segment)
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::replace(&mut *segment, NativeGuestSegment::Idle)
        };
        drop(previous);
        self._route.guest_segment_released();
    }

    fn park(self: &Arc<Self>) -> Result<Arc<GuestWaitTicket>, Fault> {
        let ticket = Arc::new(GuestWaitTicket {
            entry: Arc::downgrade(self),
        });
        let previous = {
            let mut segment = jai_ffi::lock_preserving_errno(&self.segment)
                .unwrap_or_else(PoisonError::into_inner);
            if !matches!(*segment, NativeGuestSegment::Running { .. }) {
                return Err(Fault::new(
                    "the native command has no admitted guest segment to park",
                ));
            }
            std::mem::replace(
                &mut *segment,
                NativeGuestSegment::Parked(Arc::clone(&ticket)),
            )
        };
        // The router publishes the matching demand and wakes other segment
        // waiters under its existing admission lock.
        drop(previous);
        Ok(ticket)
    }
}

/// A command's actual entered root, retained across synchronous C reentry and
/// query waits. It lends identity/route custody, not guest-resume permission.
#[derive(Clone, Debug)]
pub(crate) struct EnteredNativeExecution(Arc<NativeEntry>);

/// Entered execution is independent of the executable supplying its services.
/// A native callback without a command has its own compilation-issued entry.
#[derive(Clone, Debug)]
pub(crate) enum EnteredExecution {
    Native(EnteredNativeExecution),
    CompilationService(Arc<super::CompilationServiceActivation>),
}

impl EnteredExecution {
    pub(crate) fn source_world(&self) -> &Arc<super::MachineWorld> {
        match self {
            Self::Native(entry) => &entry.0.world,
            Self::CompilationService(entry) => entry.source_world(),
        }
    }

    pub(crate) fn service_ancestor(&self) -> Option<&Arc<super::CompilationServiceActivation>> {
        match self {
            Self::Native(entry) => entry.0.context.callback_entry(),
            Self::CompilationService(entry) => Some(entry),
        }
    }

    pub(crate) fn effect_domain(&self) -> Arc<jai_engine::ExecutionCausalDomain> {
        match self {
            Self::Native(entry) => Arc::clone(entry.0.context.effect_domain()),
            Self::CompilationService(entry) => Arc::clone(entry.effect_domain()),
        }
    }

    pub(crate) fn scheduled_guest_segments(&self) -> Option<Arc<GuestSegments>> {
        match self {
            Self::Native(entry) if !entry.0.context.explicit_native_thread() => {
                Some(Arc::clone(&entry.0.segments))
            },
            Self::Native(_) => None,
            Self::CompilationService(entry) => entry.scheduled_guest_segments(),
        }
    }

    pub(crate) fn owner(&self) -> crate::ExecutionProgressOwner {
        match self {
            Self::Native(entry) => entry.owner(),
            Self::CompilationService(entry) => entry.owner(),
        }
    }

    pub(crate) fn park(&self) -> Result<Option<Arc<GuestWaitTicket>>, Fault> {
        match self {
            Self::Native(entry) => entry.park().map(Some),
            Self::CompilationService(entry) => entry.park(),
        }
    }
}

impl EnteredNativeExecution {
    pub(super) fn for_local(local: &super::local::Execution) -> Option<Self> {
        local
            .entered_native
            .borrow()
            .as_ref()
            .map(|entry| Self(Arc::clone(entry)))
    }
    pub(crate) fn owner(&self) -> crate::ExecutionProgressOwner {
        crate::ExecutionProgressOwner {
            workspace: self.0.workspace,
            activation: self.0.identity,
        }
    }

    pub(crate) fn park(&self) -> Result<Arc<GuestWaitTicket>, Fault> {
        self.0.park()
    }
}

struct NativeEntryScope {
    local: std::rc::Rc<super::local::Execution>,
    entered: Arc<NativeEntry>,
    previous: Option<Arc<NativeEntry>>,
}

impl NativeEntryScope {
    fn enter(machine: &Machine, entered: &Arc<NativeEntry>) -> Self {
        let previous = machine
            .local
            .entered_native
            .replace(Some(Arc::clone(entered)));
        Self {
            local: std::rc::Rc::clone(&machine.local),
            entered: Arc::clone(entered),
            previous,
        }
    }
}

impl Drop for NativeEntryScope {
    fn drop(&mut self) {
        self.entered.finish_segment();
        let retired = self.local.entered_native.replace(self.previous.take());
        debug_assert!(
            retired
                .as_ref()
                .is_some_and(|root| Arc::ptr_eq(root, &self.entered))
        );
    }
}

impl Machine {
    pub(super) fn entered_native_execution(&self) -> Option<EnteredNativeExecution> {
        EnteredNativeExecution::for_local(&self.local)
    }
}

#[derive(Clone)]
pub(crate) struct NativeOwner {
    commands: NativeCommands,
    reserved: Arc<Mutex<Option<Arc<NativeEntry>>>>,
}

impl NativeOwner {
    fn release_terminal(&self, entry: &Arc<NativeEntry>, observation: &ActivationObservation) {
        if matches!(
            observation.stop,
            Some(
                ActivationStop::Returned
                    | ActivationStop::Failed
                    | ActivationStop::Exited
                    | ActivationStop::Retired
            )
        ) {
            let released = {
                let mut reserved = jai_ffi::lock_preserving_errno(&self.reserved)
                    .unwrap_or_else(PoisonError::into_inner);
                if reserved
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, entry))
                {
                    reserved.take()
                } else {
                    None
                }
            };
            drop(released);
        }
    }

    fn run(&self, incoming: mpsc::Receiver<Command>, publisher: crate::CompilerServicePublisher) {
        let mut wake = None;
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.run_commands(&incoming, &publisher, &mut wake);
        }));
        let fault = outcome.err().map(|payload| {
            Fault::new(format!(
                "the native activation owner panicked: {}",
                crate::execution_policy::panic_message(&payload),
            ))
        });
        self.commands.stop(fault);
        drop(wake);
        // Install and its first command can already be queued together. A
        // worker that failed during either can never run more commands, even
        // if terminal observation had released its reservation just now.
        while let Ok(command) = incoming.try_recv() {
            let wake = Wake::for_command(&publisher, &command);
            drop(command);
            drop(wake);
        }
    }

    fn run_commands<'a>(
        &self,
        incoming: &mpsc::Receiver<Command>,
        publisher: &'a crate::CompilerServicePublisher,
        pending_wake: &mut Option<Wake<'a>>,
    ) {
        let mut machine = None;
        while let Ok(command) = preserving_native_errno(|| incoming.recv()) {
            let Some(wake) = Wake::for_command(publisher, &command) else {
                break;
            };
            let wake = pending_wake.insert(wake);
            match command {
                Command::Install { entry, input } => {
                    let activation = match machine.as_mut() {
                        Some(machine) => {
                            let (activation, _) = input
                                .install(machine)
                                .expect("a claimed owner has the prepared activation's world");
                            activation
                        },
                        None => {
                            let (local, activation, _) = input.into_local();
                            machine = Some(local);
                            activation
                        },
                    };
                    entry
                        .activation
                        .set(activation)
                        .expect("a prepared activation is installed once");
                    wake.armed = false;
                },
                Command::Start {
                    entry,
                    arguments,
                    completed,
                } => {
                    let machine = machine.as_mut().expect("installation precedes commands");
                    let entered = NativeEntryScope::enter(machine, &entry);
                    let activation = entry.activation.get().expect("installed activation");
                    let input = activation.prepared_input(machine);
                    let result = match machine.start(activation, input, &arguments) {
                        Ok(_) => {
                            drop(arguments);
                            let observation = observe_owned(machine, activation);
                            self.release_terminal(&entry, &observation);
                            Ok(observation)
                        },
                        Err(refused) => Err(jai_engine::Refused::new(arguments, *refused.reason)),
                    };
                    drop(entered);
                    completed.finish(result);
                },
                Command::Advance {
                    entry,
                    request,
                    completed,
                } => {
                    let machine = machine.as_mut().expect("installation precedes commands");
                    let entered = NativeEntryScope::enter(machine, &entry);
                    let activation = entry.activation.get().expect("installed activation");
                    let result = machine.advance(activation, *request).map(|_| {
                        let observation = observe_owned(machine, activation);
                        self.release_terminal(&entry, &observation);
                        observation
                    });
                    drop(entered);
                    completed.finish(result);
                },
                Command::CheckHostReply {
                    entry,
                    reply,
                    completed,
                } => {
                    let machine = machine.as_ref().expect("installation precedes commands");
                    let activation = entry.activation.get().expect("installed activation");
                    let result = activation.check_host_reply(machine, &reply);
                    wake.armed = false;
                    completed.finish(result);
                },
                Command::Observe { entry, completed } => {
                    let machine = machine.as_ref().expect("installation precedes commands");
                    let activation = entry.activation.get().expect("installed activation");
                    let observation = observe_owned(machine, activation);
                    self.release_terminal(&entry, &observation);
                    completed.finish(observation);
                },
                Command::Retire { entry, completed } => {
                    let machine = machine.as_mut().expect("installation precedes commands");
                    let activation = entry.activation.get().expect("installed activation");
                    let observation = observe_owned(machine, activation);
                    let result = machine.retire(activation).map(|()| {
                        let observation = ActivationObservation {
                            stop: Some(ActivationStop::Retired),
                            ..observation
                        };
                        self.release_terminal(&entry, &observation);
                        observation
                    });
                    completed.finish(result);
                },
                Command::Shutdown => unreachable!("shutdown ends the receive loop"),
            }
            drop(pending_wake.take());
        }
    }
}

impl NativeThread {
    pub(crate) fn claim(
        &self,
        input: &UnenteredActivation,
        entry: &Arc<NativeEntry>,
    ) -> Option<NativeOwner> {
        if !Arc::ptr_eq(&self.world, input.world())
            || self.owner.commands.0.stopped.get().is_some()
            || self.thread.is_finished()
        {
            return None;
        }
        let mut reserved = jai_ffi::lock_preserving_errno(&self.owner.reserved)
            .unwrap_or_else(PoisonError::into_inner);
        if reserved.is_some() {
            return None;
        }
        *reserved = Some(Arc::clone(entry));
        Some(self.owner.clone())
    }

    pub(crate) fn request_shutdown(&self) {
        self.owner.commands.close();
    }

    pub(crate) fn join(self) -> std::thread::Result<()> {
        self.thread.join()
    }
}

impl NativeActivation {
    /// Observe an actual service stop, distinct from an idle entry or a command
    /// returning its result. This is scheduling evidence, never a segment lease.
    pub fn is_service_parked(&self) -> bool {
        matches!(
            &*jai_ffi::lock_preserving_errno(&self.entry.segment)
                .unwrap_or_else(PoisonError::into_inner),
            NativeGuestSegment::Parked(_),
        )
    }

    pub fn spawn(
        execution: &crate::CompilationExecution,
        input: UnenteredActivation,
        context: &NativeExecutionContext,
    ) -> Result<Self, jai_engine::Refused<UnenteredActivation, Fault>> {
        let identity = input.identity();
        let workspace = input.workspace_identity();
        let source = input.source_span();
        if !input.belongs_to(execution) {
            return Err(jai_engine::Refused::new(
                input,
                Fault::new("the prepared activation belongs to another compilation")
                    .at_source(source),
            ));
        }
        if !context.belongs_to(execution) {
            return Err(jai_engine::Refused::new(
                input,
                Fault::new("the execution context belongs to another compilation")
                    .at_source(source),
            ));
        }
        let publisher = execution.services().publisher();
        if !publisher.is_open() {
            return Err(jai_engine::Refused::new(
                input,
                Fault::new("the compilation no longer admits native activations").at_source(source),
            ));
        }
        let route = match execution
            .services()
            .register(crate::ExecutionProgressOwner {
                workspace,
                activation: identity,
            }) {
            Ok(route) => route,
            Err(fault) => {
                return Err(jai_engine::Refused::new(input, fault.at_source(source)));
            },
        };
        let entry = Arc::new(NativeEntry {
            identity,
            workspace,
            activation: OnceLock::new(),
            _route: route,
            segments: context
                .inherited_segments()
                .unwrap_or_else(|| Arc::clone(execution.guest_segments())),
            segment: Mutex::new(NativeGuestSegment::Idle),
            context: context.clone(),
            world: Arc::clone(input.world()),
        });
        // Sequential producers share the existing native provider context;
        // nonterminal producers keep their pthread until their own work completes.
        let owner = if let Some(owner) = execution.claim_native_thread(&input, &entry) {
            owner
        } else {
            let (commands, incoming) = mpsc::channel();
            let owner = NativeOwner {
                commands: NativeCommands(Arc::new(NativeCommandRoute {
                    sender: Mutex::new(Some(commands)),
                    stopped: OnceLock::new(),
                })),
                reserved: Arc::new(Mutex::new(Some(Arc::clone(&entry)))),
            };
            let worker = owner.clone();
            let thread = match std::thread::Builder::new()
                .name("jai-ctfe".into())
                .stack_size(jai_base::COMPILER_STACK_SIZE)
                .spawn(move || {
                    jai_base::initialize_stack_floor();
                    worker.run(incoming, publisher);
                }) {
                Ok(thread) => thread,
                Err(error) => {
                    return Err(jai_engine::Refused::new(
                        input,
                        Fault::new(format!("cannot start the native activation owner: {error}"))
                            .at_source(source),
                    ));
                },
            };
            execution.retain_native_thread(NativeThread {
                owner: owner.clone(),
                world: Arc::clone(input.world()),
                thread,
            });
            owner
        };
        if let Err(command) = owner.commands.send(Command::Install {
            entry: Arc::clone(&entry),
            input,
        }) {
            let Command::Install { input, .. } = *command else {
                unreachable!("a refused install retains its install command")
            };
            return Err(jai_engine::Refused::new(
                input,
                owner
                    .commands
                    .fault("the native activation owner stopped before admission")
                    .at_source(source),
            ));
        }
        Ok(Self {
            commands: owner.commands,
            entry,
            source,
        })
    }

    pub fn identity(&self) -> ActivationIdentity {
        self.entry.identity
    }

    pub fn uses_execution_context(&self, context: &NativeExecutionContext) -> bool {
        self.entry.context.same(context)
    }

    pub fn execution_context(&self) -> &NativeExecutionContext {
        &self.entry.context
    }

    pub fn start(
        &self,
        arguments: Vec<ExecutionArgument>,
    ) -> Result<NativeWait<NativeStartResult>, jai_engine::Refused<Vec<ExecutionArgument>, Fault>>
    {
        if let Err(fault) = self.entry.begin_segment() {
            return Err(jai_engine::Refused::new(
                arguments,
                fault.at_source(self.source),
            ));
        }
        let (completed, incoming) = Reply::channel();
        if let Err(command) = self.commands.send(Command::Start {
            entry: Arc::clone(&self.entry),
            arguments,
            completed,
        }) {
            let Command::Start { arguments, .. } = *command else {
                unreachable!("a refused start retains its start command")
            };
            self.entry.finish_segment();
            return Err(jai_engine::Refused::new(arguments, self.closed()));
        }
        Ok(NativeWait {
            incoming,
            commands: self.commands.clone(),
            source: self.source,
        })
    }

    pub fn advance(
        &self,
        request: ResumeRequest,
    ) -> Result<NativeWait<NativeResumeResult>, jai_engine::Refused<ResumeRequest, Fault>> {
        if let Err(fault) = self.entry.begin_segment() {
            return Err(jai_engine::Refused::new(
                request,
                fault.at_source(self.source),
            ));
        }
        let (completed, incoming) = Reply::channel();
        if let Err(command) = self.commands.send(Command::Advance {
            entry: Arc::clone(&self.entry),
            request: Box::new(request),
            completed,
        }) {
            let Command::Advance { request, .. } = *command else {
                unreachable!("a refused advance retains its advance command")
            };
            self.entry.finish_segment();
            return Err(jai_engine::Refused::new(*request, self.closed()));
        }
        Ok(NativeWait {
            incoming,
            commands: self.commands.clone(),
            source: self.source,
        })
    }

    pub fn check_host_reply(
        &self,
        reply: crate::HostEffectReply,
    ) -> Result<
        NativeWait<Result<(), ResumeRefusal>>,
        jai_engine::Refused<crate::HostEffectReply, Fault>,
    > {
        let (completed, incoming) = Reply::channel();
        if let Err(command) = self.commands.send(Command::CheckHostReply {
            entry: Arc::clone(&self.entry),
            reply,
            completed,
        }) {
            let Command::CheckHostReply { reply, .. } = *command else {
                unreachable!("a refused host reply retains its host-reply command")
            };
            return Err(jai_engine::Refused::new(reply, self.closed()));
        }
        Ok(NativeWait {
            incoming,
            commands: self.commands.clone(),
            source: self.source,
        })
    }

    pub fn observe(&self) -> Result<NativeWait<ActivationObservation>, Fault> {
        let (completed, incoming) = Reply::channel();
        self.commands
            .send(Command::Observe {
                entry: Arc::clone(&self.entry),
                completed,
            })
            .map_err(|_| self.closed())?;
        Ok(NativeWait {
            incoming,
            commands: self.commands.clone(),
            source: self.source,
        })
    }

    pub fn retire(&self) -> Result<NativeWait<NativeRetireResult>, Fault> {
        let (completed, incoming) = Reply::channel();
        self.commands
            .send(Command::Retire {
                entry: Arc::clone(&self.entry),
                completed,
            })
            .map_err(|_| self.closed())?;
        Ok(NativeWait {
            incoming,
            commands: self.commands.clone(),
            source: self.source,
        })
    }

    fn closed(&self) -> Fault {
        self.commands
            .fault("the native activation owner no longer admits commands")
            .at_source(self.source)
    }
}

struct Wake<'a> {
    publisher: &'a crate::CompilerServicePublisher,
    owner: crate::ExecutionProgressOwner,
    world: Arc<super::MachineWorld>,
    armed: bool,
}

impl<'a> Wake<'a> {
    fn for_command(
        publisher: &'a crate::CompilerServicePublisher,
        command: &Command,
    ) -> Option<Self> {
        let entry = match command {
            Command::Install { entry, .. }
            | Command::Start { entry, .. }
            | Command::Advance { entry, .. }
            | Command::CheckHostReply { entry, .. }
            | Command::Observe { entry, .. }
            | Command::Retire { entry, .. } => entry,
            Command::Shutdown => return None,
        };
        Some(Self {
            publisher,
            world: Arc::clone(&entry.world),
            owner: crate::ExecutionProgressOwner {
                workspace: entry.workspace,
                activation: entry.identity,
            },
            armed: true,
        })
    }
}

impl Drop for Wake<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.publisher.notify_native(self.owner);
            self.publisher.notify_callback_source_world(&self.world);
        }
    }
}
