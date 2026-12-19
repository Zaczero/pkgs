use std::cell::{Ref, RefMut};
use std::rc::Rc;
use std::sync::Arc;

use jai_base::HashMap;
use jai_jir::{ExecutableBodyKey, JirProgramIncarnation};

use super::exec::{self, Fault, Pending, Run, RunStop, SegmentStop};
use super::memory::{Allocation, AllocationValue, Memory};
use super::{ExecutionArgument, ExecutionInputKey, ExecutionInputs, Machine};

mod unentered;
pub use unentered::UnenteredActivation;

#[derive(Clone)]
/// The prepared execution identity, before its encoded arguments are supplied.
pub struct StartInput {
    pub inputs: Rc<dyn ExecutionInputs>,
    pub entry: ExecutableBodyKey,
    pub context: Option<Allocation>,
    pub budget: Option<crate::VmExecutionBudget>,
    pub overflow: jai_engine::RuntimeCheckMode,
}

pub(super) struct PreparedStartInput {
    pub(super) product: Arc<super::ExecutableInputProduct>,
    pub(super) activation: super::ActivationIdentity,
    pub(super) inputs: ExecutionInputKey,
    pub(super) entry: ExecutableBodyKey,
    pub(super) context: Option<AllocationValue>,
    pub(super) budget: Option<crate::VmExecutionBudget>,
    pub(super) overflow: jai_engine::RuntimeCheckMode,
}

impl PreparedStartInput {
    fn local_input(&self, machine: &Machine) -> StartInput {
        StartInput {
            inputs: Rc::new(self.product.as_ref().clone()),
            entry: self.entry.clone(),
            context: self.context.clone().map(|context| context.retain(machine)),
            budget: self.budget.clone(),
            overflow: self.overflow,
        }
    }

    fn new(input: StartInput, run: &Run) -> Self {
        Self {
            product: Arc::clone(&run.inputs),
            activation: run.core().activation_identity,
            inputs: ExecutionInputKey::of(input.inputs.as_ref()),
            entry: input.entry,
            context: input.context.map(Allocation::into_value),
            budget: input.budget,
            overflow: input.overflow,
        }
    }

    fn source(&self) -> Option<jai_jir::SourceSpan> {
        self.product.source_span()
    }
}

impl std::fmt::Debug for StartInput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StartInput")
            .field("program", &self.inputs.incarnation())
            .field("entry", &self.entry)
            .field("has_context", &self.context.is_some())
            .field(
                "budget",
                &self.budget.as_ref().map(crate::VmExecutionBudget::identity),
            )
            .field("overflow", &self.overflow)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Why a Start request was refused without mutating its Activation.
pub enum StartRefusal {
    OwnerExpired { source: Option<jai_jir::SourceSpan> },
    Busy,
    WrongWorld,
    WrongProgram,
    InvalidEntry,
    InvalidContext,
    WrongArgumentCount { expected: usize, actual: usize },
    AlreadyStarted,
    Retired,
}

#[derive(Debug)]
/// A preparation refusal or a resource Fault; both retain the original input.
pub enum StartPreparationFailure {
    Refused(jai_engine::Refused<StartInput, StartRefusal>),
    Fault {
        input: Box<StartInput>,
        fault: Fault,
    },
}

#[derive(Clone, Debug)]
/// The kind of event a caller is resolving before advancing an Activation.
pub enum ResumeInput {
    Dependency,
    ApplyCapturedReply,
    /// Answer the exact qualified binder load held by this activation.
    BinderInput(Box<super::BinderInputReply>),
    /// Admit publication of the exact file-global initializer held by this activation.
    GlobalInput(Box<super::GlobalInputReply>),
}

#[derive(Clone, Debug)]
/// A request to advance the exact program already retained by an Activation.
pub struct ResumeRequest {
    pub expected_program: Option<JirProgramIncarnation>,
    pub input: ResumeInput,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Why a resident Activation could not be retired.
pub enum RetirementRefusal {
    OwnerExpired { source: Option<jai_jir::SourceSpan> },
    Busy,
    WrongMachine,
    AlreadyRetired,
    Terminal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// The dependency held by a waiting Activation.
pub struct DependencyWaitDescriptor {
    pub name: String,
}

#[derive(Clone, Debug)]
/// The host request held by a waiting Activation.
pub struct HostWaitDescriptor {
    pub request: jai_comptime_protocol::HostEffectRequest,
    pub reply_slot: jai_comptime_protocol::HostReplySlot,
}

impl PartialEq for HostWaitDescriptor {
    fn eq(&self, other: &Self) -> bool {
        self.request == other.request && self.reply_slot.same_slot(&other.reply_slot)
    }
}
impl Eq for HostWaitDescriptor {}

#[derive(Clone, Debug, PartialEq, Eq)]
/// The current terminal or waiting observation of an Activation.
pub enum ActivationStop {
    /// The resident run is waiting for the value of this exact binder read.
    BinderInput(super::BinderWaitDescriptor),
    GlobalInput(super::GlobalInputWaitDescriptor),
    Dependency(DependencyWaitDescriptor),
    HostEffect(HostWaitDescriptor),
    Returned,
    Failed,
    Exited,
    Retired,
}

/// One complete observation of an Activation, taken by its owning thread.
#[derive(Debug)]
pub struct ActivationObservation {
    pub activation: super::ActivationIdentity,
    /// The thread that produced this observation, including across resumes.
    pub thread: std::thread::ThreadId,
    /// The waiting or terminal stop; `None` means the Run is still Prepared.
    pub stop: Option<ActivationStop>,
    /// The retained raw result of a Returned Run.
    pub returned: Option<Arc<super::RawReturn>>,
    /// The retained fault of a Failed Run, projected with its source frames.
    pub fault: Option<Fault>,
    /// The process status of an Exited Run.
    pub exit_code: Option<i32>,
    /// The reply cell most recently consumed by the Run.
    pub applied_reply: Option<jai_comptime_protocol::HostReplySlot>,
    /// The current or most recently applied host reply cell.
    pub host_reply: Option<jai_comptime_protocol::HostReplySlot>,
    /// VM instructions executed by the Run.
    pub instructions: u64,
    /// The next service-operation number for coordinator work at the Run's
    /// terminal edge.
    pub workspace_operation: u64,
}

pub(super) struct ActivationInner {
    custody: std::sync::Weak<super::local::StorageCustody>,
    pub(super) run: Option<Run>,
    pub(super) input: Arc<PreparedStartInput>,
    pub(super) returned: Option<exec::RetainedReturn>,
    /// Final observable facts of a Run that retirement released.
    retired: Option<RetiredRun>,
}

/// The observable facts a retired Activation keeps after its Run is released.
struct RetiredRun {
    host_reply: Option<jai_comptime_protocol::HostReplySlot>,
    instructions: u64,
    workspace_operation: u64,
}

impl ActivationInner {
    pub(super) fn release(&mut self, memory: &Memory) {
        if let Some(returned) = self.returned.take() {
            returned.release(memory);
        }
        if let Some(mut run) = self.run.take() {
            exec::finish_native_resources(&mut run);
            run.stop = RunStop::Retired;
            if let Some(stack) = run.core_mut().stack.take() {
                memory.return_stack(stack);
            }
        }
    }
}

pub(super) struct Activations {
    pub(super) entries: HashMap<u64, Option<Box<ActivationInner>>>,
    next: u64,
    memory: Memory,
}

impl Activations {
    pub(super) fn new(memory: Memory) -> Self {
        Self {
            entries: HashMap::default(),
            next: 0,
            memory,
        }
    }
}

impl Drop for Activations {
    fn drop(&mut self) {
        for state in self.entries.values_mut().flatten() {
            if let Some(run) = &mut state.run {
                exec::finish_native_resources(run);
            }
            if let Some(custody) = state.custody.upgrade() {
                if let Some(run) = &mut state.run
                    && let Some(stack) = run.detach_storage(&self.memory)
                {
                    custody.retain(stack);
                }
                if let Some(returned) = state.returned.take() {
                    custody.retain(returned.into_stack_dependency());
                }
            } else {
                state.release(&self.memory);
            }
        }
    }
}

#[derive(Clone)]
/// A stable receipt for one world-resident activation.
pub struct Activation {
    receipt: Arc<ActivationReceipt>,
}

impl Activation {
    pub(super) fn prepared_input(&self, machine: &Machine) -> StartInput {
        self.receipt.prepared.local_input(machine)
    }
}

struct ActivationReceipt {
    prepared: Arc<PreparedStartInput>,
    machine: u64,
    identity: u64,
    world: Arc<super::MachineWorld>,
    releases: Arc<super::local::Releases>,
    _custody: Arc<super::local::StorageCustody>,
}

impl Drop for ActivationReceipt {
    fn drop(&mut self) {
        self.releases
            .release(super::local::Release::Activation(self.identity));
    }
}

impl std::fmt::Debug for Activation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Activation")
            .field("machine", &self.receipt.machine)
            .field("identity", &self.receipt.identity)
            .finish_non_exhaustive()
    }
}

impl Activation {
    #[cfg(test)]
    pub(super) fn prepared(&self) -> &PreparedStartInput {
        &self.receipt.prepared
    }
    /// The identity of this Activation while its Run is resident.
    pub fn identity(
        &self,
        machine: &Machine,
    ) -> Result<super::ActivationIdentity, super::ResumeRefusal> {
        machine
            .activation(self)?
            .run
            .as_ref()
            .ok_or(super::ResumeRefusal::Retired)?;
        Ok(self.receipt.prepared.activation)
    }

    /// Reconstruct the prepared Start request using coordinator-owned services.
    pub fn start_input(
        &self,
        machine: &Machine,
        inputs: Rc<dyn ExecutionInputs>,
    ) -> Result<StartInput, StartRefusal> {
        let inner = machine.activation(self).map_err(start_access_refusal)?;
        if inner.run.is_none() {
            return Err(StartRefusal::Retired);
        }
        let input = StartInput {
            inputs,
            entry: inner.input.entry.clone(),
            context: inner
                .input
                .context
                .clone()
                .map(|value| value.retain(machine)),
            budget: inner.input.budget.clone(),
            overflow: inner.input.overflow,
        };
        input.matches(&inner.input)?;
        Ok(input)
    }

    /// Observe this Activation's stop, retained results and counters.
    ///
    /// The observation is complete for a prepared, stopped or retired
    /// Activation. Access refusals (another Machine, an expired owner, or a
    /// Run currently executing) are returned rather than read as absence, and
    /// a Run waiting without a pending request is refused as malformed.
    pub fn observe(
        &self,
        machine: &Machine,
    ) -> Result<ActivationObservation, super::ResumeRefusal> {
        let mut inner = machine.activation_mut(self)?;
        let activation = self.receipt.prepared.activation;
        let thread = std::thread::current_id();
        let Some(run) = inner.run.as_ref() else {
            let retired = inner
                .retired
                .as_ref()
                .expect("an Activation without a Run was retired");
            return Ok(ActivationObservation {
                activation,
                thread,
                stop: Some(ActivationStop::Retired),
                returned: None,
                fault: None,
                exit_code: None,
                applied_reply: None,
                host_reply: retired.host_reply.clone(),
                instructions: retired.instructions,
                workspace_operation: retired.workspace_operation,
            });
        };
        let stop = match run.stop {
            RunStop::Prepared => None,
            RunStop::Executing => return Err(super::ResumeRefusal::Busy),
            _ => Some(activation_stop(run).ok_or(super::ResumeRefusal::MalformedWait)?),
        };
        let fault = match &run.stop {
            RunStop::Failed(fault) => Some(exec::fault_with_trace(run, fault.clone())),
            _ => None,
        };
        let exit_code = match run.stop {
            RunStop::Exited(code) => Some(code),
            _ => None,
        };
        let core = run.core();
        let applied_reply = core.applied.clone();
        let host_reply = run.host_reply_slot().or_else(|| core.applied.clone());
        let instructions = core.registers.instructions;
        let workspace_operation = core.workspace_operation;
        let returned = if run.stop == RunStop::Returned {
            inner
                .returned
                .as_mut()
                .map(|returned| returned.export(machine))
        } else {
            None
        };
        Ok(ActivationObservation {
            activation,
            thread,
            stop,
            returned,
            fault,
            exit_code,
            applied_reply,
            host_reply,
            instructions,
            workspace_operation,
        })
    }

    pub(super) fn finish_callback(
        &self,
        machine: &Machine,
        environment: &mut jai_ffi::CallbackEnvironment<'_>,
    ) -> Result<(), super::ResumeRefusal> {
        let inner = machine.activation(self)?;
        let run = inner.run.as_ref().ok_or(super::ResumeRefusal::Retired)?;
        if let Some(fp) = &run.core().native_environment {
            fp.finish_callback(environment);
        }
        Ok(())
    }

    #[cfg(test)]
    /// The resident Run's native floating-point environment, if it entered one.
    pub(super) fn native_fp(
        &self,
        machine: &Machine,
    ) -> Result<Option<jai_ffi::NativeFpSnapshot>, super::ResumeRefusal> {
        let inner = machine.activation(self)?;
        let run = inner.run.as_ref().ok_or(super::ResumeRefusal::Retired)?;
        Ok(run
            .core()
            .native_environment
            .as_ref()
            .map(|fp| fp.snapshot()))
    }

    /// The resident Run's source frames, innermost last.
    pub(super) fn trace(
        &self,
        machine: &Machine,
    ) -> Result<Vec<super::ExecutionSite>, super::ResumeRefusal> {
        let inner = machine.activation(self)?;
        let run = inner.run.as_ref().ok_or(super::ResumeRefusal::Retired)?;
        Ok(exec::trace(run))
    }

    /// Check Start admission without mutating the Activation or Machine.
    pub fn check_start(&self, machine: &Machine) -> Result<(), StartRefusal> {
        let inner = machine.activation(self).map_err(start_access_refusal)?;
        check_start_inner(machine, &inner).map(|_| ())
    }

    /// Check resume admission without consuming the request or changing state.
    pub fn check_resume(
        &self,
        machine: &Machine,
        request: &ResumeRequest,
    ) -> Result<(), super::ResumeRefusal> {
        let inner = machine.activation(self)?;
        check_resume_inner(machine, &inner, request).map(drop)
    }

    /// Check an issued host effect before invoking its provider.
    pub fn check_host_effect(&self, machine: &Machine) -> Result<(), super::ResumeRefusal> {
        let inner = machine.activation(self)?;
        check_action_inner(machine, &inner, super::ResumeActionRef::AwaitHostEffect)
    }

    /// Check a provider reply against the exact effect retained by this Run.
    pub fn check_host_reply(
        &self,
        machine: &Machine,
        reply: &crate::HostEffectReply,
    ) -> Result<(), super::ResumeRefusal> {
        let inner = machine.activation(self)?;
        let action = match reply {
            Ok(result) => super::ResumeActionRef::ValidateHostReply(result),
            Err(_) => super::ResumeActionRef::AwaitHostEffect,
        };
        check_action_inner(machine, &inner, action)
    }

    /// Check whether this Activation can be abandoned without taking its Run.
    pub fn check_abandon(&self, machine: &Machine) -> Result<(), super::ResumeRefusal> {
        let inner = machine.activation(self)?;
        check_abandon_inner(machine, &inner)
    }

    /// Check retirement admission without changing this Activation or Machine.
    pub fn check_retirement(&self, machine: &Machine) -> Result<(), RetirementRefusal> {
        let inner = machine
            .activation(self)
            .map_err(retirement_access_refusal)?;
        check_retirement_inner(machine, &inner)
    }
}

fn start_access_refusal(reason: super::ResumeRefusal) -> StartRefusal {
    match reason {
        super::ResumeRefusal::OwnerExpired { source } => StartRefusal::OwnerExpired { source },
        super::ResumeRefusal::WrongMachine => StartRefusal::WrongWorld,
        super::ResumeRefusal::Retired => StartRefusal::Retired,
        _ => StartRefusal::Busy,
    }
}

fn retirement_access_refusal(reason: super::ResumeRefusal) -> RetirementRefusal {
    match reason {
        super::ResumeRefusal::OwnerExpired { source } => RetirementRefusal::OwnerExpired { source },
        super::ResumeRefusal::WrongMachine => RetirementRefusal::WrongMachine,
        super::ResumeRefusal::Retired => RetirementRefusal::AlreadyRetired,
        _ => RetirementRefusal::Busy,
    }
}

fn activation_stop(run: &Run) -> Option<ActivationStop> {
    match (&run.stop, &run.core().pending) {
        (RunStop::Waiting, Some(Pending::BinderInput(wait))) => {
            Some(ActivationStop::BinderInput(wait.descriptor.clone()))
        },
        (RunStop::Waiting, Some(Pending::GlobalInput { wait, .. })) => {
            Some(ActivationStop::GlobalInput(wait.clone()))
        },
        (RunStop::Waiting, Some(Pending::Dependency { name })) => {
            Some(ActivationStop::Dependency(DependencyWaitDescriptor {
                name: name.clone(),
            }))
        },
        (
            RunStop::Waiting,
            Some(Pending::Site {
                request,
                completion,
                ..
            }),
        )
        | (
            RunStop::Waiting,
            Some(Pending::Deferred {
                request,
                completion,
                ..
            }),
        ) => Some(ActivationStop::HostEffect(HostWaitDescriptor {
            request: request.clone(),
            reply_slot: completion.clone(),
        })),
        (RunStop::Returned, _) => Some(ActivationStop::Returned),
        (RunStop::Failed(_), _) => Some(ActivationStop::Failed),
        (RunStop::Exited(_), _) => Some(ActivationStop::Exited),
        (RunStop::Retired, _) => Some(ActivationStop::Retired),
        (RunStop::Prepared | RunStop::Executing, _) => None,
        (RunStop::Waiting, None) => None,
    }
}

fn check_start_inner<'a>(
    machine: &Machine,
    inner: &'a ActivationInner,
) -> Result<(&'a Run, &'a jai_semantic_model::ExecutableSignature), StartRefusal> {
    let Some(run) = inner.run.as_ref() else {
        return Err(StartRefusal::Retired);
    };
    if run.machine != machine.identity {
        return Err(StartRefusal::WrongWorld);
    }
    if run.stop != RunStop::Prepared {
        return Err(if run.stop == RunStop::Retired {
            StartRefusal::Retired
        } else {
            StartRefusal::AlreadyStarted
        });
    }
    let Some(signature) = run
        .inputs
        .function_for(&run.entry)
        .and_then(|function| function.signatures.get(&function.signature))
    else {
        return Err(StartRefusal::InvalidEntry);
    };
    match (signature.has_context(), inner.input.context.as_ref()) {
        (true, Some(_)) => {},
        (false, None) => {},
        _ => return Err(StartRefusal::InvalidContext),
    }
    Ok((run, signature))
}

fn check_resume_inner(
    machine: &Machine,
    inner: &ActivationInner,
    request: &ResumeRequest,
) -> Result<Option<jai_comptime_protocol::HostReplySlot>, super::ResumeRefusal> {
    let Some(run) = inner.run.as_ref() else {
        return Err(super::ResumeRefusal::Retired);
    };
    if run.machine != machine.identity {
        return Err(super::ResumeRefusal::WrongMachine);
    }
    if !matches!(
        (run.program_incarnation, request.expected_program),
        (Some(actual), Some(expected)) if actual == expected
    ) && !(run.program_incarnation.is_none()
        && request.expected_program.is_none()
        && matches!(
            run.inputs.identity(),
            super::ExecutableInputIdentity::Captured(_)
        ))
    {
        return Err(super::ResumeRefusal::WrongProgram);
    }
    let captured_slot = match &request.input {
        ResumeInput::Dependency => None,
        ResumeInput::ApplyCapturedReply => Some(
            run.host_reply_slot()
                .ok_or(super::ResumeRefusal::WrongWaitKind)?,
        ),
        ResumeInput::BinderInput(reply) => {
            if run.stop != RunStop::Waiting {
                return Err(super::ResumeRefusal::WrongWaitKind);
            }
            super::binder_inputs::check_reply(machine, run, reply)?;
            return Ok(None);
        },
        ResumeInput::GlobalInput(reply) => {
            exec::check_global_input_reply(run, reply)?;
            return Ok(None);
        },
    };
    let action = match &captured_slot {
        None => super::ResumeActionRef::Dependency,
        Some(slot) => super::ResumeActionRef::ApplyCapturedReply(slot),
    };
    exec::check_resume(machine, run.inputs.as_ref(), run, action)?;
    Ok(captured_slot)
}

fn check_action_inner(
    machine: &Machine,
    inner: &ActivationInner,
    action: super::ResumeActionRef<'_>,
) -> Result<(), super::ResumeRefusal> {
    let Some(run) = inner.run.as_ref() else {
        return Err(super::ResumeRefusal::Retired);
    };
    if run.machine != machine.identity {
        return Err(super::ResumeRefusal::WrongMachine);
    }
    exec::check_resume(machine, run.inputs.as_ref(), run, action)
}

fn check_abandon_inner(
    machine: &Machine,
    inner: &ActivationInner,
) -> Result<(), super::ResumeRefusal> {
    let Some(run) = inner.run.as_ref() else {
        return Err(super::ResumeRefusal::Retired);
    };
    exec::check_abandon(machine, run)
}

fn check_retirement_inner(
    machine: &Machine,
    inner: &ActivationInner,
) -> Result<(), RetirementRefusal> {
    let Some(run) = inner.run.as_ref() else {
        return Err(RetirementRefusal::AlreadyRetired);
    };
    if run.machine != machine.identity {
        return Err(RetirementRefusal::WrongMachine);
    }
    match &run.stop {
        RunStop::Prepared | RunStop::Executing | RunStop::Waiting => Ok(()),
        RunStop::Retired => Err(RetirementRefusal::AlreadyRetired),
        RunStop::Returned | RunStop::Failed(_) | RunStop::Exited(_) => {
            Err(RetirementRefusal::Terminal)
        },
    }
}

impl Machine {
    fn authenticate_activation(&self, activation: &Activation) -> Result<(), super::ResumeRefusal> {
        if !activation.receipt.releases.is_alive() {
            return Err(super::ResumeRefusal::OwnerExpired {
                source: activation.receipt.prepared.source(),
            });
        }
        if activation.receipt.machine != self.identity
            || !Arc::ptr_eq(&activation.receipt.world, &self.world)
            || !Arc::ptr_eq(&activation.receipt.releases, &self.local.releases)
        {
            return Err(super::ResumeRefusal::WrongMachine);
        }
        self.reconcile_roots();
        Ok(())
    }

    pub(super) fn activation(
        &self,
        activation: &Activation,
    ) -> Result<Ref<'_, ActivationInner>, super::ResumeRefusal> {
        self.authenticate_activation(activation)?;
        let registry = self
            .local
            .activations
            .try_borrow()
            .map_err(|_| super::ResumeRefusal::Busy)?;
        let entry = registry
            .entries
            .get(&activation.receipt.identity)
            .ok_or(super::ResumeRefusal::Retired)?;
        if entry.is_none() {
            return Err(super::ResumeRefusal::Busy);
        }
        Ok(Ref::map(registry, |registry| {
            registry.entries[&activation.receipt.identity]
                .as_deref()
                .unwrap()
        }))
    }

    fn activation_mut(
        &self,
        activation: &Activation,
    ) -> Result<RefMut<'_, ActivationInner>, super::ResumeRefusal> {
        self.authenticate_activation(activation)?;
        let registry = self
            .local
            .activations
            .try_borrow_mut()
            .map_err(|_| super::ResumeRefusal::Busy)?;
        let entry = registry
            .entries
            .get(&activation.receipt.identity)
            .ok_or(super::ResumeRefusal::Retired)?;
        if entry.is_none() {
            return Err(super::ResumeRefusal::Busy);
        }
        Ok(RefMut::map(registry, |registry| {
            registry
                .entries
                .get_mut(&activation.receipt.identity)
                .unwrap()
                .as_deref_mut()
                .unwrap()
        }))
    }

    pub(super) fn take_activation(
        &self,
        activation: &Activation,
    ) -> Result<Box<ActivationInner>, super::ResumeRefusal> {
        self.authenticate_activation(activation)?;
        self.local
            .activations
            .try_borrow_mut()
            .map_err(|_| super::ResumeRefusal::Busy)?
            .entries
            .get_mut(&activation.receipt.identity)
            .ok_or(super::ResumeRefusal::Retired)?
            .take()
            .ok_or(super::ResumeRefusal::Busy)
    }

    pub(super) fn restore_activation(&self, activation: &Activation, state: Box<ActivationInner>) {
        let mut registry = self.local.activations.borrow_mut();
        let entry = registry
            .entries
            .get_mut(&activation.receipt.identity)
            .expect("an active activation remains registered");
        debug_assert!(entry.is_none());
        *entry = Some(state);
    }

    pub(super) fn with_activation_state<T>(
        &mut self,
        activation: &Activation,
        mut state: Box<ActivationInner>,
        execute: impl FnOnce(&mut Machine, &mut ActivationInner) -> T,
    ) -> T {
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| execute(self, &mut state)));
        self.restore_activation(activation, state);
        match result {
            Ok(value) => value,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// Retire a nonterminal Activation and release its stack.
    pub fn retire(&mut self, activation: &Activation) -> Result<(), RetirementRefusal> {
        self.reconcile_roots();
        let mut inner = self
            .activation_mut(activation)
            .map_err(retirement_access_refusal)?;
        check_retirement_inner(self, &inner)?;
        let mut run = inner
            .run
            .take()
            .expect("retirement admission established a resident Run");
        exec::finish_native_resources(&mut run);
        inner.retired = Some(RetiredRun {
            host_reply: run.host_reply_slot().or_else(|| run.core().applied.clone()),
            instructions: run.core().registers.instructions,
            workspace_operation: run.core().workspace_operation,
        });
        run.stop = RunStop::Retired;
        drop(inner);
        if let Some(stack) = run.core_mut().stack.take() {
            self.memory.return_stack(stack);
        }
        Ok(())
    }

    /// Reserve the Run and stack without entering guest code.
    pub fn prepare_start(
        &mut self,
        input: StartInput,
    ) -> Result<Activation, StartPreparationFailure> {
        self.reconcile_roots();
        let Some(signature) = input
            .inputs
            .function(&input.entry)
            .and_then(|function| function.signatures.get(&function.signature))
        else {
            return Err(StartPreparationFailure::Refused(jai_engine::Refused::new(
                input,
                StartRefusal::InvalidEntry,
            )));
        };

        match (signature.has_context(), input.context.as_ref()) {
            (true, Some(context)) if context.belongs_to(self) => {},
            (false, None) => {},
            (true, Some(_)) => {
                return Err(StartPreparationFailure::Refused(jai_engine::Refused::new(
                    input,
                    StartRefusal::WrongWorld,
                )));
            },
            _ => {
                return Err(StartPreparationFailure::Refused(jai_engine::Refused::new(
                    input,
                    StartRefusal::InvalidContext,
                )));
            },
        }

        let run = match exec::prepare_empty(
            self,
            Rc::clone(&input.inputs),
            input.entry.clone(),
            input.overflow,
        ) {
            Ok(run) => run,
            Err(fault) => {
                return Err(StartPreparationFailure::Fault {
                    input: Box::new(input),
                    fault,
                });
            },
        };
        let prepared = Arc::new(PreparedStartInput::new(input, &run));
        Ok(self.retain_prepared(Box::new(ActivationInner {
            custody: std::sync::Weak::new(),
            run: Some(*run),
            input: prepared,
            returned: None,
            retired: None,
        })))
    }

    #[cfg(test)]
    pub(super) fn prepare_callback_activation(
        &mut self,
        product: Arc<super::ExecutableInputProduct>,
        budget: Option<crate::VmExecutionBudget>,
        overflow: jai_engine::RuntimeCheckMode,
        fp: jai_ffi::NativeFpSnapshot,
    ) -> Result<Activation, Fault> {
        let native_resource_lease = product
            .service_owner()
            .map(|owner| {
                owner
                    .callback_resource_custody()
                    .map(Arc::new)
                    .ok_or_else(|| {
                        Fault::new("the compile-time execution's native resources are retired")
                    })
            })
            .transpose()?;
        self.prepare_callback_activation_with_native_resource_lease(
            product,
            budget,
            overflow,
            jai_ffi::NativeEnvironment::from_snapshot(fp),
            native_resource_lease,
        )
    }

    pub(super) fn prepare_callback_activation_with_native_resource_lease(
        &mut self,
        product: Arc<super::ExecutableInputProduct>,
        budget: Option<crate::VmExecutionBudget>,
        overflow: jai_engine::RuntimeCheckMode,
        fp: jai_ffi::NativeEnvironment,
        native_resource_lease: Option<Arc<super::native_resources::NativeResourceLease>>,
    ) -> Result<Activation, Fault> {
        self.reconcile_roots();
        let input = StartInput {
            inputs: Rc::new(product.as_ref().clone()),
            entry: product.body().clone(),
            context: None,
            budget,
            overflow,
        };
        let mut run = exec::prepare_product_with_native_resource_lease(
            self,
            product,
            overflow,
            super::ActivationIdentity::fresh(),
            native_resource_lease,
        )?;
        run.core_mut().native_environment = Some(Box::new(fp));
        let prepared = Arc::new(PreparedStartInput::new(input, &run));
        Ok(self.retain_prepared(Box::new(ActivationInner {
            custody: std::sync::Weak::new(),
            run: Some(*run),
            input: prepared,
            returned: None,
            retired: None,
        })))
    }

    fn retain_prepared(&mut self, mut inner: Box<ActivationInner>) -> Activation {
        let custody = super::local::StorageCustody::new(self.memory.clone());
        inner.custody = Arc::downgrade(&custody);
        let prepared = Arc::clone(&inner.input);
        let mut registry = self.local.activations.borrow_mut();
        let identity = registry.next;
        registry.next = identity
            .checked_add(1)
            .expect("activation receipts are never reused");
        registry.entries.insert(identity, Some(inner));
        Activation {
            receipt: Arc::new(ActivationReceipt {
                prepared,
                machine: self.identity,
                identity,
                world: Arc::clone(&self.world),
                releases: Arc::clone(&self.local.releases),
                _custody: custody,
            }),
        }
    }

    /// Authenticate and install encoded arguments, then enter the prepared Run.
    ///
    /// `input` must match the identity retained during preparation.
    pub fn start(
        &mut self,
        activation: &Activation,
        input: StartInput,
        arguments: &[ExecutionArgument],
    ) -> Result<ActivationStop, jai_engine::Refused<StartInput, StartRefusal>> {
        self.reconcile_roots();
        let inner = match self.take_activation(activation) {
            Ok(inner) => inner,
            Err(reason) => {
                return Err(jai_engine::Refused::new(
                    input,
                    start_access_refusal(reason),
                ));
            },
        };
        self.with_activation_state(activation, inner, |machine, inner| {
            let (run, signature) = match check_start_inner(machine, inner) {
                Ok(checked) => checked,
                Err(reason) => return Err(jai_engine::Refused::new(input, reason)),
            };
            if let Err(reason) = input.matches(&inner.input) {
                return Err(jai_engine::Refused::new(input, reason));
            }

            if arguments.len() != signature.parameters.len() {
                return Err(jai_engine::Refused::new(
                    input,
                    StartRefusal::WrongArgumentCount {
                        expected: signature.parameters.len(),
                        actual: arguments.len(),
                    },
                ));
            }
            if arguments
                .iter()
                .any(|argument| !argument.belongs_to(machine))
            {
                return Err(jai_engine::Refused::new(input, StartRefusal::WrongWorld));
            }
            let mut run_arguments =
                Vec::with_capacity(arguments.len() + usize::from(signature.has_context()));
            if let Some(context) = &inner.input.context {
                run_arguments.push(ExecutionArgument::encoded(
                    context.clone().into_representation(),
                    machine,
                ));
            }
            run_arguments.extend(arguments.iter().cloned());
            let entry_id = machine.register_executable(Arc::clone(&run.inputs));
            drop(input);
            let budget = inner.input.budget.clone();
            let run = inner
                .run
                .as_mut()
                .expect("prepared activation owns its Run");
            exec::admit_arguments(&machine.memory, run, run_arguments);

            let stop = machine.with_activation_run(run, |machine, run| {
                if let Err(fault) = exec::initialize_entry(machine, run, entry_id, budget.as_ref())
                {
                    return exec::record_fault(run, fault);
                }
                exec::resume_borrowed(machine, run, budget.as_ref())
            });
            match stop {
                SegmentStop::Refused(reason) => {
                    let run = inner.run.as_mut().expect("active activation owns its Run");
                    exec::record_fault(
                        run,
                        Fault::new(format!("VM start was refused after admission: {reason:?}")),
                    );
                    Ok(ActivationStop::Failed)
                },
                stop => Ok(store_segment(inner, stop, machine)),
            }
        })
    }

    /// Resolve a wait and continue the same resident Run.
    pub fn advance(
        &mut self,
        activation: &Activation,
        request: ResumeRequest,
    ) -> Result<ActivationStop, jai_engine::Refused<ResumeRequest, super::ResumeRefusal>> {
        self.reconcile_roots();
        let inner = match self.take_activation(activation) {
            Ok(inner) => inner,
            Err(reason) => {
                return Err(jai_engine::Refused::new(request, reason));
            },
        };
        self.with_activation_state(activation, inner, |machine, inner| {
            let captured_slot = match check_resume_inner(machine, inner, &request) {
                Ok(slot) => slot,
                Err(reason) => return Err(jai_engine::Refused::new(request, reason)),
            };
            let budget = inner.input.budget.clone();
            let run = inner.run.as_mut().expect("active activation owns its Run");
            let stop = machine.with_activation_run(run, |machine, run| match &request.input {
                ResumeInput::Dependency => exec::resume_borrowed(machine, run, budget.as_ref()),
                ResumeInput::ApplyCapturedReply => exec::resume_captured_reply_borrowed(
                    machine,
                    run,
                    captured_slot
                        .as_ref()
                        .expect("captured-reply admission has its cell"),
                    budget.as_ref(),
                ),
                ResumeInput::BinderInput(reply) => {
                    if let Err(reason) = super::binder_inputs::apply_reply(machine, run, reply) {
                        return exec::SegmentStop::Refused(reason);
                    }
                    exec::resume_borrowed(machine, run, budget.as_ref())
                },
                ResumeInput::GlobalInput(reply) => {
                    exec::resume_global_input_borrowed(machine, run, reply, budget.as_ref())
                },
            });
            match stop {
                SegmentStop::Refused(reason) => Err(jai_engine::Refused::new(request, reason)),
                stop => Ok(store_segment(inner, stop, machine)),
            }
        })
    }

    fn with_activation_run<T>(
        &mut self,
        run: &mut Run,
        execute: impl FnOnce(&mut Machine, &mut Run) -> T,
    ) -> T {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| execute(self, run)));
        self.record_instructions(run.core().registers.instructions);
        match result {
            Ok(value) => value,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
}

impl StartInput {
    fn matches(&self, original: &PreparedStartInput) -> Result<(), StartRefusal> {
        if ExecutionInputKey::of(self.inputs.as_ref()) != original.inputs {
            return Err(StartRefusal::WrongProgram);
        }
        if self.entry != original.entry {
            return Err(StartRefusal::InvalidEntry);
        }
        if !same_context(&self.context, &original.context) {
            return Err(StartRefusal::InvalidContext);
        }
        if self.budget.as_ref().map(crate::VmExecutionBudget::identity)
            != original
                .budget
                .as_ref()
                .map(crate::VmExecutionBudget::identity)
            || self.overflow != original.overflow
        {
            return Err(StartRefusal::InvalidEntry);
        }
        Ok(())
    }
}

fn same_context(left: &Option<Allocation>, right: &Option<AllocationValue>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => std::sync::Arc::ptr_eq(
            &left.clone().into_representation(),
            &right.clone().into_representation(),
        ),
        _ => false,
    }
}

fn store_segment(
    inner: &mut ActivationInner,
    stop: SegmentStop,
    machine: &Machine,
) -> ActivationStop {
    match stop {
        SegmentStop::Returned(values) => {
            inner.returned = Some(exec::RetainedReturn::from_run(
                values,
                inner.run.as_mut().expect("a returned segment owns its run"),
                machine,
            ));
        },
        SegmentStop::Fault(_)
        | SegmentStop::Exited(_)
        | SegmentStop::Suspended(_)
        | SegmentStop::BinderInput(_)
        | SegmentStop::GlobalInput(_)
        | SegmentStop::Effect(_) => {},
        SegmentStop::Refused(_) => unreachable!("refusals are handled before publication"),
    }
    inner
        .run
        .as_ref()
        .and_then(activation_stop)
        .expect("a completed segment has a terminal or waiting RunStop")
}
