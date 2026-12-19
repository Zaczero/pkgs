//! The interpreter loop over decoded [`Code`].

pub(super) mod arithmetic;
mod returned;
pub(in crate::machine) use returned::RetainedReturn;
pub use returned::*;
mod frame_memory;
mod global_input;
mod host;
pub(super) mod normalization;
mod place;
mod slot_window;
mod slots;
use std::rc::Rc;
use std::sync::Arc;

use arithmetic::{fits_cast, integer, width_name};
pub(super) use arithmetic::{integer_constant_bits, wrap};
pub(super) use frame_memory::FlatFrame;
use frame_memory::{FrameArena, FrameMemory};
pub(in crate::machine) use global_input::GlobalInputError;
pub(super) use host::call_host;
use jai_jir::{BinaryOp, CheckKind, CompareOp, ExecutableBodyKey};
use jai_memory::{ReferenceObservation, Representation};
use jai_semantic_model::TypeId;
pub use normalization::{ScalarRepresentation, ValueNormalizationAction};
pub(in crate::machine) use place::{ResolvedPlace, resolve};
pub(super) use slot_window::SlotWindow;
pub(super) use slots::put_foreign_slot;
use slots::{apply_moves, read_f32, read_f64, read_int, read_u64, write_int, write_u64};

use super::bytecode::Transfer;
use super::decode::{ArrayDataCount, ArraySource, CallTarget, Code, IndexBound, Kind, Op, Slot};
use super::memory::{self, Stack, StorageReference};
use super::{ForeignProcedureReference, Host, Image, Machine, Program, ReferenceInterpretation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OriginalValueRefusal {
    Missing,
    Memory,
    Layout,
    Extent,
}

pub(super) struct Frame {
    pub(super) code: Arc<Code>,
    /// The source-owned call site that entered this frame, retained across
    /// suspension for compiler stubs that consume it after resumption.
    call_origin: Option<std::sync::Arc<jai_base::SourceOrigin>>,
    pub(super) pc: u32,
    /// Start of this frame's slots in the value area.
    pub(super) base: usize,
    /// Address of this frame's stack block.
    stack: u64,
    /// Absent only for a proved-private empty frame charged on the local cursor.
    storage: Option<std::ops::Range<usize>>,
    private_memory: Option<FrameMemory>,
    /// Exact caller instruction retaining the result destinations.
    caller_pc: Option<u32>,
}

impl Frame {
    #[cfg(test)]
    pub(super) fn uses_local_stack_cursor(&self) -> bool {
        self.storage.is_none()
    }

    /// Fixed roots and binder regions only. Temporaries above this range
    /// remain in the full allocation list used for native visibility.
    fn active_storage<'a>(&self, stack: &'a Stack) -> &'a [StorageReference] {
        self.storage
            .clone()
            .map_or(&[], |range| &stack.allocations()[range])
    }

    fn return_slots(&self) -> Option<&[(Slot, u32)]> {
        match self
            .pc
            .checked_sub(1)
            .and_then(|pc| self.code.ops.get(pc as usize))
        {
            Some(Op::Return { values }) => Some(values),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunStop {
    Prepared,
    Executing,
    Waiting,
    Returned,
    Failed(Fault),
    Exited(i32),
    Retired,
}

/// Only the original execution can request a terminal typed read. Never
/// propagated to callees or callbacks via their shared executable product.
#[derive(Clone, Copy)]
pub(super) enum EntryMode {
    Raw,
    YieldWorkspace,
    Publish {
        usage: jai_jir::CtfeResultUse,
        yield_workspace: bool,
    },
}

/// Execution state owned by one Run, retained unchanged across waits.
pub(super) struct RunCore {
    /// Value provenance only; retaining this identity grants no execution.
    pub(super) type_origin: Arc<()>,
    pub(super) arguments: Vec<super::reference::AdmittedArgument>,
    local_default_backing: Vec<super::reference::AdmittedArgument>,
    /// Registers and decoded constants belong to this run, including while it
    /// is parked across a host effect or a native-call handoff.
    pub(super) registers: super::Registers,
    frame_arena: FrameArena,
    pub(super) values: slot_window::FrameSlots,
    pub(super) frames: Vec<Frame>,
    /// Shared across calls in this run. Preserve pointer provenance when displaced.
    published_context: Option<Representation<ReferenceInterpretation>>,
    pub(super) stack: Option<Stack>,
    pub(super) activation_identity: super::ActivationIdentity,
    pub(super) workspace_operation: u64,
    pub(super) compiler_message_wait: Option<jai_engine::CompilerMessageCursor>,
    pub(super) pending: Option<Pending>,
    pub(super) native_environment: Option<Box<jai_ffi::NativeEnvironment>>,
    native_custody: Option<super::foreign::NativeCustody>,
    publisher: Option<Box<super::native_resources::Publisher>>,
    native_resource_lease: Option<Arc<super::native_resources::NativeResourceLease>>,
    workspace_draft: Option<super::memory::CompilerDataDraft>,
    mode: EntryMode,
    workspace_wait: Option<(super::WorkspaceRequestIdentity, Box<WorkspaceService>)>,
    pub(super) code_wait: Option<Box<super::OwnedCodeReference>>,
    /// An interrupted place-resolution instruction whose budget charge is retained.
    pub(super) resume_instruction: Option<(usize, u32)>,
    pub(super) applied: Option<jai_comptime_protocol::HostReplySlot>,
    deferred: DeferredOutputs,
    arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
}

/// A run in progress, retaining its exact inputs, arguments, and job registers.
pub(super) struct Run {
    pub(super) custody: Option<std::sync::Weak<super::local::StorageCustody>>,
    pub(super) inputs: std::sync::Arc<super::ExecutableInputProduct>,
    pub(super) entry: ExecutableBodyKey,
    pub(super) stop: RunStop,
    pub(super) core: Option<Box<RunCore>>,
    /// The machine that started this run and owns its stack.
    pub(super) machine: u64,
    /// The immutable program whose decoded frames this continuation resumes.
    pub(super) program_incarnation: Option<jai_jir::JirProgramIncarnation>,
}

impl std::fmt::Debug for Run {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Run")
            .field("program", &self.inputs.incarnation())
            .field("stop", &self.stop)
            .field("arguments", &self.core().arguments.len())
            .field("frames", &self.core().frames.len())
            .field("waits_on_host", &self.core().pending.is_some())
            .finish()
    }
}

impl RunCore {
    // While executing, the Machine exposes the publishing run to callback
    // preparation. While suspended, only this run owns its ordinary claim.
    fn publishes_resources(&self) -> bool {
        matches!(self.mode, EntryMode::Publish { .. })
    }

    fn take_stack_dependencies(&mut self) -> Vec<memory::ReturnedStackIdentity> {
        std::mem::take(&mut self.arguments)
            .into_iter()
            .chain(std::mem::take(&mut self.local_default_backing))
            .flat_map(super::reference::AdmittedArgument::into_stack_dependencies)
            .collect()
    }
}

impl Run {
    pub(super) fn park_resources(&mut self, machine: &mut Machine) {
        if self.core().publishes_resources() && self.inputs.service_owner().is_none() {
            self.core_mut().native_resource_lease = machine
                .publication
                .take()
                .and_then(std::cell::OnceCell::into_inner);
        }
    }

    pub(super) fn take_resources(
        &mut self,
    ) -> Option<super::native_resources::PublicationResources> {
        if !self.core().publishes_resources() || self.inputs.service_owner().is_some() {
            return None;
        }
        Some(
            self.core_mut()
                .native_resource_lease
                .take()
                .map_or_else(Default::default, std::cell::OnceCell::from),
        )
    }

    fn unwind_temporaries(&mut self) {
        if let Some(stack) = &mut self.core_mut().stack {
            stack.unwind_temporaries();
        }
    }

    fn record_exit(&mut self, code: i32) {
        self.stop = RunStop::Exited(code);
        self.unwind_temporaries();
    }

    pub(super) fn detach_storage(
        &mut self,
        memory: &memory::Memory,
    ) -> Option<memory::ReturnedStackIdentity> {
        let stack = self.core_mut().stack.take()?;
        let dependencies = self.core_mut().take_stack_dependencies();
        Some(memory.retain_returned_stack(stack, dependencies))
    }
    pub(super) fn core(&self) -> &RunCore {
        self.core
            .as_deref()
            .expect("the run owns its state outside a native handoff")
    }

    pub(super) fn core_mut(&mut self) -> &mut RunCore {
        self.core
            .as_deref_mut()
            .expect("the run owns its state outside a native handoff")
    }

    #[cfg(test)]
    pub(super) fn inputs(&self) -> &std::sync::Arc<super::ExecutableInputProduct> {
        &self.inputs
    }

    pub fn host_reply_slot(&self) -> Option<jai_comptime_protocol::HostReplySlot> {
        match self.core().pending.as_ref()? {
            Pending::Site { completion, .. } | Pending::Deferred { completion, .. } => {
                Some(completion.clone())
            },
            Pending::Dependency { .. } | Pending::BinderInput(_) | Pending::GlobalInput { .. } => {
                None
            },
        }
    }

    #[cfg(test)]
    pub(super) fn argument_count(&self) -> usize {
        self.core().arguments.len()
    }

    #[cfg(test)]
    pub(super) fn root_effect_result_bytes(
        &self,
        site: usize,
        result: usize,
        size: usize,
    ) -> Option<Vec<u8>> {
        let frame = self.core().frames.first()?;
        let (slot, _) = *frame.code.effects.get(site)?.results.get(result)?;
        let start = frame.base.checked_add(slot as usize)?;
        self.core()
            .values
            .root()?
            .initialized_bytes(start..start.checked_add(size)?)
            .ok()
            .map(<[u8]>::to_vec)
    }

    #[cfg(test)]
    pub(super) fn stop(&self) -> &RunStop {
        &self.stop
    }

    #[cfg(test)]
    pub(super) fn frame_count(&self) -> usize {
        self.core().frames.len()
    }

    #[cfg(test)]
    pub(super) fn current_frame_pc(&self) -> Option<u32> {
        self.core().frames.last().map(|frame| frame.pc)
    }

    #[cfg(test)]
    pub(super) fn pending_site(&self) -> Option<(u32, u32, u32)> {
        match &self.core().pending {
            Some(Pending::Site {
                site, block, moves, ..
            }) => Some((*site, *block, *moves)),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn published_context(&self) -> u64 {
        let Some(value) = &self.core().published_context else {
            return 0;
        };
        let pointer = super::constants::DataPointerSlot::decode(value, 0).unwrap();
        assert!(pointer.address() == 0 || pointer.storage().is_some());
        pointer.address()
    }
}

pub(super) use crate::execution_policy::DeferredOutput;
mod replies;
use replies::*;
mod fault;
pub use fault::{
    CompilerReportAbort, ExecutionLimit, ExecutionSite, ExecutionTermination, Fault, FaultDetail,
    FaultKind, FaultSite, HostService, ProgramBehaviorKind,
};

#[derive(Default)]
struct DeferredOutputs {
    remaining: std::collections::VecDeque<DeferredOutput>,
    completion: DeferredCompletion,
}

#[derive(Default)]
enum DeferredCompletion {
    #[default]
    Continue,
    Fault(Fault),
    Exit(i32),
}

/// An effect handed to the host, waiting for its answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResumeRefusal {
    OwnerExpired {
        source: Option<jai_jir::SourceSpan>,
    },
    Busy,
    WrongMachine,
    WrongProgram,
    WrongBinderRead,
    WrongBinder,
    WrongInputType,
    WrongWaitKind,
    WrongReplyKind,
    ReplyEncoding {
        message: String,
        location: Option<jai_base::DiagnosticSourceSpan>,
    },
    ReplyUnavailable,
    UnknownOutcome,
    MalformedWait,
    Terminal,
    Retired,
}

pub(super) enum Pending {
    BinderInput(super::binder_inputs::InputWait),
    GlobalInput {
        wait: super::GlobalInputWaitDescriptor,
        frame: usize,
        pc: u32,
    },
    Dependency {
        name: String,
    },
    /// The effect at `site`, whose answer the program takes.
    Site {
        site: u32,
        block: u32,
        moves: u32,
        request: jai_comptime_protocol::HostEffectRequest,
        completion: jai_comptime_protocol::HostReplySlot,
    },
    /// Output a C callback produced, which the program was already answered
    /// for.
    Deferred {
        request: jai_comptime_protocol::HostEffectRequest,
        completion: jai_comptime_protocol::HostReplySlot,
        trace: Vec<ExecutionSite>,
    },
}

pub(super) fn check_abandon(machine: &Machine, run: &Run) -> Result<(), ResumeRefusal> {
    if run.machine != machine.identity {
        return Err(ResumeRefusal::WrongMachine);
    }
    if run.stop == RunStop::Retired {
        return Err(ResumeRefusal::Retired);
    }
    Ok(())
}

pub(super) fn check_resume(
    machine: &Machine,
    program: &dyn Program,
    run: &Run,
    action: super::ResumeActionRef<'_>,
) -> Result<(), ResumeRefusal> {
    if run.machine != machine.identity {
        return Err(ResumeRefusal::WrongMachine);
    }
    let same_program = match run.program_incarnation {
        Some(incarnation) => program.incarnation() == Some(incarnation),
        None => {
            program.incarnation().is_none()
                && program.execution_input_identity().as_ref() == Some(run.inputs.identity())
        },
    };
    if !same_program
        || program.source_owner() != run.inputs.source_owner()
        || program.compiler_service_owner() != run.inputs.compiler_service_owner()
    {
        return Err(ResumeRefusal::WrongProgram);
    }
    match &run.stop {
        RunStop::Waiting => {},
        RunStop::Failed(_) | RunStop::Returned | RunStop::Exited(_) => {
            return Err(ResumeRefusal::Terminal);
        },
        RunStop::Retired => return Err(ResumeRefusal::Retired),
        RunStop::Prepared | RunStop::Executing => {
            return Err(ResumeRefusal::WrongWaitKind);
        },
    }
    use super::ResumeActionRef as Action;
    match (&run.core().pending, action) {
        (Some(Pending::Dependency { .. }), Action::Dependency) => Ok(()),
        (Some(Pending::Dependency { .. }), _) | (None, _) => Err(ResumeRefusal::WrongWaitKind),
        (Some(Pending::BinderInput(_)), Action::BinderInput(reply)) => {
            super::binder_inputs::check_reply(machine, run, reply)
        },
        (Some(Pending::BinderInput(_)), _) => Err(ResumeRefusal::WrongWaitKind),
        (Some(Pending::GlobalInput { .. }), _) => Err(ResumeRefusal::WrongWaitKind),
        (Some(Pending::Deferred { .. }), Action::AwaitHostEffect) => Ok(()),
        (
            Some(Pending::Deferred {
                request,
                completion,
                ..
            }),
            Action::Answer(result),
        ) => {
            super::effects::reply_matches(request, result)
                .then_some(())
                .ok_or(ResumeRefusal::WrongReplyKind)?;
            check_empty_reply_slot(completion)
        },
        (Some(Pending::Deferred { request, .. }), Action::ValidateHostReply(result)) => {
            super::effects::reply_matches(request, result)
                .then_some(())
                .ok_or(ResumeRefusal::WrongReplyKind)
        },
        (
            Some(Pending::Deferred {
                request,
                completion,
                ..
            }),
            Action::ApplyCapturedReply(slot),
        ) => check_captured_reply(request, completion, slot),
        (Some(Pending::Deferred { .. }), Action::Dependency | Action::BinderInput(_)) => {
            Err(ResumeRefusal::WrongWaitKind)
        },
        (
            Some(Pending::Site {
                site,
                block,
                moves,
                request,
                completion,
                ..
            }),
            action,
        ) => {
            let frame = run
                .core()
                .frames
                .last()
                .ok_or(ResumeRefusal::MalformedWait)?;
            let effect = frame
                .code
                .effects
                .get(*site as usize)
                .ok_or(ResumeRefusal::MalformedWait)?;
            if frame.code.block_starts.get(*block as usize).is_none()
                || frame.code.moves.get(*moves as usize).is_none()
            {
                return Err(ResumeRefusal::MalformedWait);
            }
            match action {
                Action::Dependency | Action::BinderInput(_) => Err(ResumeRefusal::WrongWaitKind),
                Action::AwaitHostEffect => Ok(()),
                Action::ApplyCapturedReply(slot) => check_captured_reply(request, completion, slot),
                Action::Answer(result) => {
                    super::effects::reply_matches(&effect.request, result)
                        .then_some(())
                        .ok_or(ResumeRefusal::WrongReplyKind)?;
                    check_empty_reply_slot(completion)
                },
                Action::ValidateHostReply(result) => {
                    super::effects::reply_matches(&effect.request, result)
                        .then_some(())
                        .ok_or(ResumeRefusal::WrongReplyKind)
                },
            }
        },
    }
}

fn check_empty_reply_slot(
    slot: &jai_comptime_protocol::HostReplySlot,
) -> Result<(), ResumeRefusal> {
    let completion = slot
        .try_read()
        .map_err(|_| ResumeRefusal::ReplyUnavailable)?;
    match completion.as_ref() {
        None => Ok(()),
        Some(jai_comptime_protocol::HostCompletion::Unwound) => Err(ResumeRefusal::UnknownOutcome),
        Some(jai_comptime_protocol::HostCompletion::Returned(_)) => {
            Err(ResumeRefusal::ReplyUnavailable)
        },
    }
}

fn check_captured_reply(
    request: &jai_comptime_protocol::HostEffectRequest,
    pending_slot: &jai_comptime_protocol::HostReplySlot,
    supplied_slot: &jai_comptime_protocol::HostReplySlot,
) -> Result<(), ResumeRefusal> {
    if !pending_slot.same_slot(supplied_slot) {
        return Err(ResumeRefusal::WrongWaitKind);
    }
    let completion = supplied_slot
        .try_read()
        .map_err(|_| ResumeRefusal::ReplyUnavailable)?;
    match completion.as_ref() {
        None => Err(ResumeRefusal::ReplyUnavailable),
        Some(jai_comptime_protocol::HostCompletion::Unwound) => Err(ResumeRefusal::UnknownOutcome),
        Some(jai_comptime_protocol::HostCompletion::Returned(Err(_))) => Ok(()),
        Some(jai_comptime_protocol::HostCompletion::Returned(Ok(reply))) => {
            super::effects::reply_matches(request, reply)
                .then_some(())
                .ok_or(ResumeRefusal::WrongReplyKind)
        },
    }
}

fn same_host_request_kind(
    left: &jai_comptime_protocol::HostEffectRequest,
    right: &jai_comptime_protocol::HostEffectRequest,
) -> bool {
    match (left, right) {
        (
            jai_comptime_protocol::HostEffectRequest::CallForeignByName { .. },
            jai_comptime_protocol::HostEffectRequest::CallForeignByName { .. },
        )
        | (
            jai_comptime_protocol::HostEffectRequest::Output { .. },
            jai_comptime_protocol::HostEffectRequest::Output { .. },
        ) => true,
        (
            jai_comptime_protocol::HostEffectRequest::CompilerWorkspace { identity: left },
            jai_comptime_protocol::HostEffectRequest::CompilerWorkspace { identity: right },
        ) => left == right,
        _ => false,
    }
}

pub(super) type Outcome = super::world::Outcome<Run>;

enum Stop {
    Returned(Vec<Representation<ReferenceInterpretation>>),
    Workspace(Box<WorkspaceService>),
    Code(Box<super::OwnedCodeReference>),
    Suspended(String),
    BinderInput(super::binder_inputs::InputWait),
    GlobalInput {
        wait: super::GlobalInputWaitDescriptor,
        frame: usize,
        pc: u32,
    },
    Effect(Box<jai_comptime_protocol::HostEffectRequest>),
    Native {
        operation: super::foreign::NativeOperation,
        continuation: NativeContinuation,
    },
}

enum NativeContinuation {
    Continue,
    Branch { block: u32, moves: u32 },
    ResolveForeign { pc: u32, errno: i32 },
}

struct WorkspaceService {
    prepared: super::workspace::PreparedService,
    product: Arc<super::ExecutableInputProduct>,
    slots: std::ops::Range<usize>,
    results: Vec<super::workspace::Operand>,
    source: Option<jai_jir::SourceSpan>,
    origin: Option<Arc<jai_base::SourceOrigin>>,
    destroy: bool,
}

pub(super) enum SegmentStop {
    Returned(Vec<Representation<ReferenceInterpretation>>),
    Exited(i32),
    Suspended(String),
    BinderInput(super::BinderWaitDescriptor),
    GlobalInput(Box<super::GlobalInputWaitDescriptor>),
    Effect(Box<jai_comptime_protocol::HostEffectRequest>),
    Fault(Fault),
    Refused(ResumeRefusal),
}

pub(super) fn run(
    machine: &mut Machine,
    inputs: Rc<dyn super::ExecutionInputs>,
    entry: ExecutableBodyKey,
    arguments: Vec<super::ExecutionArgument>,
    budget: Option<&crate::VmExecutionBudget>,
    arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    mode: EntryMode,
) -> Result<Outcome, Fault> {
    validate_entry_arguments(machine, &*inputs, &entry, &arguments)?;
    let mut run = prepare_empty(machine, inputs, entry, arithmetic_overflow_check)?;
    admit_arguments(&machine.memory, &mut run, arguments);
    run.core_mut().mode = mode;
    run_prepared(machine, run, budget)
}

fn validate_entry_arguments(
    machine: &Machine,
    program: &dyn Program,
    entry: &ExecutableBodyKey,
    arguments: &[super::ExecutionArgument],
) -> Result<(), Fault> {
    let function = program
        .function(entry)
        .ok_or_else(|| Fault::new(format!("no executable body for {entry:?}")))?;
    let signature = function
        .signatures
        .get(&function.signature)
        .ok_or_else(|| Fault::new(format!("no executable header for {entry:?}")))?;
    let formal_count = signature.parameters.len() + usize::from(signature.has_context());
    if arguments.len() != formal_count {
        return Err(Fault::new(format!(
            "this entry takes {formal_count} argument(s), and was given {}",
            arguments.len()
        )));
    }
    if arguments
        .iter()
        .any(|argument| !argument.belongs_to(machine))
    {
        return Err(Fault::new(
            "an entry argument belongs to another execution world",
        ));
    }
    Ok(())
}

pub(super) fn admit_arguments(
    memory: &memory::Memory,
    run: &mut Run,
    arguments: Vec<super::ExecutionArgument>,
) {
    run.core_mut().arguments = arguments
        .iter()
        .map(|argument| argument.admit(memory))
        .collect();
}

fn run_prepared(
    machine: &mut Machine,
    mut run: Box<Run>,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<Outcome, Fault> {
    machine.record_instructions(0);
    let entry_id = machine.function_id_for_product(&run.inputs, &run.entry)?;
    if let Err(fault) = initialize_entry(machine, &mut run, entry_id, budget) {
        abandon(machine, *run);
        return Err(fault);
    }
    resume(machine, run, budget)
}

pub(super) fn prepare_empty(
    machine: &mut Machine,
    inputs: Rc<dyn super::ExecutionInputs>,
    entry: ExecutableBodyKey,
    arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
) -> Result<Box<Run>, Fault> {
    let services = Rc::clone(machine.creator_services()?);
    if inputs
        .function(&entry)
        .and_then(|function| function.signatures.get(&function.signature))
        .is_none()
    {
        return Err(Fault::new(format!("no executable body for {entry:?}")));
    }
    let activation_identity = inputs
        .activation_identity()
        .unwrap_or_else(super::ActivationIdentity::fresh);
    let product = inputs.executable_product(&entry);
    let run = prepare_product(
        machine,
        product,
        arithmetic_overflow_check,
        activation_identity,
    )?;
    services.install(&inputs);
    Ok(run)
}

pub(super) fn prepare_product(
    machine: &mut Machine,
    product: std::sync::Arc<super::ExecutableInputProduct>,
    arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    activation_identity: super::ActivationIdentity,
) -> Result<Box<Run>, Fault> {
    let native_resource_lease = product
        .service_owner()
        .map(|owner| {
            owner.native_resource_lease().map(Arc::new).ok_or_else(|| {
                Fault::new("the compile-time execution's native resources are retired")
            })
        })
        .transpose()?;
    prepare_product_with_native_resource_lease(
        machine,
        product,
        arithmetic_overflow_check,
        activation_identity,
        native_resource_lease,
    )
}

pub(super) fn prepare_product_with_native_resource_lease(
    machine: &mut Machine,
    product: std::sync::Arc<super::ExecutableInputProduct>,
    arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    activation_identity: super::ActivationIdentity,
    native_resource_lease: Option<Arc<super::native_resources::NativeResourceLease>>,
) -> Result<Box<Run>, Fault> {
    match (product.service_owner(), native_resource_lease.as_deref()) {
        (Some(owner), Some(lease)) if owner.owns_native_resource_lease(lease) => {},
        (None, None) => {},
        (None, Some(lease)) if lease.is_private_to(machine) => {},
        _ => {
            return Err(Fault::new(
                "the callback's native resource custody belongs to another execution owner",
            ));
        },
    }
    let entry = product.body().clone();
    let program_incarnation = product.incarnation();
    let values = slot_window::FrameSlots::default();
    let stack = machine.memory.take_stack()?;
    Ok(Box::new(Run {
        custody: None,
        inputs: product,
        entry,
        stop: RunStop::Prepared,
        core: Some(Box::new(RunCore {
            type_origin: Arc::new(()),
            arguments: Vec::new(),
            local_default_backing: Vec::new(),
            registers: super::Registers::default(),
            frame_arena: FrameArena::default(),
            values,
            frames: Vec::new(),
            published_context: None,
            stack: Some(stack),
            activation_identity,
            workspace_operation: 1,
            compiler_message_wait: None,
            pending: None,
            native_environment: None,
            native_custody: None,
            publisher: None,
            native_resource_lease,
            workspace_draft: None,
            mode: EntryMode::Raw,
            workspace_wait: None,
            code_wait: None,
            resume_instruction: None,
            applied: None,
            deferred: DeferredOutputs::default(),
            arithmetic_overflow_check,
        })),
        machine: machine.identity,
        program_incarnation,
    }))
}

pub(super) fn initialize_entry(
    machine: &mut Machine,
    run: &mut Run,
    entry_id: u32,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<(), Fault> {
    let code = machine.load(&mut run.core_mut().registers, entry_id)?;
    if code.key != run.entry {
        return Err(Fault::new(
            "the initialized entry does not match its prepared run",
        ));
    }
    let core = run.core_mut();
    if core.arguments.len() != code.parameters.len() {
        return Err(Fault::new(format!(
            "this entry takes {} argument(s), and was given {}",
            code.parameters.len(),
            core.arguments.len()
        )));
    }
    enter(
        machine,
        (&mut core.values, &mut core.frame_arena),
        &mut core.frames,
        core.stack.as_mut().expect("an entering run owns its stack"),
        code,
        None,
    )?;
    if let Some(budget) = budget {
        budget.record_frame();
    }
    for ((slot, kind), argument) in core.frames[0]
        .code
        .parameters
        .clone()
        .iter()
        .zip(&core.arguments)
    {
        let length = core.frames[0].code.slot_bytes as usize;
        core.values
            .window(0..length)?
            .put(*slot, *kind, argument.representation())?;
    }
    run.stop = RunStop::Executing;
    Ok(())
}

/// Continue `run` until it returns, suspends or faults.
pub(super) fn resume(
    machine: &mut Machine,
    mut run: Box<Run>,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<Outcome, Fault> {
    let stop = resume_borrowed(machine, &mut run, budget);
    consume_segment(machine, run, stop)
}

pub(super) fn consume_segment(
    machine: &mut Machine,
    mut run: Box<Run>,
    stop: SegmentStop,
) -> Result<Outcome, Fault> {
    machine.record_instructions(run.core().registers.instructions);
    match stop {
        SegmentStop::Returned(values) => {
            let result = match run.core().mode {
                EntryMode::Publish { usage, .. } => {
                    RawReturn::publish(values, machine, &mut run, usage)
                },
                _ => Ok(RawReturn::from_run(values, &mut run, machine)),
            };
            finish_native_resources(&mut run);
            result.map(Outcome::Returned)
        },
        SegmentStop::Exited(code) => {
            let activation = run.core().activation_identity;
            let operation = run.core().workspace_operation;
            abandon(machine, *run);
            Ok(Outcome::Exited {
                code,
                activation,
                operation,
            })
        },
        SegmentStop::Suspended(dependency) => Ok(Outcome::Suspended { dependency, run }),
        SegmentStop::BinderInput(wait) => Ok(Outcome::BinderInput { wait, run }),
        SegmentStop::GlobalInput(wait) => Ok(Outcome::GlobalInput { wait: *wait, run }),
        SegmentStop::Effect(request) => Ok(Outcome::Effect { request, run }),
        SegmentStop::Fault(fault) => {
            abandon(machine, *run);
            Err(fault)
        },
        SegmentStop::Refused(reason) => {
            abandon(machine, *run);
            Err(Fault::new(format!(
                "a borrowed VM segment was refused: {reason:?}"
            )))
        },
    }
}

pub(super) fn resume_borrowed(
    machine: &mut Machine,
    run: &mut Run,
    budget: Option<&crate::VmExecutionBudget>,
) -> SegmentStop {
    if run.machine != machine.identity {
        return SegmentStop::Refused(ResumeRefusal::WrongMachine);
    }
    let resume_dependency = match (&run.stop, &run.core().pending) {
        (RunStop::Executing, None) if !run.core().frames.is_empty() => false,
        (RunStop::Waiting, Some(Pending::Dependency { .. })) => {
            if let Err(reason) = check_resume(
                machine,
                run.inputs.as_ref(),
                run,
                super::ResumeActionRef::Dependency,
            ) {
                return SegmentStop::Refused(reason);
            }
            true
        },
        (
            RunStop::Waiting,
            Some(
                Pending::Site { .. }
                | Pending::Deferred { .. }
                | Pending::BinderInput(_)
                | Pending::GlobalInput { .. },
            ),
        ) => {
            return SegmentStop::Refused(ResumeRefusal::WrongWaitKind);
        },
        (RunStop::Waiting, None) => {
            return SegmentStop::Refused(ResumeRefusal::MalformedWait);
        },
        (RunStop::Executing, Some(_)) => {
            return SegmentStop::Refused(ResumeRefusal::MalformedWait);
        },
        (RunStop::Failed(_) | RunStop::Returned | RunStop::Exited(_), _) => {
            return SegmentStop::Refused(ResumeRefusal::Terminal);
        },
        (RunStop::Retired, _) => return SegmentStop::Refused(ResumeRefusal::Retired),
        (RunStop::Prepared, _) => return SegmentStop::Refused(ResumeRefusal::WrongWaitKind),
        (RunStop::Executing, None) => return SegmentStop::Refused(ResumeRefusal::MalformedWait),
    };
    if resume_dependency {
        run.core_mut().pending = None;
    }
    execute_segment(machine, run, budget)
}

pub(super) fn check_global_input_reply(
    run: &Run,
    reply: &super::GlobalInputReply,
) -> Result<(), ResumeRefusal> {
    if run.stop != RunStop::Waiting {
        return Err(ResumeRefusal::WrongWaitKind);
    }
    match &run.core().pending {
        Some(Pending::GlobalInput { wait, .. }) if *wait == reply.wait => Ok(()),
        _ => Err(ResumeRefusal::WrongWaitKind),
    }
}

fn execute_segment(
    machine: &mut Machine,
    run: &mut Run,
    budget: Option<&crate::VmExecutionBudget>,
) -> SegmentStop {
    run.stop = RunStop::Executing;
    let stop = loop {
        // Callback activation setup, global-input service and result retention
        // are compiler work, not part of the guest's native environment.
        if let Some(environment) = &run.core().native_environment {
            // Model admission and teardown that call libc and clobber errno.
            #[cfg(test)]
            if machine.callback_invocation.is_some() {
                jai_ffi::set_errno(111);
            }
            environment.resume_callback_errno();
        }
        let stop = execute_core(machine, &mut run.core, budget);
        if let Some(environment) = &mut run.core_mut().native_environment {
            environment.suspend_callback_errno();
            #[cfg(test)]
            if machine.callback_invocation.is_some() {
                jai_ffi::set_errno(222);
            }
        }
        let SegmentStop::GlobalInput(wait) = &stop else {
            break stop;
        };
        // Publish the real suspension before the service can answer. A refused
        // reply leaves the same wait available to the original continuation.
        run.stop = RunStop::Waiting;
        let product = Arc::clone(
            &run.core()
                .frames
                .last()
                .expect("waiting frame")
                .code
                .product,
        );
        match machine.query_global_input(&product, wait) {
            Ok(None) => break stop,
            Ok(Some(reply)) => {
                if let Err(stop) = apply_global_reply(machine, run, &reply) {
                    break stop;
                }
            },
            Err(fault) => break SegmentStop::Fault(fault),
        }
    };
    match &stop {
        SegmentStop::Returned(_) => run.stop = RunStop::Returned,
        SegmentStop::Exited(code) => run.record_exit(*code),
        SegmentStop::Suspended(_)
        | SegmentStop::BinderInput(_)
        | SegmentStop::GlobalInput(_)
        | SegmentStop::Effect(_) => run.stop = RunStop::Waiting,
        SegmentStop::Fault(fault) => return record_fault(run, fault.clone()),
        SegmentStop::Refused(_) => {},
    }
    // A terminal constant read is still part of the activation. It must
    // precede retirement even when reached by a resume after a native call.
    if matches!(&stop, SegmentStop::Exited(_) | SegmentStop::Fault(_))
        || (matches!(&stop, SegmentStop::Returned(_))
            && !matches!(run.core().mode, EntryMode::Publish { .. }))
    {
        finish_native_resources(run);
    }
    stop
}

pub(super) fn fault_with_trace(run: &Run, mut fault: Fault) -> Fault {
    fault_with_frames(&run.core().frames, &mut fault);
    fault
}

fn fault_with_frames(frames: &[Frame], fault: &mut Fault) {
    let run_trace = trace_frames(frames);
    // At first capture the innermost active site is the only candidate. A
    // nested trace or a pre-existing loose source anchor is not permission
    // to choose any of the enclosing frames.
    if fault.trace.is_empty() && fault.source_span.is_none() {
        fault.capture_halt(run_trace.last());
    }
    let already_projected = run_trace.len() <= fault.trace.len()
        && run_trace
            .iter()
            .zip(&fault.trace)
            .all(|(frame, existing)| frame == existing);
    if !already_projected {
        let mut combined = run_trace;
        combined.append(&mut fault.trace);
        fault.trace = combined;
    }
}

pub(super) fn record_fault(run: &mut Run, fault: Fault) -> SegmentStop {
    let fault = fault_with_trace(run, fault);
    run.stop = RunStop::Failed(fault.clone());
    run.unwind_temporaries();
    finish_native_resources(run);
    // A resumed segment may return a fault already projected with this run's frames.
    SegmentStop::Fault(fault)
}

/// The body and source-backed JIR site each frame of `run` is at, outermost first.
pub(super) fn trace(run: &Run) -> Vec<ExecutionSite> {
    trace_frames(&run.core().frames)
}

/// Capture source sites while their frames still belong to the active call.
pub(super) fn trace_frames(frames: &[Frame]) -> Vec<ExecutionSite> {
    frames.iter().map(trace_site).collect()
}

impl Machine {
    pub(super) fn warn(&mut self, frame: &Frame, message: String) {
        let location = trace_site(frame).diagnostic_source();
        // A loop may wrap on every iteration. Keep the first example per site.
        if !self.warnings.iter().any(|(site, _)| site == &location) {
            self.warnings.push((location, message));
        }
    }
}

pub(super) fn trace_site(frame: &Frame) -> ExecutionSite {
    let index = frame.pc.saturating_sub(1) as usize;
    let site = frame.code.sources.get(index).copied();
    ExecutionSite {
        product: std::sync::Arc::clone(&frame.code.product),
        body: frame.code.key.clone(),
        site,
    }
}

fn current_source_location(core: &RunCore) -> Option<jai_base::DiagnosticSourceSpan> {
    let site = trace_site(core.frames.last()?);
    let function = site.function()?;
    match site.site()? {
        FaultSite::Instruction(instruction) => function
            .instruction_metadata(instruction)
            .runtime_source
            .as_ref()
            .map(jai_base::RuntimeSourceSite::span),
        FaultSite::Terminator(block) => function
            .blocks
            .get(block.0 as usize)
            .and_then(|block| block.terminator_metadata().runtime_source.as_ref())
            .map(jai_base::RuntimeSourceSite::span),
    }
}

fn workspace_operation_fault(
    frames: &[Frame],
    mut fault: Fault,
    source: Option<jai_jir::SourceSpan>,
) -> Fault {
    // This operation still owns its executing frame, independently of any
    // loose anchor in the provider's error. A nested failure keeps custody.
    if fault.trace.is_empty() {
        fault.capture_halt(trace_frames(frames).last());
    }
    fault.at_source(source)
}

/// Legacy answer ingress captures the value in the Run's reserved cell before
/// using the shared application path.
pub(super) fn resume_effect(
    machine: &mut Machine,
    mut run: Box<Run>,
    result: jai_comptime_protocol::HostEffectResult,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<Outcome, Fault> {
    let stop = resume_effect_borrowed(machine, &mut run, result, budget);
    consume_segment(machine, run, stop)
}

fn resume_effect_borrowed(
    machine: &mut Machine,
    run: &mut Run,
    result: jai_comptime_protocol::HostEffectResult,
    budget: Option<&crate::VmExecutionBudget>,
) -> SegmentStop {
    if let Err(reason) = check_resume(
        machine,
        run.inputs.as_ref(),
        run,
        super::ResumeActionRef::Answer(&result),
    ) {
        return SegmentStop::Refused(reason);
    }
    let Some(slot) = run.host_reply_slot() else {
        return SegmentStop::Refused(ResumeRefusal::WrongWaitKind);
    };
    {
        let mut completion = match slot.try_write() {
            Ok(completion) => completion,
            Err(_) => return SegmentStop::Refused(ResumeRefusal::ReplyUnavailable),
        };
        if completion.is_some() {
            return SegmentStop::Refused(ResumeRefusal::ReplyUnavailable);
        }
        *completion = Some(jai_comptime_protocol::HostCompletion::Returned(Ok(result)));
    }
    resume_captured_reply_borrowed(machine, run, &slot, budget)
}

pub(super) fn resume_global_input_borrowed(
    machine: &mut Machine,
    run: &mut Run,
    reply: &super::GlobalInputReply,
    budget: Option<&crate::VmExecutionBudget>,
) -> SegmentStop {
    match apply_global_reply(machine, run, reply) {
        Ok(()) => execute_segment(machine, run, budget),
        Err(SegmentStop::Fault(fault)) => record_fault(run, fault),
        Err(stop) => stop,
    }
}

/// Apply the reply to the pending instruction without re-entering its prefix.
fn apply_global_reply(
    machine: &mut Machine,
    run: &mut Run,
    reply: &super::GlobalInputReply,
) -> Result<(), SegmentStop> {
    if run.machine != machine.identity {
        return Err(SegmentStop::Refused(ResumeRefusal::WrongMachine));
    }
    if let Err(reason) = check_global_input_reply(run, reply) {
        return Err(SegmentStop::Refused(reason));
    }
    let (frame_index, pc, wait) = match run.core().pending.as_ref() {
        Some(Pending::GlobalInput { wait, frame, pc }) => (*frame, *pc, wait.clone()),
        _ => return Err(SegmentStop::Refused(ResumeRefusal::WrongWaitKind)),
    };
    let code = match run.core().frames.get(frame_index) {
        Some(frame) => Arc::clone(&frame.code),
        None => return Err(SegmentStop::Refused(ResumeRefusal::MalformedWait)),
    };
    match machine.apply_global_input(&code.product, &wait, &mut run.core_mut().registers) {
        Ok(()) => {},
        Err(GlobalInputError::Refused(reason)) => return Err(SegmentStop::Refused(reason)),
        Err(GlobalInputError::Fault(fault)) => return Err(SegmentStop::Fault(fault)),
    }
    let core = run.core_mut();
    let Some(frame) = core.frames.get_mut(frame_index) else {
        return Err(SegmentStop::Refused(ResumeRefusal::MalformedWait));
    };
    frame.pc = pc;
    core.resume_instruction = Some((frame_index, pc));
    core.pending = None;
    run.stop = RunStop::Executing;

    Ok(())
}

pub(super) fn resume_captured_reply_borrowed(
    machine: &mut Machine,
    run: &mut Run,
    slot: &jai_comptime_protocol::HostReplySlot,
    budget: Option<&crate::VmExecutionBudget>,
) -> SegmentStop {
    if let Err(reason) = check_resume(
        machine,
        run.inputs.as_ref(),
        run,
        super::ResumeActionRef::ApplyCapturedReply(slot),
    ) {
        return SegmentStop::Refused(reason);
    }
    let previous_stop = run.stop.clone();
    run.stop = RunStop::Executing;
    let stop = apply_captured_reply(machine, &mut run.core, slot, budget);
    match &stop {
        SegmentStop::Returned(_) => run.stop = RunStop::Returned,
        SegmentStop::Exited(code) => run.record_exit(*code),
        SegmentStop::Suspended(_)
        | SegmentStop::BinderInput(_)
        | SegmentStop::GlobalInput(_)
        | SegmentStop::Effect(_) => run.stop = RunStop::Waiting,
        SegmentStop::Fault(fault) => return record_fault(run, fault.clone()),
        SegmentStop::Refused(_) => run.stop = previous_stop,
    }
    stop
}

pub(super) const WORKSPACE_WAIT: &str = "compiler workspace operation";

fn park_workspace(
    core: &mut RunCore,
    program: &dyn Program,
    service: Box<WorkspaceService>,
) -> SegmentStop {
    let identity = match super::workspace::workspace_request_identity(
        program,
        core.activation_identity,
        &mut core.workspace_operation,
        service.source,
        service.origin.as_deref(),
    ) {
        Ok(identity) => identity,
        Err(fault) => {
            return SegmentStop::Fault(workspace_operation_fault(
                &core.frames,
                fault,
                service.source,
            ));
        },
    };
    core.applied = None;
    core.workspace_wait = Some((identity, service));
    SegmentStop::Suspended(WORKSPACE_WAIT.into())
}

pub(super) fn workspace_request(
    run: &Run,
) -> Option<(&super::WorkspaceRequestIdentity, &super::WorkspaceOperation)> {
    let (identity, service) = run.core().workspace_wait.as_ref()?;
    Some((identity, &service.prepared.operation))
}

/// Finish just the parked instruction. The frame PC already points past it;
/// neither prior effects nor the instruction budget charge are replayed.
pub(super) fn resume_code(
    machine: &mut Machine,
    mut run: Box<Run>,
    descriptors: super::NodeDescriptors,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<Outcome, Fault> {
    let core = run.core_mut();
    let reference = core.code_wait.take().expect("authenticated Code wait");
    let frame = core.frames.last().expect("parked Code frame");
    let Op::Code { results, .. } = &frame.code.ops[(frame.pc - 1) as usize] else {
        unreachable!("Code wait is parked at compiler_get_nodes")
    };
    let complete = core
        .values
        .window(frame.base..frame.base + frame.code.slot_bytes as usize)
        .and_then(|mut slots| {
            machine.complete_code_read(
                &frame.code.product,
                &mut core.registers,
                *reference,
                descriptors,
                &mut slots,
                results,
            )
        });
    let stop = match complete {
        Ok(()) => execute_segment(machine, &mut run, budget),
        Err(fault) => record_fault(&mut run, fault),
    };
    consume_segment(machine, run, stop)
}

pub(super) fn resume_workspace(
    machine: &mut Machine,
    mut run: Box<Run>,
    reply: super::CleanWorkspaceReply,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<Outcome, Fault> {
    let core = run.core_mut();
    let (_, mut service) = core
        .workspace_wait
        .take()
        .expect("authenticated workspace wait");
    if let Some(publication) = service.prepared.publication.take() {
        let stop = match reply {
            super::CleanWorkspaceReply::Unit => {
                service.prepared.operation = publication;
                match machine.execution_services(&service.product) {
                    Ok(inputs) => park_workspace(core, inputs.as_ref(), service),
                    Err(fault) => SegmentStop::Fault(fault),
                }
            },
            other => {
                let fault = match other {
                    super::CleanWorkspaceReply::Fault(message) => Fault::compiler_input(message),
                    _ => Fault::new("compiler-data custody returned an unexpected reply"),
                };
                SegmentStop::Fault(workspace_operation_fault(
                    &core.frames,
                    fault,
                    service.source,
                ))
            },
        };
        return consume_segment(machine, run, stop);
    }
    let WorkspaceService {
        prepared,
        product,
        slots,
        results,
        source,
        destroy,
        origin: _,
    } = *service;
    let completion = (|| {
        let inputs = machine.execution_services(&product)?;
        let mut slots = core.values.window(slots)?;
        machine.complete_clean_workspace_op(
            &mut core.registers,
            &product,
            inputs.as_ref(),
            prepared.reply,
            reply,
            &mut slots,
            &results,
            destroy,
        )
    })();
    drop(prepared.draft);
    let stop = match completion {
        Ok(()) => execute_segment(machine, &mut run, budget),
        Err(fault) => {
            let fault = workspace_operation_fault(&core.frames, fault, source);
            record_fault(&mut run, fault)
        },
    };
    consume_segment(machine, run, stop)
}

fn execute_core(
    machine: &mut Machine,
    core_slot: &mut Option<Box<RunCore>>,
    budget: Option<&crate::VmExecutionBudget>,
) -> SegmentStop {
    loop {
        let core = core_slot
            .as_deref_mut()
            .expect("the interpreter owns its run state");
        let stop = if let Some((count, ns)) = machine.foreground_timing {
            // Do not separately charge a reentrant slice inside this interval.
            machine.foreground_timing = None;
            let start = std::time::Instant::now();
            let stop = execute(machine, core, budget);
            machine.foreground_timing = Some((count + 1, ns + start.elapsed().as_nanos()));
            stop
        } else {
            execute(machine, core, budget)
        };
        match stop {
            Ok(Stop::Code(reference)) => {
                let core = core_slot
                    .as_deref_mut()
                    .expect("Code query owns the active run");
                core.applied = None;
                core.code_wait = Some(reference);
                return SegmentStop::Suspended("compiler_get_nodes procedure header".into());
            },
            Ok(Stop::Workspace(service)) => {
                let inputs = match machine.local_execution_services(&service.product) {
                    Ok(inputs) => inputs,
                    Err(fault) => {
                        return SegmentStop::Fault(fault);
                    },
                };
                let product = service.product.clone();
                let program: &dyn Program = inputs
                    .as_deref()
                    .map(|inputs| inputs as &dyn Program)
                    .unwrap_or(product.as_ref());
                let core = core_slot
                    .as_deref_mut()
                    .expect("workspace uses the active run");
                if matches!(
                    core.mode,
                    EntryMode::YieldWorkspace
                        | EntryMode::Publish {
                            yield_workspace: true,
                            ..
                        }
                ) {
                    return park_workspace(core, program, service);
                }
                let super::workspace::PreparedService {
                    operation,
                    publication,
                    reply: completion,
                    draft,
                } = service.prepared;
                let mut core = core_slot.take().expect("a service publishes its run state");
                core.workspace_draft = draft;
                let activation = core.activation_identity;
                let mut sequence = core.workspace_operation;
                let mut applied = core.applied.clone();
                let mut compiler_message_wait = core.compiler_message_wait.clone();
                let parked = machine.local.next_parked_run.get();
                machine.local.next_parked_run.set(
                    parked
                        .checked_add(1)
                        .expect("parked run identities are never reused"),
                );
                let previous = machine.local.parked_runs.borrow_mut().insert(parked, core);
                debug_assert!(previous.is_none(), "parked runs have unique identities");
                let returned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut serve = |operation| {
                        super::workspace::serve_workspace_operation(
                            program,
                            activation,
                            &mut sequence,
                            &mut applied,
                            compiler_message_wait.clone(),
                            service.source,
                            service.origin.as_deref(),
                            operation,
                            machine.entered_execution(),
                        )
                    };
                    let reply = serve(operation)?;
                    if let Some(publication) = publication {
                        if !matches!(reply, super::WorkspaceReply::Unit) {
                            return Err(Fault::new(
                                "compiler-data custody returned an unexpected reply",
                            ));
                        }
                        serve(publication)
                    } else {
                        Ok(reply)
                    }
                }));
                let mut core = machine
                    .local
                    .parked_runs
                    .borrow_mut()
                    .remove(&parked)
                    .expect("a returning service restores its run state");
                core.workspace_operation = sequence;
                core.applied = applied;
                drop(core.workspace_draft.take());
                *core_slot = Some(core);
                let reply = match returned {
                    Ok(Ok(reply)) => reply,
                    Ok(Err(fault)) => {
                        let core = core_slot
                            .as_deref()
                            .expect("the service returned its run state");
                        return SegmentStop::Fault(workspace_operation_fault(
                            &core.frames,
                            fault,
                            service.source,
                        ));
                    },
                    Err(panic) => std::panic::resume_unwind(panic),
                };
                let core = core_slot
                    .as_deref_mut()
                    .expect("the service returned its run");
                let completion = core
                    .values
                    .window(service.slots.clone())
                    .and_then(|mut slots| {
                        machine.complete_workspace_op(
                            &service.product.image(),
                            program,
                            completion,
                            reply,
                            &mut slots,
                            &service.results,
                            service.destroy,
                            &mut compiler_message_wait,
                        )
                    });
                if let Err(fault) = completion {
                    return SegmentStop::Fault(workspace_operation_fault(
                        &core.frames,
                        fault,
                        service.source,
                    ));
                }
                core.compiler_message_wait = compiler_message_wait;
                core.applied = None;
            },
            Ok(Stop::Native {
                operation,
                continuation,
            }) => {
                if let super::foreign::NativeOperation::Complete(Err(fault)) = &operation
                    && let FaultKind::GlobalInputRequired(wait) = &fault.kind
                {
                    let core = core_slot
                        .as_deref_mut()
                        .expect("unentered native preparation retains its run");
                    return park_global_instruction(core, (**wait).clone());
                }
                if let super::foreign::NativeOperation::Complete(Err(fault)) = &operation
                    && let FaultKind::ReflectionRequired(source) = fault.kind
                {
                    let core = core_slot
                        .as_deref_mut()
                        .expect("unentered native preparation retains its run");
                    if let Err(fault) = join_reflection_instruction(machine, core, source) {
                        return SegmentStop::Fault(fault);
                    }
                    continue;
                }
                let mut core = core_slot
                    .take()
                    .expect("a native call publishes its run state");
                // Source-owned loader constructors and resolvers
                // inherit and return this activation's native environment.
                let fp = (!matches!(operation, super::foreign::NativeOperation::Complete(_))).then(
                    || {
                        std::ptr::NonNull::from(
                            core.native_environment
                                .get_or_insert_with(|| {
                                    Box::new(jai_ffi::NativeEnvironment::ordinary())
                                })
                                .as_ref(),
                        )
                    },
                );
                let overflow = core.arithmetic_overflow_check;
                let native_run = machine.local.next_parked_run.get();
                machine.local.next_parked_run.set(
                    native_run
                        .checked_add(1)
                        .expect("native suspension identities are never reused"),
                );
                let previous = machine
                    .local
                    .parked_runs
                    .borrow_mut()
                    .insert(native_run, core);
                debug_assert!(
                    previous.is_none(),
                    "native suspensions have unique identities"
                );
                let mut callback_instructions = 0;
                let completion = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    // SAFETY: the parked core retains this non-Sync cell;
                    // callbacks cannot retire the enclosing native activation.
                    let fp = fp.map(|fp| unsafe { fp.as_ref() });
                    machine.invoke_native_operation(
                        operation,
                        &mut callback_instructions,
                        budget,
                        overflow,
                        fp,
                    )
                }));
                *core_slot = Some(
                    machine
                        .local
                        .parked_runs
                        .borrow_mut()
                        .remove(&native_run)
                        .expect("a returning native call restores its run state"),
                );
                let core = core_slot
                    .as_deref_mut()
                    .expect("the native call returned its run state");
                core.registers.instructions = core
                    .registers
                    .instructions
                    .saturating_add(callback_instructions);
                let custody = core.native_custody.take();
                let completion = match completion {
                    Ok(completion) => completion,
                    Err(panic) => std::panic::resume_unwind(panic),
                };
                let completed = complete_native(machine, core, completion, continuation);
                drop(custody);
                match completed {
                    Ok(Some(stop)) => return stop,
                    Ok(None) => {},
                    Err(fault) => return SegmentStop::Fault(fault),
                }
            },
            Ok(Stop::Returned(values)) => return SegmentStop::Returned(values),
            Ok(Stop::Suspended(dependency)) => {
                core_slot
                    .as_deref_mut()
                    .expect("a suspended run owns its state")
                    .pending = Some(Pending::Dependency {
                    name: dependency.clone(),
                });
                return SegmentStop::Suspended(dependency);
            },
            Ok(Stop::BinderInput(wait)) => {
                let descriptor = wait.descriptor.clone();
                core_slot
                    .as_deref_mut()
                    .expect("a waiting run owns its state")
                    .pending = Some(Pending::BinderInput(wait));
                return SegmentStop::BinderInput(descriptor);
            },
            Ok(Stop::GlobalInput { wait, frame, pc }) => {
                core_slot
                    .as_deref_mut()
                    .expect("a waiting run owns its state")
                    .pending = Some(Pending::GlobalInput {
                    wait: wait.clone(),
                    frame,
                    pc,
                });
                return SegmentStop::GlobalInput(Box::new(wait));
            },
            Ok(Stop::Effect(request)) => return SegmentStop::Effect(request),
            Err(fault) => {
                if let FaultKind::GlobalInputRequired(wait) = &fault.kind {
                    let core = core_slot
                        .as_deref_mut()
                        .expect("a global publication wait retains its execution state");
                    return park_global_instruction(core, (**wait).clone());
                }
                if let FaultKind::ReflectionRequired(source) = fault.kind {
                    let core = core_slot
                        .as_deref_mut()
                        .expect("a reflection wait retains its execution state");
                    if let Err(fault) = join_reflection_instruction(machine, core, source) {
                        return SegmentStop::Fault(fault);
                    }
                } else {
                    return SegmentStop::Fault(fault);
                }
            },
        }
    }
}

/// Park only an uncommitted read, store or native preparation. Its operands
/// remain resident; the original global reply retries this instruction.
fn park_global_instruction(
    core: &mut RunCore,
    mut wait: super::GlobalInputWaitDescriptor,
) -> SegmentStop {
    let frame_index = core.frames.len() - 1;
    let frame = &core.frames[frame_index];
    let pc = frame.pc - 1;
    if wait.source.is_none() {
        wait.source = frame
            .code
            .sources
            .get(pc as usize)
            .and_then(|site| site.instruction())
            .and_then(|id| {
                frame
                    .code
                    .product
                    .function_for(&frame.code.key)?
                    .instruction_metadata(id)
                    .source
            });
    }
    core.pending = Some(Pending::GlobalInput {
        wait: wait.clone(),
        frame: frame_index,
        pc,
    });
    SegmentStop::GlobalInput(Box::new(wait))
}

/// Only uncommitted representation preparation/read operations enter here.
/// In particular, a completed C call is never restarted by this path.
fn join_reflection_instruction(
    machine: &mut Machine,
    core: &mut RunCore,
    source: jai_semantic_model::TypeInfoSource,
) -> Result<(), Fault> {
    let frame_index = core.frames.len() - 1;
    let frame = &core.frames[frame_index];
    let pc = frame.pc - 1;
    let product = Arc::clone(&frame.code.product);
    machine.require_type_reflection(&product, source)?;
    core.frames[frame_index].pc = pc;
    core.resume_instruction = Some((frame_index, pc));
    Ok(())
}

fn next_deferred_output(
    pending: &mut Option<Pending>,
    deferred: &mut DeferredOutputs,
) -> Option<Box<jai_comptime_protocol::HostEffectRequest>> {
    let output = deferred.remaining.pop_front()?;
    *pending = Some(Pending::Deferred {
        request: output.request.clone(),
        completion: jai_comptime_protocol::HostReplySlot::new(),
        trace: output.trace,
    });
    Some(Box::new(output.request))
}

fn native_stop(
    prepared: Result<super::foreign::NativePreparation, Fault>,
    native_custody: &mut Option<super::foreign::NativeCustody>,
    action: super::binder_inputs::InputAction,
    branch: Option<(u32, u32)>,
) -> Stop {
    let operation = match prepared {
        Ok(super::foreign::NativePreparation::Call {
            invocation,
            custody,
        }) => {
            debug_assert!(native_custody.is_none());
            *native_custody = Some(custody);
            super::foreign::NativeOperation::Call(invocation)
        },
        Ok(super::foreign::NativePreparation::Exit(code)) => {
            super::foreign::NativeOperation::Complete(Ok(super::foreign::NativeCompletion {
                value: super::foreign::NativeValue::Call(Ok(None)),
                trap: Some(super::callback::Trap::Exit(code)),
                deferred: std::collections::VecDeque::new(),
            }))
        },
        Ok(super::foreign::NativePreparation::BinderInput(demand)) => {
            return Stop::BinderInput(super::binder_inputs::park(demand, action));
        },
        Err(fault) => super::foreign::NativeOperation::Complete(Err(fault)),
    };
    Stop::Native {
        operation,
        continuation: match branch {
            Some((block, moves)) => NativeContinuation::Branch { block, moves },
            None => NativeContinuation::Continue,
        },
    }
}

fn complete_native(
    machine: &mut Machine,
    core: &mut RunCore,
    completion: Result<super::foreign::NativeCompletion, Fault>,
    continuation: NativeContinuation,
) -> Result<Option<SegmentStop>, Fault> {
    let completion = completion?;
    let result = (|| {
        let output = machine.complete_native_value(completion.value)?;
        let frame_index = core.frames.len() - 1;
        let frame = core.frames.last_mut().expect("a native call has a caller");
        let slots = &mut core
            .values
            .window(frame.base..frame.base + frame.code.slot_bytes as usize)?;
        put_native_output(machine, &frame.code.product.image(), slots, output)?;
        if completion.trap.is_none() {
            match continuation {
                NativeContinuation::Continue => {},
                NativeContinuation::Branch { block, moves } => {
                    apply_moves(slots, &frame.code.moves[moves as usize])?;
                    frame.pc = frame.code.block_starts[block as usize];
                },
                NativeContinuation::ResolveForeign { pc, errno } => {
                    // Loading and resolving are VM preparation, even when taking
                    // an address. Only an actual call publishes the callee's errno.
                    jai_ffi::set_errno(errno);
                    frame.pc = pc;
                    core.resume_instruction = Some((frame_index, pc));
                },
            }
        }
        Ok(None)
    })();
    let result = match completion.trap {
        Some(super::callback::Trap::Fault(fault)) => Err(fault),
        Some(super::callback::Trap::Exit(code)) => Ok(Some(code)),
        Some(super::callback::Trap::Panic(payload)) => std::panic::resume_unwind(payload),
        None => result,
    };
    let outputs = completion.deferred;
    if !outputs.is_empty() {
        core.deferred.remaining.extend(outputs);
        core.deferred.completion = match result {
            Ok(Some(code)) => DeferredCompletion::Exit(code),
            Ok(None) => DeferredCompletion::Continue,
            Err(fault) => DeferredCompletion::Fault(fault),
        };
        return Ok(Some(SegmentStop::Effect(
            next_deferred_output(&mut core.pending, &mut core.deferred)
                .expect("deferred outputs are nonempty"),
        )));
    }
    match result {
        Ok(Some(code)) => Ok(Some(SegmentStop::Exited(code))),
        Ok(None) => Ok(None),
        Err(fault) => Err(fault),
    }
}

pub(super) fn abandon(machine: &mut Machine, mut run: Run) {
    finish_native_resources(&mut run);
    run.stop = RunStop::Retired;
    if let Some(stack) = run.core_mut().stack.take() {
        machine.memory.return_stack(stack);
    }
}

pub(super) fn finish_native_resources(run: &mut Run) {
    run.core_mut().publisher = None;
    let owns_scope = run
        .inputs
        .service_owner()
        .is_some_and(|owner| owner.identity() == run.core().activation_identity);
    if let Some(lease) = run.core_mut().native_resource_lease.take() {
        if owns_scope {
            lease.request_retirement();
        }
        drop(lease);
    }
}

enum CallMode {
    Decoded,
    Direct { pointers: bool },
}

struct CallEntry {
    pc: u32,
    origin: Option<Arc<jai_base::SourceOrigin>>,
    mode: CallMode,
}

fn enter(
    machine: &mut Machine,
    (values, frame_arena): (&mut slot_window::FrameSlots, &mut FrameArena),
    frames: &mut Vec<Frame>,
    stack: &mut Stack,
    code: Arc<Code>,
    call: Option<CallEntry>,
) -> Result<(), Fault> {
    // Every call retains interpreter state independent of the guest stack,
    // even when the frame has no locals. Bound both resources separately.
    const MAX_CALL_DEPTH: usize = 131_072;
    if frames.len() >= MAX_CALL_DEPTH {
        return Err(Fault::new("compile-time stack overflow"));
    }
    let slots_materialized = !matches!(
        call.as_ref().map(|call| &call.mode),
        Some(CallMode::Direct { pointers: false })
    );
    let base = values.enter(code.slot_bytes as usize, slots_materialized)?;
    let private = code.private_frame;
    let local_start = if matches!(
        call.as_ref().map(|call| &call.mode),
        Some(CallMode::Direct { .. })
    ) && private
        && code.frame_bytes == 0
    {
        debug_assert!(code.region_layouts.is_empty());
        stack.try_push_empty_private(code.frame_align)?
    } else {
        None
    };
    let (start, storage) = if let Some(start) = local_start {
        (start, None)
    } else {
        let first = stack.allocations().len();
        let start = if private {
            machine
                .memory
                .reserve_private_frame(stack, code.frame_bytes, code.frame_align)?
        } else {
            machine.memory.push_mixed_frame(
                stack,
                code.frame_bytes,
                code.shared_bytes,
                &code.allocations,
                code.frame_align,
            )?
        };
        (start, Some(first))
    };
    let private_memory = (private || code.private_bytes != 0)
        .then(|| FrameMemory::new(frame_arena, code.private_bytes))
        .transpose()?;
    for region in &code.region_layouts {
        machine
            .memory
            .push_stack_region(stack, region.size, region.alignment)?;
    }
    frames.push(Frame {
        code,
        caller_pc: call.as_ref().map(|call| call.pc),
        call_origin: call.and_then(|call| call.origin),
        pc: 0,
        base,
        stack: start,
        storage: storage.map(|first| first..stack.allocations().len()),
        private_memory,
    });
    Ok(())
}

fn caller_results(code: &Code, pc: u32) -> &[(Slot, Kind)] {
    let Op::Call { results, .. } = &code.ops[pc as usize] else {
        unreachable!("callee retains its exact call instruction")
    };
    results
}

fn retire_frame(
    frame: Frame,
    frame_index: usize,
    run_stack: &mut Stack,
    frame_arena: &mut FrameArena,
    values: &mut slot_window::FrameSlots,
) -> Result<(), Fault> {
    if let Some(storage) = frame.storage {
        run_stack.pop_frame(&run_stack.allocations()[storage.start].clone())?;
    } else {
        run_stack.pop_empty_private(frame.stack, frame_index);
    }
    if let Some(private) = frame.private_memory {
        frame_arena.retire(private);
    }
    values.leave(frame.code.slot_bytes as usize);
    Ok(())
}

/// Count dispatch attempts, including terminal budget refusals. The PC
/// points past the attempted operation when tracing, even across a jump.
pub(super) fn charge_instruction(
    pc: &mut u32,
    instructions: &mut u64,
    admission: Option<Result<(), crate::VmExecutionBudgetError>>,
) -> Result<(), Fault> {
    *instructions += 1;
    *pc += 1;
    if let Some(result) = admission {
        result.map_err(Fault::execution_budget)?;
    }
    Ok(())
}

// JIR pointer operations are the audited guest-memory boundary. Raw provider
// access is unsafe when the carried pointer is outside the VM arena.
fn execute(
    machine: &mut Machine,
    core: &mut RunCore,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<Stop, Fault> {
    // Never let an observation survive an interruption, including a lazy
    // input wait, native dispatch, workspace service, or fault.
    let mut observations = memory::ObservationSegment::default();
    let RunCore {
        type_origin,
        arguments: _,
        local_default_backing,
        registers,
        frame_arena,
        values,
        frames,
        published_context,
        stack: run_stack,
        activation_identity,
        workspace_operation,
        compiler_message_wait: _,
        pending,
        native_environment,
        native_custody,
        publisher,
        native_resource_lease,
        workspace_draft: _,
        mode: _,
        workspace_wait: _,
        code_wait: _,
        resume_instruction,
        applied,
        deferred: _,
        arithmetic_overflow_check,
    } = core;
    let run_stack = run_stack.as_mut().expect("an executing run owns its stack");
    // Decoded operations and direct transfers poll individually, not in batches.
    let charge = |pc: &mut u32, instructions: &mut u64| {
        charge_instruction(
            pc,
            instructions,
            budget.map(crate::VmExecutionBudget::record_instruction),
        )
    };
    let mut code = Arc::clone(&frames.last().expect("an active frame").code);
    loop {
        let frame_index = frames.len() - 1;
        let frame = &mut frames[frame_index];
        let resuming_instruction = *resume_instruction == Some((frame_index, frame.pc));
        if !resuming_instruction
            && let Some(bytecode) = code.compiled_bytecode()
            && bytecode.starts_at(frame.pc)
        {
            let mut slots = values.registers(code.slot_bytes as usize);
            let transfer = match bytecode.run(
                &mut slots,
                machine.memory.domain(),
                frame.active_storage(run_stack),
                frame
                    .private_memory
                    .as_ref()
                    .and_then(|frame| frame.flat(frame_arena)),
                &mut frame.pc,
                &mut registers.instructions,
                budget,
                *arithmetic_overflow_check,
            ) {
                Ok(transfer) => transfer,
                Err(fault) => {
                    values.materialize(frame.code.slot_bytes as usize);
                    return Err(fault);
                },
            };
            match transfer {
                Transfer::TraceGroup(id) => {
                    values.materialize(frame.code.slot_bytes as usize);
                    let mut slots =
                        values.window(frame.base..frame.base + code.slot_bytes as usize)?;
                    if bytecode.trace_group(id).run(
                        machine,
                        &code,
                        frame.active_storage(run_stack),
                        frame,
                        &mut slots,
                        &mut registers.instructions,
                        budget,
                        *arithmetic_overflow_check,
                    )? {
                        continue;
                    }
                },
                Transfer::Call { index, pointers } => {
                    let site = bytecode.call(index);
                    let callee = {
                        let procedures = machine.procedures();
                        match procedures.functions.get(site.function as usize) {
                            Some(super::Procedure::Decoded(callee)) => Some(Arc::clone(callee)),
                            _ => None,
                        }
                    };
                    if let Some(callee) = callee
                        && callee.private_frame
                        && callee.region_layouts.is_empty()
                        && callee.parameters.len() == site.arguments.len()
                        && callee.parameters.iter().zip(site.arguments.iter()).all(
                            |((slot, kind), (_, len))| {
                                slot.is_multiple_of(8)
                                    && !matches!(kind, Kind::Bytes(_))
                                    && kind.size() == u32::from(*len)
                            },
                        )
                        && callee.compiled_bytecode().is_some()
                    {
                        let pc = frame.pc;
                        let Op::Call {
                            origin, arguments, ..
                        } = &code.ops[pc as usize]
                        else {
                            unreachable!("compiled direct call site")
                        };
                        charge(&mut frame.pc, &mut registers.instructions)?;
                        if let Some(budget) = budget {
                            budget.record_frame();
                        }
                        enter(
                            machine,
                            (values, frame_arena),
                            frames,
                            run_stack,
                            Arc::clone(&callee),
                            Some(CallEntry {
                                pc,
                                origin: origin.clone(),
                                mode: CallMode::Direct { pointers },
                            }),
                        )?;
                        if pointers {
                            // Both frames have cell directories. Transfer the original
                            // donors, never reinterpret their address bytes as integers.
                            values.pass_arguments(arguments, &callee.parameters)?;
                        } else {
                            values.pass_words(
                                code.slot_bytes as usize,
                                callee.slot_bytes as usize,
                                &site.arguments,
                                &callee.parameters,
                            );
                        }
                        code = callee;
                        continue;
                    }
                },
                Transfer::Return(returned) if let Some(caller_pc) = frame.caller_pc => {
                    let destinations = caller_results(&frames[frame_index - 1].code, caller_pc);
                    let scalar = match (returned, destinations) {
                        (None, []) => Some(None),
                        (Some((bits, len)), &[(slot, kind)])
                            if kind.size() == u32::from(len)
                                && slot.is_multiple_of(8)
                                && !matches!(kind, Kind::Bytes(_)) =>
                        {
                            Some(Some((slot, kind, bits)))
                        },
                        _ => None,
                    };
                    if let Some(scalar) = scalar {
                        charge(&mut frames[frame_index].pc, &mut registers.instructions)?;
                        let frame = frames.pop().expect("active callee");
                        retire_frame(frame, frame_index, run_stack, frame_arena, values)?;
                        let caller = frames.last_mut().expect("a nested return has a caller");
                        if let Some((slot, kind, bits)) = scalar {
                            let range = caller.base..caller.base + caller.code.slot_bytes as usize;
                            match bits {
                                super::bytecode::TransferWord::Pointer(pointer) => {
                                    values.materialize(caller.code.slot_bytes as usize);
                                    drop(
                                        values
                                            .window(range)?
                                            .destination(slot, 8)?
                                            .replace_reference_word(pointer)
                                            .map_err(super::memory::representation_fault)?,
                                    );
                                },
                                super::bytecode::TransferWord::Plain(bits)
                                    if !values.is_materialized() =>
                                {
                                    values.registers(range.len()).write_word(
                                        (slot / 8) as u16,
                                        super::bytecode::extend(kind, bits),
                                    );
                                },
                                super::bytecode::TransferWord::Plain(bits) => {
                                    values.window(range)?.put_plain(
                                        slot,
                                        kind,
                                        &bits.to_le_bytes()[..kind.size() as usize],
                                    )?;
                                },
                            }
                        }
                        code = Arc::clone(&caller.code);
                        continue;
                    }
                },
                _ => {},
            }
        }
        // A bytecode miss has not charged or advanced the operation at this PC.
        values.materialize(frames[frame_index].code.slot_bytes as usize);
        let image = &code.product.image();
        let instruction_pc = frames[frame_index].pc;
        if resuming_instruction {
            *resume_instruction = None;
            // Same trace convention, without charging the instruction twice.
            frames[frame_index].pc += 1;
            if let Some(budget) = budget {
                budget.poll().map_err(Fault::execution_budget)?;
            }
        } else {
            charge(&mut frames[frame_index].pc, &mut registers.instructions)?;
        }
        let frame = &frames[frame_index];
        let base = frame.base;
        let op = &code.ops[instruction_pc as usize];
        let stack = frame.stack;
        let storage = frame.active_storage(run_stack);
        let regions = &storage[storage.len() - code.region_layouts.len()..];
        let slots = &mut values.window(base..base + code.slot_bytes as usize)?;
        macro_rules! foreign_symbol_or_stop {
            ($target:expr, $errno:expr) => {{
                match machine.prepare_foreign_symbol($target, frames)? {
                    super::foreign::ForeignSymbolPreparation::Ready(symbol) => symbol,
                    super::foreign::ForeignSymbolPreparation::Native(operation) => {
                        return Ok(Stop::Native {
                            operation,
                            continuation: NativeContinuation::ResolveForeign {
                                pc: instruction_pc,
                                errno: $errno,
                            },
                        });
                    },
                }
            }};
        }
        macro_rules! wait_for_global {
            ($key:expr, $ticket:expr, $allocation:expr) => {
                return Ok(Stop::GlobalInput {
                    wait: super::GlobalInputWaitDescriptor {
                        key: $key,
                        ticket: $ticket,
                        allocation: $allocation,
                        source: code
                            .sources
                            .get(instruction_pc as usize)
                            .and_then(|site| site.instruction())
                            .and_then(|id| {
                                code.product
                                    .function_for(&code.key)?
                                    .instruction_metadata(id)
                                    .source
                            }),
                    },
                    frame: frame_index,
                    pc: instruction_pc,
                })
            };
        }
        let channel_access = || {
            machine.channel_access(
                &code.product,
                native_resource_lease.as_deref(),
                publisher.as_deref(),
            )
        };
        let authorized = |owner| channel_access().owns(owner);
        let resolve_place = |recipe: &super::decode::Recipe| -> Result<ResolvedPlace, Fault> {
            let place = resolve(
                &machine.memory,
                slots,
                storage,
                regions,
                run_stack.allocations(),
                recipe,
            )?;
            if let ResolvedPlace::Raw(address, _, None) = &place
                && let Some(view) = machine.memory.channel_place(*address, channel_access)
            {
                return Ok(ResolvedPlace::Channel(view));
            }
            Ok(place)
        };
        macro_rules! resolve_recipe {
            ($index:expr) => {{
                let recipe = &code.recipes[$index as usize];
                if let super::decode::Root::External(data) = &recipe.root
                    && data.binding.get().is_none()
                {
                    // A cold lookup parks this instruction before its first effect.
                    // Constructors can reenter: publish only a completed lookup.
                    let errno = jai_ffi::errno();
                    let binding = foreign_symbol_or_stop!(&data.target, errno);
                    // A cell can be the first native address in this world,
                    // without an earlier #foreign call. Admit provider memory
                    // before any frame can observe the resolved binding.
                    machine.memory.mark_foreign();
                    drop(data.binding.set(binding));
                    // A concurrent publisher can make OnceLock::set wait.
                    jai_ffi::set_errno(errno);
                }
                resolve_place(recipe)?
            }};
        }
        macro_rules! write_global_or_wait {
            ($place:expr, $size:expr, $recipe:expr) => {
                if !matches!(
                    code.recipes[*$recipe as usize].root,
                    super::decode::Root::Frame(_)
                ) && let Some(required) = $place.pending_global(&machine.memory, $size)?
                {
                    wait_for_global!(required.key, required.ticket, required.allocation)
                }
            };
        }
        macro_rules! private_range {
            ($recipe:expr, $size:expr) => {
                match &frame.private_memory {
                    Some(memory) => memory.range(&code.recipes[$recipe as usize], slots, $size)?,
                    None => None,
                }
            };
        }
        macro_rules! resolve_read_or_wait {
            ($read:expr) => {
                match $read {
                    Ok(value) => value,
                    Err(super::binder_inputs::ReadInterrupt::Fault(fault)) => {
                        return Err(fault);
                    },
                    Err(super::binder_inputs::ReadInterrupt::Required(demand)) => {
                        let wait = super::binder_inputs::park(
                            demand,
                            super::binder_inputs::InputAction::Resolve {
                                frame: frame_index,
                                pc: instruction_pc,
                                base,
                                body: code.key.clone(),
                            },
                        );
                        return Ok(Stop::BinderInput(wait));
                    },
                    Err(super::binder_inputs::ReadInterrupt::GlobalRequired(required)) => {
                        wait_for_global!(required.key, required.ticket, required.allocation)
                    },
                }
            };
        }
        // Park before writing if native visibility needs a binder reply.
        macro_rules! publish_store_or_wait {
            ($address:expr, $source:expr, $ty:expr) => {{
                let (address, source, ty) = ($address, $source, $ty);
                let uses = if address.may_be_native_visible(&machine.memory) {
                    match machine
                        .prepare_native_value_visibility(
                            image,
                            ty,
                            &source,
                            Vec::new(),
                            run_stack.allocations(),
                            budget,
                        )
                        .map_err(|mut fault| {
                            fault.message = format!(
                                "publishing a store to native-visible storage: {}",
                                fault.message
                            );
                            fault
                        })? {
                        super::memory::NativeVisibilityPreparation::Ready(uses) => uses,
                        super::memory::NativeVisibilityPreparation::BinderInput(demand) => {
                            let wait = super::binder_inputs::park(
                                demand,
                                super::binder_inputs::InputAction::Resolve {
                                    frame: frame_index,
                                    pc: instruction_pc,
                                    base,
                                    body: code.key.clone(),
                                },
                            );
                            return Ok(Stop::BinderInput(wait));
                        },
                    }
                } else {
                    Vec::new()
                };
                address.write(&machine.memory, &source)?;
                if !uses.is_empty() && machine.callback_invocation.is_some() {
                    machine.retain_callback_native_uses(uses);
                }
            }};
        }
        match op {
            Op::Word { .. }
            | Op::Move { .. }
            | Op::Select { .. }
            | Op::Int { .. }
            | Op::IntCompare { .. }
            | Op::BytesEqual { .. }
            | Op::IntCast { .. } => {
                execute_slot_op(op, slots, *arithmetic_overflow_check, |message| {
                    machine.warn(frame, message)
                })?
            },
            Op::WideWord { dst, value } => {
                slots.write(*dst, &value.to_le_bytes())?;
            },
            Op::TypeFromDescriptor { dst, src } => {
                let descriptor = slots.representation(*src, 8)?;
                machine
                    .admitted_type_value::<true>(
                        image,
                        &descriptor,
                        registers.code_types.as_deref_mut(),
                    )?
                    .ok_or_else(|| {
                        Fault::new("Type cast requires an issued Type_Info descriptor")
                    })?;
                slots.write_representation(*dst, &descriptor)?;
            },
            Op::Constant { dst, address, size } => {
                if !code.type_results[instruction_pc as usize] {
                    let target = slots.destination(*dst, *size as usize)?;
                    machine
                        .memory
                        .domain()
                        .copy_reference_into(&address.reference, target)?;
                    continue;
                }
                let mut value = machine
                    .memory
                    .domain()
                    .read_reference(&address.reference, u64::from(*size))?;
                super::type_values::retain_executed_type_origin(
                    &mut value,
                    &code,
                    instruction_pc,
                    frames,
                    type_origin,
                )?;
                slots.write_representation(*dst, &value)?;
            },

            Op::Logic { op, dst, lhs, rhs } => {
                let (lhs, rhs) = (slots.bytes(*lhs, 1)?[0] != 0, slots.bytes(*rhs, 1)?[0] != 0);
                let value = match op {
                    BinaryOp::And => lhs & rhs,
                    BinaryOp::Or => lhs | rhs,
                    BinaryOp::Xor => lhs ^ rhs,
                    other => {
                        return Err(Fault::new(format!("`{other:?}` is not defined for bool")));
                    },
                };
                write_u64(slots, *dst, u64::from(value))?;
            },
            Op::Float {
                op,
                double,
                dst,
                lhs,
                rhs,
            } => {
                let invalid = || Fault::new(format!("`{op:?}` is not defined for floats"));
                let value = if *double {
                    let (lhs, rhs) = (read_f64(slots, *lhs)?, read_f64(slots, *rhs)?);
                    op.float(lhs, rhs).ok_or_else(invalid)?.to_bits()
                } else {
                    let (lhs, rhs) = (read_f32(slots, *lhs)?, read_f32(slots, *rhs)?);
                    u64::from(op.float(lhs, rhs).ok_or_else(invalid)?.to_bits())
                };
                write_u64(slots, *dst, value)?;
            },

            Op::FloatCompare {
                op,
                double,
                dst,
                lhs,
                rhs,
            } => {
                let (lhs, rhs) = if *double {
                    (read_f64(slots, *lhs)?, read_f64(slots, *rhs)?)
                } else {
                    (
                        f64::from(read_f32(slots, *lhs)?),
                        f64::from(read_f32(slots, *rhs)?),
                    )
                };
                let truth = lhs
                    .partial_cmp(&rhs)
                    .map_or(*op == CompareOp::NotEqual, |order| op.test(order));
                write_u64(slots, *dst, u64::from(truth))?;
            },

            Op::ByteCompare {
                dst,
                lhs,
                rhs,
                count,
            } => {
                let count = read_u64(slots, *count)? as i64;
                let order = resolve_read_or_wait!(slots::compare_bytes(
                    slots,
                    *lhs,
                    *rhs,
                    count.max(0) as usize,
                    &machine.memory,
                    authorized
                ));
                write_u64(slots, *dst, order as i64 as u64)?;
            },
            Op::StringEqual {
                equal,
                dst,
                lhs,
                rhs,
                layout,
            } => {
                let same = resolve_read_or_wait!(slots::strings_equal(
                    slots,
                    *lhs,
                    *rhs,
                    *layout,
                    &machine.memory,
                    authorized
                ));
                write_u64(slots, *dst, u64::from(same == *equal))?;
            },

            Op::ReinterpretBool { dst, src } => {
                let value = slots.representation(*src, 1)?;
                slots.put(*dst, Kind::Bool, &value)?;
            },
            Op::IntToBool { dst, src, from } => {
                let value = read_int(slots, *src, *from)?;
                write_u64(slots, *dst, u64::from(value != 0))?;
            },
            Op::IntToFloat {
                dst,
                src,
                from,
                double,
            } => {
                let value = read_int(slots, *src, *from)?;
                let bits = normalization::integer_to_float(value, *from, *double);
                write_u64(slots, *dst, bits)?;
            },
            Op::FloatToInt {
                dst,
                src,
                double,
                to,
                checked,
            } => {
                let source = if *double {
                    jai_semantic_model::FloatBits::F64(read_u64(slots, *src)?)
                } else {
                    jai_semantic_model::FloatBits::F32(read_f32(slots, *src)?.to_bits())
                };
                let converted = normalization::float_to_integer(source, *to, *checked)?;
                write_int(slots, *dst, *to, converted)?;
            },
            Op::FloatToBool { dst, src, double } => {
                let source = if *double {
                    jai_semantic_model::FloatBits::F64(read_u64(slots, *src)?)
                } else {
                    jai_semantic_model::FloatBits::F32(read_f32(slots, *src)?.to_bits())
                };
                write_u64(slots, *dst, u64::from(normalization::float_truth(source)))?;
            },
            Op::FloatCast {
                dst,
                src,
                to_double,
            } => {
                let source = if *to_double {
                    jai_semantic_model::FloatBits::F32(read_f32(slots, *src)?.to_bits())
                } else {
                    jai_semantic_model::FloatBits::F64(read_f64(slots, *src)?.to_bits())
                };
                let bits = normalization::float_cast(source, *to_double);
                write_u64(slots, *dst, bits)?;
            },
            Op::PointerMask { dst, pointer, mask } => {
                let address = read_u64(slots, *pointer)?;
                let bits = read_u64(slots, *mask)?;
                write_pointer_result(
                    slots,
                    *dst,
                    *pointer,
                    slots.carries_address(*mask)?,
                    address & bits,
                    |storage| storage.masked(bits),
                )?;
            },
            Op::PointerOffset {
                dst,
                pointer,
                index,
                width,
                stride,
                subtract,
            } => {
                let base_address = read_u64(slots, *pointer)?;
                let offset = read_int(slots, *index, *width)?;
                let result =
                    arithmetic::offset_address(base_address, offset as u64, *stride, *subtract);
                let displaced = place::displaces_by_address(slots, *index, *width, *stride)?;
                write_pointer_result(slots, *dst, *pointer, displaced, result, |storage| {
                    let delta = arithmetic::displacement(offset, *width, *stride, *subtract)?;
                    storage.offset_bytes(delta)
                })?;
            },
            Op::CheckIndex {
                index,
                width,
                bound,
            } => {
                let index = read_int(slots, *index, *width)?;
                let count = match bound {
                    IndexBound::Fixed(length) => i128::from(*length),
                    IndexBound::CountAt(recipe) => {
                        let place = resolve_recipe!(*recipe);
                        i128::from(resolve_read_or_wait!(
                            place.load_descriptor_count(&machine.memory)
                        ))
                    },
                };
                if index < 0 || index >= count {
                    let unsigned = index as u128;
                    let index: &dyn std::fmt::Display =
                        if width.signed { &index } else { &unsigned };
                    return Err(Fault::program_behavior(
                        ProgramBehaviorKind::ArrayBounds,
                        format!("array index {index} is out of bounds (count {count})"),
                    ));
                }
            },
            Op::LoadDataPointer { dst, recipe } => {
                let address = resolve_recipe!(*recipe);
                resolve_read_or_wait!(address.load_pointer(&machine.memory))
                    .put_pointer(slots, *dst)?;
            },
            Op::Address { dst, recipe } => {
                resolve_recipe!(*recipe).put_pointer(slots, *dst)?;
            },
            Op::ArrayData {
                dst,
                data,
                count,
                stride,
            } => {
                let count = match count {
                    ArrayDataCount::Inline(count) => Some(read_u64(slots, *count)?),
                    ArrayDataCount::Descriptor(recipe) => {
                        let place = resolve_recipe!(*recipe);
                        // Metadata must not make .data depend on initialized
                        // count bytes or authorize a fresh native value read.

                        if matches!(place, ResolvedPlace::Storage(_)) {
                            place.read_input(&machine.memory, 8).ok().and_then(|value| {
                                value
                                    .initialized_array(0)
                                    .ok()
                                    .map(|bytes| u64::from_le_bytes(*bytes))
                            })
                        } else {
                            None
                        }
                    },
                };
                match slots.interpretation(*data)?.cloned() {
                    Some(ReferenceInterpretation::Storage(reference)) => {
                        let reference = match count {
                            Some(count) => reference.array_data(count, *stride),
                            None => reference.without_array_origin(),
                        };
                        slots.write_reference(*dst, reference)?;
                    },
                    _ => slots.copy(*data, *dst, 8)?,
                }
            },
            Op::ObserveBinder { dst, recipe, kind } => {
                let place = resolve_recipe!(*recipe);
                let ResolvedPlace::Storage(reference) = place else {
                    return Err(Fault::new(
                        "binder observation requires local input storage",
                    ));
                };
                let value = machine
                    .memory
                    .domain()
                    .observe_input(&reference, kind.size() as usize)?;
                slots.put_observed(*dst, *kind, &value)?;
            },
            Op::Load {
                dst,
                recipe,
                ty,
                kind,
            } => {
                let size = kind.size() as usize;
                let (mut value, native_storage) = if let Some(range) = private_range!(*recipe, size)
                {
                    let memory = frame
                        .private_memory
                        .as_ref()
                        .expect("range belongs to a private frame");
                    let Some(value) = memory.load(frame_arena, range, slots, *dst, *kind)? else {
                        continue;
                    };
                    (value, false)
                } else {
                    let address = resolve_recipe!(*recipe);
                    match address.load_input(
                        &machine.memory,
                        size,
                        !matches!(kind, Kind::Bytes(_) | Kind::Pointer),
                    ) {
                        Ok(memory::Loaded::Plain(word)) => {
                            slots.put_plain(*dst, *kind, &word[..size])?;
                            continue;
                        },
                        Ok(memory::Loaded::Value(value)) => (value, address.native_storage()),
                        Err(super::binder_inputs::ReadInterrupt::Fault(fault)) => {
                            return Err(fault);
                        },
                        Err(super::binder_inputs::ReadInterrupt::Required(demand)) => {
                            let wait = super::binder_inputs::park(
                                demand,
                                super::binder_inputs::InputAction::Load {
                                    frame: frame_index,
                                    pc: instruction_pc,
                                    base,
                                    body: code.key.clone(),
                                    destination: *dst,
                                    kind: *kind,
                                },
                            );
                            return Ok(Stop::BinderInput(wait));
                        },
                        Err(super::binder_inputs::ReadInterrupt::GlobalRequired(required)) => {
                            wait_for_global!(required.key, required.ticket, required.allocation)
                        },
                    }
                };
                if !matches!(kind, Kind::Bytes(_)) {
                    // SAFETY: this scalar load is the source-level typed access
                    // to the exact live, synchronized native place. Scalar kinds
                    // contain no padding; aggregate loads use field traversal.
                    unsafe { place::initialize_loaded_scalar(&mut value) }?;
                }
                if matches!(kind, Kind::Bytes(_))
                    && value
                        .has_foreign_origin(0..value.len())
                        .map_err(|error| Fault::new(error.to_string()))?
                {
                    // SAFETY: Op::Load supplies the selected declared type and
                    // exact native place; source code owes initialized fields
                    // and synchronization for this value access, not its padding.
                    unsafe {
                        super::foreign_values::ForeignLayout::new(
                            image,
                            &mut machine.layouts(image),
                            *ty,
                        )?
                        .decode(&mut value)?;
                    }
                }
                super::type_values::retain_executed_type_origin(
                    &mut value,
                    &code,
                    instruction_pc,
                    frames,
                    type_origin,
                )?;
                slots.put(*dst, *kind, &value)?;
                let foreign_pointer = matches!(kind, Kind::Pointer)
                    && value
                        .has_foreign_origin(0..value.len())
                        .map_err(|error| Fault::new(error.to_string()))?;
                if matches!(kind, Kind::Pointer) && (native_storage || foreign_pointer) {
                    // The slot already owns the loaded representation. A
                    // private hole prevents interpreting its bits as a pointer,
                    // not transporting it to a later use.
                    let bytes = match value.initialized_array(0) {
                        Ok(bytes) => bytes,
                        Err(jai_memory::RepresentationError::Uninitialized(_)) => continue,
                        Err(error) => return Err(Fault::new(error.to_string())),
                    };
                    let address = u64::from_le_bytes(*bytes);
                    let observation = super::memory::interpreted_reference(&value, 0..8)
                        .map_err(|error| Fault::new(error.to_string()))?;
                    if let jai_memory::ReferenceObservation::Complete(
                        ReferenceInterpretation::Storage(reference),
                    ) = &observation
                        && reference.address() != address
                    {
                        return Err(Fault::new(
                            "a loaded pointer does not match its storage interpretation",
                        ));
                    }
                    if matches!(&observation, jai_memory::ReferenceObservation::Absent)
                        && address != 0
                    {
                        let interpretation = if !foreign_pointer
                            || value
                                .is_foreign_origin(0..8)
                                .map_err(|error| Fault::new(error.to_string()))?
                        {
                            ReferenceInterpretation::NativePointer
                        } else {
                            ReferenceInterpretation::OpaqueAddress
                        };
                        slots.write_interpretation(*dst, address, interpretation)?;
                    }
                }
            },
            Op::Atomic {
                dst,
                recipe,
                access,
                kind,
            } => {
                use memory::AtomicAccess;
                let size = kind.size() as usize;
                let address = resolve_recipe!(*recipe);
                let access = match *access {
                    AtomicAccess::Load => AtomicAccess::Load,
                    AtomicAccess::Store(src) => {
                        AtomicAccess::Store(slots.representation(src, size)?)
                    },
                    AtomicAccess::CompareExchange { expected, desired } => {
                        AtomicAccess::CompareExchange {
                            expected: slots.representation(expected, size)?,
                            desired: slots.representation(desired, size)?,
                        }
                    },
                };
                let result = match address {
                    ResolvedPlace::Storage(reference) => machine
                        .memory
                        .domain()
                        .atomic_access(&reference, size, access),
                    ResolvedPlace::Channel(view) if matches!(kind, Kind::Int(_)) => {
                        Ok(view.atomic(&machine.memory, size, access)?)
                    },
                    _ => {
                        return Err(Fault::new(
                            "CTFE atomic access requires VM-owned storage or a live channel integer",
                        ));
                    },
                };
                let observed = match result {
                    Ok(observed) => observed,
                    Err(interrupt) => match *interrupt {
                        super::binder_inputs::ReadInterrupt::Fault(fault) => return Err(fault),
                        super::binder_inputs::ReadInterrupt::Required(demand) => {
                            let wait = super::binder_inputs::park(
                                demand,
                                super::binder_inputs::InputAction::Resolve {
                                    frame: frame_index,
                                    pc: instruction_pc,
                                    base,
                                    body: code.key.clone(),
                                },
                            );
                            return Ok(Stop::BinderInput(wait));
                        },
                        super::binder_inputs::ReadInterrupt::GlobalRequired(required) => {
                            wait_for_global!(required.key, required.ticket, required.allocation)
                        },
                    },
                };
                if let (Some(dst), Some(observed)) = (dst, observed) {
                    slots.put(*dst, *kind, &observed)?;
                }
            },
            Op::Store {
                recipe,
                src,
                size,
                ty,
            } => {
                let size = *size as usize;
                if let Some(range) = private_range!(*recipe, size) {
                    frames[frame_index]
                        .private_memory
                        .as_mut()
                        .expect("range belongs to a private frame")
                        .store(frame_arena, range, slots, *src)?;
                    continue;
                }
                let address = resolve_recipe!(*recipe);
                write_global_or_wait!(address, size, recipe);
                let source = slots.representation(*src, size)?;
                publish_store_or_wait!(address, source, Some(*ty));
            },
            Op::ByteTransfer {
                recipe,
                source,
                count,
            } => {
                let count = read_u64(slots, *count)? as i64;
                if count <= 0 {
                    continue;
                }
                let size = count as usize;
                let address = resolve_recipe!(*recipe);
                write_global_or_wait!(address, size, recipe);
                match source {
                    jai_jir::ByteSource::Fill(slot) => {
                        address.fill_initialized(
                            &machine.memory,
                            size,
                            slots.bytes(*slot, 1)?[0],
                        )?;
                        continue;
                    },
                    // Both private copy_within and the snapshot path below allow overlap.
                    jai_jir::ByteSource::Copy(source) | jai_jir::ByteSource::Move(source) => {
                        let source = resolve_recipe!(*source);
                        if let (ResolvedPlace::Storage(dst), ResolvedPlace::Storage(src)) =
                            (&address, &source)
                            && resolve_read_or_wait!(
                                machine.memory.try_copy_private_input(dst, src, size)
                            )
                        {
                            continue;
                        }
                        let bytes = resolve_read_or_wait!(source.read_input(&machine.memory, size));
                        publish_store_or_wait!(address, bytes, None);
                    },
                }
            },
            Op::AcquireScoped {
                dst,
                scope,
                size,
                alignment,
            } => {
                let reference = machine.memory.acquire_temporary(
                    run_stack,
                    frame_index,
                    Some(*scope),
                    *size,
                    *alignment,
                )?;
                slots.write_reference(*dst, reference)?;
            },
            Op::PromoteScope { from, to } => run_stack.promote_scope(frame_index, *from, *to),
            Op::ReleaseScope { scope } => run_stack.release_scope(frame_index, *scope)?,
            Op::AcquireTemporary {
                dst,
                count,
                stride,
                alignment,
            } => {
                let count = read_u64(slots, *count)? as i64;
                let size = u64::try_from(count)
                    .ok()
                    .and_then(|n| n.checked_mul(*stride))
                    .ok_or_else(|| Fault::new("invalid compile-time temporary extent"))?;
                let reference = machine.memory.acquire_temporary(
                    run_stack,
                    frame_index,
                    None,
                    size,
                    *alignment,
                )?;
                slots.write_reference(*dst, reference)?;
            },
            Op::ReleaseTemporary { pointer } | Op::RetainTemporary { pointer, .. } => {
                let reference = slots
                    .interpretation(*pointer)?
                    .and_then(ReferenceInterpretation::storage)
                    .ok_or_else(|| Fault::new("missing compile-time temporary reference"))?;
                if let Op::RetainTemporary { scope, .. } = op {
                    run_stack.retain_temporary(frame_index, reference, *scope)?;
                } else {
                    run_stack.release_temporary(frame_index, reference)?;
                }
            },
            Op::Clear { recipe, size } => {
                if let Some(range) = private_range!(*recipe, *size as usize) {
                    frames[frame_index]
                        .private_memory
                        .as_mut()
                        .expect("range belongs to a private frame")
                        .clear(frame_arena, range)?;
                    continue;
                }
                let address = resolve_recipe!(*recipe);
                write_global_or_wait!(address, *size as usize, recipe);
                address.fill_initialized(&machine.memory, *size as usize, 0)?;
            },
            Op::InitializeInput { input } => {
                let region = &code.region_layouts[*input];
                let layout = region.binder.as_ref().expect("decoded binder region");
                machine.memory.initialize_input(
                    &regions[*input],
                    layout.key,
                    code.key.clone(),
                    image.universe_id().ok_or_else(|| {
                        Fault::new("binder input has no certified semantic universe")
                    })?,
                    layout.ty,
                    region.size,
                    &layout.ranges,
                )?;
            },
            Op::MakeDescriptor {
                dst,
                layout,
                size,
                data,
                count,
                count_width,
            } => {
                let data = slots.representation(*data, 8)?;
                let count = read_int(slots, *count, *count_width)? as u64;
                slots.fill_initialized(*dst, *size as usize, 0)?;
                slots.write_representation(*dst + layout.data, &data)?;
                write_u64(slots, *dst + layout.count, count)?;
            },
            Op::Field {
                dst,
                src,
                offset,
                kind,
            } => match kind {
                Kind::Int(width) => {
                    let value = read_int(slots, *src + offset, *width)?;
                    write_int(slots, *dst, *width, value)?;
                },
                _ => {
                    let size = kind.size();
                    slots.copy(*src + offset, *dst, size)?;
                },
            },
            Op::Workspace {
                source,
                op,
                operands,
                place,
                results,
            } => {
                observations.invalidate();
                let inputs = machine.local_execution_services(&code.product)?;
                let program: &dyn super::Program = inputs
                    .as_deref()
                    .map(|inputs| inputs as &dyn super::Program)
                    .unwrap_or(code.product.as_ref());
                let place = match place {
                    Some((recipe, ty, size)) => Some((resolve_recipe!(*recipe), *ty, *size)),
                    None => None,
                };
                let call_origin = frames.last().and_then(|frame| frame.call_origin.as_deref());
                let access = channel_access();
                let prepared = machine
                    .descriptor_inputs(access)
                    .machine
                    .prepare_workspace_op(
                        image,
                        program,
                        *activation_identity,
                        op,
                        slots,
                        operands,
                        place,
                        *source,
                        call_origin,
                        results,
                    )
                    .map_err(|fault| workspace_operation_fault(frames, fault, *source))?;
                if let Some(prepared) = prepared {
                    return Ok(Stop::Workspace(Box::new(WorkspaceService {
                        prepared,
                        product: Arc::clone(&code.product),
                        slots: base..base + code.slot_bytes as usize,
                        results: results.clone(),
                        source: *source,
                        origin: frames.last().and_then(|frame| frame.call_origin.clone()),
                        destroy: matches!(op, super::workspace::WorkspaceOp::Destroy),
                    })));
                }
                *applied = None;
            },
            Op::ExecutionResource {
                source,
                operation,
                operands,
                results,
            } => {
                machine.execute_native_resource_op(
                    budget,
                    &mut observations,
                    run_stack.allocations(),
                    image,
                    publisher,
                    &code.product,
                    native_resource_lease.as_deref(),
                    operation,
                    frames,
                    slots,
                    operands,
                    results,
                    *source,
                )?;
            },
            Op::Code {
                op,
                operand,
                results,
            } => {
                let operand = slots.representation(*operand, 8)?;
                let access = channel_access();
                if let Some(request) = machine.descriptor_inputs(access).machine.code_op(
                    &code.product,
                    registers,
                    op,
                    operand,
                    slots,
                    results,
                )? {
                    return Ok(Stop::Code(request));
                }
            },
            Op::ArrayView {
                dst,
                size,
                array,
                source,
                offset,
                count,
                width,
                stride,
                layout,
            } => {
                let address = resolve_recipe!(*array);
                let (data, held) = match source {
                    ArraySource::Inline(length) => (address, *length),
                    ArraySource::Descriptor(descriptor) => {
                        let data_place = address.clone().offset(i128::from(descriptor.data))?;
                        let data = resolve_read_or_wait!(data_place.load_pointer(&machine.memory));
                        let count_place = address.offset(i128::from(descriptor.count))?;
                        let count = resolve_read_or_wait!(
                            count_place.load_descriptor_count(&machine.memory)
                        ) as u64;
                        (data, count)
                    },
                };
                let data = match data {
                    ResolvedPlace::Storage(reference) => {
                        ResolvedPlace::Storage(reference.array_data(held, *stride))
                    },
                    other => other,
                };
                let offset = read_int(slots, *offset, *width)?;
                let requested = read_int(slots, *count, *width)?;
                // A view starting past the end, like a negative one, is empty;
                // a negative count means the rest of the array.
                let (offset, held) = (offset.clamp(0, held as i128) as u64, held);
                let available = held - offset;
                let count = if requested < 0 {
                    available
                } else {
                    (requested as u64).min(available)
                };
                slots.fill_initialized(*dst, *size as usize, 0)?;
                data.offset(i128::from(offset) * i128::from(*stride))?
                    .put_pointer(slots, *dst + layout.data)?;
                write_u64(slots, *dst + layout.count, count)?;
            },
            Op::NullCheck { value, site } => {
                if read_u64(slots, *value)? == 0 {
                    return Err(Fault::program_behavior(
                        ProgramBehaviorKind::NullDereference,
                        null_check_message(*site),
                    ));
                }
            },
            Op::Assert { value } => {
                if slots.bytes(*value, 1)?[0] == 0 {
                    return Err(Fault::program_behavior(
                        ProgramBehaviorKind::Assertion,
                        "assertion failed",
                    ));
                }
            },
            Op::FunctionAddress { dst, function } => {
                write_procedure_address(machine, &frames[frame_index], slots, *dst, *function)?
            },
            Op::ForeignAddress {
                dst,
                library,
                signature,
            } => {
                let errno = jai_ffi::errno();
                let symbol = foreign_symbol_or_stop!(
                    &super::decode::ForeignTarget {
                        library: library.binding.library().host_request(),
                        library_declaration: library.declaration.clone(),
                        symbol: library.binding.symbol().to_string(),
                    },
                    errno
                );
                let reference = ForeignProcedureReference {
                    signature: Arc::clone(signature),
                    provider: std::sync::Arc::clone(library.binding.provider()),
                    symbol,
                };
                let address = reference.symbol.address().as_u64();
                machine.memory.register_issued_reference(
                    address,
                    ReferenceInterpretation::ForeignProcedure(reference.clone()),
                );
                slots.write_interpretation(
                    *dst,
                    address,
                    ReferenceInterpretation::ForeignProcedure(reference),
                )?;
                jai_ffi::set_errno(errno);
            },
            Op::RuntimeService {
                service,
                arguments,
                results,
            } => {
                let arguments = arguments
                    .iter()
                    .map(|(slot, size)| slots.representation(*slot, *size as usize))
                    .collect::<Result<Vec<_>, Fault>>()?;
                let inputs = match service {
                    Host::DefaultAllocator | Host::DefaultAllocatorReset => None,
                    Host::HostedArgc | Host::HostedArgv => {
                        observations.invalidate();
                        machine.local_execution_services(&code.product)?
                    },
                };
                let program: &dyn Program = match &inputs {
                    Some(inputs) => &**inputs,
                    None => code.product.as_ref(),
                };
                let returned = call_host(
                    machine,
                    program,
                    *service,
                    *activation_identity,
                    workspace_operation,
                    applied,
                    &arguments,
                )?;
                if returned.len() != results.len() {
                    return Err(Fault::new("a host result group has the wrong result count"));
                }
                for ((slot, kind), bytes) in results.iter().zip(returned) {
                    slots.put(*slot, *kind, &bytes)?;
                }
                *applied = None;
            },
            Op::Call {
                function,
                arguments,
                results: _,
                origin,
            } => {
                if !resuming_instruction && let Some(budget) = budget {
                    budget.record_frame();
                }
                let function = match function {
                    CallTarget::Function(function) => *function,
                    CallTarget::ContextlessJai { slot, signature } => {
                        let reference = match slots.interpretation(*slot)? {
                            Some(ReferenceInterpretation::ForeignProcedure(reference)) => {
                                reference
                                    .provider
                                    .check_host_call()
                                    .map_err(|error| Fault::new(error.to_string()))?;
                                return Err(Fault::new(
                                    "a #no_context Jai call cannot use a C procedure",
                                ));
                            },
                            Some(ReferenceInterpretation::Procedure(reference)) => reference,
                            Some(ReferenceInterpretation::UnavailableProcedure(message)) => {
                                return Err(Fault::new(message));
                            },
                            _ if read_u64(slots, *slot)? == 0 => {
                                return Err(Fault::program_behavior(
                                    ProgramBehaviorKind::NullDereference,
                                    "call through a null procedure pointer",
                                ));
                            },
                            _ => {
                                return Err(Fault::new(
                                    "a #no_context call requires a certified procedure reference, not address bits",
                                ));
                            },
                        };
                        reference.check_call(&code.product, *signature)?;
                        machine.function_id_for_product(reference.product(), reference.body())?
                    },
                    CallTarget::Indirect {
                        slot,
                        signature,
                        native,
                    } => {
                        let address = read_u64(slots, *slot)?;
                        let interpretation = slots.interpretation(*slot)?;
                        let library_lease = match &interpretation {
                            Some(ReferenceInterpretation::ForeignProcedure(reference)) => {
                                if address != reference.symbol.address().as_u64() {
                                    return Err(Fault::new(format!(
                                        "indirect call address does not match the retained foreign procedure `{}`",
                                        reference.provider.symbol(),
                                    )));
                                }
                                reference
                                    .provider
                                    .check_host_call()
                                    .map_err(|error| Fault::new(error.to_string()))?;
                                reference.signature.check_call(
                                    reference.provider.symbol(),
                                    native.as_ref().map(|call| &call.source),
                                )?;
                                Some(reference.symbol.lease())
                            },
                            _ => None,
                        };
                        match interpretation {
                            Some(ReferenceInterpretation::Procedure(reference)) => {
                                reference.check_call(&code.product, *signature)?;
                                machine.function_id_for_product(
                                    reference.product(),
                                    reference.body(),
                                )?
                            },
                            Some(ReferenceInterpretation::UnavailableProcedure(message)) => {
                                return Err(Fault::new(message));
                            },
                            Some(
                                ReferenceInterpretation::Storage(_)
                                | ReferenceInterpretation::Type(_)
                                | ReferenceInterpretation::Reflection(_)
                                | ReferenceInterpretation::Code(_),
                            ) => {
                                return Err(Fault::new(
                                    "a data or Code reference cannot be used as a procedure",
                                ));
                            },
                            Some(
                                ReferenceInterpretation::ForeignProcedure(_)
                                | ReferenceInterpretation::NativePointer
                                | ReferenceInterpretation::OpaqueAddress,
                            )
                            | None => {
                                machine.check_native_address(address)?;
                                let native = native.as_ref().ok_or_else(|| {
                                    Fault::new(
                                        "a Jai call requires a certified procedure reference",
                                    )
                                })?;
                                let prepared = machine.prepare_native(
                                    image,
                                    address,
                                    library_lease,
                                    &native.call,
                                    slots,
                                    super::foreign::NativeCaller {
                                        budget,
                                        frames,
                                        allocations: run_stack.allocations(),
                                    },
                                );
                                return Ok(native_stop(
                                    prepared,
                                    native_custody,
                                    super::binder_inputs::InputAction::Resolve {
                                        frame: frame_index,
                                        pc: instruction_pc,
                                        base,
                                        body: code.key.clone(),
                                    },
                                    None,
                                ));
                            },
                        }
                    },
                };
                let callee = machine.load(registers, function)?;
                if callee.parameters.len() != arguments.len() {
                    return Err(Fault::new(format!(
                        "call passes {} arguments to a body with {} parameters",
                        arguments.len(),
                        callee.parameters.len()
                    )));
                }
                enter(
                    machine,
                    (values, frame_arena),
                    frames,
                    run_stack,
                    Arc::clone(&callee),
                    Some(CallEntry {
                        pc: instruction_pc,
                        origin: origin.clone(),
                        mode: CallMode::Decoded,
                    }),
                )?;
                values.pass_arguments(arguments, &callee.parameters)?;
                code = callee;
            },
            Op::Jump { block, moves } => {
                if let Some(budget) = budget {
                    budget.record_branch_transition();
                }
                let frame = frames.last_mut().expect("an active frame");
                apply_moves(slots, &code.moves[*moves as usize])?;
                frame.pc = code.block_starts[*block as usize];
            },
            Op::Branch {
                condition,
                then_block,
                then_moves,
                else_block,
                else_moves,
            } => {
                if let Some(budget) = budget {
                    budget.record_branch_transition();
                }
                let (block, moves) = if slots.bytes(*condition, 1)?[0] != 0 {
                    (then_block, then_moves)
                } else {
                    (else_block, else_moves)
                };
                apply_moves(slots, &code.moves[*moves as usize])?;
                frames.last_mut().expect("an active frame").pc = code.block_starts[*block as usize];
            },
            Op::Switch {
                value,
                width,
                table,
            } => {
                if let Some(budget) = budget {
                    budget.record_branch_transition();
                }
                let value = read_int(slots, *value, *width)?;
                let table = &code.switches[*table as usize];
                let (block, moves) = table
                    .cases
                    .iter()
                    .find(|(case, ..)| *case == value)
                    .map(|(_, block, moves)| (*block, *moves))
                    .unwrap_or(table.default);
                apply_moves(slots, &code.moves[moves as usize])?;
                frames.last_mut().expect("an active frame").pc = code.block_starts[block as usize];
            },
            Op::Return { values: returned } => {
                let returned = returned
                    .iter()
                    .map(|(slot, size)| slots.representation(*slot, *size as usize))
                    .collect::<Result<Vec<_>, Fault>>()?;
                if frames.len() == 1 {
                    run_stack.unwind_temporaries();
                    return Ok(Stop::Returned(returned));
                }
                let frame = frames.pop().expect("an active frame");
                let call_pc = frame.caller_pc.expect("nested return has a call site");
                retire_frame(frame, frame_index, run_stack, frame_arena, values)?;
                let caller = frames.last_mut().expect("a nested return has a caller");
                values.materialize(caller.code.slot_bytes as usize);
                let destinations = caller_results(&caller.code, call_pc);
                if destinations.len() != returned.len() {
                    return Err(Fault::new("a procedure returned the wrong result count"));
                }
                let mut caller_slots =
                    values.window(caller.base..caller.base + caller.code.slot_bytes as usize)?;
                for ((slot, kind), bytes) in destinations.iter().zip(returned) {
                    caller_slots.put(*slot, *kind, &bytes)?;
                }
                code = Arc::clone(&caller.code);
            },
            Op::MakeAny {
                dst,
                src,
                copy_size,
                type_info,
            } => {
                let address = *dst + Kind::Pointer.size();
                if let Some(size) = copy_size {
                    let value = slots.representation(*src, *size as usize)?;
                    let allocation = machine
                        .memory
                        .allocate(u64::from((*size).max(1)), 16)
                        .map_err(super::HeapFailure::into_fault)?;
                    machine
                        .memory
                        .domain()
                        .write_reference(&allocation.reference, &value)?;
                    slots.put(address, Kind::Pointer, &allocation.into_representation())?;
                } else {
                    slots.copy(*src, address, Kind::Pointer.size())?;
                }
                slots.put(
                    *dst,
                    Kind::Pointer,
                    &type_info.representation(super::ReflectionReferenceKind::AnyWitness)?,
                )?;
            },
            Op::ContextCreate { dst, ty } => {
                let context = machine.new_context(image, *ty)?;
                slots.put(*dst, Kind::Pointer, &context.into_representation())?;
            },
            Op::ContextLocalDefaults { writes } => {
                let mut destinations = Vec::with_capacity(writes.len());
                for (_, recipe, ..) in writes.iter() {
                    let address = resolve_recipe!(*recipe);
                    if !matches!(address, ResolvedPlace::Storage(_))
                        || address.may_be_native_visible(&machine.memory)
                    {
                        return Err(Fault::new(
                            "Context default destination is not private frame storage",
                        ));
                    }
                    destinations.push(address);
                }
                let site = ExecutionSite {
                    product: Arc::clone(&code.product),
                    body: code.key.clone(),
                    site: code.sources.get(instruction_pc as usize).copied(),
                };
                let values = machine.query_context_local_defaults(
                    site,
                    writes
                        .iter()
                        .map(|(member, _, ty, _)| (*member, *ty))
                        .collect(),
                )?;
                if values.len() != destinations.len() {
                    return Err(Fault::new("Context default reply has the wrong arity"));
                }
                for (value, (_, _, ty, size)) in values.iter().zip(writes.iter()) {
                    if let Some(value) = value
                        && (!value.belongs_to(machine)
                            || value.typing().is_some_and(|(universe, selected)| {
                                Some(universe) != image.universe_id() || selected != *ty
                            })
                            || value.representation().len() as u64 != *size)
                    {
                        return Err(Fault::new(
                            "Context default reply has different storage or type",
                        ));
                    }
                }
                for ((address, value), (_, _, _, size)) in
                    destinations.into_iter().zip(values).zip(writes.iter())
                {
                    if let Some(value) = value {
                        let backing = value.admit(&machine.memory);
                        address.write(&machine.memory, backing.representation())?;
                        local_default_backing.push(backing);
                    } else {
                        let size = usize::try_from(*size)
                            .map_err(|_| Fault::new("Context default exceeds host storage"))?;
                        address.fill_initialized(&machine.memory, size, 0)?;
                    }
                }
            },
            Op::ContextPush { dst, value } => {
                let next = slots.representation(*value, 8)?;
                match published_context {
                    Some(previous) => slots.write_representation(*dst, previous)?,
                    None => write_u64(slots, *dst, 0)?,
                }
                *published_context = Some(next);
            },
            Op::ContextRestore { value } => {
                *published_context = Some(slots.representation(*value, 8)?);
            },
            Op::Foreign { site, block, moves } => {
                let errno = jai_ffi::errno();
                let symbol = foreign_symbol_or_stop!(&code.foreign[*site as usize].target, errno);
                let prepared = machine.prepare_foreign(
                    image,
                    &code.foreign[*site as usize],
                    symbol,
                    errno,
                    slots,
                    super::foreign::NativeCaller {
                        budget,
                        frames,
                        allocations: run_stack.allocations(),
                    },
                );
                return Ok(native_stop(
                    prepared,
                    native_custody,
                    super::binder_inputs::InputAction::Resolve {
                        frame: frame_index,
                        pc: instruction_pc,
                        base,
                        body: code.key.clone(),
                    },
                    Some((*block, *moves)),
                ));
            },
            Op::Suspend {
                dependency,
                block,
                moves,
            } => {
                apply_moves(slots, &code.moves[*moves as usize])?;
                frames.last_mut().expect("an active frame").pc = code.block_starts[*block as usize];
                return Ok(Stop::Suspended(dependency.clone()));
            },
            Op::Effect { site, block, moves } => {
                let effect = &code.effects[*site as usize];
                let access = channel_access();
                let request = machine
                    .descriptor_inputs(access)
                    .machine
                    .effect_request(image, effect, slots)?;
                *pending = Some(Pending::Site {
                    site: *site,
                    block: *block,
                    moves: *moves,
                    request: request.clone(),
                    completion: jai_comptime_protocol::HostReplySlot::new(),
                });
                return Ok(Stop::Effect(Box::new(request)));
            },
            Op::Asm { site } => {
                let site = &code.asm[*site as usize];
                let mut references = Vec::new();
                for (slot, _, size) in &site.inputs {
                    references.extend(
                        slots
                            .representation(*slot, *size as usize)?
                            .interpretations(0..*size as usize)
                            .map_err(|error| Fault::new(error.to_string()))?
                            .filter_map(|(interpretation, _)| match interpretation {
                                ReferenceInterpretation::Storage(reference) => {
                                    Some(reference.clone())
                                },
                                _ => None,
                            }),
                    );
                }
                let native_uses = match machine.memory.prepare_native_visibility(references)? {
                    super::memory::NativeVisibilityPreparation::Ready(uses) => uses,
                    super::memory::NativeVisibilityPreparation::BinderInput(demand) => {
                        let wait = super::binder_inputs::park(
                            demand,
                            super::binder_inputs::InputAction::Resolve {
                                frame: frame_index,
                                pc: instruction_pc,
                                base,
                                body: code.key.clone(),
                            },
                        );
                        return Ok(Stop::BinderInput(wait));
                    },
                };
                machine.memory.mark_foreign();
                let buffer = stack + site.buffer;
                machine.memory.fill(buffer, site.bytes, 0)?;
                for (slot, offset, size) in &site.inputs {
                    let bytes = slots.bytes(*slot, *size as usize)?;
                    machine.memory.write(buffer + offset, bytes)?;
                }
                // The region was assembled by the machine and runs over the
                // machine's own memory, which is this process's memory.
                let fp = native_environment
                    .get_or_insert_with(|| Box::new(jai_ffi::NativeEnvironment::ordinary()));
                // SAFETY: this activation owns the live frame buffer until the
                // assembled region returns; its transfer storage is not
                // borrowed as a Rust slice across the call.
                unsafe { site.run(buffer, fp)? };
                for (slot, offset, size, kind) in &site.results {
                    let bytes = machine.memory.bytes(buffer + offset, u64::from(*size))?;
                    put_foreign_slot(slots, *slot, *kind, &bytes)?;
                }
                drop(native_uses);
            },
            Op::ScalarIntrinsic {
                op,
                kind,
                dst,
                value,
                funnel,
            } => {
                use jai_semantic_model::FloatBits;
                match kind {
                    Kind::F32 | Kind::F64 => {
                        let input = match kind {
                            Kind::F32 => FloatBits::F32(read_f32(slots, *value)?.to_bits()),
                            _ => FloatBits::F64(read_f64(slots, *value)?.to_bits()),
                        };
                        let bits = match op.float(input) {
                            Some(FloatBits::F32(bits)) => u64::from(bits),
                            Some(FloatBits::F64(bits)) => bits,
                            None => return Err(Fault::new("invalid scalar intrinsic type")),
                        };
                        write_u64(slots, *dst, bits)?;
                    },
                    Kind::Int(w) => {
                        let a = read_int(slots, *value, *w)? as u128;
                        let operands = match *funnel {
                            Some([b, count]) => Some([
                                read_int(slots, b, *w)? as u128,
                                read_int(slots, count, *w)? as u128,
                            ]),
                            None => None,
                        };
                        let bits = op
                            .integer(w.repr().width, a, operands)
                            .ok_or_else(|| Fault::new("invalid scalar intrinsic type"))?;
                        // An identity funnel (including a rotation by a
                        // multiple of 64) returns one word unchanged; it stays
                        // an address like the identity `Rotl` in `carries_address`.
                        let selected = match (*funnel, operands) {
                            (Some([b, _]), Some([_, count])) if w.bits == 64 => op
                                .identity_operand(w.repr().width, count)
                                .map(|operand| if operand == 0 { *value } else { b }),
                            _ => None,
                        };
                        if let Some(slot) = selected
                            && slots.carries_address(slot)?
                        {
                            slots.write_interpretation(
                                *dst,
                                bits as u64,
                                ReferenceInterpretation::OpaqueAddress,
                            )?;
                        } else {
                            write_int(slots, *dst, *w, bits as i128)?;
                        }
                    },
                    _ => return Err(Fault::new("invalid scalar intrinsic type")),
                }
            },
            Op::DebugBreak => return Err(Fault::debug_break()),
            Op::Trap { kind } => {
                let behavior = match kind {
                    CheckKind::Null(_) => ProgramBehaviorKind::NullDereference,
                    CheckKind::Overflow => ProgramBehaviorKind::Overflow,
                    CheckKind::Assert => ProgramBehaviorKind::Assertion,
                };
                return Err(Fault::program_behavior(behavior, trap_message(*kind)));
            },
            Op::Unreachable => return Err(Fault::new("reached code marked unreachable")),
            Op::Unsupported { what } => {
                return Err(Fault::new(format!(
                    "compile-time execution does not support {what}"
                )));
            },
        }
    }
}

/// Derive tracked pointers from the existing reference, never from wrapped
/// address bits. For raw addresses preserve native vs. opaque provenance.
/// `displaced` follows [`place::displaces_by_address`]: an address-carrying
/// operand makes a numeric absolute result opaque. Tracked bases keep their
/// allocation and its bounds; native bases stay native.
fn write_pointer_result(
    slots: &mut SlotWindow<'_>,
    dst: Slot,
    pointer: Slot,
    displaced: bool,
    result: u64,
    derive: impl FnOnce(&StorageReference) -> Result<StorageReference, Fault>,
) -> Result<(), Fault> {
    let origin = slots.interpretation(pointer)?;
    if let Some(storage) = origin.and_then(ReferenceInterpretation::storage) {
        return slots.write_reference(dst, derive(storage)?);
    }
    let origin = match origin {
        Some(ReferenceInterpretation::NativePointer) => {
            Some(ReferenceInterpretation::NativePointer)
        },
        Some(ReferenceInterpretation::OpaqueAddress) => {
            Some(ReferenceInterpretation::OpaqueAddress)
        },
        Some(_) => {
            return Err(Fault::new(
                "a compiler or procedure reference cannot be used as a data pointer",
            ));
        },
        // Classify the base before displacement: a native base stays native.
        None => match place::RawOrigin::of_slot(slots, pointer)? {
            place::RawOrigin::Native => Some(ReferenceInterpretation::NativePointer),
            place::RawOrigin::Opaque => Some(ReferenceInterpretation::OpaqueAddress),
            place::RawOrigin::Absolute if displaced => Some(ReferenceInterpretation::OpaqueAddress),
            place::RawOrigin::Absolute => None,
        },
    };
    if let Some(origin) = origin {
        slots.write_interpretation(dst, result, origin)?;
    } else {
        write_u64(slots, dst, result)?;
    }
    Ok(())
}

/// Execute a decoded register-only instruction. Trace groups reuse the same
/// typed loads, metadata-preserving copies and arithmetic diagnostics.
pub(in crate::machine) fn execute_slot_op(
    op: &Op,
    slots: &mut SlotWindow<'_>,
    arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    warn: impl FnOnce(String),
) -> Result<(), Fault> {
    match op {
        Op::Word { dst, value } => write_u64(slots, *dst, *value)?,
        Op::Move { dst, src, size } => {
            slots.copy(*src, *dst, *size)?;
        },
        Op::Select {
            dst,
            condition,
            then_value,
            else_value,
            size,
        } => {
            let src = if slots.bytes(*condition, 1)?[0] != 0 {
                then_value
            } else {
                else_value
            };
            slots.copy(*src, *dst, *size)?;
        },
        Op::Int {
            op,
            width,
            rhs_width,
            overflow,
            dst,
            lhs,
            rhs,
        } => {
            let left = read_int(slots, *lhs, *width)?;
            let right = read_int(slots, *rhs, *rhs_width)?;
            let value = integer(
                *op,
                *width,
                *rhs_width,
                *overflow,
                arithmetic_overflow_check,
                (left, right),
                warn,
            )?;
            if width.bits == 64
                && arithmetic::carries_address(
                    *op,
                    (left, slots.carries_address(*lhs)?),
                    (right, rhs_width.bits == 64 && slots.carries_address(*rhs)?),
                )
            {
                slots.write_interpretation(
                    *dst,
                    value as u64,
                    ReferenceInterpretation::OpaqueAddress,
                )?;
            } else {
                write_int(slots, *dst, *width, value)?;
            }
        },
        Op::IntCompare {
            op,
            width,
            dst,
            lhs,
            rhs,
        } => {
            let (lhs, rhs) = (
                read_int(slots, *lhs, *width)?,
                read_int(slots, *rhs, *width)?,
            );
            let ordering = if width.signed {
                lhs.cmp(&rhs)
            } else {
                (lhs as u128).cmp(&(rhs as u128))
            };
            write_u64(slots, *dst, u64::from(op.test(ordering)))?;
        },
        Op::BytesEqual {
            equal,
            dst,
            lhs,
            rhs,
            size,
        } => {
            let same = slots.bytes(*lhs, *size as usize)? == slots.bytes(*rhs, *size as usize)?;
            write_u64(slots, *dst, u64::from(same == *equal))?;
        },
        Op::IntCast {
            dst,
            src,
            from,
            to,
            checked,
        } => {
            let value = read_int(slots, *src, *from)?;
            let value = normalization::integer_cast(value, *from, *to, *checked)?;
            if from.bits == to.bits {
                // Equal-width integer views preserve the original address
                // provenance when the conversion preserves all its bits.
                slots.copy(*src, *dst, u32::from(to.bits / 8))?;
            } else {
                write_int(slots, *dst, *to, value)?;
            }
        },
        _ => unreachable!("certified register-only instruction"),
    }
    Ok(())
}

pub(in crate::machine) fn write_procedure_address(
    machine: &mut Machine,
    frame: &Frame,
    slots: &mut SlotWindow<'_>,
    dst: Slot,
    function: u32,
) -> Result<(), Fault> {
    let value = machine.procedure_value(function, Some(trace_site(frame)))?;
    if let Some(reference) = machine.procedure_reference(function)? {
        slots.write_interpretation(dst, value, ReferenceInterpretation::Procedure(reference))?;
    } else {
        write_u64(slots, dst, value)?;
    }
    Ok(())
}

fn put_native_output(
    machine: &Machine,
    image: &Image<'_>,
    slots: &mut SlotWindow<'_>,
    output: Option<super::foreign::NativeReturn>,
) -> Result<(), Fault> {
    let Some(super::foreign::NativeReturn {
        slot,
        kind,
        ty,
        value,
    }) = output
    else {
        return Ok(());
    };
    let size = kind.size() as usize;
    let bytes = match &value {
        jai_ffi::FfiValue::Unit if size == 0 => &[][..],
        jai_ffi::FfiValue::Unit => {
            return Err(Fault::new(
                "a native result omitted its source-declared value",
            ));
        },
        jai_ffi::FfiValue::Scalar(value) => value
            .native()
            .get(..size)
            .ok_or_else(|| Fault::new("a native scalar result has the wrong source extent"))?,
        jai_ffi::FfiValue::Aggregate(bytes) => bytes.as_slice(),
    };
    let value = super::foreign_values::import_value(machine, image, ty, bytes)?;
    slots.put(slot, kind, value.representation())
}

fn null_check_message(site: jai_jir::NullCheckSite) -> String {
    match site {
        jai_jir::NullCheckSite::Dereference => {
            "Null pointer check failed: cannot dereference a null pointer.".into()
        },
        jai_jir::NullCheckSite::Argument(index) => format!(
            "Null pointer check failed: Argument {} is undergoing an automatic dereference, but the pointer is null.",
            index.get()
        ),
    }
}

fn trap_message(kind: CheckKind) -> String {
    match kind {
        CheckKind::Null(site) => null_check_message(site),
        CheckKind::Overflow => "integer overflow".into(),
        CheckKind::Assert => "assertion failed".into(),
    }
}
