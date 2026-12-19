//! C calling back into compile-time code.
//!
//! A `#c_call` procedure's value is the address of a native entry point, so C
//! can call it wherever the value reaches -- an argument, a struct field, a
//! table. The entry is a native bridge made the first time the value is
//! taken, and the machine maps its address back to the procedure, so Jai
//! calls through the same value stay on the machine. Repeated values from one
//! original executable share that entry. A Jai-convention procedure keeps its
//! canonical code cell: C cannot call one natively either.
//!
//! An exact reentry runs as a nested run of the published native invocation.
//! An admitted callback without that ancestry is a compilation service.
//! Required executable/reflection queries retain that C activation on its
//! entering thread while the coordinator prepares inputs. A fault cannot
//! unwind through C frames: it is recorded, C gets zero from this and later
//! callbacks of that invocation, and the fault is raised once C returns.
//! Raw VM reentry output follows that invocation's completion. The serial
//! session queues all callback output in capture order. Service faults remain
//! with the compilation. Other host stops require their explicit
//! service continuation.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::mem::ManuallyDrop;
use std::rc::Rc;
use std::sync::{Arc, OnceLock};

use jai_comptime_protocol::{HostEffectRequest, HostEffectResult};
use jai_ffi::{FfiValue, LibraryLease, NativeSignature, NativeSignatureKey};
use jai_semantic_model::ExecutableCallingConvention;

use super::exec::{self, DeferredOutput};
use super::{Fault, Machine, Procedure, ReferenceInterpretation};
use crate::execution_policy::CallbackOutput;

mod service;
pub use service::CompilationServiceActivation;
use service::{ServiceGuestAccess, ServiceInvocationScope};

/// The machine's native entry points and the state of the callbacks running
/// through them.
#[derive(Default)]
pub(super) struct Callbacks {
    /// Each procedure's value once taken.
    values: jai_base::HashMap<u32, ProcedureValue>,
}

#[derive(Default)]
pub(super) struct Invocations {
    invocations: jai_base::HashMap<InvocationId, Invocation>,
    next_invocation: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct InvocationId(u64);

struct Invocation {
    parent: InvocationParent,
    trap: Option<Trap>,
    call_trace: Vec<exec::ExecutionSite>,
    instructions: u64,
    budget: Option<crate::VmExecutionBudget>,
    arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
}

enum InvocationParent {
    /// The exact native root owns output captured from its reentrant callbacks.
    NativeRoot(VecDeque<CallbackOutput>),
    CompilationService(ServiceInvocationScope),
    Nested(InvocationId),
}

impl InvocationParent {
    fn invocation(&self) -> Option<InvocationId> {
        match self {
            Self::Nested(id) => Some(*id),
            Self::NativeRoot(_) | Self::CompilationService(_) => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ProcedureValue {
    CodeCell(u64),
    Native {
        route: jai_ffi::CallbackRouteHandle,
        identity: jai_semantic_model::AllocationIdentity,
    },
}

impl ProcedureValue {
    pub(super) fn address(&self) -> u64 {
        match self {
            Self::CodeCell(address) => *address,
            Self::Native { route, .. } => route.address().as_u64(),
        }
    }
}

impl Callbacks {
    pub(super) fn value(&self, function: u32) -> Option<ProcedureValue> {
        self.values.get(&function).copied()
    }

    pub(super) fn prepare_values(&mut self, count: usize) -> Result<(), Fault> {
        self.values
            .try_reserve(count)
            .map_err(|error| Fault::new(format!("cannot prepare procedure values: {error}")))
    }

    pub(super) fn publish_value(&mut self, function: u32, value: ProcedureValue) {
        self.values.insert(function, value);
    }

    pub(super) fn native_entry_identity(
        &self,
        function: u32,
    ) -> Option<jai_semantic_model::AllocationIdentity> {
        match self.values.get(&function)? {
            ProcedureValue::Native { identity, .. } => Some(*identity),
            ProcedureValue::CodeCell(_) => None,
        }
    }
}

impl Invocations {
    fn begin(
        &mut self,
        parent: InvocationParent,
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
        call_trace: Vec<exec::ExecutionSite>,
    ) -> InvocationId {
        let id = InvocationId(self.next_invocation);
        self.next_invocation = self
            .next_invocation
            .checked_add(1)
            .expect("native invocation identities are never reused");
        self.invocations.insert(id, Invocation {
            parent,
            trap: None,
            call_trace,
            instructions: 0,
            budget: budget.cloned(),
            arithmetic_overflow_check,
        });
        id
    }

    fn invocation(&self, id: InvocationId) -> &Invocation {
        self.invocations
            .get(&id)
            .expect("a published native invocation retains its callback state")
    }

    fn invocation_mut(&mut self, id: InvocationId) -> &mut Invocation {
        self.invocations
            .get_mut(&id)
            .expect("a published native invocation retains its callback state")
    }

    fn abandon_ancestry(&mut self, mut parent: Option<InvocationId>) -> Vec<Trap> {
        let mut discarded = Vec::new();
        while let Some(id) = parent {
            let invocation = self.invocation_mut(id);
            discarded.extend(invocation.trap.take());
            parent = invocation.parent.invocation();
        }
        discarded
    }

    fn root(&self, mut id: InvocationId) -> InvocationId {
        while let Some(parent) = self.invocation(id).parent.invocation() {
            id = parent;
        }
        id
    }

    pub(super) fn is_compilation_service(&self, id: InvocationId) -> bool {
        matches!(
            self.invocation(self.root(id)).parent,
            InvocationParent::CompilationService(_)
        )
    }

    /// Return the output only when this invocation descends from a service.
    /// Nested exact calls append directly to their owning root in capture order.
    fn retain_output(
        &mut self,
        id: InvocationId,
        output: CallbackOutput,
    ) -> Option<CallbackOutput> {
        let root = self.root(id);
        match &mut self.invocation_mut(root).parent {
            InvocationParent::NativeRoot(outputs) => {
                outputs.push_back(output);
                None
            },
            InvocationParent::CompilationService(_) => Some(output),
            InvocationParent::Nested(_) => unreachable!("the invocation root has no parent"),
        }
    }

    fn service_entry(&self, id: InvocationId) -> Option<Arc<CompilationServiceActivation>> {
        match &self.invocation(self.root(id)).parent {
            InvocationParent::CompilationService(scope) => Some(Arc::clone(&scope.entry)),
            InvocationParent::NativeRoot(_) => None,
            InvocationParent::Nested(_) => unreachable!("the invocation root has no parent"),
        }
    }

    fn trace(&self, mut id: InvocationId) -> Vec<exec::ExecutionSite> {
        let mut ancestry = Vec::new();
        loop {
            let invocation = self.invocation(id);
            ancestry.push(invocation.call_trace.as_slice());
            match invocation.parent.invocation() {
                Some(parent) => id = parent,
                None => break,
            }
        }
        ancestry.into_iter().rev().flatten().cloned().collect()
    }
}

/// Why a callback stopped before returning to C.
pub(super) enum Trap {
    Fault(Fault),
    Exit(i32),
    Panic(Box<dyn std::any::Any + Send>),
}

struct Reentry {
    world: Arc<super::MachineWorld>,
    creator_services: Option<std::rc::Weak<super::CreatorServices>>,
    invocation: InvocationId,
    local: Rc<super::local::Execution>,
    enclosing: Option<Rc<Reentry>>,
}

enum CallbackThread {
    Creator,
    Foreign,
    Worker,
}

/// Join custody outlasts the callback and its native TLS destructors. In
/// particular, do not retain the policy that owns this record here.
pub(crate) struct WorkerSource {
    pub(crate) world: Arc<super::MachineWorld>,
    pub(crate) product: Arc<super::ExecutableInputProduct>,
    pub(crate) location: super::StorageReference,
    pub(crate) registration: Option<exec::ExecutionSite>,
    _lease: Arc<super::native_resources::NativeResourceLease>,
}

impl WorkerSource {
    pub(crate) fn matches(
        &self,
        world: &Arc<super::MachineWorld>,
        location: &super::StorageReference,
    ) -> bool {
        Arc::ptr_eq(&self.world, world) && self.location.same_location(location)
    }
}

struct SharedCallback {
    service: CallbackService,
    signature: Arc<NativeSignature>,
    function: OnceLock<u32>,
}

/// The producer and policy outlive the launching invocation. Both native
/// callbacks and managed workers enter this service on their actual thread.
struct CallbackService {
    world: Arc<super::MachineWorld>,
    policy: Arc<crate::CompilationExecutionPolicy>,
    publisher: crate::CompilerServicePublisher,
    causal_clock: Arc<jai_engine::ExecutionCausalClock>,
    product: Arc<super::ExecutableInputProduct>,
    // A retained callback keeps the original producer's whole native
    // resource scope alive, because callback arguments can expose mappings
    // without a statically enumerable resource dependency.
    native_resource_lease: Option<Arc<super::native_resources::NativeResourceLease>>,
    name: String,
    registration: Option<exec::ExecutionSite>,
}

impl SharedCallback {
    fn dispatch(
        &self,
        arguments: &[FfiValue],
        thread: CallbackThread,
        environment: &mut jai_ffi::CallbackEnvironment<'_>,
    ) -> Option<FfiValue> {
        let function = *self.function.get()?;
        let reentry = Publication::current(&self.service.world);
        // Keep creator-thread idle callbacks inert, including during shutdown.
        if reentry.is_none()
            && matches!(&thread, CallbackThread::Creator)
            && !Publication::any_active()
        {
            return None;
        }
        let Some(reentry) = reentry else {
            // Another thread, or a native call of another machine, enters
            // through the shared route with its own compilation entry.
            return self
                .service
                .serve(thread, self.service.policy.budget(), |machine, _, _| {
                    Ok(machine.serve_callback(
                        function,
                        &self.signature,
                        arguments,
                        environment,
                        self.service.native_resource_lease.clone(),
                    ))
                })
                .ok()
                .flatten();
        };
        let _callback = self.service.policy.admit_callback()?;
        let mut machine = Machine::from_world(
            Arc::clone(&self.service.world),
            Rc::clone(&reentry.local),
            Arc::clone(&self.service.policy),
            reentry
                .creator_services
                .as_ref()
                .and_then(std::rc::Weak::upgrade),
            Some(reentry.invocation),
        );
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            machine.serve_callback(
                function,
                &self.signature,
                arguments,
                environment,
                self.service.native_resource_lease.as_ref().map(Arc::clone),
            )
        }));
        match result {
            Ok(value) => Some(value),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }
}

impl CallbackService {
    /// Err means this entry published an original failure. A refused entry
    /// or a service interrupted by somebody else's failure has no result.
    fn serve<T>(
        &self,
        thread: CallbackThread,
        budget: crate::VmExecutionBudget,
        invoke: impl FnOnce(&mut Machine, InvocationId, &crate::VmExecutionBudget) -> Result<T, Trap>,
    ) -> Result<Option<T>, crate::execution_policy::PublishedFailure> {
        let guest = match (Publication::service_guest(), &thread) {
            (Some(guest), _) => guest,
            (None, CallbackThread::Foreign | CallbackThread::Worker) => {
                ServiceGuestAccess::NativeThread
            },
            (None, CallbackThread::Creator) => return Ok(None),
        };
        let value = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let Some((_admission, scope)) = self
                .policy
                .admit_callback_entry(|| {
                    ServiceInvocationScope::enter(
                        &self.world,
                        Arc::clone(&self.product),
                        self.publisher.clone(),
                        guest,
                        budget.clone(),
                        &self.causal_clock,
                    )
                })
                .map_err(Trap::Fault)?
            else {
                return Ok(None);
            };
            let mut machine = Machine::from_world(
                Arc::clone(&self.world),
                Rc::new(super::local::Execution::new(self.world.memory.clone())),
                Arc::clone(&self.policy),
                None,
                None,
            );
            // Entry without an original invocation belongs to the
            // compilation, not whichever unrelated job is currently active.
            let invocation = machine.local.invocations.borrow_mut().begin(
                InvocationParent::CompilationService(scope),
                Some(&budget),
                self.policy.arithmetic(),
                Vec::new(),
            );
            machine.callback_invocation = Some(invocation);
            let value = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                invoke(&mut machine, invocation, &budget)
            }));
            let outcome = machine
                .local
                .invocations
                .borrow_mut()
                .invocations
                .remove(&invocation)
                .expect("a service retains its invocation until actual callback return");
            match value {
                Ok(value) => match outcome.trap {
                    Some(trap) => Err(trap),
                    None => value.map(Some),
                },
                Err(payload) => Err(Trap::Panic(payload)),
            }
        }));
        let (value, cause) = match value {
            Ok(Ok(value)) => (value, None),
            Ok(Err(trap)) => (None, Some(trap)),
            Err(payload) => (None, Some(Trap::Panic(payload))),
        };
        if let Some(cause) = cause {
            let cause = match cause {
                Trap::Fault(fault)
                    if matches!(
                        fault.kind,
                        super::FaultKind::Terminated(super::ExecutionTermination::CallbackFailed)
                    ) =>
                {
                    return Ok(None);
                },
                Trap::Fault(fault)
                    if matches!(thread, CallbackThread::Worker)
                        && matches!(
                            fault.kind,
                            super::FaultKind::Terminated(
                                super::ExecutionTermination::WorkerShutdown
                            )
                        ) =>
                {
                    // The native join owner reports the outstanding Thread.
                    return Ok(None);
                },
                Trap::Fault(mut fault) => {
                    let thread = match thread {
                        CallbackThread::Creator => "creator-thread",
                        CallbackThread::Foreign => "foreign-thread",
                        CallbackThread::Worker => "#run worker",
                    };
                    fault.message = format!("{thread} callback `{}`: {}", self.name, fault.message);
                    crate::CallbackCause::Fault(fault)
                },
                Trap::Exit(code) => crate::CallbackCause::Exit(code),
                Trap::Panic(payload) => crate::CallbackCause::Panic(payload),
            };
            self.policy.record_callback_failure(crate::CallbackFailure {
                callback: Arc::clone(&self.product),
                registration: self.registration.clone(),
                trace: Vec::new(),
                cause,
                _world: Arc::clone(&self.world),
            });
            Err(crate::execution_policy::PublishedFailure)
        } else {
            Ok(value)
        }
    }
}

pub(super) struct PreparedNativeCallback {
    shared: Arc<SharedCallback>,
    owner: Rc<super::CreatorServices>,
    registration: RefCell<Option<jai_ffi::CallbackRegistration>>,
    value: ProcedureValue,
}

impl PreparedNativeCallback {
    pub(super) fn value(&self) -> ProcedureValue {
        self.value
    }

    pub(super) fn bind_function(&self, function: u32) {
        assert_eq!(*self.shared.function.get_or_init(|| function), function);
    }

    pub(super) fn publish(&self) {
        if let Some(registration) = self.registration.borrow_mut().take() {
            self.owner
                .execution
                .retain_callback(registration, &self.shared.service.world);
        }
    }
}

impl Machine {
    pub(super) fn entered_execution(&self) -> Option<super::native_activation::EnteredExecution> {
        if let Some(entry) = self
            .callback_invocation
            .and_then(|invocation| self.local.invocations.borrow().service_entry(invocation))
        {
            return Some(super::native_activation::EnteredExecution::CompilationService(entry));
        }
        self.entered_native_execution()
            .map(super::native_activation::EnteredExecution::Native)
    }

    /// Results and callback stores publish edges under the same native-route
    /// custody. Drop redundant uses after releasing the custody lock.
    pub(super) fn retain_callback_native_uses(&self, uses: Vec<super::memory::NativeStorageUse>) {
        if uses.is_empty() {
            return;
        }
        let mut redundant = Vec::new();
        {
            let mut custody = jai_ffi::lock_preserving_errno(&self.callback_result_custody)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for usage in uses {
                match custody.entry(usage.backing_key()) {
                    std::collections::btree_map::Entry::Occupied(_) => {
                        redundant.push(usage);
                    },
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        slot.insert(usage);
                    },
                }
            }
        }
        drop(redundant);
    }

    /// The value procedure `function` has: its native entry when it is a
    /// `#c_call` procedure, which C can call, and its code cell otherwise.
    pub(super) fn procedure_value(
        &mut self,
        function: u32,
        registration_site: Option<exec::ExecutionSite>,
    ) -> Result<u64, Fault> {
        let scrutinee_value = self.procedures().callbacks.values.get(&function).copied();
        if let Some(value) = scrutinee_value {
            return Ok(value.address());
        }
        let source = self.procedures().functions[function as usize]
            .body_source()
            .map(|(product, key)| (Arc::clone(product), key.clone()));
        let Some((product, key)) = source else {
            return Ok(self.code_cell(function));
        };
        let image = product.image();
        let body = product
            .function_for(&key)
            .ok_or_else(|| Fault::new(format!("no executable body for {key:?}")))?;
        let signature = body
            .signatures
            .get(&body.signature)
            .ok_or_else(|| Fault::new(format!("the body {key:?} has no signature")))?;
        if signature.calling_convention != ExecutableCallingConvention::C || signature.has_context()
        {
            let cell = self.canonical_procedure_cell(function, &key, image.target);
            self.procedures()
                .callbacks
                .values
                .insert(function, ProcedureValue::CodeCell(cell));
            if let Some(reference) = self.procedure_reference(function)? {
                self.memory
                    .register_issued_reference(cell, ReferenceInterpretation::Procedure(reference));
            }
            return Ok(cell);
        }
        if let Some(address) =
            self.query_procedure_value(&product, function, registration_site.clone())?
        {
            return Ok(address);
        }
        let prepared = self.prepare_native_callback(
            Arc::clone(&product),
            self.procedure_name(function),
            registration_site,
        )?;
        prepared.bind_function(function);
        let candidate = prepared.value();
        let canonical = {
            let mut procedures = self.procedures();
            procedures
                .callbacks
                .values
                .entry(function)
                .or_insert(candidate)
                .address()
        };
        if canonical == candidate.address() {
            prepared.publish();
        }
        if let Some(reference) = self.procedure_reference(function)? {
            self.memory.register_issued_reference(
                canonical,
                ReferenceInterpretation::Procedure(reference),
            );
        }
        Ok(canonical)
    }

    pub(super) fn prepare_native_callback(
        &self,
        product: Arc<super::ExecutableInputProduct>,
        name: String,
        registration_site: Option<exec::ExecutionSite>,
    ) -> Result<PreparedNativeCallback, Fault> {
        let image = product.image();
        let body = product
            .function()
            .ok_or_else(|| Fault::new("a prepared callback has no original body"))?;
        let signature = body
            .signatures
            .get(&body.signature)
            .ok_or_else(|| Fault::new("a prepared callback has no original signature"))?;
        if signature.variadic || signature.returns.len() > 1 {
            return Err(Fault::new(format!(
                "`{name}` cannot be called from C at compile time: it is variadic or has more than one result"
            )));
        }
        let signature = Arc::new(
            NativeSignature::prepare(
                image.types,
                image.aggregates,
                image.target,
                &name,
                &NativeSignatureKey {
                    calling_convention: signature.calling_convention,
                    has_context: signature.has_context(),
                    arguments: signature.parameters.clone(),
                    result: signature.returns.first().copied(),
                    fixed_arguments: None,
                    forced_sret: false,
                },
            )
            .map_err(Fault::foreign)?,
        );
        let creator_services = Rc::clone(self.creator_services()?);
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
            .transpose()?
            // A private publication has no external admission. Its direct
            // resources last until the last run/registration clone drops.
            .or_else(|| self.publication_lease().cloned());
        let identity = jai_semantic_model::AllocationIdentity::fresh()
            .map_err(|error| Fault::new(error.to_string()))?;
        let shared = Arc::new(SharedCallback {
            service: CallbackService {
                world: Arc::clone(&self.world),
                policy: Arc::clone(&self.execution_policy),
                publisher: creator_services.execution.services().publisher(),
                causal_clock: Arc::clone(creator_services.execution.causal_clock()),
                product,
                native_resource_lease,
                name,
                registration: registration_site,
            },
            signature: Arc::clone(&signature),
            function: OnceLock::new(),
        });
        let local = Arc::clone(&shared);
        let foreign = Arc::clone(&shared);
        let handler = move |arguments: &[FfiValue], fp: &mut jai_ffi::NativeFpSnapshot| {
            jai_ffi::CallbackEnvironment::enter(fp, |environment| {
                local.dispatch(arguments, CallbackThread::Creator, environment)
            })
        };
        let registration = jai_ffi::callback(signature, handler, move |arguments, fp| {
            jai_ffi::CallbackEnvironment::enter(fp, |environment| {
                foreign.dispatch(arguments, CallbackThread::Foreign, environment)
            })
        })
        .map_err(|error| Fault::new(format!("cannot make a native entry: {error}")))?;
        let route = registration.route();
        Ok(PreparedNativeCallback {
            shared,
            owner: creator_services,
            registration: RefCell::new(Some(registration)),
            value: ProcedureValue::Native { route, identity },
        })
    }

    pub(super) fn retain_callback_library(
        &self,
        function: u32,
        lease: LibraryLease,
    ) -> Result<(), Fault> {
        let Some(ProcedureValue::Native { route, .. }) =
            self.procedures().callbacks.values.get(&function).copied()
        else {
            return Err(Fault::new(
                "a native callback procedure has no retained registration owner",
            ));
        };
        route
            .retain_library(lease)
            .map_err(|error| Fault::new(error.to_string()))
    }

    /// The procedure whose native entry is `address`. Calls never select a
    /// procedure by address bits; this lookup exists only for tests.
    #[cfg(test)]
    pub(super) fn callback_procedure(&self, address: u64) -> Option<u32> {
        self.procedures()
            .callbacks
            .values
            .iter()
            .find_map(|(function, value)| {
                (matches!(value, ProcedureValue::Native { .. }) && value.address() == address)
                    .then_some(*function)
            })
    }

    /// Run `call` with this machine published to the callbacks C makes
    /// while it runs, retaining its return and whatever stopped a callback. `call` must
    /// not reach the machine except through those callbacks.
    #[cfg(test)]
    pub(super) fn call_native_function<T>(
        &mut self,
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
        caller_frames: &[exec::Frame],
        call: impl FnOnce() -> T,
    ) -> Result<CallReturn<T>, Fault> {
        self.call_native_function_inner(
            None,
            budget,
            arithmetic_overflow_check,
            exec::trace_frames(caller_frames),
            call,
        )
    }

    pub(super) fn call_native_function_for_run<T>(
        &mut self,
        callback_instruction_count: &mut u64,
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
        caller_trace: Vec<exec::ExecutionSite>,
        call: impl FnOnce() -> T,
    ) -> Result<CallReturn<T>, Fault> {
        self.call_native_function_inner(
            Some(callback_instruction_count),
            budget,
            arithmetic_overflow_check,
            caller_trace,
            call,
        )
    }

    fn call_native_function_inner<T>(
        &mut self,
        callback_instruction_count: Option<&mut u64>,
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
        caller_trace: Vec<exec::ExecutionSite>,
        call: impl FnOnce() -> T,
    ) -> Result<CallReturn<T>, Fault> {
        let creator_services = self.creator_services.as_ref().map(Rc::clone);
        let parent = self.callback_invocation;
        let invocation = self.local.invocations.borrow_mut().begin(
            parent.map_or_else(
                || InvocationParent::NativeRoot(VecDeque::new()),
                InvocationParent::Nested,
            ),
            budget,
            arithmetic_overflow_check,
            caller_trace,
        );
        let world = Arc::clone(&self.world);
        let local = Rc::clone(&self.local);
        let value = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _published =
                Publication::new(&world, creator_services.as_ref(), invocation, &local);
            call()
        }));
        let mut outcome = self
            .local
            .invocations
            .borrow_mut()
            .invocations
            .remove(&invocation)
            .expect("a returning native call owns its callback state");
        let callback_instructions = outcome.instructions;
        if let Some(instruction_count) = callback_instruction_count {
            *instruction_count = instruction_count.saturating_add(callback_instructions);
        } else {
            self.record_instructions(self.instructions().saturating_add(callback_instructions));
        }
        let output = match &mut outcome.parent {
            InvocationParent::NativeRoot(output) => std::mem::take(output),
            InvocationParent::Nested(_) => VecDeque::new(),
            InvocationParent::CompilationService(_) => {
                unreachable!("a native call is not a service entry")
            },
        };
        let value = match value {
            Ok(value) => value,
            Err(payload) => {
                // There is no returning run to deliver this prefix. Keep its
                // original source and world for the compilation's output pump.
                self.execution_policy.record_callback_outputs(output);
                let discarded = self
                    .local
                    .invocations
                    .borrow_mut()
                    .abandon_ancestry(outcome.parent.invocation());
                drop(discarded);
                drop(outcome);
                std::panic::resume_unwind(payload);
            },
        };
        let trap = outcome.trap.take();
        let output = if matches!(&trap, Some(Trap::Panic(_))) {
            self.execution_policy.record_callback_outputs(output);
            let discarded = self
                .local
                .invocations
                .borrow_mut()
                .abandon_ancestry(outcome.parent.invocation());
            drop(discarded);
            VecDeque::new()
        } else {
            output.into_iter().map(|output| output.output).collect()
        };
        Ok(CallReturn {
            value,
            trap,
            output,
        })
    }

    fn procedure_name(&self, function: u32) -> String {
        let source = self
            .procedures()
            .functions
            .get(function as usize)
            .and_then(Procedure::body_source)
            .map(|(product, key)| (Arc::clone(product), key.clone()));
        let body_name = source.as_ref().and_then(|(product, key)| {
            product
                .function_for(key)
                .and_then(|function| function.debug_name.clone())
        });
        if let Some(name) = body_name {
            return name;
        }
        let procedures = self.procedures();
        match procedures.names.get(&function) {
            Some(symbol) => jai_jir::symbol_source_name(symbol).to_owned(),
            None => match procedures.functions.get(function as usize) {
                Some(Procedure::Undecoded { key, .. }) => format!("{key:?}"),
                Some(Procedure::Decoded(code)) => format!("{:?}", code.key),
                Some(Procedure::Unavailable(message)) => message.clone(),
                None => format!("procedure {function}"),
            },
        }
    }

    /// Transfer the exact Jai argument, not its address bits, into an
    /// independently admitted VM. The join owner never receives a C pointer.
    pub(super) fn start_worker(
        &self,
        caller: &super::ExecutableInputProduct,
        entry: &super::ExactProcedureRef,
        storage: &super::StorageReference,
        pointer: jai_semantic_model::TypeId,
        registration: Option<exec::ExecutionSite>,
    ) -> Result<u64, Fault> {
        let product = entry.product();
        let signature = product
            .function()
            .and_then(|body| body.signatures.get(&body.signature))
            .ok_or_else(|| Fault::new("thread entry has no signature"))?;
        if product.identity() != caller.identity()
            || product.service_owner().is_some()
            || product.optional_certified_reference()?.is_none()
            || signature.calling_convention != ExecutableCallingConvention::Jai
            || signature.has_context()
            || signature.variadic
            || !signature.returns.is_empty()
            || signature.parameters.as_slice() != [pointer]
        {
            return Err(Fault::new("expected the original no-context Thread entry"));
        }
        let clock = if let Some(services) = &self.creator_services {
            Arc::clone(services.execution.causal_clock())
        } else {
            let parent = self
                .callback_invocation
                .and_then(|id| self.local.invocations.borrow().service_entry(id))
                .ok_or_else(|| Fault::new("thread has no compilation service owner"))?;
            Arc::clone(parent.clock())
        };
        let lease = self
            .publication_lease()
            .filter(|lease| lease.is_private_to(self))
            .ok_or_else(|| Fault::new("thread needs its producer's private resource lease"))?;
        let service = CallbackService {
            world: Arc::clone(&self.world),
            policy: Arc::clone(&self.execution_policy),
            publisher: self.compiler_services.clone(),
            causal_clock: clock,
            product: Arc::clone(product),
            native_resource_lease: Some(Arc::clone(lease)),
            name: "Thread".into(),
            registration: registration.clone(),
        };
        let argument = storage.pointer_representation();
        let budget = self.execution_policy.budget();
        let source = WorkerSource {
            world: Arc::clone(&self.world),
            product: Arc::clone(product),
            location: storage.clone(),
            registration,
            _lease: Arc::clone(lease),
        };
        // Starting is admitted at the native boundary. The child has its
        // own execution stack; it does not reenter the parent's C frame.
        self.execution_policy
            .start_worker(source, budget.clone(), move || {
                service
                    .serve(
                        CallbackThread::Worker,
                        budget,
                        |machine, invocation, budget| {
                            machine.publication = Some(std::cell::OnceCell::from(
                                service
                                    .native_resource_lease
                                    .clone()
                                    .expect("worker publication"),
                            ));
                            let argument = super::ExecutionArgument::encoded(argument, machine);
                            machine.run_callback(
                                invocation,
                                Some(budget),
                                service.policy.arithmetic(),
                                Arc::clone(&service.product),
                                vec![argument],
                                None,
                                service.native_resource_lease.clone(),
                            )?;
                            Ok(())
                        },
                    )
                    .map(drop)
            })
    }

    /// Run `function` for C with `arguments`, and answer C with its result.
    fn serve_callback(
        &mut self,
        function: u32,
        signature: &NativeSignature,
        arguments: &[FfiValue],
        environment: &mut jai_ffi::CallbackEnvironment<'_>,
        native_resource_lease: Option<Arc<super::native_resources::NativeResourceLease>>,
    ) -> FfiValue {
        // Both synchronous reentry and independent C threads enter here.
        self.loader_admission = jai_ffi::NativeLoaderAdmission::Callback;
        let invocation = self
            .callback_invocation
            .expect("an entering callback retains its exact native invocation");
        let (budget, arithmetic_overflow_check) = {
            let invocations = self.local.invocations.borrow();
            let state = invocations.invocation(invocation);
            if state.trap.is_some() {
                return FfiValue::Unit;
            }
            (state.budget.clone(), state.arithmetic_overflow_check)
        };
        // Each reentry has a fresh Machine. A callback which itself publishes
        // another callback passes on its own custody, never the caller's.
        if let Some(lease) = native_resource_lease
            .as_ref()
            .filter(|lease| lease.is_private_to(self))
        {
            self.publication = Some(std::cell::OnceCell::from(Arc::clone(lease)));
        }
        self.memory.mark_foreign();
        let arguments = (|| {
            let procedure = self
                .procedure_reference(function)?
                .ok_or_else(|| Fault::new("a native callback has no original executable image"))?;
            let image = procedure.product().image();
            let arguments = signature
                .arguments()
                .iter()
                .zip(signature.plan().canonical().parameters())
                .zip(signature.argument_types())
                .zip(arguments)
                .map(|(((kind, plan), ty), value)| {
                    let bytes = value
                        .native_bytes(*kind, plan.value().layout().size() as usize)
                        .expect("the bridge decodes each argument through its prepared signature");
                    super::foreign_values::import_value(self, &image, *ty, bytes)
                })
                .collect::<Result<Vec<_>, Fault>>()?;
            Ok((Arc::clone(procedure.product()), arguments))
        })();
        let (product, arguments) = match arguments {
            Ok(arguments) => arguments,
            Err(fault) => {
                self.local
                    .invocations
                    .borrow_mut()
                    .invocation_mut(invocation)
                    .trap = Some(Trap::Fault(fault));
                return FfiValue::Unit;
            },
        };
        let parent_instructions = self.instructions();
        self.record_instructions(0);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.run_callback(
                invocation,
                budget.as_ref(),
                arithmetic_overflow_check,
                product,
                arguments,
                Some(environment),
                native_resource_lease,
            )
        }));
        let instruction_count = match &outcome {
            Ok(Ok((results, _))) => results.instruction_count(),
            Ok(Err(_)) | Err(_) => self.instructions(),
        };
        self.record_instructions(parent_instructions);
        {
            let mut invocations = self.local.invocations.borrow_mut();
            let state = invocations.invocation_mut(invocation);
            state.instructions = state.instructions.saturating_add(instruction_count);
        }
        let trap = match outcome {
            Ok(Ok((results, _activation))) => match signature.result() {
                Some(kind) => match (|| -> Result<_, Fault> {
                    let frames = results.native_stack_references()?;
                    let references = results.native_references(&self.memory, kind, &frames)?;
                    let product = self
                        .procedures()
                        .functions
                        .get(function as usize)
                        .and_then(Procedure::body_source)
                        .map(|(product, _)| Arc::clone(product))
                        .ok_or_else(|| Fault::new("a callback result has no source image"))?;
                    let result_type = signature
                        .result_type()
                        .ok_or_else(|| Fault::new("a callback result has no source type"))?;
                    let value = results
                        .image
                        .values
                        .first()
                        .ok_or_else(|| Fault::new("a native callback result is missing"))?;
                    let uses = loop {
                        match self.prepare_native_value_visibility(
                            &product.image(),
                            Some(result_type),
                            value,
                            references.clone(),
                            &frames,
                            budget.as_ref(),
                        ) {
                            Ok(super::memory::NativeVisibilityPreparation::Ready(uses)) => {
                                break uses;
                            },
                            Ok(super::memory::NativeVisibilityPreparation::BinderInput(_)) => {
                                return Err(Fault::new(
                                    "a callback result requires its original qualified binder input",
                                ));
                            },
                            Err(mut fault) => match &mut fault.kind {
                                super::FaultKind::GlobalInputRequired(wait) => {
                                    if wait.source.is_none() {
                                        wait.source = product.source_span();
                                    }
                                    let reply = match self.query_global_input(&product, wait)? {
                                        Some(reply) => reply,
                                        None if wait.ticket().outcome().is_some() => {
                                            super::GlobalInputReply::new(wait)
                                        },
                                        None => {
                                            return Err(Fault::new(
                                                "callback result requires its original global coordinator",
                                            ));
                                        },
                                    };
                                    match self.apply_global_input(
                                        &product,
                                        &reply.wait,
                                        &mut super::Registers::default(),
                                    ) {
                                        Ok(()) => {},
                                        Err(exec::GlobalInputError::Fault(fault)) => {
                                            return Err(fault);
                                        },
                                        Err(exec::GlobalInputError::Refused(reason)) => {
                                            return Err(Fault::new(format!(
                                                "callback result global reply was refused: {reason:?}",
                                            )));
                                        },
                                    }
                                },
                                super::FaultKind::ReflectionRequired(source) => {
                                    // The C activation and completed raw return
                                    // remain here. The coordinator prepares only
                                    // the missing immutable source product.
                                    self.require_type_reflection(&product, *source)?;
                                },
                                _ => return Err(fault),
                            },
                        }
                    };
                    let native = match kind {
                        jai_ffi::NativeValueKind::Aggregate => {
                            FfiValue::Aggregate(super::foreign_values::marshal_aggregate(
                                value.len(),
                                signature.result_padding(),
                                |payload| value.initialized_bytes(payload),
                            )?)
                        },
                        jai_ffi::NativeValueKind::Scalar(_) => {
                            FfiValue::from_native(kind, results.bytes(0)?)
                        },
                    };
                    Ok((native, uses))
                })() {
                    Ok((value, uses)) => {
                        self.retain_callback_native_uses(uses);
                        return value;
                    },
                    Err(fault) => {
                        self.local
                            .invocations
                            .borrow_mut()
                            .invocation_mut(invocation)
                            .trap = Some(Trap::Fault(fault));
                        return FfiValue::Unit;
                    },
                },
                None => return FfiValue::Unit,
            },
            Ok(Err(trap)) => trap,
            Err(payload) => Trap::Panic(payload),
        };
        self.local
            .invocations
            .borrow_mut()
            .invocation_mut(invocation)
            .trap = Some(trap);
        FfiValue::Unit
    }

    fn run_callback(
        &mut self,
        invocation: InvocationId,
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
        product: Arc<super::ExecutableInputProduct>,
        arguments: Vec<super::ExecutionArgument>,
        environment: Option<&mut jai_ffi::CallbackEnvironment<'_>>,
        native_resource_lease: Option<Arc<super::native_resources::NativeResourceLease>>,
    ) -> Result<(Arc<exec::RawReturn>, super::Activation), Trap> {
        let activation = self
            .prepare_callback_activation_with_native_resource_lease(
                Arc::clone(&product),
                budget.cloned(),
                arithmetic_overflow_check,
                environment.as_deref().map_or_else(
                    jai_ffi::NativeEnvironment::ordinary,
                    jai_ffi::CallbackEnvironment::execution,
                ),
                native_resource_lease,
            )
            .map_err(Trap::Fault)?;
        let service = {
            let invocations = self.local.invocations.borrow();
            match &invocations.invocation(invocation).parent {
                InvocationParent::CompilationService(scope) => Some(Arc::clone(&scope.entry)),
                _ => None,
            }
        };
        if let Some(service) = service {
            service
                .bind_activation(self, &activation, &product)
                .map_err(Trap::Fault)?;
        }
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.execute_callback_activation(invocation, &activation, &product, &arguments)
        }));
        if let Some(environment) = environment {
            activation
                .finish_callback(self, environment)
                .expect("a callback's own idle activation is observable");
        }
        match outcome {
            Ok(result) => result.map(|returned| (returned, activation)),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    fn execute_callback_activation(
        &mut self,
        invocation: InvocationId,
        activation: &super::Activation,
        product: &Arc<super::ExecutableInputProduct>,
        arguments: &[super::ExecutionArgument],
    ) -> Result<Arc<exec::RawReturn>, Trap> {
        let input = activation.prepared_input(self);
        let mut stop = self
            .start(activation, input, arguments)
            .map_err(|refused| {
                Trap::Fault(Fault::new(format!(
                    "callback entry was refused: {:?}",
                    refused.reason
                )))
            })?;
        loop {
            match stop {
                super::ActivationStop::Returned => {
                    return Ok(callback_observation(self, activation)
                        .returned
                        .expect("a returned callback retains its result"));
                },
                super::ActivationStop::Failed => {
                    return Err(Trap::Fault(
                        callback_observation(self, activation)
                            .fault
                            .expect("a failed callback retains its fault"),
                    ));
                },
                super::ActivationStop::GlobalInput(wait) => {
                    let reply = match self
                        .query_global_input(product, &wait)
                        .map_err(Trap::Fault)?
                    {
                        Some(reply) => reply,
                        None if wait.ticket().outcome().is_some() => {
                            super::GlobalInputReply::new(&wait)
                        },
                        None => return Err(Trap::Fault(
                            self.callback_refusal(
                                activation,
                                "the pending callback global has no original coordinator service"
                                    .into(),
                            ),
                        )),
                    };
                    stop = self
                        .advance(activation, super::ResumeRequest {
                            expected_program: product.incarnation(),
                            input: super::ResumeInput::GlobalInput(Box::new(reply)),
                        })
                        .map_err(|refused| {
                            Trap::Fault(self.callback_refusal(
                                activation,
                                format!("callback global resume was refused: {:?}", refused.reason),
                            ))
                        })?;
                },
                super::ActivationStop::BinderInput(_) => {
                    return Err(Trap::Fault(self.callback_refusal(
                        activation,
                        "a pending compile-time input is not available during a C callback".into(),
                    )));
                },
                super::ActivationStop::Exited => {
                    return Err(Trap::Exit(
                        callback_observation(self, activation)
                            .exit_code
                            .expect("an exited callback retains its status"),
                    ));
                },
                super::ActivationStop::Dependency(wait) => {
                    return Err(Trap::Fault(self.callback_refusal(
                        activation,
                        format!(
                            "compile-time code C calls back cannot wait for `{}`",
                            wait.name
                        ),
                    )));
                },
                super::ActivationStop::HostEffect(wait) => {
                    if let HostEffectRequest::Output { bytes, .. } = &wait.request {
                        let bytes_written = bytes.len() as u64;
                        let mut trace = self.local.invocations.borrow().trace(invocation);
                        trace.extend(
                            activation
                                .trace(self)
                                .expect("a callback's own idle activation is observable"),
                        );
                        let output = CallbackOutput {
                            output: DeferredOutput {
                                trace,
                                request: wait.request,
                            },
                            callback: Arc::clone(product),
                            world: Arc::clone(&self.world),
                        };
                        // Capture in order, even when an exact callback signals
                        // a worker before its enclosing C call has returned.
                        let service_output = if self.execution_policy.session_output() {
                            Some(output)
                        } else {
                            self.local
                                .invocations
                                .borrow_mut()
                                .retain_output(invocation, output)
                        };
                        if let Some(output) = service_output {
                            self.execution_policy.record_callback_outputs([output]);
                        }
                        *wait.reply_slot.try_write().map_err(|_| {
                            Trap::Fault(self.callback_refusal(
                                activation,
                                "callback output reply is busy".into(),
                            ))
                        })? = Some(crate::HostCompletion::Returned(Ok(
                            HostEffectResult::Output { bytes_written },
                        )));
                        stop = self
                            .advance(activation, super::ResumeRequest {
                                expected_program: product.incarnation(),
                                input: super::ResumeInput::ApplyCapturedReply,
                            })
                            .map_err(|refused| {
                                Trap::Fault(self.callback_refusal(
                                    activation,
                                    format!(
                                        "callback output resume was refused: {:?}",
                                        refused.reason
                                    ),
                                ))
                            })?;
                        continue;
                    }
                    if self
                        .local
                        .invocations
                        .borrow()
                        .is_compilation_service(invocation)
                    {
                        let service = match &wait.request {
                            HostEffectRequest::Output { .. } => unreachable!(),
                            HostEffectRequest::CallForeignByName { .. } => {
                                "host-performed foreign call"
                            },
                            HostEffectRequest::CompilerWorkspace { .. } => {
                                "Compiler workspace operation"
                            },
                        };
                        return Err(Trap::Fault(self.callback_refusal(activation, format!(
                            "{service} is unavailable from a foreign-thread callback because it requires coordinator-local compiler services"
                        ))));
                    }
                    return Err(Trap::Fault(
                        self.callback_refusal(activation, callback_refusal(&wait.request)),
                    ));
                },
                super::ActivationStop::Retired => {
                    return Err(Trap::Fault(Fault::new(
                        "callback activation was retired before completion",
                    )));
                },
            };
        }
    }

    fn callback_refusal(&self, activation: &super::Activation, message: String) -> Fault {
        let mut fault = Fault::new(message);
        let trace = activation
            .trace(self)
            .expect("a callback's own idle activation is observable");
        fault.capture_halt(trace.last());
        fault.trace = trace;
        fault
    }
}

std::thread_local! {
    // Native TLS destructors may call back into Jai. Keep the index usable
    // during teardown; each Publication restores its prior node, leaving the
    // idle index empty rather than retaining an allocation at thread exit.
    static NATIVE_INVOCATION: ManuallyDrop<Cell<Option<Rc<Reentry>>>> =
        const { ManuallyDrop::new(Cell::new(None)) };
}

struct Publication {
    entered: Rc<Reentry>,
}

impl Publication {
    /// Borrow actual enclosing guest access while keeping service identity
    /// independent of the executable and native command that called into C.
    fn service_guest() -> Option<ServiceGuestAccess> {
        let entered = NATIVE_INVOCATION.with(|current| {
            let original = current.take();
            let entered = original.as_ref().map(Rc::clone);
            current.set(original);
            entered
        })?;
        let service = entered
            .local
            .invocations
            .borrow()
            .service_entry(entered.invocation);
        let parent = service
            .map(super::native_activation::EnteredExecution::CompilationService)
            .or_else(|| {
                super::native_activation::EnteredNativeExecution::for_local(&entered.local)
                    .map(super::native_activation::EnteredExecution::Native)
            });
        Some(parent.map_or(
            ServiceGuestAccess::InlineNative,
            ServiceGuestAccess::Entered,
        ))
    }

    fn new(
        world: &Arc<super::MachineWorld>,
        creator_services: Option<&Rc<super::CreatorServices>>,
        invocation: InvocationId,
        local: &Rc<super::local::Execution>,
    ) -> Self {
        let entered = NATIVE_INVOCATION.with(|current| {
            let entered = Rc::new(Reentry {
                world: Arc::clone(world),
                creator_services: creator_services.map(Rc::downgrade),
                invocation,
                local: Rc::clone(local),
                enclosing: current.take(),
            });
            current.set(Some(Rc::clone(&entered)));
            entered
        });
        Self { entered }
    }

    fn any_active() -> bool {
        NATIVE_INVOCATION.with(|current| {
            let entered = current.take();
            let active = entered.is_some();
            current.set(entered);
            active
        })
    }

    fn current(world: &Arc<super::MachineWorld>) -> Option<Rc<Reentry>> {
        NATIVE_INVOCATION.with(|current| {
            let enclosing = current.take();
            let matched =
                std::iter::successors(enclosing.as_ref(), |entry| entry.enclosing.as_ref())
                    .find(|entry| Arc::ptr_eq(&entry.world, world))
                    .cloned();
            current.set(enclosing);
            matched
        })
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        let removed =
            NATIVE_INVOCATION.with(|current| current.replace(self.entered.enclosing.clone()));
        debug_assert!(
            removed
                .as_ref()
                .is_some_and(|entry| Rc::ptr_eq(entry, &self.entered)),
            "native invocation publications unwind on their entering stack"
        );
        drop(removed);
    }
}

/// A completed native call retains its return even when a callback stopped.
pub(super) struct CallReturn<T> {
    pub(super) value: T,
    pub(super) trap: Option<Trap>,
    pub(super) output: VecDeque<DeferredOutput>,
}

/// The host's answer to `request`, given where the host cannot be asked.
fn callback_refusal(request: &HostEffectRequest) -> String {
    let refused = match request {
        HostEffectRequest::Output { .. } => {
            unreachable!("callback output is retained before refusal")
        },
        HostEffectRequest::CallForeignByName { .. } => "a foreign call the host performs",
        HostEffectRequest::CompilerWorkspace { .. } => {
            "a Compiler workspace operation the host performs"
        },
    };
    format!(
        "{refused} cannot be used inside a C callback: the compiler performs it between steps of a run, and a run C called into cannot stop until it returns to C"
    )
}

/// Observe a callback's own Activation between its segments.
///
/// The callback machine prepared this Activation and no segment is executing
/// it, so a refusal is an invariant breach rather than absence.
fn callback_observation(
    machine: &super::Machine,
    activation: &super::Activation,
) -> super::ActivationObservation {
    activation
        .observe(machine)
        .expect("a callback's own idle activation is observable")
}
