//! Byte-addressed execution of JIR.
//!
//! Compile-time code runs over the same bytes native code would see: every
//! value has its target layout, memory is one [`Arena`] whose addresses are
//! host addresses, and places resolve to addresses through the byte offsets
//! JIR already carries. Nothing is modelled symbolically, so Jai code that
//! reinterprets memory (allocators, `Type_Info` reflection, formatting,
//! `memcpy`) behaves at compile time exactly as it does natively.
//!
//! A function is decoded once into [`decode::Code`]: operations over `u32`
//! slot indices, specialized by type, with place addresses precomputed as
//! [`decode::Recipe`]s. Frames live on an explicit stack so execution can stop
//! at a host effect and resume later.
//!
//! Two designs lost to this one. A symbolic interpreter (integers as big
//! integers, aggregates keyed by member name, pointers as projection paths)
//! cannot run Jai that treats memory as bytes, which pushed the standard
//! library into per-backend Rust intrinsics and let compile-time and native
//! results diverge. Running `#run` as native code would also need every
//! allocation, context and effect operation on a suspensible native path;
//! compile-time execution stays on this byte-addressed machine.

mod activation;
mod asm;
mod binder_inputs;
mod file_inputs;
mod produced_global;
pub use file_inputs::{FileInputBinding, FileInputClosure, FileInputClosureError};
pub use produced_global::ProducedGlobalConstant;
mod bytecode;
mod callback;
pub use callback::CompilationServiceActivation;
pub(crate) use callback::WorkerSource;
mod code;
mod constants;
mod decode;
mod effects;
mod exec;
mod executable;
mod execution_services;
pub(crate) mod foreign;
mod foreign_values;
mod image_functions;
mod image_placement;
mod local;
mod marshal;
mod memory;
mod native_resources;
mod produced;
pub use marshal::StringArrayRead;
pub(crate) use memory::{
    CapturedDataImage, CompilerCaptureRoot, FrozenAllocationGraph, ImageBacking, ImageCaptureError,
    MetadataProjection, OrderedImageRoot, OrdinaryImageKind, OrdinaryImageValue,
    RetainedAllocationRoot, RetainedImageRoot, RetainedImageValue, StaticBinding,
    capture_data_image_ordered, retained_machine_extent,
};
pub use memory::{NativeCallableOccurrence, RetainedTargets};
pub use native_resources::CompileTimeEntry;
#[cfg(test)]
use native_resources::NativeResource;
pub use produced::{
    ProducedValueBaseline, ProducedValueError, ProducedValueField, ProducedValueInput,
    ProducedValuePlacement,
};
mod messages;
pub(crate) mod native_activation;
#[cfg(test)]
mod placement_tests;
mod reference;
mod type_values;
use type_values::TypePlacement;
mod registry;
#[cfg(test)]
mod tests;
mod workspace;
mod workspace_service;
mod workspace_step;

pub use workspace_step::{
    CheckedLoad, CheckedModule, CheckedPart, CheckedView, CleanWorkspaceReply, MessageDelivery,
    NodeDescriptors, WorkspaceContinuation, WorkspaceStepOutcome, WorkspaceYield,
};
pub(crate) mod world;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub use activation::{
    Activation, ActivationObservation, ActivationStop, DependencyWaitDescriptor,
    HostWaitDescriptor, ResumeInput, ResumeRequest, RetirementRefusal, StartInput,
    StartPreparationFailure, StartRefusal, UnenteredActivation,
};
pub use binder_inputs::{BinderInputReply, BinderWaitDescriptor};
pub use constants::{
    ConstantCallableOccurrence, WorkspaceDescriptor, folded_scalar as folded_scalar_representation,
};
use decode::Code;
pub use exec::normalization::normalize as normalize_value_representation;
pub use exec::{
    CompilerReportAbort, ExecutionLimit, ExecutionSite, ExecutionTermination, Fault, FaultDetail,
    FaultKind, FaultSite, FrozenAllocationCapture, FrozenRetainedStorage, HostService,
    MachineValue, NativeCallableSite, OriginalValueRefusal, OwnedArrayView, OwnedReadProjection,
    PreparedRetainedStorageFreeze, ProgramBehaviorKind, ProgramValueRead, PublishedConstant,
    PublishedResults, RawReturn, ResumeRefusal, RetainedStorageCapture, RetainedStorageCustody,
    RetainedStorageRoot, RetainedStorageView, RunStop, ScalarRepresentation,
    StorageCaptureKeyError, ValueNormalizationAction, storage_key as representation_storage_key,
};
pub use executable::{
    ExecutableImage, ExecutableInputIdentity, ExecutableInputProduct, GraphCallableGrant,
    GraphCallableIssuances,
};
pub use execution_services::{
    ExecutionQueryDemand, ExecutionQueryInput, ExecutionQueryReply, ExecutionServiceOwner,
    UndeliveredExecutionQuery,
};
pub(crate) use foreign_values::ValueLayout;
use jai_base::HashMap;
use jai_jir::{CertifiedJirProgram, ExecutableBodyKey, Function, GlobalKey};
use jai_memory::Arena;
pub use jai_memory::{
    InitializationState, ReferenceObservation as ValueReferenceObservation,
    Representation as ValueRepresentation,
};
use jai_semantic_model::{
    AggregateStore, ConstId, ConstantInterner, DataImageIndex, LayoutId, LayoutStore,
    SemanticFingerprint, TargetSpec, TypeId, TypeInfoId, TypeInterner,
};
pub use memory::{
    Allocation, CompilerBacking, CompilerDataBinding, CompilerDataToken, OriginalBacking,
    StorageReference, WorkspaceMessages,
};
use memory::{AllocationValue, HeapFailure, Memory};
pub use native_activation::{
    NativeActivation, NativeExecutionContext, NativeResumeResult, NativeRetireResult,
    NativeStartResult, NativeWait,
};
pub use reference::{
    ExactProcedureRef, ExecutionArgument, ForeignProcedureReference, OwnedCodeReference,
    OwnedReflectionReference, OwnedTypeReference, ReferenceInterpretation, ReflectionRecord,
    ReflectionReferenceKind,
};
pub use workspace_service::{
    ActivationIdentity, BuildOptionsUpdate, CompilerDataRequestHandle, DuringCompileBuildOptions,
    IssuedMessage, ProcedureBodyEdit, RetainedWorkspaceReply, WorkspaceDataSegment,
    WorkspaceFailure, WorkspaceGlobalData, WorkspaceIdentity, WorkspaceOperation, WorkspaceReply,
    WorkspaceReportHandle, WorkspaceRequest, WorkspaceRequestHandle, WorkspaceRequestIdentity,
};
pub use world::{Outcome, Run, WorldScope};

/// The semantic model a program's JIR refers to.
#[derive(Clone, Copy)]
pub struct Image<'a> {
    pub owner: jai_semantic_model::SemanticStoreOwnerId,
    pub types: &'a TypeInterner,
    pub aggregates: &'a AggregateStore,
    pub constants: &'a ConstantInterner,
    pub target: &'a TargetSpec,
    /// The executing owner's reflection records, which the program's
    /// `Type_Info` constants name by id.
    pub type_infos: Option<&'a dyn jai_semantic_model::TypeInfoRead>,
    /// The certified semantic identity and admitted type set for this program.
    pub semantic: Option<&'a jai_jir::FrozenSemanticImage>,
}

/// `Type_Info` records laid out as one data image, with the type each record
/// root describes. A symbol is local to this encoding. The issuing handle and
/// semantic receipt, not the symbol or nominal type alone, identify a view.
#[derive(Clone, Debug)]
pub struct TypeInfoImage {
    pub image: jai_semantic_model::DataImage,
    pub described: Vec<(String, ReflectionRecord)>,
}

impl<'a> Image<'a> {
    pub fn of(program: &'a CertifiedJirProgram) -> Self {
        Self::from_frozen(program.image())
    }

    pub(super) fn from_frozen(image: &'a jai_jir::FrozenSemanticImage) -> Self {
        Self {
            owner: image.semantic_store_owner(),
            types: image.types(),
            aggregates: image.aggregates(),
            constants: image.constants(),
            target: image.target(),
            type_infos: image.execution_type_infos(),
            semantic: Some(image),
        }
    }

    pub fn universe_id(&self) -> Option<jai_semantic_model::SemanticUniverseId> {
        self.semantic.map(jai_jir::FrozenSemanticImage::universe_id)
    }

    fn callable_types(&self) -> jai_jir::CallableTypes<'_> {
        match self.semantic {
            Some(image) => jai_jir::CallableTypes::Frozen(image),
            None => jai_jir::CallableTypes::Local {
                owner: self.owner,
                types: self.types,
                aggregates: self.aggregates,
            },
        }
    }

    pub fn certifies_type(&self, ty: TypeId) -> bool {
        self.semantic
            .is_some_and(|semantic| semantic.get_type(ty).is_some())
    }

    fn original_value_layout(
        &self,
        layouts: &mut LayoutStore,
        ty: TypeId,
    ) -> Result<(LayoutId, SemanticFingerprint), Fault> {
        // Use the same sealed stores for physical geometry and semantic type
        // identity. A signature can name types retained only as nominals.
        if let Some(semantic) = self.semantic
            && (!std::ptr::eq(self.types, semantic.types())
                || !std::ptr::eq(self.aggregates, semantic.aggregates())
                || self.target != semantic.target())
        {
            return Err(Fault::original_value(OriginalValueRefusal::Layout));
        }
        let layout = layouts
            .layout_of(self.types, self.aggregates, ty, self.target)
            .map_err(Fault::layout)?;
        let fingerprint = match self.semantic {
            Some(semantic) => {
                layouts.stable_fingerprint_for_image(layout, semantic.source_stores())
            },
            None => layouts.stable_fingerprint(layout, self.types, self.aggregates),
        }
        .ok_or_else(|| Fault::original_value(OriginalValueRefusal::Layout))?;
        Ok((layout, fingerprint))
    }

    fn file_layout(&self, ty: TypeId) -> Result<(u64, SemanticFingerprint), Fault> {
        let mut layouts = LayoutStore::new();
        let (id, fingerprint) = self.original_value_layout(&mut layouts, ty)?;
        Ok((
            layouts.get(id).expect("computed file layout").size,
            fingerprint,
        ))
    }

    pub(super) fn storage_typing_for(
        &self,
        program: &dyn ExecutionInputs,
        ty: TypeId,
    ) -> Option<(jai_semantic_model::SemanticUniverseId, TypeId)> {
        let semantic = self.semantic?;
        let program_image = program.image();
        let certified = program_image.semantic?;
        if semantic.universe_id() != certified.universe_id()
            || !self.target.same_semantics(program_image.target)
            || !self.certifies_type(ty)
            || certified.get_type(ty).is_none()
        {
            return None;
        }
        Some((semantic.universe_id(), ty))
    }
}

#[derive(Clone, Debug)]
pub enum OriginalConstant {
    Backing(Rc<OriginalBacking>),
    Metadata(Arc<jai_memory::Representation<jai_semantic_model::ReferenceValueKey>>),
}

/// What a run can reach: exact bodies by key, each call site's target, and
/// the globals its places name.
pub trait Program {
    /// Creator-local query data owned by this original provider. Frozen
    /// executable products carry no such context; the creator's existing
    /// provider registry resolves it before coordinator preparation.
    fn execution_query_source(&self) -> Option<&dyn std::any::Any> {
        None
    }

    fn original_constant(
        &self,
        _body: &ExecutableBodyKey,
        _value: jai_jir::ValueId,
    ) -> Option<OriginalConstant> {
        None
    }
    fn compiler_data(&self, _symbol: &str) -> Option<memory::CompilerDataBinding> {
        None
    }
    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function>;
    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget>;
    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget>;
    fn global(&self, key: GlobalKey) -> Option<Global>;
    fn global_named(&self, _symbol: &str) -> Option<GlobalKey> {
        None
    }
    fn original_value(&self, _key: GlobalKey) -> Result<Option<ProgramValueRead>, Fault> {
        Ok(None)
    }
    /// The body a procedure value spelled `symbol` calls.
    fn procedure(&self, _symbol: &str) -> Option<&ExecutableBodyKey> {
        None
    }
    /// The body owned by this executable for an exact source callable identity.
    fn callable(
        &self,
        _identity: &jai_semantic_model::ExecutableCallableIdentity,
    ) -> Option<&ExecutableBodyKey> {
        None
    }
    fn data_callable_product(
        &self,
        identity: &jai_semantic_model::ExecutableCallableIdentity,
    ) -> Option<Arc<ExecutableInputProduct>> {
        let product = self.service_product()?;
        let body = product.callable(identity)?;
        Some(Arc::new(product.for_body(body)))
    }
    /// A data image holding `ty`'s `Type_Info` record and every record it
    /// points at.
    fn type_info(&self, ty: TypeId) -> Result<TypeInfoImage, Fault>;
    /// Encode the specified immutable descriptor, not a fresh description of its type.
    fn selected_type_info_image(
        &self,
        handle: &crate::TypeInfoHandle,
    ) -> Result<TypeInfoImage, Fault> {
        let source = handle
            .local_record()
            .ok_or_else(|| Fault::new("boxing descriptor is not a local record"))?
            .source;
        if self
            .type_info_issuance(source.ty.type_id(), &source.target)
            .is_none_or(|(store, id)| id != handle.id() || !handle.belongs_to(&*store))
        {
            return Err(Fault::new(
                "program cannot encode the selected Type_Info issuance",
            ));
        }
        self.type_info(source.ty.type_id())
    }
    /// Borrow the store that issued this execution's description. Identity comparisons
    /// must not allocate a transitive descriptor graph just to test the issuer.
    fn type_info_issuance(
        &self,
        _ty: TypeId,
        _target: &TargetSpec,
    ) -> Option<(jai_semantic_model::TypeInfoStoreGuard<'_>, TypeInfoId)> {
        None
    }
    /// Native records for a process-published Type_Info graph, which may
    /// describe types owned by another semantic universe.
    fn published_type_info_image(&self, id: TypeInfoId) -> Result<TypeInfoImage, Fault>;
    /// Native reflection data for an owner-bound runtime Type value.
    fn owned_type_info_image(&self, value: &crate::OwnedTypeValue) -> Result<TypeInfoImage, Fault> {
        self.published_type_info_image(value.root())
    }
    /// The type a metadata owner's `Type_Info` record describes.
    fn type_info_source(
        &self,
        _owner: jai_semantic_model::MetadataOwnerId,
        _id: jai_semantic_model::TypeInfoId,
    ) -> Option<jai_semantic_model::TypeInfoSource> {
        None
    }
    /// The actual semantic source domain that scopes decoded body identities.
    /// Standalone VM images can have no semantic source; templates have no unit.
    fn source_owner(&self) -> Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>> {
        None
    }
    /// Stable identity reserved for the primary run of this program product.
    fn activation_identity(&self) -> Option<ActivationIdentity> {
        None
    }
    /// Original Compiler provider, independent of a callback's current activation.
    fn compiler_service_owner(&self) -> Option<ActivationIdentity> {
        self.activation_identity()
    }
    /// Identity of the immutable executable image that owns its addressable
    /// constant roots.
    fn incarnation(&self) -> Option<jai_jir::JirProgramIncarnation> {
        None
    }
    /// Immutable executable identity used to authenticate an uncertified continuation.
    fn execution_input_identity(&self) -> Option<ExecutableInputIdentity> {
        self.incarnation()
            .map(|incarnation| ExecutableInputIdentity::Certified {
                incarnation,
                source_owner: self.source_owner(),
            })
    }
    /// The code trees the job's `Code` values name.
    fn code_cells(&self) -> Option<crate::CodeCells> {
        None
    }
    /// Publish recaptured syntax and retain its exact graph, independently of
    /// subsequent edits to guest node memory.
    fn publish_code(&self, tree: jai_codetree::CodeTree) -> Result<crate::PinnedCodeValue, Fault> {
        self.code_cells()
            .ok_or_else(|| Fault::new("this compile-time job has no code trees"))?
            .publish_syntax(tree)
            .map_err(|error| Fault::new(format!("cannot publish captured Code syntax: {error:?}")))
    }
    /// Executable product whose live services own this captured source, when available.
    fn service_product(&self) -> Option<std::sync::Arc<ExecutableInputProduct>> {
        None
    }
    /// The file reported for code that has no source file of its own.
    fn source_name(&self) -> Option<&str> {
        None
    }
    /// Immutable source input used to resolve a compiler report emitted by
    /// this executable. Direct compiler reports have no executing source.
    fn report_source(&self) -> Option<&jai_base::SourceOriginSnapshot> {
        None
    }
    /// The type of a record the Compiler module declares, by name.
    fn record_type(&self, _name: &str) -> Option<TypeId> {
        None
    }
    /// Exact owner identity for this executable's Compiler requests.
    fn workspace_identity(&self) -> Option<WorkspaceIdentity> {
        None
    }
    /// Identity of the store that owns this execution, even when the job has
    /// no attached workspace.
    fn workspace_store_identity(&self) -> Option<u64> {
        self.workspace_identity().map(|workspace| workspace.store)
    }
    /// Live store used to bind the original public-message wait to its owner.
    fn workspace_store(&self) -> Option<&RefCell<jai_engine::WorkspaceStore>> {
        None
    }
    /// Serve an owned Compiler operation synchronously on the activation's
    /// current thread. The reply cell retains a completed result if the caller
    /// has to retry reply installation.
    fn serve_workspace(&self, request: WorkspaceRequest) -> Result<WorkspaceReply, Fault>;
}

pub trait ExecutionInputs: Program {
    /// Creator-local service custody of this exact registered provider. The
    /// frozen executable carries neither this object nor a semantic service.
    fn local_service_context(self: Rc<Self>) -> Option<Rc<dyn std::any::Any>> {
        None
    }

    fn image(&self) -> Image<'_>;

    /// The same immutable type and body facts as `image`, without retaining
    /// live compiler services. Clones preserve the capture's image identity;
    /// distinct uncertified captures have distinct images.
    fn executable_image(&self) -> std::sync::Arc<dyn ExecutableImage>;

    /// The immutable, producer-qualified File inputs selected at source runtime binding.
    fn bound_file_inputs(&self) -> Option<&FileInputClosure> {
        None
    }

    fn executable_product(
        &self,
        body: &ExecutableBodyKey,
    ) -> std::sync::Arc<ExecutableInputProduct>;
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum ProcedureRegistrationKey {
    Value {
        domain: jai_semantic_model::ValueKeyDomain,
        callable: jai_semantic_model::ExecutableCallableIdentity,
    },
}

/// The exact registered procedure reference carries the source issuer. That
/// is independent of creator service selection and of callable address equality.
#[derive(Clone, PartialEq, Eq, Hash)]
struct RegisteredProcedureKey {
    inputs: ExecutionInputKey,
    body: ExecutableBodyKey,
    issuer: Option<jai_jir::CallableBodyIssuerId>,
}

impl RegisteredProcedureKey {
    fn of(product: &ExecutableInputProduct) -> Self {
        Self {
            inputs: ExecutionInputKey::of(product),
            body: product.body().clone(),
            issuer: product
                .callable_issuance()
                .map(|issuance| issuance.source_issuer_id()),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct ExecutionInputKey {
    image: ExecutionImageKey,
    // Decoded code and procedure-valued constants capture this live provider.
    compiler_service_owner: Option<ActivationIdentity>,
}

#[derive(Clone)]
enum ExecutionImageKey {
    Certified(
        jai_jir::JirProgramIncarnation,
        Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    ),
    Captured(
        std::sync::Arc<dyn ExecutableImage>,
        Option<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    ),
}

impl ExecutionInputKey {
    fn of(inputs: &dyn ExecutionInputs) -> Self {
        let image = match inputs.incarnation() {
            Some(incarnation) => ExecutionImageKey::Certified(incarnation, inputs.source_owner()),
            None => ExecutionImageKey::Captured(inputs.executable_image(), inputs.source_owner()),
        };
        Self {
            image,
            compiler_service_owner: inputs.compiler_service_owner(),
        }
    }
}

impl PartialEq for ExecutionImageKey {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Certified(left, left_source), Self::Certified(right, right_source)) => {
                left == right && left_source == right_source
            },
            (Self::Captured(left, left_source), Self::Captured(right, right_source)) => {
                std::sync::Arc::ptr_eq(left, right) && left_source == right_source
            },
            _ => false,
        }
    }
}
impl Eq for ExecutionImageKey {}
impl std::hash::Hash for ExecutionImageKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Certified(incarnation, source_owner) => {
                incarnation.hash(state);
                source_owner.hash(state);
            },
            Self::Captured(image, source_owner) => {
                std::sync::Arc::as_ptr(image).cast::<()>().hash(state);
                source_owner.hash(state);
            },
        }
    }
}

/// Output produced by reentrant Jai callbacks during native library loading.
/// The second argument selects stderr rather than stdout.
pub type LoaderOutput = fn(&[u8], bool) -> Result<(), Fault>;

/// A file-global declaration and the constant initializer its owner has
/// published so far.
#[derive(Clone, Debug)]
pub struct Global {
    pub ty: TypeId,
    pub symbol: Option<String>,
    pub initialization: GlobalInitialization,
}

/// One initializer operation, including its result slots and terminal outcome.
#[derive(Clone)]
pub struct GlobalInitializerGroup(std::sync::Arc<GlobalInitializerGroupState>);

type GlobalInitializerSlot =
    std::sync::OnceLock<Result<GlobalInitializerValue, GlobalInitializerTerminal>>;

struct GlobalInitializerGroupState {
    producer: jai_engine::SemanticWorkId,
    outcome: std::sync::OnceLock<Result<Box<[GlobalInitializerSlot]>, GlobalInitializerTerminal>>,
    publication: std::sync::Mutex<()>,
    driver_task: std::sync::OnceLock<jai_engine::ComptimeTaskKey>,
}

/// A particular global result slot of an initializer operation.
#[derive(Clone)]
pub struct GlobalInitializerTicket {
    group: GlobalInitializerGroup,
    result_slot: usize,
}

/// The original producer's terminal global initializer outcome.
#[derive(Clone, Debug)]
pub enum GlobalInitializerOutcome {
    /// The producer completed with this execution-owned value.
    Published(GlobalInitializerValue),
    /// The producer failed with its original semantic cause.
    Failed(jai_base::SemanticCause),
    /// Execution stopped without a completed source result.
    Terminated {
        reason: ExecutionTermination,
        diagnostic: jai_base::Diagnostic,
    },
}

/// A source failure or an execution termination, kept distinct for readers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GlobalInitializerFailure {
    Failed(jai_base::SemanticCause),
    Terminated {
        reason: ExecutionTermination,
        diagnostic: jai_base::Diagnostic,
    },
}

impl GlobalInitializerFailure {
    /// The diagnostic retained by the original failure or termination.
    pub fn diagnostic(&self) -> &jai_base::Diagnostic {
        match self {
            Self::Failed(cause) => cause.diagnostic(),
            Self::Terminated { diagnostic, .. } => diagnostic,
        }
    }
}

#[derive(Clone, Debug)]
enum GlobalInitializerTerminal {
    Failed(jai_base::SemanticCause),
    Terminated {
        reason: ExecutionTermination,
        diagnostic: std::sync::Arc<jai_base::Diagnostic>,
    },
}

impl GlobalInitializerTerminal {
    fn outcome(&self) -> GlobalInitializerOutcome {
        match self {
            Self::Failed(cause) => GlobalInitializerOutcome::Failed(cause.clone()),
            Self::Terminated { reason, diagnostic } => GlobalInitializerOutcome::Terminated {
                reason: reason.clone(),
                diagnostic: diagnostic.as_ref().clone(),
            },
        }
    }
}

impl std::fmt::Display for GlobalInitializerFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.diagnostic().message)
    }
}

impl std::error::Error for GlobalInitializerFailure {}

#[derive(Clone, Debug)]
pub enum GlobalInitializerValue {
    Zeroed,
    Constant {
        constant: ConstId,
        ty: TypeId,
        image: std::sync::Arc<jai_jir::FrozenSemanticImage>,
    },
    Retained(MachineValue),
}

/// Exclusive publication of a preflighted set of initializer result slots.
pub struct PreparedGlobalInitializerPublication<'a> {
    _guard: std::sync::MutexGuard<'a, ()>,
    slots: &'a [GlobalInitializerSlot],
    values: Box<[Option<GlobalInitializerValue>]>,
    entered: bool,
    unknown_diagnostic: std::sync::Arc<jai_base::Diagnostic>,
}

/// Resources displaced by publication, released after enclosing guards.
pub struct GlobalInitializerPublicationRetirement {
    _unknown_diagnostic: std::sync::Arc<jai_base::Diagnostic>,
}

impl PreparedGlobalInitializerPublication<'_> {
    /// Install paired semantic state and then make the selected VM slots ready.
    /// The callback must be infallible and defer destruction of displaced state.
    pub fn commit(mut self, commit: impl FnOnce()) -> GlobalInitializerPublicationRetirement {
        self.entered = true;
        commit();
        for (slot, value) in self.slots.iter().zip(self.values.iter_mut()) {
            if let Some(value) = value.take() {
                slot.set(Ok(value))
                    .expect("initializer result slot was preflighted");
            }
        }
        self.entered = false;
        GlobalInitializerPublicationRetirement {
            _unknown_diagnostic: std::sync::Arc::clone(&self.unknown_diagnostic),
        }
    }
}

impl Drop for PreparedGlobalInitializerPublication<'_> {
    fn drop(&mut self) {
        if !self.entered {
            return;
        }
        for (slot, value) in self.slots.iter().zip(self.values.iter()) {
            if value.is_some() && slot.get().is_none() {
                // Keep an already-published outcome; never panic while unwinding.
                drop(slot.set(Err(GlobalInitializerTerminal::Terminated {
                    reason: ExecutionTermination::OutcomeUnknown,
                    diagnostic: std::sync::Arc::clone(&self.unknown_diagnostic),
                })));
            }
        }
    }
}

impl GlobalInitializerGroup {
    pub fn new(producer: jai_engine::SemanticWorkId) -> Self {
        Self(std::sync::Arc::new(GlobalInitializerGroupState {
            producer,
            outcome: std::sync::OnceLock::new(),
            publication: std::sync::Mutex::new(()),
            driver_task: std::sync::OnceLock::new(),
        }))
    }

    pub fn ticket(&self, result_slot: usize) -> GlobalInitializerTicket {
        GlobalInitializerTicket {
            group: self.clone(),
            result_slot,
        }
    }

    pub fn owns(&self, ticket: &GlobalInitializerTicket) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &ticket.group.0)
    }

    pub fn publish(&self, values: Box<[Option<GlobalInitializerValue>]>) -> bool {
        self.publish_with(values, || {})
    }

    /// Publish selected result slots after installing their paired semantic state.
    ///
    /// The callback must be infallible and must not expose or destroy displaced
    /// state. Slot readiness becomes visible only after it returns.
    pub fn publish_with(
        &self,
        values: Box<[Option<GlobalInitializerValue>]>,
        commit: impl FnOnce(),
    ) -> bool {
        let Some(prepared) = self.prepare_publication(values) else {
            return false;
        };
        drop(prepared.commit(commit));
        true
    }

    /// Reserve selected pending slots before any associated semantic mutation.
    pub fn prepare_publication(
        &self,
        values: Box<[Option<GlobalInitializerValue>]>,
    ) -> Option<PreparedGlobalInitializerPublication<'_>> {
        if values.iter().all(Option::is_none) {
            return None;
        }
        let guard = self
            .0
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let outcome = self.0.outcome.get_or_init(|| {
            Ok((0..values.len())
                .map(|_| std::sync::OnceLock::new())
                .collect())
        });
        let Ok(slots) = outcome else {
            return None;
        };
        if slots.len() != values.len()
            || slots
                .iter()
                .zip(values.iter())
                .any(|(slot, value)| value.is_some() && slot.get().is_some())
        {
            return None;
        }
        Some(PreparedGlobalInitializerPublication {
            _guard: guard,
            slots,
            values,
            entered: false,
            unknown_diagnostic: std::sync::Arc::new(jai_base::Diagnostic::new(
                jai_base::Severity::Error,
                jai_base::TextRange::new(0, 0),
                "global initializer publication outcome is unknown",
            )),
        })
    }

    pub fn fail(&self, cause: jai_base::SemanticCause) -> bool {
        let _publication = self
            .0
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.finish_failed(GlobalInitializerTerminal::Failed(cause))
    }

    /// Retain a stopped execution without treating it as a source failure.
    pub fn terminate(
        &self,
        reason: ExecutionTermination,
        diagnostic: jai_base::Diagnostic,
    ) -> bool {
        self.prepare_termination(reason, diagnostic).commit()
    }

    /// Prepare a stopped outcome before entering an enclosing publication guard.
    pub fn prepare_termination(
        &self,
        reason: ExecutionTermination,
        diagnostic: jai_base::Diagnostic,
    ) -> PreparedGlobalInitializerTermination<'_> {
        PreparedGlobalInitializerTermination {
            group: self,
            reason,
            diagnostic: std::sync::Arc::new(diagnostic),
        }
    }

    fn finish_failed(&self, failure: GlobalInitializerTerminal) -> bool {
        match self.0.outcome.get() {
            None => self.0.outcome.set(Err(failure)).is_ok(),
            Some(Err(_)) => false,
            Some(Ok(slots)) => {
                let mut failed = false;
                for slot in slots.iter() {
                    if slot.get().is_none() {
                        slot.set(Err(failure.clone())).expect("pending result slot");
                        failed = true;
                    }
                }
                failed
            },
        }
    }
}

/// A stopped outcome prepared without holding its enclosing coordinator guard.
pub struct PreparedGlobalInitializerTermination<'a> {
    group: &'a GlobalInitializerGroup,
    reason: ExecutionTermination,
    diagnostic: std::sync::Arc<jai_base::Diagnostic>,
}

/// Prepared termination custody retained beyond enclosing publication guards.
pub struct GlobalInitializerTerminationRetirement {
    _diagnostic: std::sync::Arc<jai_base::Diagnostic>,
}

impl PreparedGlobalInitializerTermination<'_> {
    /// Keep the original diagnostic alive until enclosing guards have released.
    pub fn retirement(&self) -> GlobalInitializerTerminationRetirement {
        GlobalInitializerTerminationRetirement {
            _diagnostic: std::sync::Arc::clone(&self.diagnostic),
        }
    }

    /// Publish the prepared terminal outcome to pending slots.
    pub fn commit(self) -> bool {
        let _publication = self
            .group
            .0
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.group
            .finish_failed(GlobalInitializerTerminal::Terminated {
                reason: self.reason,
                diagnostic: self.diagnostic,
            })
    }
}

impl GlobalInitializerGroup {
    /// Bind the original execution task once; identical retries share that binding.
    /// A different task returns the existing binding without replacing it.
    pub fn bind_driver_task(
        &self,
        task: jai_engine::ComptimeTaskKey,
    ) -> Result<(), jai_engine::ComptimeTaskKey> {
        let existing = *self.0.driver_task.get_or_init(|| task);
        if existing == task {
            Ok(())
        } else {
            Err(existing)
        }
    }
}

impl GlobalInitializerTicket {
    pub fn same_issuer(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.group.0, &other.group.0)
            && self.result_slot == other.result_slot
    }

    pub fn producer(&self) -> jai_engine::SemanticWorkId {
        self.group.0.producer
    }

    pub fn result_slot(&self) -> usize {
        self.result_slot
    }

    /// Observe the terminal result; `None` means the producer is still pending.
    pub fn outcome(&self) -> Option<GlobalInitializerOutcome> {
        match self.group.0.outcome.get()? {
            Ok(values) => match values.get(self.result_slot)?.get()? {
                Ok(value) => Some(GlobalInitializerOutcome::Published(value.clone())),
                Err(failure) => Some(failure.outcome()),
            },
            Err(failure) => Some(failure.outcome()),
        }
    }

    pub fn bind_driver_task(
        &self,
        task: jai_engine::ComptimeTaskKey,
    ) -> Result<(), jai_engine::ComptimeTaskKey> {
        self.group.bind_driver_task(task)
    }

    pub fn driver_task(&self) -> Option<jai_engine::ComptimeTaskKey> {
        self.group.0.driver_task.get().copied()
    }
}

impl std::fmt::Debug for GlobalInitializerTicket {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("GlobalInitializerTicket")
    }
}

impl PartialEq for GlobalInitializerTicket {
    fn eq(&self, other: &Self) -> bool {
        self.same_issuer(other)
    }
}

impl Eq for GlobalInitializerTicket {}

/// The global’s initialization state and any source input needed to read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GlobalInitialization {
    /// The declaration's typed slot is visible before its owner publishes the initializer.
    Pending(GlobalInitializerTicket),
    Failed(jai_base::SemanticCause),
    /// A constant already selected into this executable's semantic image.
    Ready(Option<ConstId>),
    /// Independently checked file storage. Imports may remap `constant` for
    /// semantic lookup; execution always reads the issuer's original root.
    Produced {
        constant: ConstId,
        original: ProducedGlobalConstant,
    },
    /// The original producer ticket and source image for a published initializer.
    /// A remapped constant ID is retained when importing into another semantic store.
    Published {
        ticket: GlobalInitializerTicket,
        constant: Option<ConstId>,
    },
    /// An execution-owned initial value that cannot be represented by a constant.
    Retained(MachineValue),
}

#[derive(Clone, Debug)]
pub struct GlobalInputWaitDescriptor {
    key: GlobalKey,
    ticket: GlobalInitializerTicket,
    allocation: StorageReference,
    source: Option<jai_jir::SourceSpan>,
}

impl GlobalInputWaitDescriptor {
    pub fn key(&self) -> &GlobalKey {
        &self.key
    }

    pub fn ticket(&self) -> &GlobalInitializerTicket {
        &self.ticket
    }

    pub fn source(&self) -> Option<jai_jir::SourceSpan> {
        self.source
    }
}

impl PartialEq for GlobalInputWaitDescriptor {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.ticket == other.ticket
            && self.allocation.same_allocation(&other.allocation)
            && self.source == other.source
    }
}

impl Eq for GlobalInputWaitDescriptor {}

#[derive(Clone, Debug)]
pub struct GlobalInputReply {
    pub(super) wait: GlobalInputWaitDescriptor,
}

impl GlobalInputReply {
    pub fn new(wait: &GlobalInputWaitDescriptor) -> Self {
        Self { wait: wait.clone() }
    }
}

impl GlobalInitialization {
    /// Observe a constant when available, retaining initializer failures.
    pub fn constant(&self) -> Result<Option<ConstId>, GlobalInitializerFailure> {
        match self {
            Self::Failed(cause) => Err(GlobalInitializerFailure::Failed(cause.clone())),
            Self::Ready(constant) => Ok(*constant),
            Self::Produced { constant, .. } => Ok(Some(*constant)),
            Self::Retained(_) => Ok(None),
            Self::Pending(ticket) => match ticket.outcome() {
                Some(GlobalInitializerOutcome::Failed(cause)) => {
                    Err(GlobalInitializerFailure::Failed(cause))
                },
                Some(GlobalInitializerOutcome::Terminated { reason, diagnostic }) => {
                    Err(GlobalInitializerFailure::Terminated { reason, diagnostic })
                },
                _ => Ok(None),
            },
            Self::Published {
                ticket,
                constant: local,
            } => match ticket.outcome() {
                Some(GlobalInitializerOutcome::Failed(cause)) => {
                    Err(GlobalInitializerFailure::Failed(cause))
                },
                Some(GlobalInitializerOutcome::Terminated { reason, diagnostic }) => {
                    Err(GlobalInitializerFailure::Terminated { reason, diagnostic })
                },
                Some(GlobalInitializerOutcome::Published(GlobalInitializerValue::Constant {
                    constant,
                    ..
                })) => Ok(Some(local.unwrap_or(constant))),
                Some(GlobalInitializerOutcome::Published(_)) => Ok(*local),
                None => Ok(None),
            },
        }
    }

    pub fn map_constant<E>(self, map: impl FnOnce(ConstId) -> Result<ConstId, E>) -> Result<Self, E>
    where
        E: From<GlobalInitializerFailure>,
    {
        match self {
            Self::Failed(cause) => Ok(Self::Failed(cause)),
            Self::Pending(ticket) => match ticket.outcome() {
                Some(GlobalInitializerOutcome::Failed(cause)) => {
                    Err(GlobalInitializerFailure::Failed(cause).into())
                },
                Some(GlobalInitializerOutcome::Terminated { reason, diagnostic }) => {
                    Err(GlobalInitializerFailure::Terminated { reason, diagnostic }.into())
                },
                _ => Ok(Self::Pending(ticket)),
            },
            Self::Produced { constant, original } => Ok(Self::Produced {
                constant: map(constant)?,
                original,
            }),
            Self::Ready(None) => Ok(Self::Ready(None)),
            Self::Ready(Some(constant)) => {
                map(constant).map(|constant| Self::Ready(Some(constant)))
            },
            Self::Published { ticket, constant } => {
                let source = match ticket.outcome() {
                    Some(GlobalInitializerOutcome::Failed(cause)) => {
                        return Err(GlobalInitializerFailure::Failed(cause).into());
                    },
                    Some(GlobalInitializerOutcome::Terminated { reason, diagnostic }) => {
                        return Err(
                            GlobalInitializerFailure::Terminated { reason, diagnostic }.into()
                        );
                    },
                    Some(GlobalInitializerOutcome::Published(
                        GlobalInitializerValue::Constant {
                            constant: original, ..
                        },
                    )) => constant.or(Some(original)),
                    Some(GlobalInitializerOutcome::Published(_)) | None => constant,
                };
                match source {
                    Some(constant) => map(constant).map(|constant| Self::Published {
                        ticket,
                        constant: Some(constant),
                    }),
                    None => Ok(Self::Published {
                        ticket,
                        constant: None,
                    }),
                }
            },
            Self::Retained(value) => Ok(Self::Retained(value.clone())),
        }
    }
}

#[derive(Clone)]
struct GlobalStorage {
    address: u64,
    key: GlobalKey,
    size: u64,
    initializer_applied: bool,
    pending_initializer: Option<GlobalInitializerTicket>,
    image: std::sync::Arc<dyn ExecutableImage>,
    ty: TypeId,
    allocation: AllocationValue,
}

impl Program for CertifiedJirProgram {
    fn type_info(&self, ty: TypeId) -> Result<TypeInfoImage, Fault> {
        Err(Fault::new(format!(
            "this program makes no Type_Info records (type {})",
            ty.0
        )))
    }
    fn published_type_info_image(&self, id: TypeInfoId) -> Result<TypeInfoImage, Fault> {
        Err(Fault::new(format!(
            "this program makes no published Type_Info image for {id}"
        )))
    }
    fn serve_workspace(&self, request: WorkspaceRequest) -> Result<WorkspaceReply, Fault> {
        let _ = request;
        Err(Fault::new("this program has no Compiler workspace service"))
    }

    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.raw_function(key)
    }
    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        self.graph()
            .direct_call_target(&jai_jir::ExecutableInstructionSite::new(
                caller.clone(),
                instruction,
            ))
    }
    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        self.graph()
            .function_ref_target(&jai_jir::ExecutableInstructionSite::new(
                caller.clone(),
                instruction,
            ))
    }
    fn global(&self, _key: GlobalKey) -> Option<Global> {
        None
    }
    fn callable(
        &self,
        identity: &jai_semantic_model::ExecutableCallableIdentity,
    ) -> Option<&ExecutableBodyKey> {
        self.callable_target(identity)
    }
    fn incarnation(&self) -> Option<jai_jir::JirProgramIncarnation> {
        Some(self.incarnation())
    }
}

/// Memory and decoded code that outlive a single run: globals written by one
/// `#run` are visible to the next, even if the writing run faults or is abandoned.
pub enum ResumeActionRef<'a> {
    Dependency,
    BinderInput(&'a BinderInputReply),
    AwaitHostEffect,
    Answer(&'a jai_comptime_protocol::HostEffectResult),
    ValidateHostReply(&'a jai_comptime_protocol::HostEffectResult),
    ApplyCapturedReply(&'a jai_comptime_protocol::HostReplySlot),
}

#[derive(Debug)]
pub enum ResumeFailure<T> {
    Refused(jai_engine::Refused<T, ResumeRefusal>),
    Fault(Fault),
}

#[derive(Debug)]
/// Failure from an already admitted captured reply.
pub enum CapturedReplyFailure {
    Refused(jai_engine::Refused<(Box<Run>, jai_comptime_protocol::HostReplySlot), ResumeRefusal>),
    Fault {
        fault: Fault,
        reply: jai_comptime_protocol::HostReplySlot,
    },
}

pub struct Machine {
    local: Rc<local::Execution>,
    reply_allocations: Option<Vec<memory::AllocationIdentity>>,
    last_instructions: u64,
    foreground_timing: Option<(u64, u128)>,
    warnings: Vec<(Option<jai_base::DiagnosticSourceSpan>, String)>,
    world: Arc<MachineWorld>,
    execution_policy: std::sync::Arc<crate::CompilationExecutionPolicy>,
    creator_services: Option<Rc<CreatorServices>>,
    callback_invocation: Option<callback::InvocationId>,
    // Sharing callback services does not make a managed worker a C callback.
    // Only the activation entering from C gets callback loader admission.
    loader_admission: jai_ffi::NativeLoaderAdmission,
    scope_active: bool,
    publication: Option<native_resources::PublicationResources>,
    descriptor_channels: native_resources::ChannelAccess,
}

#[derive(Default)]
struct CreatorServices {
    execution: Rc<crate::CompilationExecution>,
    executables: RefCell<HashMap<ExecutionInputKey, Rc<dyn ExecutionInputs>>>,
    /// One declared-layout object per issued event/projection, shared by
    /// nested callback activations that use this execution owner.
    published_messages: RefCell<HashMap<jai_engine::WorkspaceMessageIdentity, Allocation>>,
}

impl CreatorServices {
    fn install(&self, inputs: &Rc<dyn ExecutionInputs>) {
        self.executables
            .borrow_mut()
            .entry(ExecutionInputKey::of(inputs.as_ref()))
            .or_insert_with(|| Rc::clone(inputs));
    }
}

#[doc(hidden)]
pub struct MachineWorld {
    /// Distinguishes this machine from every other in the process. A run's
    /// stack belongs to the machine that started it, so a run resumed
    /// anywhere else would read another machine's memory.
    identity: u64,
    // Provider destructors run before the program's backing is released.
    native_libraries: Mutex<registry::NativeLibraries>,
    layouts: Mutex<ImageLayouts>,
    procedures: Mutex<registry::Procedures>,
    /// Procedure values C cannot call are addresses in this never-accessed
    /// range, with one 16-byte cell per canonical callable.
    code_base: u64,
    /// Compiler-data results remain backed through native callback quiescence.
    callback_result_custody:
        Mutex<BTreeMap<memory::NativeStorageBackingKey, memory::NativeStorageUse>>,
    metadata: Mutex<registry::Metadata>,
    code_values: Mutex<registry::CodeValues>,
    compiler_services: crate::CompilerServicePublisher,
    memory: Memory,
}

/// Layout IDs are local to the exact frozen record selection, not just its
/// semantic universe. Keep one warm selection; raw images have no immutable
/// allocation identity and use operation-local layouts.
#[derive(Default)]
struct ImageLayouts {
    records: Option<Arc<jai_semantic_model::SemanticStoresImage>>,
    store: LayoutStore,
    code: Option<code::view::CachedCodeLayout>,
}

enum LayoutLoan<'a> {
    Frozen(MutexGuard<'a, ImageLayouts>),
    Raw(LayoutStore),
}
impl std::ops::Deref for LayoutLoan<'_> {
    type Target = LayoutStore;
    fn deref(&self) -> &LayoutStore {
        match self {
            Self::Frozen(owner) => &owner.store,
            Self::Raw(store) => store,
        }
    }
}
impl std::ops::DerefMut for LayoutLoan<'_> {
    fn deref_mut(&mut self) -> &mut LayoutStore {
        match self {
            Self::Frozen(owner) => &mut owner.store,
            Self::Raw(store) => store,
        }
    }
}

impl MachineWorld {
    fn procedures(&self) -> MutexGuard<'_, registry::Procedures> {
        jai_ffi::lock_preserving_errno(&self.procedures).unwrap_or_else(PoisonError::into_inner)
    }

    fn metadata(&self) -> MutexGuard<'_, registry::Metadata> {
        jai_ffi::lock_preserving_errno(&self.metadata).unwrap_or_else(PoisonError::into_inner)
    }

    fn layouts(&self, image: &Image<'_>) -> LayoutLoan<'_> {
        let Some(frozen) = image.semantic.filter(|f| {
            std::ptr::eq(f.types(), image.types) && std::ptr::eq(f.aggregates(), image.aggregates)
        }) else {
            return LayoutLoan::Raw(LayoutStore::new());
        };
        let mut cached =
            jai_ffi::lock_preserving_errno(&self.layouts).unwrap_or_else(PoisonError::into_inner);
        if cached
            .records
            .as_deref()
            .is_none_or(|records| !std::ptr::eq(records, frozen.source_stores()))
        {
            *cached = ImageLayouts {
                records: Some(frozen.source_stores_arc()),
                ..ImageLayouts::default()
            };
        }
        LayoutLoan::Frozen(cached)
    }

    fn native_libraries(&self) -> MutexGuard<'_, registry::NativeLibraries> {
        jai_ffi::lock_preserving_errno(&self.native_libraries)
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn code_values(&self) -> MutexGuard<'_, registry::CodeValues> {
        jai_ffi::lock_preserving_errno(&self.code_values).unwrap_or_else(PoisonError::into_inner)
    }
}

/// One original CTFE literal allocation selected for joint image layout.
#[derive(Clone)]
pub struct LiteralPlacement {
    storage: StorageReference,
    owner: memory::MemoryAccess,
    retained: bool,
}

impl LiteralPlacement {
    /// Promote a backing named by an untouched #no_reset descriptor to a
    /// discovery root. Returns true only for the first such use.
    pub fn retain(&mut self) -> bool {
        !std::mem::replace(&mut self.retained, true)
    }

    /// Match a placed site against storage reached by retained-target discovery.
    pub fn allocation(&self) -> jai_semantic_model::AllocationIdentity {
        self.storage.value_key().allocation
    }
}

#[derive(Clone, Debug)]
struct PlacedImageValue {
    storage: memory::StorageReference,
    reflection: Option<ReflectionRecord>,
    // Global bindings also populate `symbols`; only image allocations carry
    // the runtime data that may initialize a new global placement.
    image_allocation: bool,
}

type TypeInfoKey = (jai_semantic_model::SemanticStoreOwnerId, TypeId, TargetSpec);

impl PlacedImageValue {
    fn check_root_location(&self, symbol: &str, expected: &StorageReference) -> Result<(), Fault> {
        if !self.storage.same_location(expected) {
            return Err(Fault::new(format!(
                "data image root `{symbol}` already names different storage"
            )));
        }
        Ok(())
    }

    /// A nominal reservation has an address but no readable image contents.
    fn needs_reflection_contents(&self, memory: &Memory) -> bool {
        self.reflection.is_none()
            && self
                .storage
                .type_value_authority(memory.domain())
                .is_some_and(|authority| authority.pending_nominal().is_some())
    }

    fn representation(
        &self,
        kind: ReflectionReferenceKind,
    ) -> Result<jai_memory::Representation<ReferenceInterpretation>, Fault> {
        let mut value = jai_memory::Representation::initialized(&self.address().to_le_bytes())
            .map_err(|error| Fault::new(error.to_string()))?;
        drop(
            value
                .write_reference(
                    0..8,
                    &self.address().to_le_bytes(),
                    self.interpretation(kind),
                )
                .map_err(|refusal| Fault::new(refusal.error.to_string()))?,
        );
        Ok(value)
    }

    fn address(&self) -> u64 {
        self.storage.address()
    }

    fn offset(&self, bytes: i128) -> Result<Self, Fault> {
        Ok(Self {
            storage: self.storage.offset_bytes(bytes)?,
            reflection: (bytes == 0).then(|| self.reflection.clone()).flatten(),
            image_allocation: self.image_allocation,
        })
    }

    fn interpretation(&self, kind: ReflectionReferenceKind) -> ReferenceInterpretation {
        match &self.reflection {
            Some(record) => {
                ReferenceInterpretation::Reflection(Arc::new(OwnedReflectionReference {
                    storage: self.storage.clone(),
                    record: record.clone(),
                    kind,
                    selected_image: None,
                }))
            },
            None => ReferenceInterpretation::Storage(self.storage.clone()),
        }
    }
}

const _: fn() = || {
    fn transferable<T: Send>() {}
    fn shared<T: Send + Sync>() {}
    transferable::<MachineWorld>();
    shared::<MachineWorld>();
    shared::<Allocation>();
    shared::<Activation>();
    shared::<Run>();
    shared::<RawReturn>();
};

impl std::ops::Deref for Machine {
    type Target = MachineWorld;

    fn deref(&self) -> &Self::Target {
        &self.world
    }
}

fn reflection_allocation_aliases(
    index: &DataImageIndex<'_>,
    described: &[(String, ReflectionRecord)],
    authorities: &HashMap<String, memory::TypeValueAuthority>,
) -> Result<HashMap<String, String>, Fault> {
    let mut aliases = HashMap::<String, String>::default();
    if described.len() < 2 {
        return Ok(aliases);
    }
    let mut originals = HashMap::default();
    for (symbol, record) in described {
        let Some(allocation) = index.allocation(symbol) else {
            continue;
        };
        let Some(authority) = authorities.get(symbol) else {
            continue;
        };
        // Declaration-specific descriptors can share a signature and receipt
        // without sharing flags or an address.
        if !record.is_canonical {
            continue;
        }
        let original = match originals.entry(record.source) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(symbol);
                continue;
            },
            std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
        };
        let original_allocation = index.allocation(original).expect("original allocation");
        if allocation.size != original_allocation.size
            || allocation.align != original_allocation.align
            || allocation.carrier != original_allocation.carrier
            || allocation.origin != original_allocation.origin
            || !authority
                .reflection_receipt()
                .zip(authorities[original].reflection_receipt())
                .is_some_and(|(left, right)| left.compatible_facts(right))
        {
            return Err(Fault::new(
                "a Type_Info image has incompatible aliases for the same semantic type",
            ));
        }
        aliases.insert(symbol.clone(), original.clone());
    }
    Ok(aliases)
}

/// Place new storage and bind references to already published allocations.
/// The final metadata lock covers validation through commit: resolving a
/// callback can have made additional placements visible since preparation.
fn place_image(
    index: &DataImageIndex<'_>,
    request: &image_placement::ImagePlacementRequest,
    authorities: &HashMap<String, memory::TypeValueAuthority>,
    aliases: &HashMap<String, String>,
    functions: &image_functions::PreparedImageFunctions,
    world: &MachineWorld,
    existing: impl Fn(&str) -> Option<PlacedImageValue>,
) -> Result<
    (
        HashMap<String, PlacedImageValue>,
        image_functions::ImageFunctionPublication,
    ),
    Fault,
> {
    let memory = &world.memory;
    let image = index.image();
    let described: HashMap<_, _> = request
        .described
        .iter()
        .map(|(symbol, record)| (symbol.as_str(), record))
        .collect();
    let mut reused = HashMap::default();
    for allocation in &image.allocations {
        if let Some(mut placement) = existing(&allocation.symbol) {
            let nominal = placement
                .storage
                .validate_image_allocation(memory.domain(), allocation)?;
            if allocation.carrier_alignment() > nominal {
                placement.storage = placement
                    .storage
                    .with_carrier(allocation.carrier_alignment());
            }
            reused.insert(allocation.symbol.clone(), placement);
        }
    }
    index
        .checked_relocations(8, |symbol| {
            if reused.contains_key(symbol) {
                return true;
            }
            if let Some(placement) = existing(symbol) {
                reused.insert(symbol.to_owned(), placement);
                return true;
            }
            false
        })
        .map_err(Fault::new)?;
    // A published symbol already owns its bytes; only a nominal reservation
    // must receive the new image's relocated representation.
    let reserved_roots = request
        .described
        .iter()
        .filter_map(|(symbol, _)| {
            reused
                .get(symbol)
                .filter(|root| root.needs_reflection_contents(memory))
                .map(|_| symbol.as_str())
        })
        .collect::<std::collections::BTreeSet<_>>();
    let retains_contents = |symbol: &str| {
        aliases.contains_key(symbol)
            || (reused.contains_key(symbol) && !reserved_roots.contains(symbol))
    };
    let new_function_sites = image_functions::new_function_sites(index, retains_contents)?;

    let reservation_size = image.bytes.len().max(1) as u64;
    let alignment = image
        .allocations
        .iter()
        .map(|allocation| allocation.carrier_alignment())
        .max()
        .unwrap_or(16)
        .max(16);
    let new_allocations = image.allocations.iter().filter(|allocation| {
        !reused.contains_key(&allocation.symbol) && !aliases.contains_key(&allocation.symbol)
    });
    let allocations = new_allocations
        .clone()
        .map(|allocation| (allocation.offset, allocation.size))
        .collect::<Vec<_>>();
    let (base, mut prepared) =
        memory
            .domain()
            .prepare_image_allocations(reservation_size, alignment, &allocations)?;

    (|| {
        let mut placements = HashMap::default();
        for (index, allocation) in new_allocations.enumerate() {
            // Establish the declared parent before resolving any descriptors,
            // including views reached via a global initializer's relocation.
            let reference = prepared.reference(index);
            let storage = if let Some(&size) = request.arrays().get(&allocation.symbol) {
                if size > allocation.size {
                    return Err(Fault::new("array root exceeds image allocation"));
                }
                reference.declared_extent(size)
            } else {
                reference.clone()
            };
            let storage = if let Some((alignment, _)) = allocation.carrier {
                storage.with_carrier(alignment)
            } else {
                storage
            };
            placements.insert(allocation.symbol.clone(), PlacedImageValue {
                storage,
                reflection: described.get(allocation.symbol.as_str()).copied().cloned(),
                image_allocation: true,
            });
        }
        for (alias, original) in aliases {
            let placement = reused
                .get(original)
                .or_else(|| placements.get(original))
                .expect("the original reflection allocation was prepared")
                .clone();
            placements.insert(alias.clone(), placement);
        }
        for allocation in &image.allocations {
            if aliases.contains_key(&allocation.symbol) {
                continue;
            }
            let placement = placements
                .entry(allocation.symbol.clone())
                .or_insert_with(|| reused[&allocation.symbol].clone());
            if reused.contains_key(&allocation.symbol)
                && let Some(record) = described.get(allocation.symbol.as_str())
                && placement
                    .reflection
                    .as_ref()
                    .is_some_and(|original| original.source == record.source)
                && let Some(authority) = authorities.get(&allocation.symbol)
            {
                // Another published graph can alias this same semantic root.
                // Its receipt, extent, alignment and provenance were validated;
                // retain the allocation's original metadata handle rather than
                // re-describing it under the later graph's published ID.
                prepared.verify_type_value_receipt(
                    &placement.storage,
                    authority.reflection_receipt().ok_or_else(|| {
                        Fault::new("completed reflection has no semantic receipt")
                    })?,
                )?;
                continue;
            }
            let metadata = if described.is_empty() {
                None
            } else {
                std::iter::once(allocation.symbol.len())
                    .chain(
                        allocation
                            .symbol
                            .char_indices()
                            .rev()
                            .filter_map(|(index, ch)| matches!(ch, '.' | '_').then_some(index)),
                    )
                    .find_map(|end| {
                        let record = described.get(&allocation.symbol[..end])?;
                        Some(memory::MetadataAllocation {
                            record: record.handle.clone(),
                            suffix: allocation.symbol[end..].to_owned(),
                        })
                    })
            };
            prepared.describe(
                &placement.storage,
                allocation.align,
                allocation.origin,
                metadata,
            )?;
        }
        for root in &image.roots {
            if placements.contains_key(&root.symbol) {
                continue;
            }
            let allocation = index.root_allocation(&root.symbol).ok_or_else(|| {
                Fault::new(format!(
                    "data image root `{}` lacks an allocation",
                    root.symbol
                ))
            })?;
            let owner = &placements[&allocation.symbol];
            let mut placement = owner.offset(i128::from(root.offset - allocation.offset))?;
            if let Some(original) = existing(&root.symbol) {
                original.check_root_location(&root.symbol, &placement.storage)?;
                // The old root can also retain a narrower declared array view.
                placement.storage = original
                    .storage
                    .with_carrier(placement.storage.carrier_align());
            }
            if let Some(&record) = described.get(root.symbol.as_str()) {
                placement.reflection = Some(record.clone());
            }
            placements.insert(root.symbol.clone(), placement);
        }
        for (symbol, authority) in authorities {
            let placement = placements
                .get(symbol)
                .ok_or_else(|| Fault::new("a Type_Info authority has no placed root"))?;
            prepared.bind_type_value(&placement.storage, authority.clone())?;
        }
        let mut value = jai_memory::Representation::initialized(&image.bytes)
            .map_err(|error| Fault::new(error.to_string()))?;
        for relocation in &image.relocations {
            if index
                .allocation_containing(relocation.offset, 8)
                .is_some_and(|allocation| retains_contents(&allocation.symbol))
            {
                continue;
            }
            let start = relocation.offset as usize;
            match &relocation.target {
                jai_semantic_model::DataImageRelocationTarget::Allocation(symbol) => {
                    // This image can strengthen an already published alias.
                    // Only external symbols have no current placement.
                    let target = placements
                        .get(symbol)
                        .or_else(|| reused.get(symbol))
                        .expect("relocation targets were preflighted")
                        .offset(i128::from(relocation.addend))?;
                    drop(
                        value
                            .write_reference(
                                start..start + 8,
                                &target.address().to_le_bytes(),
                                target.interpretation(ReflectionReferenceKind::TypeInfo),
                            )
                            .map_err(|refusal| Fault::new(refusal.error.to_string()))?,
                    );
                },
                jai_semantic_model::DataImageRelocationTarget::Function(_) => {},
            }
        }
        let mut procedures = world.procedures();
        let staged = functions.stage(&mut procedures, &new_function_sites, world.code_base)?;
        for offset in new_function_sites {
            let (address, reference) = staged
                .binding(offset)
                .ok_or_else(|| Fault::new("an admitted image function was not staged"))?;
            let start = offset as usize;
            drop(
                value
                    .write_reference(start..start + 8, &address.to_le_bytes(), reference.clone())
                    .map_err(|refused| Fault::new(refused.error.to_string()))?,
            );
        }
        // Reserved roots receive the same fully relocated representation as
        // new allocations; projection owns a snapshot of both bytes and facts.
        for allocation in &image.allocations {
            if !aliases.contains_key(&allocation.symbol)
                && reserved_roots.contains(allocation.symbol.as_str())
            {
                let original = &reused[&allocation.symbol];
                let start = allocation.offset as usize;
                prepared.complete_reserved_type(
                    &original.storage,
                    value
                        .project(start..start + allocation.size as usize)
                        .map_err(|error| Fault::new(error.to_string()))?,
                )?;
            }
        }
        prepared.commit(base, &value)?;
        let publication = staged.commit();
        Ok((placements, publication))
    })()
}

/// The machine state that belongs to one job rather than to the machine.
#[derive(Default)]
pub(super) struct Registers {
    /// Constants this job has placed. A `ConstId` means something only in
    /// the program image that names it; bodies decoded earlier keep the
    /// addresses they were given.
    constants: HashMap<(ExecutionInputKey, ConstId, TypeId), AllocationValue>,
    code_types: Option<Box<code::ObservedTypes>>,
    /// Operations this job has executed, for its result fingerprint.
    instructions: u64,
}

/// The number of functions whose procedure values a machine can represent.
const CODE_CELLS: u64 = 1 << 20;

enum Procedure {
    Undecoded {
        key: ExecutableBodyKey,
        product: std::sync::Arc<ExecutableInputProduct>,
    },
    Decoded(std::sync::Arc<Code>),
    Unavailable(String),
}

impl Procedure {
    fn body_source(&self) -> Option<(&std::sync::Arc<ExecutableInputProduct>, &ExecutableBodyKey)> {
        match self {
            Self::Undecoded { key, product, .. } => Some((product, key)),
            Self::Decoded(code) => Some((&code.product, &code.key)),
            Self::Unavailable(_) => None,
        }
    }
}

use jai_semantic_model::CompileTimeRuntimeService as Host;

impl Machine {
    /// Measure this machine's foreground interpreter slices during `run`.
    /// Return the result, slice count and cumulative elapsed nanoseconds.
    /// Other machines (including detached callbacks) do not share the clock.
    pub fn measure_foreground<T>(&mut self, run: impl FnOnce(&mut Self) -> T) -> (T, u64, u128) {
        struct Reset<'a>(&'a mut Machine);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.foreground_timing = None;
            }
        }
        assert!(
            self.foreground_timing.is_none(),
            "nested foreground measurement"
        );
        self.foreground_timing = Some((0, 0));
        let reset = Reset(self);
        let result = run(&mut *reset.0);
        let (count, ns) = reset
            .0
            .foreground_timing
            .expect("interpreter restored clock");
        (result, count, ns)
    }

    /// Drain nonfatal checks before handing this machine to another workspace.
    pub fn drain_warnings(
        &mut self,
    ) -> impl Iterator<Item = (Option<jai_base::DiagnosticSourceSpan>, String)> {
        self.warnings.drain(..)
    }

    fn from_world(
        world: Arc<MachineWorld>,
        local: Rc<local::Execution>,
        execution_policy: std::sync::Arc<crate::CompilationExecutionPolicy>,
        creator_services: Option<Rc<CreatorServices>>,
        callback_invocation: Option<callback::InvocationId>,
    ) -> Self {
        Self {
            local,
            reply_allocations: None,
            last_instructions: 0,
            foreground_timing: None,
            warnings: Vec::new(),
            world,
            execution_policy,
            creator_services,
            callback_invocation,
            loader_admission: jai_ffi::NativeLoaderAdmission::Ordinary,
            scope_active: false,
            publication: None,
            descriptor_channels: Default::default(),
        }
    }
    pub fn execution_policy(&self) -> &std::sync::Arc<crate::CompilationExecutionPolicy> {
        &self.execution_policy
    }

    pub fn new() -> Result<Self, Fault> {
        Self::with_provider_inputs(jai_module_libraries::ProviderInputs::external_only())
    }

    pub fn with_provider_inputs(
        provider_inputs: std::sync::Arc<jai_module_libraries::ProviderInputs>,
    ) -> Result<Self, Fault> {
        Self::with_compilation_execution(provider_inputs, Default::default())
    }

    /// The serial session services workspace yields itself. Its private
    /// callbacks have no source-progress pump, and a failure stops the session.
    pub fn for_session(
        provider_inputs: Arc<jai_module_libraries::ProviderInputs>,
        options: crate::CompileTimeExecutionOptions,
    ) -> Result<Self, Fault> {
        let execution = crate::CompilationExecution::for_session(options);
        Self::with_compilation_execution(provider_inputs, Rc::new(execution))
    }

    /// Retire the compilation on its creating machine, outside an active
    /// call. Only after this handoff are all callback outcomes available.
    pub fn finish_callbacks(&self) {
        self.creator_services()
            .expect("only the creator retires a compilation")
            .execution
            .finish_callbacks();
    }

    pub fn with_compilation_execution(
        provider_inputs: std::sync::Arc<jai_module_libraries::ProviderInputs>,
        execution: Rc<crate::CompilationExecution>,
    ) -> Result<Self, Fault> {
        let arena = Arena::reserve(Arena::DEFAULT_RESERVATION)
            .map_err(|error| Fault::new(format!("cannot reserve compile-time memory: {error}")))?;
        Self::with_arena_and_provider_inputs(arena, provider_inputs, execution)
    }

    #[cfg(test)]
    fn with_arena(arena: Arena) -> Result<Self, Fault> {
        Self::with_arena_and_provider_inputs(
            arena,
            jai_module_libraries::ProviderInputs::external_only(),
            Default::default(),
        )
    }

    fn with_arena_and_provider_inputs(
        arena: Arena,
        provider_inputs: std::sync::Arc<jai_module_libraries::ProviderInputs>,
        execution: Rc<crate::CompilationExecution>,
    ) -> Result<Self, Fault> {
        let memory = Memory::new(arena)?;
        let code_base = memory.reserve(CODE_CELLS * 16, 16)?;
        static MACHINES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        Ok(Self {
            local: Rc::new(local::Execution::new(memory.clone())),
            reply_allocations: None,
            last_instructions: 0,
            foreground_timing: None,
            warnings: Vec::new(),
            world: Arc::new(MachineWorld {
                identity: MACHINES.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                memory,
                layouts: Mutex::default(),
                procedures: Mutex::default(),
                code_base,
                callback_result_custody: Mutex::default(),
                metadata: Mutex::default(),
                native_libraries: Mutex::new(registry::NativeLibraries::new(provider_inputs)),
                code_values: Mutex::default(),
                compiler_services: execution.services().publisher(),
            }),
            execution_policy: std::sync::Arc::clone(execution.policy()),
            creator_services: Some(Rc::new(CreatorServices {
                execution,
                executables: Default::default(),
                published_messages: Default::default(),
            })),
            callback_invocation: None,
            loader_admission: jai_ffi::NativeLoaderAdmission::Ordinary,
            scope_active: false,
            publication: None,
            descriptor_channels: Default::default(),
        })
    }

    pub(super) fn record_instructions(&mut self, instructions: u64) {
        self.last_instructions = instructions;
    }

    /// Forget `owner`'s globals except those `keep` keys, so each one starts
    /// again at its initial value the next time a run reaches it.
    pub fn reset_globals(&mut self, owner: jai_base::UnitId, keep: impl Fn(GlobalKey) -> bool) {
        let removed = self
            .memory
            .global_storages()
            .into_iter()
            .filter(|(key, _)| {
                matches!(key, GlobalKey::File { owner: selected, .. } if *selected == owner)
                    && !keep(key.clone())
            })
            .map(|(key, storage)| (key, storage.allocation.reference))
            .collect::<Vec<_>>();
        self.metadata().symbols.retain(|_, placement| {
            !placement.image_allocation
                || !removed.iter().any(|(_, reference)| {
                    placement.storage.address() == reference.address()
                        && placement.storage.same_allocation(reference)
                })
        });
        self.memory.remove_global_roots(&removed);
    }

    /// What a global holds now, when a run has reached it.
    pub fn global_bytes(&self, key: GlobalKey) -> Option<Vec<u8>> {
        self.reconcile_roots();
        let storage = self.memory.global_storage(key)?;
        self.memory.bytes(storage.address, storage.size).ok()
    }

    /// Bind an already loaded compile-time cell to its native symbol. Keep
    /// the machine lookup name workspace-local; retained pointers across the
    /// handoff refer to the emitted cell rather than to a private copy.
    pub fn bind_loaded_global(
        &self,
        machine_symbol: &str,
        native_symbol: &str,
        storage_key: Option<&GlobalKey>,
    ) -> Result<(), Fault> {
        let placement = self
            .metadata()
            .symbols
            .get(machine_symbol)
            .cloned()
            .filter(|placement| placement.image_allocation)
            .ok_or_else(|| Fault::new("no placed compile-time data for the global"))?;
        self.memory
            .bind_global_symbol(&placement.storage, native_symbol, storage_key)
    }

    /// Read the current storage of a root placed by `load_data_image`, using
    /// the exact certified product that supplied that root's type.
    pub fn loaded_data_projection(
        &self,
        program: Arc<CertifiedJirProgram>,
        root: &jai_semantic_model::DataImageRoot,
    ) -> Result<MachineValue, Fault> {
        let placement = self
            .metadata()
            .symbols
            .get(&root.symbol)
            .cloned()
            .filter(|placement| placement.image_allocation)
            .ok_or_else(|| Fault::new("no placed compile-time data for the retained root"))?;
        let image = Image::of(program.as_ref());
        let mut layouts = LayoutStore::new();
        let layout = layouts
            .layout_of(image.types, image.aggregates, root.ty, image.target)
            .map_err(Fault::layout)?;
        let size = layouts.get(layout).expect("computed root extent").size;
        let address = placement.address();
        let mut value = self.memory.read_reference(&placement.storage, size)?;
        foreign_values::interpret_pointers(image, root.ty, &mut value)?;
        Ok(MachineValue::from_projection(OwnedReadProjection::global(
            value,
            self,
            program,
            root.ty,
            self.identity,
            None,
            address..address + size,
            placement.storage,
        )))
    }

    pub fn global_projection(&self, key: GlobalKey) -> Result<Option<OwnedReadProjection>, Fault> {
        self.reconcile_roots();
        let Some(storage) = self.memory.global_storage(key.clone()) else {
            return Ok(None);
        };
        let size = usize::try_from(storage.size)
            .map_err(|_| Fault::new("a global extent is not addressable"))?;
        let end = storage
            .address
            .checked_add(storage.size)
            .ok_or_else(|| Fault::new("a global extent overflows"))?;
        let mut value = self.memory.project_storage(storage.address, size)?;
        foreign_values::interpret_pointers(storage.image.image(), storage.ty, &mut value)?;
        Ok(Some(OwnedReadProjection::global(
            value,
            self,
            std::sync::Arc::clone(&storage.image),
            storage.ty,
            self.identity,
            Some(key),
            storage.address..end,
            storage.allocation.reference.clone(),
        )))
    }

    /// Whether the machine has applied this global's published constant
    /// initializer.
    pub fn global_initializer_applied(&self, key: GlobalKey) -> Option<bool> {
        self.memory
            .global_storage(key)
            .map(|storage| storage.initializer_applied)
    }

    /// Match only real image placements. File cells and compiler-provided
    /// memory have separate publication rules.
    pub fn image_backing(&self, symbol: &str) -> Option<LiteralPlacement> {
        let metadata = self.metadata();
        let placed = metadata.symbols.get(symbol)?;
        (placed.image_allocation && placed.reflection.is_none()).then(|| LiteralPlacement {
            storage: placed.storage.clone(),
            owner: memory::MemoryAccess::new(self),
            retained: false,
        })
    }

    /// The first `size` bytes a loaded data-image root `symbol` holds now.
    pub fn symbol_bytes(&self, symbol: &str, size: u64) -> Option<Vec<u8>> {
        self.reconcile_roots();
        let storage = self.metadata().symbols.get(symbol)?.storage.clone();
        self.memory.reference_bytes(&storage, size).ok()
    }

    /// Read the bytes of a compile-time string, including a descriptor backed
    /// by this machine's memory.
    pub fn string_bytes(
        &mut self,
        image: &Image<'_>,
        value: &crate::Value,
    ) -> Result<Vec<u8>, Fault> {
        self.reconcile_roots();
        match value {
            crate::Value::String(bytes) => Ok(bytes.clone()),
            crate::Value::Machine { ty, value } => {
                if value.machine_identity() != self.identity {
                    return Err(Fault::new(
                        "a compile-time string belongs to another machine",
                    ));
                }
                if !matches!(
                    decode::resolved(image, *ty),
                    Some(jai_semantic_model::Type::Primitive(
                        jai_semantic_model::PrimitiveType::String
                    ))
                ) {
                    return Err(Fault::new("a compile-time machine value is not a string"));
                }
                self.string_projection_bytes(value.projection())
            },
            _ => Err(Fault::new("compile-time value is not a string")),
        }
    }

    /// Distinguishes this machine from every other in the process.
    pub fn identity(&self) -> u64 {
        self.identity
    }

    fn allocate_reply_storage(&mut self, size: u64, align: u64) -> Result<AllocationValue, Fault> {
        let allocation = self
            .memory
            .allocate(size, align)
            .map_err(HeapFailure::into_fault)?;
        if let Some(allocations) = &mut self.reply_allocations {
            jai_memory::metadata_allocation(allocations.try_reserve(1));
            allocations.push(allocation.reply_identity());
        }
        Ok(allocation)
    }

    pub(super) fn with_reply_allocations<R>(
        &mut self,
        apply: impl FnOnce(&mut Self) -> Result<R, Fault>,
    ) -> Result<R, Fault> {
        if self.reply_allocations.is_some() {
            return Err(Fault::new(
                "a host-reply allocation transaction is already active",
            ));
        }
        self.with_allocation_rollback("host-reply", apply)
            .map(|(value, _)| value)
    }

    /// Return the exact successful allocation log to the publisher, separate
    /// from any enclosing reply's log. Failed work retires only this scope.
    fn with_allocation_rollback<R>(
        &mut self,
        storage: &str,
        apply: impl FnOnce(&mut Self) -> Result<R, Fault>,
    ) -> Result<(R, Vec<memory::AllocationIdentity>), Fault> {
        let outer = self.reply_allocations.replace(Vec::new());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| apply(self)));
        let allocations = std::mem::replace(&mut self.reply_allocations, outer)
            .expect("the allocation rollback scope remains installed");
        match result {
            Ok(Ok(value)) => Ok((value, allocations)),
            Ok(Err(mut fault)) => {
                if let Err(cleanup) = self.release_reply_allocations(allocations) {
                    fault.message = format!(
                        "{}; releasing unpublished {storage} storage failed: {}",
                        fault.message, cleanup.message
                    );
                }
                Err(fault)
            },
            Err(payload) => {
                if let Err(cleanup) = self.release_reply_allocations(allocations) {
                    self.execution_policy.record_cleanup_failure(cleanup);
                }
                std::panic::resume_unwind(payload)
            },
        }
    }

    /// Operations the last run executed.
    pub fn instructions(&self) -> u64 {
        self.last_instructions
    }

    /// Run `entry` with `arguments` (each the native bytes of one parameter)
    /// until it returns the native bytes of each result or suspends. The run
    /// stops where `budget` says it must.
    pub fn run(
        &mut self,
        inputs: Rc<dyn ExecutionInputs>,
        entry: &ExecutableBodyKey,
        arguments: &[ExecutionArgument],
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    ) -> Result<Outcome, Fault> {
        self.run_entry(
            inputs,
            entry,
            (None, exec::EntryMode::Raw),
            arguments,
            budget,
            arithmetic_overflow_check,
        )
    }

    /// Run a contextful `entry` in the context at `context`, as a harness
    /// that lowers a single procedure does; a program's own entries make
    /// their context and go through `run`.
    pub fn run_with_context(
        &mut self,
        inputs: Rc<dyn ExecutionInputs>,
        entry: &ExecutableBodyKey,
        context: &Allocation,
        arguments: &[ExecutionArgument],
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    ) -> Result<Outcome, Fault> {
        self.run_entry(
            inputs,
            entry,
            (Some(context), exec::EntryMode::Raw),
            arguments,
            budget,
            arithmetic_overflow_check,
        )
    }

    fn publication_program(
        inputs: &ExecutableInputProduct,
    ) -> Result<(Arc<jai_jir::CertifiedJirProgram>, jai_jir::CtfeResultUse), Fault> {
        let image = inputs.shared_image();
        let program = Arc::clone(&image)
            .certified_program()
            .ok_or_else(|| Fault::new("compile-time evaluation requires a certified program"))?;
        if !Arc::ptr_eq(&image, &(program.clone() as Arc<dyn ExecutableImage>))
            || program.runnable().is_none()
            || !inputs.target().same_semantics(program.image().target())
        {
            return Err(Fault::new(
                "compile-time evaluation requires the original certified entry",
            ));
        }
        // Callable materialization also creates graph roots. Only an entry
        // that declares a terminal source read can consume a result payload.
        let usage = program
            .raw_function(inputs.body())
            .and_then(|f| f.flags.ctfe_result_use)
            .ok_or_else(|| Fault::new("selected body is not a compile-time evaluation"))?;
        Ok((program, usage))
    }

    /// Execute a certified `#run` or `#modify` entry. The final typed reads
    /// belong to this execution, including when a workspace or Code wait
    /// intervenes. A later projection cannot request a new publication.
    pub fn run_compile_time(
        &mut self,
        inputs: impl Into<CompileTimeEntry>,
        yield_workspace: bool,
        values: &[jai_semantic_model::ConstantValue],
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    ) -> Result<WorkspaceStepOutcome, Fault> {
        let entry = inputs.into();
        entry.check_machine(self)?;
        let CompileTimeEntry { inputs, resources } = entry;
        let entry = inputs.body().clone();
        let (program, usage) = Self::publication_program(&inputs)?;
        let resources =
            resources.or_else(|| inputs.service_owner().is_none().then(Default::default));
        let inputs: Rc<dyn ExecutionInputs> = Rc::new(inputs);
        let publication = self.publish_resources(resources);
        let machine = &mut *publication.machine;
        let args = machine.arguments(&Image::of(&program), &inputs, &entry, values)?;
        let mode = exec::EntryMode::Publish {
            usage,
            yield_workspace: yield_workspace && usage == jai_jir::CtfeResultUse::Run,
        };
        let outcome = machine.run_entry(
            inputs,
            &entry,
            (None, mode),
            &args,
            budget,
            arithmetic_overflow_check,
        )?;
        machine.workspace_step(outcome)
    }

    fn run_entry(
        &mut self,
        inputs: Rc<dyn ExecutionInputs>,
        entry: &ExecutableBodyKey,
        (context, mode): (Option<&Allocation>, exec::EntryMode),
        arguments: &[ExecutionArgument],
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
    ) -> Result<Outcome, Fault> {
        self.reconcile_roots();
        let signature = inputs
            .function(entry)
            .and_then(|function| function.signatures.get(&function.signature))
            .ok_or_else(|| Fault::new(format!("no executable body for {entry:?}")))?;
        let mut entry_arguments = Vec::with_capacity(arguments.len() + 1);
        match (signature.has_context(), context) {
            (true, Some(context)) => {
                if !context.belongs_to(self) {
                    return Err(Fault::new(
                        "the entry Context belongs to another execution world",
                    ));
                }
                entry_arguments.push(ExecutionArgument::encoded(
                    context.clone().into_representation(),
                    self,
                ));
            },
            (false, None) => {},
            // A program's entry makes its own context, with Context's
            // declared defaults; one supplied from outside would have none.
            (true, None) => {
                return Err(Fault::new(
                    "a compile-time entry must make its own context, not take one",
                ));
            },
            (false, Some(_)) => return Err(Fault::new("the entry takes no context")),
        }
        entry_arguments.extend(arguments.iter().cloned());

        let outcome = exec::run(
            self,
            inputs,
            entry.clone(),
            entry_arguments,
            budget,
            arithmetic_overflow_check,
            mode,
        )?;
        Ok(self.retain_outcome(outcome))
    }

    /// The type each of `entry`'s parameters declares.
    pub fn parameter_types(
        &self,
        program: &dyn Program,
        entry: &ExecutableBodyKey,
    ) -> Result<Vec<TypeId>, Fault> {
        let signature = program
            .function(entry)
            .and_then(|function| function.signatures.get(&function.signature))
            .ok_or_else(|| Fault::new(format!("no executable body for {entry:?}")))?;
        Ok(signature.parameters.clone())
    }

    /// The bytes of `values`, each written as the type `entry`'s matching
    /// parameter declares. A value the machine cannot place as a constant --
    /// a workspace handle, a pointer into the host -- has no such form, and
    /// is reported rather than guessed at.
    pub fn arguments(
        &mut self,
        image: &Image<'_>,
        program: &Rc<dyn ExecutionInputs>,
        entry: &ExecutableBodyKey,
        values: &[jai_semantic_model::ConstantValue],
    ) -> Result<Vec<ExecutionArgument>, Fault> {
        self.reconcile_roots();
        let signature = program
            .function(entry)
            .and_then(|function| function.signatures.get(&function.signature))
            .ok_or_else(|| Fault::new(format!("no executable body for {entry:?}")))?;
        let declared = &signature.parameters;
        if declared.len() != values.len() {
            return Err(Fault::new(format!(
                "this entry takes {} argument(s), not {}",
                declared.len(),
                values.len()
            )));
        }
        declared
            .iter()
            .copied()
            .zip(values)
            .map(|(ty, value)| self.argument(image, program, ty, value))
            .collect()
    }

    /// The native bytes of `value` as a `ty` argument.
    pub fn argument(
        &mut self,
        image: &Image<'_>,
        program: &Rc<dyn ExecutionInputs>,
        ty: TypeId,
        value: &jai_semantic_model::ConstantValue,
    ) -> Result<ExecutionArgument, Fault> {
        self.reconcile_roots();
        let size = self.size_of(image, ty)?;
        let mut out = jai_memory::Representation::zeroed(size as usize)
            .map_err(|error| Fault::new(error.to_string()))?;
        self.encode_value(
            image,
            constants::ConstantInputs::Local(program),
            value.clone(),
            ty,
            &mut out,
        )?;
        Ok(match image.storage_typing_for(&**program, ty) {
            Some((universe, storage_type)) => {
                ExecutionArgument::encoded_typed(out, self, universe, storage_type)
            },
            None => ExecutionArgument::encoded(out, self),
        })
    }

    /// Continue a run this machine suspended, once what it waited for is
    /// ready.
    pub fn check_resume(
        &self,
        program: &dyn Program,
        run: &Run,
        action: ResumeActionRef<'_>,
    ) -> Result<(), ResumeRefusal> {
        self.reconcile_roots();
        let resident = self.resident_run(run)?;
        exec::check_resume(self, program, &resident, action)
    }

    pub fn check_abandon(&self, run: &Run) -> Result<(), ResumeRefusal> {
        self.reconcile_roots();
        let resident = self.resident_run(run)?;
        exec::check_abandon(self, &resident)
    }

    pub fn resume(
        &mut self,
        program: &dyn Program,
        mut run: Box<Run>,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<Outcome, ResumeFailure<Box<Run>>> {
        if let Err(reason) = self.check_resume(program, &run, ResumeActionRef::Dependency) {
            return Err(ResumeFailure::Refused(jai_engine::Refused::new(
                run, reason,
            )));
        }
        let (publication, resident) = self.take_run(&mut run);
        let machine = &mut *publication.machine;
        let outcome = exec::resume(machine, resident, budget).map_err(ResumeFailure::Fault)?;
        Ok(machine.retain_outcome(outcome))
    }

    /// Supply a qualified binder value to a run returned by `run`.
    ///
    /// Refusal returns both the original run and reply without consuming either.
    pub fn resume_binder_input(
        &mut self,
        program: &dyn Program,
        run: Box<Run>,
        reply: BinderInputReply,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<Outcome, ResumeFailure<(Box<Run>, BinderInputReply)>> {
        if let Err(reason) = self.check_resume(program, &run, ResumeActionRef::BinderInput(&reply))
        {
            return Err(ResumeFailure::Refused(jai_engine::Refused::new(
                (run, reply),
                reason,
            )));
        }
        let mut run = run;
        let (publication, mut resident) = self.take_run(&mut run);
        let machine = &mut *publication.machine;
        if let Err(reason) = binder_inputs::apply_reply(machine, &mut resident, &reply) {
            machine.restore_run(&mut run, resident);
            return Err(ResumeFailure::Refused(jai_engine::Refused::new(
                (run, reply),
                reason,
            )));
        }
        let stop = exec::resume_borrowed(machine, &mut resident, budget);
        let outcome =
            exec::consume_segment(machine, resident, stop).map_err(ResumeFailure::Fault)?;
        Ok(machine.retain_outcome(outcome))
    }

    /// Refuse a run this machine did not start: its stack is another
    /// machine's memory.
    fn claim(&self, run: &Run) -> Result<(), Fault> {
        if run.machine() == self.identity {
            return Ok(());
        }
        Err(Fault::new(
            "a suspended compile-time run continues only on the machine that started it",
        ))
    }

    /// Continue a run this machine handed to the host, with the host's
    /// answer.
    pub fn resume_effect(
        &mut self,
        program: &dyn Program,
        mut run: Box<Run>,
        result: jai_comptime_protocol::HostEffectResult,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<Outcome, ResumeFailure<(Box<Run>, jai_comptime_protocol::HostEffectResult)>> {
        if let Err(reason) = self.check_resume(program, &run, ResumeActionRef::Answer(&result)) {
            return Err(ResumeFailure::Refused(jai_engine::Refused::new(
                (run, result),
                reason,
            )));
        }
        let (publication, resident) = self.take_run(&mut run);
        let machine = &mut *publication.machine;
        let outcome =
            exec::resume_effect(machine, resident, result, budget).map_err(ResumeFailure::Fault)?;
        Ok(machine.retain_outcome(outcome))
    }

    /// Apply the completion already stored in the host wait's reserved cell.
    pub fn resume_captured_reply(
        &mut self,
        program: &dyn Program,
        run: Box<Run>,
        slot: jai_comptime_protocol::HostReplySlot,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<Outcome, CapturedReplyFailure> {
        if let Err(reason) =
            self.check_resume(program, &run, ResumeActionRef::ApplyCapturedReply(&slot))
        {
            return Err(CapturedReplyFailure::Refused(jai_engine::Refused::new(
                (run, slot),
                reason,
            )));
        }
        let mut run = run;
        let (publication, mut resident) = self.take_run(&mut run);
        let machine = &mut *publication.machine;
        let stop = exec::resume_captured_reply_borrowed(machine, &mut resident, &slot, budget);
        machine.record_instructions(resident.core().registers.instructions);
        match stop {
            exec::SegmentStop::Refused(reason) => {
                machine.restore_run(&mut run, resident);
                Err(CapturedReplyFailure::Refused(jai_engine::Refused::new(
                    (run, slot),
                    reason,
                )))
            },
            exec::SegmentStop::Fault(fault) => {
                exec::abandon(machine, *resident);
                Err(CapturedReplyFailure::Fault { fault, reply: slot })
            },
            stop => {
                let outcome = match exec::consume_segment(machine, resident, stop) {
                    Ok(outcome) => outcome,
                    Err(fault) => {
                        return Err(CapturedReplyFailure::Fault { fault, reply: slot });
                    },
                };
                Ok(machine.retain_outcome(outcome))
            },
        }
    }

    /// Give up a suspended run and release its stack. Shared global writes remain.
    pub fn abandon(&mut self, mut run: Box<Run>) -> Result<(), Fault> {
        self.reconcile_roots();
        self.claim(&run)?;
        let (publication, resident) = self.take_run(&mut run);
        let machine = &mut *publication.machine;
        exec::abandon(machine, *resident);
        Ok(())
    }

    /// Place `image` in memory. A relocation to a symbol already loaded binds
    /// to that earlier copy, so a root keeps one address however many images
    /// mention it.
    pub fn load_data_image(
        &mut self,
        image: &jai_semantic_model::DataImage,
        program: Option<&dyn Program>,
    ) -> Result<(), Fault> {
        self.load_symbol_data_image(image, program, None)
    }

    /// Place CTFE data without calling native code. Initializers that require a
    /// loader must enter through [`Self::initialize_ctfe_global_data`].
    pub fn load_ctfe_global_data(
        &mut self,
        data: &jai_semantic_model::DataImage,
        imports: &[crate::CtfeTypeInfoImport],
        program: &ExecutableInputProduct,
    ) -> Result<(), Fault> {
        self.initialize_ctfe_global_data(data, imports, &mut program.clone().into(), None, None)
            .map(|_| ())
    }

    /// Globals keep the descriptor from their initializing product. A local
    /// descriptor ordinal never becomes a shared VM symbol. Explicit library
    /// loads may reenter Jai, produce output or exit before entry. Passing no
    /// output handler forbids native initialization. For native initialization
    /// pass the same entry to `run_compile_time` on this machine: its callbacks
    /// can already own native resources when placement returns.
    pub fn initialize_ctfe_global_data(
        &mut self,
        data: &jai_semantic_model::DataImage,
        imports: &[crate::CtfeTypeInfoImport],
        entry: &mut CompileTimeEntry,
        budget: Option<&crate::VmExecutionBudget>,
        output: Option<LoaderOutput>,
    ) -> Result<Option<Outcome>, Fault> {
        entry.check_machine(self)?;
        let program = &entry.inputs;
        if program.body().origin == jai_jir::ExecutableBodyOrigin::WorkspaceTypeTable {
            // Global initialization may be the first placement of a callable
            // or of a descriptor containing one, before observation encoding.
            let inputs: Rc<dyn ExecutionInputs> = Rc::new(program.clone());
            return self.with_descriptor_inputs(&inputs, |machine| {
                machine.place_ctfe_global_data(data, imports, program, budget, output)
            });
        }
        if output.is_some() && program.service_owner().is_none() {
            Self::publication_program(program)?;
            entry.resources.get_or_insert_default();
        }
        let publication = self.publish_resources(entry.resources.take());
        let result = publication
            .machine
            .place_ctfe_global_data(data, imports, program, budget, output);
        entry.resources = publication.machine.publication.take();
        result
    }

    fn with_descriptor_inputs<T>(
        &mut self,
        inputs: &Rc<dyn ExecutionInputs>,
        place: impl FnOnce(&mut Self) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let services = Rc::clone(self.creator_services()?);
        let before = self.procedures().functions.len();
        let result = place(self);
        // Placement batches can commit before a later result fails to encode.
        // Install for actual executable publications of this incarnation even
        // on failure. Unavailable slots and reused placements need no owner.
        let key = ExecutionInputKey::of(inputs.as_ref());
        let published = self.procedures().functions[before..]
            .iter()
            .any(|procedure| {
                procedure
                    .body_source()
                    .is_some_and(|(product, _)| ExecutionInputKey::of(product.as_ref()) == key)
            });
        if published {
            services.install(inputs);
        }
        result
    }

    fn place_ctfe_global_data(
        &mut self,
        data: &jai_semantic_model::DataImage,
        imports: &[crate::CtfeTypeInfoImport],
        program: &ExecutableInputProduct,
        budget: Option<&crate::VmExecutionBudget>,
        output: Option<LoaderOutput>,
    ) -> Result<Option<Outcome>, Fault> {
        self.reconcile_roots();
        let issuer = program.optional_certified_reference()?;
        let image = program.image();
        let (paired, providers) = if let Some(certified) =
            issuer.as_ref().map(|issuer| issuer.program())
            && let Some(globals) = certified.ctfe_globals()
        {
            if !std::ptr::eq(globals.data.as_ref(), data)
                || !image
                    .semantic
                    .is_some_and(|frozen| std::ptr::eq(frozen, certified.image()))
            {
                return Err(Fault::new(
                    "CTFE initializers belong to another certified image",
                ));
            }
            (globals.descriptors.as_ref(), globals.foreign.as_slice())
        } else {
            (None, &[][..])
        };
        if paired.is_none() && imports.is_empty() && providers.is_empty() {
            self.load_symbol_data_image(data, Some(program), Some(image))?;
            return Ok(None);
        }
        let frozen = image
            .semantic
            .ok_or_else(|| Fault::new("CTFE global descriptor has no certified image"))?;
        let mut selected = HashMap::default();
        for import in imports {
            let symbol = import.id.image_symbol();
            if import.owner != frozen.execution_owner()
                || import.source.ty.owner() != image.owner
                || import.source.target != *image.target
                || frozen
                    .get_type_info(import.owner, import.id)
                    .is_none_or(|record| record.source != import.source)
                || frozen
                    .type_info_store(import.owner)
                    .is_none_or(|store| !Arc::ptr_eq(&store.identity(), &import.issuer))
                || selected.insert(symbol, import).is_some()
            {
                return Err(Fault::new(
                    "CTFE global descriptor is outside its original owner or target",
                ));
            }
        }
        if data
            .allocations
            .iter()
            .any(|a| selected.contains_key(&a.symbol))
        {
            return Err(Fault::new("CTFE global data shadows a descriptor import"));
        }
        if data.relocations.iter().any(|relocation| {
            relocation.addend != 0
                && matches!(&relocation.target,
                jai_semantic_model::DataImageRelocationTarget::Allocation(symbol)
                    if selected.contains_key(symbol))
        }) {
            return Err(Fault::new(
                "CTFE global descriptor import must reference a record root",
            ));
        }
        let index = data.storage_index().map_err(Fault::new)?;
        {
            let mut metadata = self.metadata();
            // Ordinary admitted storage edges (e.g. captured Compiler byte
            // views) can coexist with reflection imports in the same image.
            index
                .checked_relocations(image.target.pointer_size(), |symbol| {
                    selected.contains_key(symbol)
                        || metadata.symbols.contains_key(symbol)
                        || paired.is_some_and(|d| d.arrays.contains_key(symbol))
                })
                .map_err(Fault::new)?;
            if paired.is_none() && self.reuse_data_roots(&index, &mut metadata)? {
                return Ok(None);
            }
        }
        if let Some(descriptors) = paired {
            let owner = descriptors.image.as_ref();
            program.check_descriptor_owner(owner)?;
            let store = frozen
                .execution_type_infos()
                .ok_or_else(|| Fault::new("missing descriptor issuer"))?;
            let descriptor_index = owner.storage_index().map_err(Fault::new)?;
            let described = program.issued_type_info_records(&descriptor_index, store, None)?;
            let request = self.selected_image_request(
                &image,
                store,
                Some(program),
                owner,
                described,
                descriptors.arrays.clone(),
            )?;
            if let Some(exit) = self.initialize_image_request(
                &descriptor_index,
                request,
                &image,
                &descriptors.foreign,
                budget,
                output,
            )? {
                return Ok(Some(exit));
            }
            if self.reuse_data_roots(&index, &mut self.metadata())? {
                return Ok(None);
            }
        }
        let mut placements = HashMap::default();
        for (symbol, import) in selected {
            let placement =
                self.selected_record_placement(&image, program, import.owner, import.id)?;
            let meaning = crate::RetainedTypeValue::select(
                frozen.source_stores(),
                import.source.ty.type_id(),
                &import.source.target,
            )
            .map_err(|error| {
                Fault::new(format!("cannot retain CTFE global Type meaning: {error:?}"))
            })?;
            self.memory
                .retain_type_meaning(&placement.storage, &meaning)?;
            placements.insert(symbol, placement);
        }
        let request = self.symbol_image_request(data, Some(program), placements, Some(image))?;
        self.initialize_image_request(&index, request, &image, providers, budget, output)
    }

    fn reuse_data_roots(
        &self,
        index: &DataImageIndex<'_>,
        metadata: &mut registry::Metadata,
    ) -> Result<bool, Fault> {
        let image = index.image();
        if image.roots.is_empty()
            || image
                .roots
                .iter()
                .any(|root| !metadata.symbols.contains_key(&root.symbol))
        {
            return Ok(false);
        }
        // A whole allocation can acquire a stronger base guarantee, whereas
        // a displaced view constrains only the references in this image.
        // Check every root before publishing either kind of refinement.
        let mut refinements = Vec::new();
        let mut carriers = HashMap::default();
        for allocation in &image.allocations {
            let Some(placement) = metadata.symbols.get(&allocation.symbol) else {
                return Ok(false);
            };
            let nominal = placement
                .storage
                .validate_image_allocation(self.memory.domain(), allocation)?;
            if allocation.align > nominal {
                refinements.push((&placement.storage, allocation));
            }
            let alignment = allocation
                .carrier_alignment()
                .max(placement.storage.carrier_align());
            if alignment > nominal {
                let key = placement.storage.value_key().allocation;
                let strongest = carriers.entry(key).or_insert(alignment);
                *strongest = (*strongest).max(alignment);
            }
        }
        for root in &image.roots {
            let owner = index.root_allocation(&root.symbol).ok_or_else(|| {
                Fault::new(format!(
                    "data image root `{}` lacks an allocation",
                    root.symbol
                ))
            })?;
            if owner.symbol != root.symbol {
                let expected = metadata.symbols[&owner.symbol]
                    .storage
                    .offset_bytes(i128::from(root.offset - owner.offset))?;
                metadata.symbols[&root.symbol].check_root_location(&root.symbol, &expected)?;
            }
        }
        if !refinements.is_empty() {
            self.memory.domain().refine_image_alignments(refinements)?;
        }
        if !carriers.is_empty() {
            // Include interior and one-past roots by identity, not address.
            let symbols = image
                .allocations
                .iter()
                .map(|allocation| &allocation.symbol)
                .chain(image.roots.iter().map(|root| &root.symbol));
            for symbol in symbols {
                let placement = metadata
                    .symbols
                    .get_mut(symbol)
                    .expect("checked image symbol");
                let storage = &mut placement.storage;
                if let Some(&alignment) = carriers.get(&storage.value_key().allocation)
                    && storage.carrier_align() < alignment
                {
                    *storage = storage.clone().with_carrier(alignment);
                }
            }
        }
        Ok(true)
    }

    fn load_symbol_data_image(
        &mut self,
        image: &jai_semantic_model::DataImage,
        program: Option<&dyn Program>,
        layout: Option<Image<'_>>,
    ) -> Result<(), Fault> {
        self.reconcile_roots();
        // Don't build an allocation index on ordinary first placement.
        if let Some(first) = image.roots.first() {
            let mut metadata = self.metadata();
            if metadata.symbols.contains_key(&first.symbol) {
                let index = image.storage_index().map_err(Fault::new)?;
                if self.reuse_data_roots(&index, &mut metadata)? {
                    return Ok(());
                }
            }
        }
        let request = self.symbol_image_request(image, program, HashMap::default(), layout)?;
        self.place_image_request(image, &request)?;
        Ok(())
    }

    fn symbol_image_request(
        &self,
        image: &jai_semantic_model::DataImage,
        program: Option<&dyn Program>,
        type_info_imports: HashMap<String, PlacedImageValue>,
        layout: Option<Image<'_>>,
    ) -> Result<image_placement::ImagePlacementRequest, Fault> {
        let functions = Self::resolve_image_functions(image, |identity| {
            program?.data_callable_product(identity)
        })?;
        let mut arrays = HashMap::default();
        if let Some(layout) = layout {
            for root in &image.roots {
                if matches!(
                    layout.types.get(root.ty),
                    Some(jai_semantic_model::Type::FixedArray { .. })
                ) {
                    arrays.insert(root.symbol.clone(), self.layout_extent(&layout, root.ty)?.0);
                }
            }
        }
        Ok(image_placement::ImagePlacementRequest {
            described: Vec::new(),
            functions,
            kind: image_placement::ImagePlacementKind::Symbols {
                type_info_imports,
                arrays,
            },
        })
    }

    /// Alternate placements share storage only when the retained receipt agrees.
    /// Symbol ownership is checked separately by the placement mode.
    fn compatible_type_info_placement<'a>(
        &self,
        metadata: &'a registry::Metadata,
        key: &TypeInfoKey,
        receipt: &jai_semantic_model::SemanticTypeReceipt,
    ) -> Option<&'a PlacedImageValue> {
        metadata.ready_type_info_placements(key).find(|placement| {
            placement.reflection.as_ref().is_none_or(|r| r.is_canonical)
                && self
                    .verify_type_info_receipt(placement.address(), receipt)
                    .is_ok()
        })
    }

    /// A known issuance cannot change its receipt. Other issuances may reuse
    /// compatible storage or introduce a separate view of the same nominal type.
    fn issued_type_info_placement<'a>(
        &self,
        metadata: &'a registry::Metadata,
        key: &TypeInfoKey,
        handle: &crate::TypeInfoHandle,
        receipt: &jai_semantic_model::SemanticTypeReceipt,
    ) -> Result<Option<&'a PlacedImageValue>, Fault> {
        if handle
            .local_graph()
            .and_then(|graph| graph.semantic_receipt(handle.id(), &key.2))
            .is_some_and(|issued| !issued.compatible_facts(receipt))
        {
            return Err(Fault::new(
                "a Type_Info receipt disagrees with its issued record",
            ));
        }
        self.exact_or_compatible_type_info(metadata, key, receipt, |issued| issued == handle)
    }

    fn exact_or_compatible_type_info<'a>(
        &self,
        metadata: &'a registry::Metadata,
        key: &TypeInfoKey,
        receipt: &jai_semantic_model::SemanticTypeReceipt,
        exact: impl Fn(&crate::TypeInfoHandle) -> bool,
    ) -> Result<Option<&'a PlacedImageValue>, Fault> {
        if let Some(placement) = metadata.ready_type_info_placements(key).find(|placement| {
            placement
                .reflection
                .as_ref()
                .is_some_and(|record| exact(&record.handle))
        }) {
            self.verify_type_info_receipt(placement.address(), receipt)?;
            return Ok(Some(placement));
        }
        Ok(self.compatible_type_info_placement(metadata, key, receipt))
    }

    fn existing_type_info_placements(
        &self,
        metadata: &registry::Metadata,
        described: &[(String, ReflectionRecord)],
        authorities: &HashMap<String, memory::TypeValueAuthority>,
        mode: &image_placement::ReflectionPlacement,
    ) -> Result<HashMap<String, PlacedImageValue>, Fault> {
        let mut placed = HashMap::default();
        let mut symbols = std::collections::BTreeSet::new();
        for (symbol, record) in described {
            if !symbols.insert(symbol) {
                return Err(Fault::new(
                    "a Type_Info image describes the same root twice",
                ));
            }
            let source = record.source;
            let key = (source.ty.owner(), source.ty.type_id(), source.target);
            let authority = authorities.get(symbol);
            if let Some(authority) = authority
                && (authority.source().ty != source.ty || *authority.target() != source.target)
            {
                return Err(Fault::new(
                    "a Type_Info receipt does not retain its original source",
                ));
            }
            let published = mode.has_published_symbols();
            let placement =
                if let image_placement::ReflectionPlacement::SelectedRecords(canonical) = mode {
                    // Only this execution’s selected record may supply the first bytes
                    // of a nominal reservation; alternatives never acquire its address.
                    if canonical.contains(symbol)
                        && let Some(TypePlacement::Reserved { root, .. }) =
                            metadata.type_infos.get(&key)
                    {
                        placed.insert(symbol.clone(), root.clone());
                        continue;
                    }
                    let selected = metadata.ready_type_info_placements(&key).find(|p| {
                        p.reflection
                            .as_ref()
                            .is_some_and(|existing| existing.handle == record.handle)
                    });
                    if let Some(selected) = selected {
                        self.verify_type_info_receipt(
                            selected.address(),
                            authority
                                .and_then(|a| a.reflection_receipt())
                                .ok_or_else(|| Fault::new("selected descriptor has no receipt"))?,
                        )?;
                    }
                    selected
                } else if record.is_canonical
                    && *mode == image_placement::ReflectionPlacement::Runtime
                    && let Some(authority) = authority
                    && let Some(handle) = authority.reflection_handle()
                    && let Some(receipt) = authority.reflection_receipt()
                {
                    match metadata.type_infos.get(&key) {
                        Some(TypePlacement::Ready(_)) => {
                            self.issued_type_info_placement(metadata, &key, &handle, receipt)?
                        },
                        Some(reserved) => Some(reserved.root()),
                        None => None,
                    }
                } else if record.is_canonical
                    && let Some(placement) = metadata.type_infos.get(&key)
                {
                    if let Some(receipt) =
                        authority.and_then(|authority| authority.reflection_receipt())
                        && placement.ready().is_some()
                    {
                        self.verify_type_info_receipt(placement.root().address(), receipt)?;
                    }
                    Some(placement.root())
                } else if published {
                    let placement = metadata.symbols.get(symbol);
                    if let (Some(placement), Some(authority)) = (placement, authority)
                        && placement
                            .storage
                            .type_value_authority(self.memory.domain())
                            .is_some()
                    {
                        self.verify_type_info_receipt(
                            placement.address(),
                            authority.reflection_receipt().ok_or_else(|| {
                                Fault::new("completed reflection has no semantic receipt")
                            })?,
                        )?;
                    }
                    placement
                } else {
                    None
                };
            if let Some(placement) = placement {
                if published
                    && metadata
                        .symbols
                        .get(symbol)
                        .is_some_and(|existing| !existing.storage.same_location(&placement.storage))
                {
                    return Err(Fault::new(
                        "a published Type_Info record already names different storage",
                    ));
                }
                placed.insert(symbol.clone(), placement.clone());
            }
        }
        Ok(placed)
    }

    fn bind_type_info_placements(
        metadata: &mut registry::Metadata,
        described: &[(String, ReflectionRecord)],
        placements: &mut HashMap<String, PlacedImageValue>,
        mode: &image_placement::ReflectionPlacement,
    ) {
        for (symbol, record) in described {
            let placement = placements
                .get_mut(symbol)
                .expect("reflection roots were placed before publication");
            placement.reflection = Some(record.clone());
            let source = record.source;
            let key = (source.ty.owner(), source.ty.type_id(), source.target);
            let primary = metadata.type_infos.get(&key).and_then(TypePlacement::ready);
            if primary.is_some_and(|root| root.address() == placement.address()) {
                continue;
            }
            let alternate = !record.is_canonical
                || match mode {
                    image_placement::ReflectionPlacement::SelectedRecords(canonical) => {
                        !canonical.contains(symbol) || primary.is_some()
                    },
                    image_placement::ReflectionPlacement::Runtime => primary.is_some(),
                    image_placement::ReflectionPlacement::Published => false,
                };
            if alternate {
                let retained = metadata.alternate_type_infos.entry(key).or_default();
                if !retained
                    .iter()
                    .any(|root| root.address() == placement.address())
                {
                    retained.push(placement.clone());
                }
            } else {
                if matches!(
                    mode,
                    image_placement::ReflectionPlacement::SelectedRecords(_)
                ) && let std::collections::btree_map::Entry::Occupied(mut alt) =
                    metadata.alternate_type_infos.entry(key)
                {
                    alt.get_mut().retain(|p| p.address() != placement.address());
                    if alt.get().is_empty() {
                        alt.remove();
                    }
                }
                metadata
                    .type_infos
                    .insert(key, TypePlacement::Ready(placement.clone()));
            }
        }
    }

    fn load_bound_type_info_image(
        &mut self,
        records: &TypeInfoImage,
        authorities: &HashMap<String, memory::TypeValueAuthority>,
        published: bool,
        program: Option<&dyn Program>,
    ) -> Result<HashMap<String, PlacedImageValue>, Fault> {
        let mode = if published {
            image_placement::ReflectionPlacement::Published
        } else {
            image_placement::ReflectionPlacement::Runtime
        };
        self.place_bound_type_info_image(records, authorities, mode, program)
    }

    fn place_bound_type_info_image(
        &mut self,
        records: &TypeInfoImage,
        authorities: &HashMap<String, memory::TypeValueAuthority>,
        mode: image_placement::ReflectionPlacement,
        program: Option<&dyn Program>,
    ) -> Result<HashMap<String, PlacedImageValue>, Fault> {
        self.place_image_request(&records.image, &image_placement::ImagePlacementRequest {
            described: records.described.clone(),
            functions: self.resolve_type_info_functions(
                &records.image,
                &records.described,
                program,
            )?,
            kind: image_placement::ImagePlacementKind::Reflection {
                authorities: authorities.clone(),
                placement: mode,
                arrays: HashMap::default(),
            },
        })
    }

    #[cfg(test)]
    fn published_type_info_address(
        &mut self,
        program: &dyn Program,
        id: TypeInfoId,
    ) -> Result<u64, Fault> {
        Ok(self.published_type_info_placement(program, id)?.address())
    }

    fn published_type_info_placement(
        &mut self,
        program: &dyn Program,
        id: TypeInfoId,
    ) -> Result<PlacedImageValue, Fault> {
        let root_symbol = id.image_symbol();
        let scrutinee_value = self.metadata().symbols.get(&root_symbol).cloned();
        if let Some(placement) = scrutinee_value {
            return Ok(placement);
        }
        let records = program.published_type_info_image(id)?;
        if !records
            .image
            .roots
            .iter()
            .any(|root| root.symbol == root_symbol)
        {
            return Err(Fault::new(format!(
                "the Type_Info image lacks `{root_symbol}`"
            )));
        }
        let placements =
            self.place_image_request(&records.image, &image_placement::ImagePlacementRequest {
                functions: self.resolve_type_info_functions(
                    &records.image,
                    &records.described,
                    Some(program),
                )?,
                described: records.described,
                kind: image_placement::ImagePlacementKind::Symbols {
                    type_info_imports: HashMap::default(),
                    arrays: HashMap::default(),
                },
            })?;
        let placement = placements
            .get(&root_symbol)
            .expect("the requested Type_Info root was preflighted")
            .clone();
        Ok(placement)
    }

    fn owned_type_info_address(
        &mut self,
        program: &dyn Program,
        value: &crate::OwnedTypeValue,
    ) -> Result<u64, Fault> {
        let mode = image_placement::ReflectionPlacement::Published;
        let mut authorities = HashMap::default();
        let mut described = Vec::new();
        for info in value.reflection_graph().infos() {
            let root_value = value.for_root(info.id).ok_or_else(|| {
                Fault::new(
                    "the Owned Type_Info graph is missing metadata for a reachable source type",
                )
            })?;
            if root_value.described_type() != info.source.ty.type_id()
                || root_value.receipt().owner_id() != info.source.ty.owner()
                || *root_value.target() != info.source.target
            {
                return Err(Fault::new(
                    "the Owned Type_Info graph has inconsistent semantic source metadata",
                ));
            }
            let symbol = info.id.image_symbol();
            described.push((symbol.clone(), ReflectionRecord {
                is_canonical: info.is_canonical,
                source: info.source,
                handle: crate::TypeInfoHandle::image(info.id),
            }));
            authorities.insert(
                symbol,
                memory::TypeValueAuthority::Owned(Box::new(root_value)),
            );
        }
        let root_symbol = value.root().image_symbol();
        if !authorities.contains_key(&root_symbol) {
            return Err(Fault::new(
                "the Owned Type_Info graph has no root reflection record",
            ));
        }

        let world = Arc::clone(&self.world);
        let mut metadata = world.metadata();
        let mut placements =
            self.existing_type_info_placements(&metadata, &described, &authorities, &mode)?;
        if placements.contains_key(&root_symbol) {
            if placements.len() != described.len() {
                return Err(Fault::new(
                    "a canonical Type_Info root has an incomplete reflection graph",
                ));
            }
            self.memory.bind_type_values(
                authorities
                    .iter()
                    .map(|(symbol, authority)| (&placements[symbol].storage, authority.clone())),
            )?;
            Self::bind_type_info_placements(&mut metadata, &described, &mut placements, &mode);
        } else {
            drop(metadata);
            let records = program.owned_type_info_image(value)?;
            let mut expected = described
                .iter()
                .map(|(symbol, record)| (symbol, record))
                .collect::<HashMap<_, _>>();
            if records.described.len() != described.len()
                || records
                    .described
                    .iter()
                    .any(|(symbol, record)| expected.remove(symbol) != Some(record))
            {
                return Err(Fault::new(
                    "the Owned Type_Info image does not retain its original reflection graph",
                ));
            }
            placements =
                self.place_bound_type_info_image(&records, &authorities, mode, Some(program))?;
            metadata = world.metadata();
        }
        let address = placements
            .get(&root_symbol)
            .expect("the owned Type_Info root was preflighted")
            .address();
        metadata.symbols.extend(placements);
        Ok(address)
    }

    /// The address of `ty`'s `Type_Info` record, placing the one the program
    /// makes when the machine holds none yet.
    #[cfg(test)]
    fn type_info_address(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        ty: TypeId,
    ) -> Result<u64, Fault> {
        Ok(self.type_info_placement(image, program, ty)?.address())
    }

    /// Use the frozen issuer and its exact reachable records. Two owners can assign
    /// the same ordinal to different records, or describe one nominal type differently.
    fn selected_record_placement(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        owner: jai_semantic_model::MetadataOwnerId,
        id: TypeInfoId,
    ) -> Result<PlacedImageValue, Fault> {
        let store = image
            .semantic
            .and_then(|frozen| frozen.type_info_store(owner))
            .ok_or_else(|| Fault::new("selected Type_Info owner is absent"))?;
        let handle = crate::TypeInfoHandle::local(store, id);
        self.place_selected_record(image, &handle, Some(program), |handle| {
            program.selected_type_info_image(handle)
        })
    }

    /// The bounded path supplies only a selected graph encoder, not a Program.
    fn place_selected_record(
        &mut self,
        image: &Image<'_>,
        handle: &crate::TypeInfoHandle,
        program: Option<&dyn Program>,
        encode: impl FnOnce(&crate::TypeInfoHandle) -> Result<TypeInfoImage, Fault>,
    ) -> Result<PlacedImageValue, Fault> {
        let frozen = image
            .semantic
            .ok_or_else(|| Fault::new("selected Type_Info needs a frozen image"))?;
        let owner = handle
            .owner_id()
            .ok_or_else(|| Fault::new("selected Type_Info needs a local issuer"))?;
        let id = handle.id();
        let source = frozen
            .get_type_info(owner, id)
            .ok_or_else(|| Fault::new("selected Type_Info is outside this program"))?
            .source;
        let store = frozen
            .type_info_store(owner)
            .ok_or_else(|| Fault::new("selected Type_Info owner is absent"))?;
        if !frozen.matches_target(image.target)
            || source.target != *image.target
            || source.ty.owner() != image.owner
        {
            return Err(Fault::new(
                "selected Type_Info belongs to another execution image or target",
            ));
        }
        let key = (source.ty.owner(), source.ty.type_id(), source.target);
        let receipt = store
            .semantic_receipt(id, image.target)
            .ok_or_else(|| Fault::new("selected descriptor has no semantic receipt"))?;
        if !handle.authenticates_frozen_record(frozen) {
            return Err(Fault::new(
                "selected Type_Info handle does not match the frozen issuer and receipt",
            ));
        }
        let canonical_root = program.map_or(Ok(false), |program| {
            Self::execution_selects_record(image, program, store, id, source, receipt)
        })?;
        {
            let metadata = self.metadata();
            // A canonical hit cannot skip filling an unreadable reservation.
            if (!canonical_root
                || metadata
                    .type_infos
                    .get(&key)
                    .and_then(TypePlacement::ready)
                    .is_some())
                && let Some(ready) = metadata.ready_type_info_placements(&key).find(|p| {
                    p.reflection
                        .as_ref()
                        .is_some_and(|r| r.handle.id() == id && r.handle.belongs_to(store))
                })
            {
                self.verify_type_info_receipt(ready.address(), receipt)?;
                return Ok(ready.clone());
            }
        }
        let records = encode(handle)?;
        let root = records
            .described
            .iter()
            .find(|(_, record)| &record.handle == handle)
            .map(|(symbol, _)| symbol.clone())
            .ok_or_else(|| Fault::new("selected Type_Info encoding omitted its root"))?;
        let request = self.selected_image_request(
            image,
            store,
            program,
            &records.image,
            records.described,
            HashMap::default(),
        )?;
        self.place_image_request(&records.image, &request)?
            .remove(&root)
            .ok_or_else(|| Fault::new("selected Type_Info was not placed"))
    }

    /// Both individual descriptor reads and CTFE initializer batches install
    /// the exact selected graph. Only the latter may publish writable arrays.
    fn selected_image_request(
        &self,
        image: &Image<'_>,
        store: &dyn jai_semantic_model::TypeInfoRead,
        program: Option<&dyn Program>,
        data: &jai_semantic_model::DataImage,
        described: Vec<(String, ReflectionRecord)>,
        arrays: HashMap<String, u64>,
    ) -> Result<image_placement::ImagePlacementRequest, Fault> {
        let frozen = image
            .semantic
            .ok_or_else(|| Fault::new("selected Type_Info needs a frozen image"))?;
        let mut canonical_symbols = std::collections::BTreeSet::new();
        let mut authorities = HashMap::default();
        for (symbol, record) in &described {
            let issued = record.handle.id();
            let receipt = store
                .semantic_receipt(issued, &record.source.target)
                .ok_or_else(|| Fault::new("selected Type_Info child has no receipt"))?;
            if record.source.target != *image.target
                || record.source.ty.owner() != image.owner
                || store.get(issued).is_none_or(|info| {
                    info.source != record.source || info.is_canonical != record.is_canonical
                })
                || !record.handle.authenticates_frozen_record(frozen)
            {
                return Err(Fault::new(
                    "selected Type_Info encoding returned another source or target",
                ));
            }
            if let Some(program) = program
                && Self::execution_selects_record(
                    image,
                    program,
                    store,
                    issued,
                    record.source,
                    receipt,
                )?
            {
                canonical_symbols.insert(symbol.clone());
            }
            authorities.insert(symbol.clone(), memory::TypeValueAuthority::Static {
                record: record.handle.clone(),
                source: record.source,
                receipt: receipt.clone(),
            });
        }
        let functions = self.resolve_type_info_functions(data, &described, program)?;
        Ok(image_placement::ImagePlacementRequest {
            functions,
            described,
            kind: image_placement::ImagePlacementKind::Reflection {
                authorities,
                placement: image_placement::ReflectionPlacement::SelectedRecords(canonical_symbols),
                arrays,
            },
        })
    }

    fn execution_selects_record(
        image: &Image<'_>,
        program: &dyn Program,
        issuer: &dyn jai_semantic_model::TypeInfoRead,
        id: TypeInfoId,
        source: jai_semantic_model::TypeInfoSource,
        receipt: &jai_semantic_model::SemanticTypeReceipt,
    ) -> Result<bool, Fault> {
        let Some((execution, selected)) =
            Self::execution_type_info(image, program, source.ty.type_id())
        else {
            return Ok(false);
        };
        if id != selected || !Arc::ptr_eq(&execution.identity(), &issuer.identity()) {
            return Ok(false);
        }
        if execution.get(selected).is_none_or(|r| r.source != source)
            || execution
                .semantic_receipt(selected, image.target)
                .is_none_or(|issued| !issued.same_facts(receipt))
        {
            return Err(Fault::new(
                "selected execution Type_Info has different original facts",
            ));
        }
        Ok(true)
    }

    fn type_info_placement(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        ty: TypeId,
    ) -> Result<PlacedImageValue, Fault> {
        // Runtime generation extends a frozen image in a successor owner of its
        // universe; once the program holds that root, its receipt names the
        // owner whose record describes `ty`.
        let key_for = |receipt: Option<&jai_semantic_model::SemanticTypeReceipt>| {
            (
                receipt.map_or(image.owner, |receipt| receipt.owner_id()),
                ty,
                *image.target,
            )
        };
        {
            let issuance = Self::execution_type_info(image, program, ty);
            let selected = issuance.as_ref().and_then(|(store, id)| {
                store
                    .semantic_receipt(*id, image.target)
                    .map(|r| (&**store, *id, r))
            });
            let key = key_for(selected.map(|(_, _, r)| r));
            let metadata = self.metadata();
            if let Some(primary) = metadata.type_infos.get(&key).and_then(TypePlacement::ready) {
                let placement = match selected {
                    Some((store, id, receipt)) => {
                        self.exact_or_compatible_type_info(&metadata, &key, receipt, |h| {
                            h.id() == id && h.belongs_to(store)
                        })?
                    },
                    None => Some(primary),
                };
                if let Some(ready) = placement {
                    return Ok(ready.clone());
                }
            }
        }
        let records = program.type_info(ty)?;
        let key = {
            let issuance = Self::execution_type_info(image, program, ty);
            key_for(
                issuance
                    .as_ref()
                    .and_then(|(store, id)| store.semantic_receipt(*id, image.target)),
            )
        };
        let (root_symbol, _) = records
            .described
            .iter()
            .find(|(_, record)| {
                let source = record.source;
                (source.ty.owner(), source.ty.type_id(), source.target) == key
                    && record.is_canonical
            })
            .ok_or_else(|| Fault::new(format!("the records for type {} lack its own", ty.0)))?;
        // A frozen executable supplies the exact issuance of every root,
        // including declaration-specific signatures. Other providers may
        // generate records on demand in a successor semantic store.
        if let Some(store) = image
            .semantic
            .and_then(|frozen| frozen.execution_type_infos())
        {
            let root_symbol = root_symbol.clone();
            let request = self.selected_image_request(
                image,
                store,
                Some(program),
                &records.image,
                records.described,
                HashMap::default(),
            )?;
            return self
                .place_image_request(&records.image, &request)?
                .remove(&root_symbol)
                .ok_or_else(|| Fault::new("the requested Type_Info record was not placed"));
        }
        let mut authorities = HashMap::default();
        for (symbol, record) in &records.described {
            if record.source.target != *image.target {
                return Err(Fault::new("runtime descriptor has a different target"));
            }
            let Some((store, id)) =
                Self::execution_type_info(image, program, record.source.ty.type_id())
            else {
                continue;
            };
            let Some(receipt) = store.semantic_receipt(id, image.target) else {
                continue;
            };
            if record.handle.id() != id
                || !record.handle.belongs_to(&*store)
                || record
                    .handle
                    .local_record()
                    .is_none_or(|r| r.source != record.source)
            {
                return Err(Fault::new("runtime description lost its execution issuer"));
            }
            authorities.insert(symbol.clone(), memory::TypeValueAuthority::Static {
                record: record.handle.clone(),
                source: record.source,
                receipt: receipt.clone(),
            });
        }
        let mut placements =
            self.load_bound_type_info_image(&records, &authorities, false, Some(program))?;
        placements
            .remove(root_symbol)
            .ok_or_else(|| Fault::new("the requested Type_Info record was not placed"))
    }

    fn execution_type_info<'a>(
        image: &Image<'a>,
        program: &'a dyn Program,
        ty: TypeId,
    ) -> Option<(jai_semantic_model::TypeInfoStoreGuard<'a>, TypeInfoId)> {
        if let Some(issued) = program.type_info_issuance(ty, image.target) {
            return Some(issued);
        }
        let store = image.type_infos?;
        let id = store.record_of(ty, image.target)?;
        Some((jai_semantic_model::TypeInfoStoreGuard::Borrowed(store), id))
    }

    fn verify_type_info_receipt(
        &self,
        address: u64,
        expected: &jai_semantic_model::SemanticTypeReceipt,
    ) -> Result<(), Fault> {
        let actual = self
            .memory
            .storage_reference(address)
            .and_then(|storage| storage.type_value_authority(self.memory.domain()))
            .ok_or_else(|| Fault::new("a canonical Type_Info record has no semantic receipt"))?;
        if !actual
            .reflection_receipt()
            .is_some_and(|actual| actual.compatible_facts(expected))
        {
            return Err(Fault::new(
                "a Type_Info address already names a different semantic type definition",
            ));
        }
        Ok(())
    }

    /// The address of a declaration's storage. A data-image root may resolve
    /// to an already loaded image allocation when the program has no live
    /// global entry for its key.
    fn global_address(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: &Rc<dyn ExecutionInputs>,
        key: GlobalKey,
        data_image_symbol: Option<&str>,
    ) -> Result<u64, Fault> {
        if matches!(key, GlobalKey::OriginalValue { .. }) {
            let projection = program
                .original_value(key.clone())?
                .ok_or_else(|| Fault::original_value(OriginalValueRefusal::Missing))?;
            if !projection.belongs_to(self) {
                return Err(Fault::original_value(OriginalValueRefusal::Memory));
            }
            let original = projection.image();
            if original.target != image.target {
                return Err(Fault::original_value(OriginalValueRefusal::Layout));
            }
            // These stores must describe the two selected images independently;
            // the world cache is keyed by local type and target, not placement.
            let mut original_layouts = LayoutStore::new();
            let (_, expected) =
                original.original_value_layout(&mut original_layouts, projection.ty())?;
            let mut layouts = LayoutStore::new();
            let (layout, receiving) = image.original_value_layout(&mut layouts, projection.ty())?;
            if receiving != expected {
                return Err(Fault::original_value(OriginalValueRefusal::Layout));
            }
            if let Some(storage) = self.memory.global_storage(key.clone()) {
                return Ok(storage.address);
            }
            let layout = layouts.get(layout).expect("computed original value layout");
            if layout.size as usize != projection.representation().len() {
                return Err(Fault::original_value(OriginalValueRefusal::Extent));
            }
            let prepared = memory::GlobalPlacement {
                image: program.executable_image(),
                ty: projection.ty(),
                size: layout.size,
                alignment: layout.align,
                initial: memory::GlobalInitialValue::Value(
                    projection
                        .representation()
                        .try_map_references(|reference| Ok::<_, Fault>(reference.clone()))?,
                ),
            };
            return self.memory.place_global(key, &prepared);
        }
        let Some(global) = program.global(key.clone()) else {
            let address = data_image_symbol.and_then(|symbol| {
                self.metadata()
                    .symbols
                    .get(symbol)
                    .filter(|placement| placement.image_allocation)
                    .map(PlacedImageValue::address)
            });
            if let Some(address) = address {
                return Ok(address);
            }
            let place = data_image_symbol.map_or_else(
                || format!("{key:?}"),
                |symbol| format!("{key:?} (`{symbol}`)"),
            );
            return Err(Fault::new(format!(
                "global {place} is not available to compile-time code"
            )));
        };
        let symbol = match (global.symbol.as_deref(), data_image_symbol) {
            (Some(declared), Some(used)) if declared != used => {
                return Err(Fault::new(format!(
                    "global {key:?} has conflicting symbols `{declared}` and `{used}`"
                )));
            },
            (Some(symbol), _) | (None, Some(symbol)) => Some(symbol),
            (None, None) => None,
        };
        if let GlobalInitialization::Failed(cause) = &global.initialization {
            return Err(Fault::global_initializer(cause.clone()));
        }
        // An already bound image allocation must not bypass cross-target or
        // cross-layout validation when another reader observes this File key.
        let produced_extent =
            if let GlobalInitialization::Produced { original, .. } = &global.initialization {
                Some(original.authorize(self, program.as_ref(), global.ty)?)
            } else {
                None
            };
        if let GlobalInitialization::Retained(value) = &global.initialization {
            value.authorize_file_read(self, program.as_ref(), global.ty, &key)?;
        }
        let ticket_outcome = match &global.initialization {
            GlobalInitialization::Pending(ticket)
            | GlobalInitialization::Published { ticket, .. } => match ticket.outcome() {
                Some(GlobalInitializerOutcome::Published(value)) => Some(value),
                Some(GlobalInitializerOutcome::Failed(cause)) => {
                    return Err(Fault::global_initializer(cause));
                },
                Some(GlobalInitializerOutcome::Terminated { reason, diagnostic }) => {
                    return Err(Fault::initializer_terminated(reason, &diagnostic));
                },
                None => None,
            },
            _ => None,
        };
        let unpublished_projection = matches!(
            &global.initialization,
            GlobalInitialization::Published { .. }
        ) && ticket_outcome.is_none();
        if !matches!(global.initialization, GlobalInitialization::Pending(_))
            && !unpublished_projection
            && let Some(placement) =
                symbol.and_then(|symbol| self.metadata().symbols.get(symbol).cloned())
            && placement.image_allocation
        {
            let (size, alignment) = self.layout_extent(image, global.ty)?;
            let prepared = memory::GlobalPlacement {
                image: program.executable_image(),
                ty: global.ty,
                size,
                alignment,
                initial: memory::GlobalInitialValue::Initializing,
            };
            return self
                .memory
                .bind_image_global(key, &prepared, &placement.storage);
        }
        if let Some(storage) = self.memory.global_storage(key.clone()) {
            if let Some(symbol) = symbol {
                self.bind_global_symbol(&storage, symbol)?;
            }
            if storage.initializer_applied
                || unpublished_projection
                || matches!(
                    global.initialization,
                    GlobalInitialization::Ready(None) | GlobalInitialization::Pending(_)
                )
            {
                return Ok(storage.address);
            }
        }
        let (size, alignment) = self.layout_extent(image, global.ty)?;
        let publication = if matches!(
            global.initialization,
            GlobalInitialization::Published { .. }
        ) {
            ticket_outcome
        } else {
            None
        };
        let constant = match (&global.initialization, &publication) {
            (GlobalInitialization::Ready(Some(constant)), _) => Some((*constant, global.ty, None)),
            (GlobalInitialization::Produced { original, .. }, _) => Some((
                original.root().value,
                original.root().ty,
                Some(original.image()),
            )),
            (
                GlobalInitialization::Published { .. },
                Some(GlobalInitializerValue::Constant {
                    constant,
                    ty,
                    image,
                }),
            ) => Some((*constant, *ty, Some(image.as_ref()))),
            (GlobalInitialization::Published { .. }, Some(_)) => None,
            _ => None,
        };
        if let Some((initializer, source_ty, source_image)) = constant {
            let source_image = source_image.map(Image::from_frozen);
            if let Some(source_image) = &source_image {
                let source_size = match produced_extent {
                    Some(extent) => extent,
                    None => Self::global_initializer_source_size(
                        source_image,
                        source_ty,
                        image,
                        global.ty,
                    )?,
                };
                if source_size != size {
                    return Err(Fault::new(
                        "published global initializer has a different storage extent",
                    ));
                }
            }
            let prepared = memory::GlobalPlacement {
                image: program.executable_image(),
                ty: global.ty,
                size,
                alignment,
                initial: memory::GlobalInitialValue::Initializing,
            };
            let address = self.memory.place_global(key.clone(), &prepared)?;
            let storage = self
                .memory
                .global_storage(key.clone())
                .ok_or_else(|| Fault::new("global storage disappeared during initialization"))?;
            if let Some(symbol) = symbol {
                self.bind_global_symbol(&storage, symbol)?;
            }
            let value = if let GlobalInitialization::Produced { original, .. } =
                &global.initialization
                && let Some(file) = original.relocation_target()
            {
                // Resolve the authenticated target using the RECEIVER's bindings,
                // type IDs and image. The pointer's issuer image only owns the
                // displacement and pointer layout, not the target's initializer.
                let jai_semantic_model::ConstantValue::DataPointer { target, addend } =
                    original.value()
                else {
                    unreachable!("qualified file relocation")
                };
                (|| {
                    let base = self.global_placement(
                        registers,
                        &program.image(),
                        program,
                        file.clone(),
                        Some(target),
                    )?;
                    let displacement = addend.checked_to_i64().ok_or_else(|| {
                        Fault::new("file relocation has an out-of-range byte addend")
                    })?;
                    let rep = base
                        .offset(i128::from(displacement))?
                        .representation(ReflectionReferenceKind::TypeInfo)?;
                    self.memory.intern_representation(&rep, alignment)
                })()
            } else if let Some(source_image) = &source_image {
                self.materialize(
                    registers,
                    source_image,
                    constants::ConstantInputs::Local(program),
                    initializer,
                    source_ty,
                )
            } else {
                self.materialize(
                    registers,
                    image,
                    constants::ConstantInputs::Local(program),
                    initializer,
                    source_ty,
                )
            };
            let value = match value {
                Ok(value) => self.memory.domain().read_reference(&value.reference, size),
                Err(fault) => Err(fault),
            };
            let value = match value {
                Ok(value) => value,
                Err(fault) => {
                    self.memory.mark_global_initializer_pending(&key)?;
                    return Err(fault);
                },
            };
            if size != 0
                && let Err(fault) = self
                    .memory
                    .domain()
                    .write_reference(&storage.allocation.reference, &value)
            {
                self.memory.mark_global_initializer_pending(&key)?;
                return Err(fault);
            }
            return Ok(address);
        }
        let initial = match &global.initialization {
            GlobalInitialization::Failed(_) => unreachable!(),
            GlobalInitialization::Pending(ticket) => {
                memory::GlobalInitialValue::Pending(ticket.clone())
            },
            GlobalInitialization::Ready(None) => memory::GlobalInitialValue::Zeroed,
            GlobalInitialization::Ready(Some(_)) | GlobalInitialization::Produced { .. } => {
                unreachable!()
            },
            GlobalInitialization::Published { ticket, .. } => match publication.as_ref() {
                None => memory::GlobalInitialValue::Pending(ticket.clone()),
                Some(GlobalInitializerValue::Zeroed) => memory::GlobalInitialValue::Value(
                    jai_memory::Representation::zeroed(size.max(1) as usize)
                        .map_err(|error| Fault::new(error.to_string()))?,
                ),
                Some(GlobalInitializerValue::Retained(value)) => {
                    if value.machine_identity() != self.identity {
                        return Err(Fault::new(
                            "global initial value belongs to another execution machine",
                        ));
                    }
                    memory::GlobalInitialValue::Retained(value.clone())
                },
                Some(GlobalInitializerValue::Constant { .. }) => unreachable!(),
            },
            GlobalInitialization::Retained(value) => {
                if value.machine_identity() != self.identity {
                    return Err(Fault::new(
                        "global initial value belongs to another execution machine",
                    ));
                }
                memory::GlobalInitialValue::Retained(value.clone())
            },
        };
        let prepared = memory::GlobalPlacement {
            image: program.executable_image(),
            ty: global.ty,
            size,
            alignment,
            initial,
        };
        let address = self.memory.place_global(key.clone(), &prepared)?;
        if let Some(symbol) = symbol
            && let Some(storage) = self.memory.global_storage(key)
        {
            self.bind_global_symbol(&storage, symbol)?;
        }
        Ok(address)
    }

    /// One stable layout observation per immutable receiving executable/type.
    /// This caches geometry, never live file bindings or executable authority.
    fn file_reader_layout(
        &self,
        reader: &dyn ExecutionInputs,
        ty: TypeId,
    ) -> Result<(u64, SemanticFingerprint), Fault> {
        let Some(program) = reader.executable_image().certified_program() else {
            return reader.image().file_layout(ty);
        };
        let key = (program.incarnation(), ty);
        if let Some(layout) = self.procedures().file_layouts.get(&key) {
            return Ok(*layout);
        }
        let layout = Image::of(&program).file_layout(ty)?;
        self.procedures().file_layouts.insert(key, layout);
        Ok(layout)
    }

    pub(super) fn global_initializer_source_size(
        source: &Image<'_>,
        source_ty: TypeId,
        destination: &Image<'_>,
        destination_ty: TypeId,
    ) -> Result<u64, Fault> {
        if !source.target.same_semantics(destination.target) {
            return Err(Fault::new(
                "published global initializer belongs to a different target",
            ));
        }
        let (source_extent, source_fingerprint) = source.file_layout(source_ty)?;
        let (destination_extent, destination_fingerprint) =
            destination.file_layout(destination_ty)?;
        if source_extent != destination_extent || source_fingerprint != destination_fingerprint {
            return Err(Fault::new(
                "published global initializer has a different semantic layout",
            ));
        }
        Ok(source_extent)
    }

    fn global_placement(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: &Rc<dyn ExecutionInputs>,
        key: GlobalKey,
        data_image_symbol: Option<&str>,
    ) -> Result<PlacedImageValue, Fault> {
        let address =
            self.global_address(registers, image, program, key.clone(), data_image_symbol)?;
        let placement = self
            .memory
            .global_storage(key)
            .map(|storage| PlacedImageValue {
                storage: storage.allocation.reference,
                reflection: None,
                image_allocation: false,
            })
            .or_else(|| {
                data_image_symbol.and_then(|symbol| self.metadata().symbols.get(symbol).cloned())
            })
            .ok_or_else(|| Fault::new("global address has no owning storage placement"))?;
        debug_assert_eq!(placement.address(), address);
        Ok(placement)
    }

    fn bind_global_symbol(&self, storage: &GlobalStorage, symbol: &str) -> Result<(), Fault> {
        self.memory.bind_global_symbol(
            &storage.allocation.reference,
            symbol,
            Some(&storage.key),
        )?;
        self.metadata()
            .symbols
            .insert(symbol.to_owned(), PlacedImageValue {
                storage: storage.allocation.reference.clone(),
                reflection: None,
                image_allocation: false,
            });
        Ok(())
    }

    /// A zeroed `Context` of `context_type` (a pointer type); the program
    /// fills in its defaults.
    pub fn new_context(
        &mut self,
        image: &Image<'_>,
        context_type: TypeId,
    ) -> Result<Allocation, Fault> {
        self.reconcile_roots();
        let context = match image.types.get(context_type) {
            Some(jai_semantic_model::Type::Pointer { pointee, .. }) => *pointee,
            _ => context_type,
        };
        let (size, align) = self.layout_extent(image, context)?;
        let allocation = self
            .memory
            .allocate(size, align)
            .map_err(HeapFailure::into_fault)?;
        self.memory.fill(allocation.address(), size, 0)?;
        Ok(allocation.retain(self))
    }

    pub fn size_of(&mut self, image: &Image<'_>, ty: TypeId) -> Result<u64, Fault> {
        self.layout_extent(image, ty).map(|(size, _)| size)
    }

    fn layout_extent(&self, image: &Image<'_>, ty: TypeId) -> Result<(u64, u64), Fault> {
        let mut layouts = self.layouts(image);
        let id = layouts
            .layout_of(image.types, image.aggregates, ty, image.target)
            .map_err(Fault::layout)?;
        layouts
            .get(id)
            .map(|layout| (layout.size, layout.align))
            .ok_or_else(|| Fault::new("layout disappeared"))
    }

    fn function_id_for_product(
        &mut self,
        product: &ExecutableInputProduct,
        key: &ExecutableBodyKey,
    ) -> Result<u32, Fault> {
        if product.body() != key {
            return Err(Fault::new(
                "a procedure reference body differs from its executable input identity",
            ));
        }
        let scrutinee_value = self
            .procedures()
            .input_ids
            .get(&RegisteredProcedureKey::of(product))
            .copied();
        if let Some(id) = scrutinee_value {
            return Ok(id);
        }
        Ok(self.register_executable(std::sync::Arc::new(product.clone())))
    }

    fn resolve_type_info_functions(
        &self,
        data: &jai_semantic_model::DataImage,
        described: &[(String, ReflectionRecord)],
        program: Option<&dyn Program>,
    ) -> Result<BTreeMap<u64, image_functions::ResolvedImageFunction>, Fault> {
        let mut domains = described.iter().map(|(_, record)| {
            let receipt = match &record.handle {
                crate::TypeInfoHandle::Local { graph, id } => {
                    jai_semantic_model::TypeInfoRead::semantic_receipt(
                        graph.as_ref(),
                        *id,
                        &record.source.target,
                    )
                    .cloned()
                },
                crate::TypeInfoHandle::Image { id } => {
                    crate::type_info_images::published_receipt(*id)
                },
            }?;
            (receipt.owner_id() == record.source.ty.owner()
                && receipt.root_type() == record.source.ty.type_id())
            .then_some(receipt.universe_id())
        });
        let source = domains
            .next()
            .flatten()
            .filter(|source| domains.all(|domain| domain == Some(*source)));
        Self::resolve_image_functions(data, |identity| {
            let source = source?;
            let product = program?.data_callable_product(identity)?;
            (product.body().universe == source).then_some(product)
        })
    }

    fn procedure_reference(&self, function: u32) -> Result<Option<ExactProcedureRef>, Fault> {
        let procedures = self.procedures();
        procedures.functions[function as usize]
            .body_source()
            .map(|(product, _)| {
                ExactProcedureRef::new(
                    std::sync::Arc::clone(product),
                    procedures.callbacks.native_entry_identity(function),
                    None,
                )
            })
            .transpose()
    }

    /// The procedure value `program`'s body `key`, named `symbol`, has on
    /// this machine, to pass where the program takes a procedure.
    pub fn procedure_address(
        &mut self,
        inputs: &Rc<dyn ExecutionInputs>,
        key: &ExecutableBodyKey,
        symbol: &str,
    ) -> Result<u64, Fault> {
        self.constant_procedure_value(constants::ConstantInputs::Local(inputs), key, symbol, None)
            .map(|(address, _)| address)
    }

    fn name_procedure(&mut self, function: u32, symbol: &str) {
        self.procedures()
            .names
            .entry(function)
            .or_insert_with(|| symbol.to_owned());
    }

    fn function_id(
        &mut self,
        inputs: &Rc<dyn ExecutionInputs>,
        key: &ExecutableBodyKey,
    ) -> Result<u32, Fault> {
        let product = inputs.executable_product(key);
        self.creator_services()?.install(inputs);
        Ok(self.register_executable(product))
    }

    fn register_executable(&mut self, product: std::sync::Arc<ExecutableInputProduct>) -> u32 {
        let id = self.procedures().register(Arc::clone(&product));
        // A rejected product's provider may reenter during destruction.
        drop(product);
        id
    }

    fn canonical_procedure_cell(
        &mut self,
        function: u32,
        key: &ExecutableBodyKey,
        target: &TargetSpec,
    ) -> u64 {
        let Some(callable) = key.callable_identity() else {
            return self.code_cell(function);
        };
        let registration = ProcedureRegistrationKey::Value {
            domain: jai_semantic_model::ValueKeyDomain {
                universe: key.universe,
                target: *target,
            },
            callable,
        };
        let canonical = *self
            .procedures()
            .value_ids
            .entry(registration)
            .or_insert(function);
        self.code_cell(canonical)
    }

    fn code_cell(&self, function: u32) -> u64 {
        self.code_base + 16 * u64::from(function)
    }

    /// A VM code cell is an identity token, never a native entry point.
    /// A C callback thunk, in contrast, is callable through its native ABI
    /// even when the caller no longer holds the checked Jai reference.
    fn check_native_address(&self, address: u64) -> Result<(), Fault> {
        if address == 0 {
            return Err(Fault::program_behavior(
                ProgramBehaviorKind::NullDereference,
                "call through a null procedure pointer",
            ));
        }
        if address.wrapping_sub(self.code_base) < CODE_CELLS * 16 {
            return Err(Fault::new(
                "an address rebuilt from bits or read from native storage does not name a Jai \
                 procedure at compile time; call through the procedure value",
            ));
        }
        Ok(())
    }

    /// Decode the certified body of `function`.
    fn load(&mut self, registers: &mut Registers, function: u32) -> Result<Arc<Code>, Fault> {
        let (key, product) = {
            let procedures = self.procedures();
            match &procedures.functions[function as usize] {
                Procedure::Decoded(code) => return Ok(Arc::clone(code)),
                Procedure::Undecoded { key, product } => (key.clone(), Arc::clone(product)),
                Procedure::Unavailable(message) => return Err(Fault::new(message.clone())),
            }
        };
        // A callback may outlive the driver's progress pump. Its executable
        // body is already certified in the immutable product, so decode it
        // locally rather than waiting for an owner query that may have no
        // receiver.
        if self.creator_services.is_none()
            && self.callback_invocation.is_none()
            && let Some(code) = self.query_decoded_body(&product, function)?
        {
            return Ok(code);
        }
        let image = product.image();
        let body = product
            .function()
            .ok_or_else(|| Fault::new(format!("no executable body for {key:?}")))?;
        let code = std::sync::Arc::new(decode::decode(
            self,
            registers,
            &image,
            &key,
            body,
            std::sync::Arc::clone(&product),
        )?);
        let (code, retired) = self.procedures().publish_code(function, code);
        drop(retired);
        Ok(code)
    }

    fn local_execution_services(
        &self,
        product: &Arc<ExecutableInputProduct>,
    ) -> Result<Option<Rc<dyn ExecutionInputs>>, Fault> {
        let Some(services) = self.creator_services.as_ref() else {
            return Ok(None);
        };
        let key = ExecutionInputKey::of(product.as_ref());
        services
            .executables
            .borrow()
            .get(&key)
            .cloned()
            .map(Some)
            .ok_or_else(|| Fault::new("an executable has no local execution service owner"))
    }

    fn execution_services(
        &self,
        product: &Arc<ExecutableInputProduct>,
    ) -> Result<Rc<dyn ExecutionInputs>, Fault> {
        self.local_execution_services(product)?.ok_or_else(|| {
            Fault::new("live execution services must be requested through the owning compilation")
                .at_source(product.source_span())
        })
    }

    fn creator_services(&self) -> Result<&Rc<CreatorServices>, Fault> {
        // Direct registry access stays on its creator; native callers forward
        // supported operations through the bound product service owner.
        self.creator_services.as_ref().ok_or_else(|| {
            Fault::new(
                "this operation requires coordinator-local compiler services and has no owner-bound service route",
            )
        })
    }

    pub fn services_for_run(&self, run: &Run) -> Result<Rc<dyn ExecutionInputs>, Fault> {
        if run.machine() != self.identity {
            return Err(Fault::new(
                "a continuation belongs to another execution world",
            ));
        }
        self.execution_services(run.inputs())
    }
}
