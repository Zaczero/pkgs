#![feature(array_try_map, deref_patterns)]
//! Turn an exact selection of ready semantic facts into an immutable certified
//! executable. Lowering cannot admit source, run checking, or execute a body.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_types)]

mod any_flow;
mod body;
mod bridge;
mod certify;
mod data;
mod foreign;
mod metadata;
mod synthetic;
mod type_info;

pub use body::{CompilerOperation, ExecutionResource};
pub use bridge::{DescriptorPublisher, ResultTypes, TypeRemap};
pub use certify::{
    CtfeArguments, ctfe_global_symbol, prepare_ctfe, prepare_ctfe_entries,
    prepare_ctfe_with_arguments, prepare_ctfe_with_types, prepare_native,
    prepare_native_with_globals, prepare_type_table,
};
use jai_base::{FileId, TextRange};
use jai_check::{AggregateShape, CheckedBody, DefId, FacetKey};
use jai_intern::{ConstId, InternPool, NominalId, ProcSigId, TypeId};
use jai_ir::Fragment;
use jai_semantic_model::{
    ExecutableProviderDeclaration, MetadataOwnerId, ResolvedLibraryRequest, TargetSpec,
};
pub use type_info::{COMPILER_RECORD_NAMES, reflection_descriptors};

/// The one projection used both to construct the checker pool and to
/// validate a handoff to the executable backend.
pub fn target_layout(target: jai_semantic_model::Target) -> jai_intern::TargetLayoutSpec {
    use jai_intern::{CallingConv, TargetLayoutSpec as Layout, TargetOs};
    use jai_semantic_model::Target;
    match target {
        Target::LinuxX64 => Layout::linux_x86_64(),
        Target::LinuxArm64 => Layout::linux_aarch64(),
        Target::WindowsX64 => Layout::windows_x86_64(),
        Target::WindowsArm64 => Layout {
            os: TargetOs::Windows,
            calling_conv: CallingConv::WindowsArm64,
            ..Layout::linux_aarch64()
        },
        Target::Wasm64 => Layout::wasm64(),
        Target::MacosX64 => Layout {
            os: TargetOs::Macos,
            ..Layout::linux_x86_64()
        },
        Target::MacosArm64 => Layout {
            os: TargetOs::Macos,
            calling_conv: CallingConv::DarwinArm64,
            ..Layout::linux_aarch64()
        },
    }
}

#[derive(Clone, Copy)]
pub enum TypeSelection<'a> {
    /// Return a single view of the distinct descriptors in the published frontier.
    Workspace,
    /// Return one *Type_Info per checked root, in order (including aliases and repeats).
    Roots(&'a [TypeId]),
    /// One captured revision's descriptors and the inverse mapping for
    /// Type results reachable through them.
    CodeRoots(&'a [TypeId]),
}

/// The exact completed fact and retained IR it checked, paired with source
/// identity that survives runtime/CTFE backend ID remapping.
pub struct ReadyBody<'a> {
    pub policy: jai_base::ProcedurePolicy,
    pub body: &'a CheckedBody,
    pub fragment: &'a Fragment,
    pub signature: ProcSigId,
    pub provider: ExecutableProviderDeclaration,
    /// Total source order for this concrete instance, unique in the product.
    pub order: BodyOrder,
}

/// Order by source, not interning/worker completion order. `instance` is a
/// source-owned specialization discriminator scoped to this declaration site.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct BodyOrder {
    pub file: FileId,
    pub start: u32,
    pub instance: u32,
}

#[derive(Clone, Debug)]
pub struct ForeignProcedure {
    pub provider: ExecutableProviderDeclaration,
    pub symbol: String,
    pub library: Option<ResolvedLibraryRequest>,
    pub signature: ProcSigId,
}

/// Source authority for a foreign declaration using a selected library.
/// Both origins and the logical ordinal come from admission, never from a link name.
pub struct ForeignAuthority<'a> {
    pub procedure_source: &'a std::sync::Arc<jai_base::SourceOriginSnapshot>,
    pub procedure_definition: jai_semantic_model::LogicalDeclarationId,
    pub library_provider: ExecutableProviderDeclaration,
    pub library_source: &'a std::sync::Arc<jai_base::SourceOriginSnapshot>,
    pub specification: Option<&'a jai_semantic_model::LibrarySpec>,
}

/// Exact callable provider selected by checking. An equal signature does not
/// select an implementation, nor does a coincidentally identical link symbol.
#[derive(Clone, Debug)]
pub enum Callable {
    Body(FacetKey),
    Foreign(ForeignProcedure),
}

/// Suppressions in effect at the current statement, starting with the procedure modifiers.
#[derive(Clone, Copy, Debug, Default)]
pub struct BodyChecks {
    no_array_bounds_check: bool,
    no_arithmetic_overflow_check: bool,
}

impl BodyChecks {
    pub fn suppress(&mut self, check: jai_ir::SuppressedCheck) {
        match check {
            jai_ir::SuppressedCheck::ArrayBounds => self.no_array_bounds_check = true,
            jai_ir::SuppressedCheck::ArithmeticOverflow => self.no_arithmetic_overflow_check = true,
        }
    }
}

/// Authored procedure coordinates; body expressions may come from a different
/// retained fragment (for example after `#insert` or a body edit).
pub struct DebugProcedure<'a> {
    pub name: &'a str,
    pub definition: jai_base::DiagnosticSourceSpan,
    pub parameters: Vec<(jai_core::SymId, jai_base::TextRange)>,
}

/// A checked argument default reads its declaring interface, even when the
/// caller uses a selected procedure with fewer fixed arguments.
#[derive(Default)]
pub struct DefaultInputs<'a> {
    /// Earlier fixed slots read by the recipe, in declaration order.
    pub slots: &'a [u32],
    /// Number of earlier fixed parameters, including those not read.
    pub prefix: u32,
    pub projection: Option<&'a jai_check::CallableProjection>,
}

/// A selected associated declaration. A procedure describes a signature,
/// not a callable address; a type denotes the type itself, not `Type`.
#[derive(Clone, Copy, Debug)]
pub enum ReflectedDeclaration<'a> {
    /// Original template identity and checked binders, even through an alias.
    Polymorphic {
        def: DefId,
        header: &'a jai_check::ProcedureHeader,
        attributes: jai_semantic_model::TypeInfoProcedureDeclarationAttributes,
    },
    Procedure {
        ty: TypeId,
        attributes: jai_semantic_model::TypeInfoProcedureDeclarationAttributes,
    },
    Type(TypeId),
    Constant {
        ty: TypeId,
        value: ConstId,
    },
}

/// Read-only access to the selected, published facts needed by lowering.
/// Implementations must not initiate work on a miss.
pub trait LowerFacts {
    /// Issuer of this workspace's CTFE descriptors and generated initializers.
    fn descriptor_publisher(&self) -> Option<&DescriptorPublisher> {
        None
    }
    /// Concrete types observed in published workspace products at this frontier.
    fn type_table(&self) -> Vec<TypeId> {
        Vec::new()
    }
    fn jobs(&self) -> std::num::NonZeroU8 {
        std::num::NonZeroU8::MIN
    }
    /// Immutable, owner-issued source capture selected by a workspace Code value.
    /// A capture that failed to project is not absent.
    fn code_tree(
        &self,
        _id: jai_check::CodeId,
    ) -> Result<Option<&jai_codetree::CodeGraphImage>, LowerError> {
        Ok(None)
    }

    fn body(&self, key: FacetKey) -> Option<ReadyBody<'_>>;
    /// Maps source slots to executable parameters on a selected specialization.
    fn parameter_projection(
        &self,
        _proc: jai_check::ProcId,
    ) -> Option<&jai_check::CallableProjection> {
        None
    }
    /// Only actual source evaluations consume their result payloads. An
    /// ordinary procedure prepared for VM execution is not a `#run` site.
    fn ctfe_result_use(&self, _proc: jai_check::ProcId) -> Option<jai_jir::CtfeResultUse> {
        None
    }
    fn default_inputs(&self, _proc: jai_check::ProcId) -> DefaultInputs<'_> {
        DefaultInputs::default()
    }
    fn callable(&self, declaration: DefId) -> Option<Callable>;
    fn aggregate(&self, nominal: NominalId) -> Option<&AggregateShape>;

    /// One definition per occurrence, after overload families are expanded.
    /// A missing header or constant may park reflection, never a procedure body.
    fn reflected_declaration(&self, _def: DefId) -> Result<ReflectedDeclaration<'_>, LowerError> {
        Err(LowerError::InvalidInput("missing associated declaration"))
    }

    /// A registered declaration without a selected descriptive shape parks
    /// here. Ordinary storage types have no such demand.
    fn template_shape(
        &self,
        _nominal: NominalId,
    ) -> Result<Option<&jai_check::TemplateShape>, FacetKey> {
        Ok(None)
    }
    fn template_nominal(&self, _def: DefId) -> Option<NominalId> {
        None
    }

    /// Symbolic type argument proven to be the selected member without an instance.
    fn reflected_type_argument(&self, _ty: TypeId) -> Option<TypeId> {
        None
    }

    /// Concrete declared type of an instance parameter, including conversions
    /// and final hook bindings. Only requested for reflected dependent slots.
    fn template_parameter_type(
        &self,
        _instance: NominalId,
        _template: &jai_check::TemplateShape,
        _index: usize,
    ) -> Result<TypeId, LowerError> {
        Err(LowerError::InvalidInput(
            "missing template parameter binding",
        ))
    }

    /// Authored name for a CTFE fault, independent of native stack tracing.
    fn diagnostic_procedure(&self, _proc: jai_check::ProcId) -> Option<&str> {
        None
    }

    /// Name of the authored frame, or None for disabled and runtime-support frames.
    fn trace_procedure(&self, _proc: jai_check::ProcId) -> Option<&str> {
        None
    }

    /// `None` suppresses source debug metadata for this procedure.
    fn debug_procedure(&self, _body: FacetKey) -> Option<DebugProcedure<'_>> {
        None
    }

    /// Immutable admitted bytes for the exact fragment being lowered. Required
    /// for operations with mandatory source spans (including breakpoints and
    /// mixed variadic spread size checks), even without native debug info.
    fn debug_source(
        &self,
        _fragment: jai_ir::FragmentId,
    ) -> Option<&std::sync::Arc<jai_base::SourceOriginSnapshot>> {
        None
    }

    fn global(&self, _declaration: DefId) -> Option<&Global> {
        None
    }

    /// Authored name and source span for a selected global, if native debug
    /// metadata is enabled. The declaration may belong to a loaded file.
    fn debug_global(&self, _declaration: DefId) -> Option<(&str, jai_base::DiagnosticSourceSpan)> {
        None
    }

    /// Selected Preload allocator for resizable message lists. An unchecked
    /// context embedding is a prerequisite, not evidence of a missing allocator.
    fn compiler_reply_allocator(&self) -> Result<Option<(TypeId, ConstId)>, FacetKey> {
        Ok(None)
    }

    fn body_checks(&self, _body: FacetKey) -> BodyChecks {
        BodyChecks::default()
    }

    fn foreign_authority(&self, _def: DefId) -> Option<ForeignAuthority<'_>> {
        None
    }

    fn compiler_operation(&self, _proc: jai_check::ProcId) -> Option<CompilerOperation> {
        None
    }

    /// Compiler-owned physical source selected for a foreign declaration.
    fn runtime_service_source(
        &self,
        _def: DefId,
    ) -> Option<(
        jai_semantic_model::CompilerRuntimeModule,
        &jai_base::SourceFile,
    )> {
        None
    }

    /// Source provenance for a direct, source-inserting compiler operation.
    fn compiler_source_origin(&self, _call: jai_ir::ExprRef) -> Option<jai_base::SourceOrigin> {
        None
    }

    /// The file-private directory declaration of the selected stock wasm heap.
    fn is_wasm_image_directory(&self, _def: DefId) -> bool {
        false
    }

    fn expansion_fragment(&self, _id: jai_ir::FragmentId) -> Option<&Fragment> {
        None
    }

    fn runtime_entry_declaration(&self) -> Option<DefId> {
        None
    }

    /// The exact active body revision of a procedure-valued static initializer.
    fn procedure_facet(&self, _proc: jai_check::ProcId) -> Option<FacetKey> {
        None
    }

    /// The stable file-storage key of an authored global in this workspace.
    fn global_storage_key(&self, _def: DefId) -> Option<jai_jir::GlobalKey> {
        None
    }

    /// Select a file global by its original storage key, not its linker symbol.
    fn global_by_storage_key(&self, _key: &jai_jir::GlobalKey) -> Option<&Global> {
        None
    }

    /// Storage extent including admitted extensions (or None for an unhosted input).
    fn context_storage(&self) -> Option<jai_intern::FieldLayoutInput> {
        None
    }

    /// Extension fields are published in registry storage order. The selected
    /// Context aggregate contains its authored base; it does not duplicate them.
    fn context_extensions(&self) -> &[jai_check::ContextField] {
        &[]
    }

    /// The original source path (not a filename reconstructed from a symbol).
    fn source_path(&self, _file: FileId) -> Option<&std::path::Path> {
        None
    }

    /// Index in the selected physical Context shape. The registry owns the
    /// translation from extension slots to final Context field positions.
    fn context_field_index(&self, member: jai_check::ContextMemberRef) -> Option<u32> {
        match member {
            jai_check::ContextMember::BaseField(index) => Some(index),
            _ => None,
        }
    }

    /// Canonical compiler ABI declarations, if the selected product uses them.
    fn abi_type(&self, _role: AbiType) -> Option<TypeId> {
        None
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AbiType {
    AnyStruct,
    Context,
    ContextBase,
    TypeInfo,
    Descriptor(&'static str),
    CallerLocation,
}

pub struct LowerInputs<'a> {
    pub pool: &'a InternPool,
    pub facts: &'a dyn LowerFacts,
    pub target: TargetSpec,
    pub execution_owner: MetadataOwnerId,
}

#[derive(Clone, Debug, Default)]
pub struct NativePlan {
    /// `None` produces a library/artifact with exported roots, not an entry point.
    pub entry: Option<FacetKey>,
    /// A native Runtime_Support build enters this main from the synthesized
    /// `__jai_entry_point(*Context)` adapter.
    pub runtime_main: Option<FacetKey>,
    /// Selected providers of compiler-generated checks, not public exports.
    pub check_hooks: Vec<(jai_semantic_model::CheckHook, FacetKey)>,
    pub exports: Vec<ProcedureExport>,
    /// Public names for selected storage. Never rename the underlying root:
    /// CTFE snapshots and references retain its workspace identity.
    pub global_exports: Vec<jai_jir::NativeGlobalExport>,
    /// Already selected static data roots. Include address-taken or exported
    /// globals even if no instruction mentions their initializer.
    pub globals: Vec<Global>,
}

#[derive(Clone, Debug)]
pub struct ProcedureExport {
    pub body: FacetKey,
    pub symbol: String,
}

#[derive(Clone, Debug)]
pub struct Global {
    /// The publishing declaration, absent for globals without source identity.
    pub declaration: Option<DefId>,
    pub order: BodyOrder,
    pub symbol: String,
    pub ty: TypeId,
    pub initializer: GlobalInitializer,
    /// Explicit #align in bytes, if present. Must be a power of two.
    pub alignment: Option<std::num::NonZeroU64>,
    pub no_reset: bool,
}

#[derive(Clone, Debug)]
pub enum GlobalInitializer {
    Constant(ConstId),
    Callable(FacetKey),
    /// Storage provided by an explicitly selected library or the ambient linker inputs.
    External {
        library: Option<std::sync::Arc<jai_jir::ExternalDataLibrary>>,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct CtfePlan {
    pub entry: FacetKey,
}

#[derive(Debug, thiserror::Error)]
pub enum LowerError {
    #[error("cannot project workspace Code: {0}")]
    CodeCapture(#[source] std::sync::Arc<jai_codetree::CaptureError>),
    #[error("lowering needs ready facet {0:?}")]
    MissingReadyFacet(FacetKey),
    #[error("lowering needs ready facet {first:?}")]
    MissingDescriptorSources {
        first: FacetKey,
        siblings: Vec<FacetKey>,
    },
    #[error("lowering needs the canonical {0:?} declaration")]
    MissingAbiType(AbiType),
    #[error("{0}")]
    InvalidInput(&'static str),
    #[error(
        "Compiler data callable is not its original published body revision; register the callback after modifying the procedure"
    )]
    StaleDataCallback,
    #[error(
        "#run procedure refers to a superseded body revision; modify the procedure before returning it from #run"
    )]
    StaleRunProcedure,
    #[error("the hosted entry procedure must take no arguments and return nothing or `s32`")]
    InvalidHostedEntry(FacetKey),
    #[error("postfix #entry_point requires hosted native startup and an active Context")]
    InvalidEntryCall(jai_jir::SourceSpan),
    #[error("#no_call requires a nonempty linear body containing only #bytes")]
    InvalidNoCallBody(jai_jir::SourceSpan),
    #[error("no compiler operation is registered for this #compiler declaration")]
    UnregisteredCompilerCall {
        proc: jai_check::ProcId,
        fragment: jai_ir::FragmentId,
        span: TextRange,
    },
    #[error("this compiler operation is only available during compile-time execution")]
    NativeCompilerCall {
        proc: jai_check::ProcId,
        fragment: jai_ir::FragmentId,
        span: TextRange,
    },
    #[error("lowering does not support {operation} at {span:?}")]
    Unsupported {
        operation: &'static str,
        span: Option<TextRange>,
    },
    #[error("invalid executable layout: {0:?}")]
    Layout(jai_intern::LayoutError),
    #[error("cannot translate checked aggregate layout: {0:?}")]
    BackendLayout(Box<jai_semantic_model::LayoutError>),
    #[error("backend and checker disagree on layout of {0:?}")]
    LayoutDisagreement(NominalId),
    #[error("cannot prepare Type_Info for `{root}`: {error}")]
    Reflect {
        root: Box<str>,
        error: Box<jai_semantic_model::TypeInfoError>,
    },
    #[error("cannot prepare Type_Info: {0}")]
    TypeInfo(Box<jai_semantic_model::TypeInfoError>),
    #[error("cannot select foreign provider: {0}")]
    Foreign(Box<jai_semantic_model::NativeSelectionError>),
    #[error("cannot admit runtime service `{0}`: {1:?}")]
    RuntimeService(String, jai_semantic_model::RuntimeServiceBindingError),
    #[error("cannot lower C variadic argument: {0:?}")]
    Abi(Box<jai_abi::AbiError>),
    #[error("invalid JIR construction: {0:?}")]
    Build(jai_jir::BuildError),
    #[error("invalid executable graph: {0:?}")]
    Graph(Vec<jai_jir::ExecutableGraphError>),
    #[error("invalid executable semantic image: {0:?}")]
    Image(Box<jai_jir::FrozenSemanticImageError>),
    #[error("invalid native data: {message} ({0:?})", message = .0.message())]
    Data(Box<jai_vm::DataImageError>),
    #[error("{0}")]
    Verification(VerificationFailure),
}

impl LowerError {
    /// Keep the original blocking edge for blame and wakeup. Other prerequisites
    /// reached by the same descriptor may be demanded in the same scheduler wave.
    pub fn missing_facets(&self) -> Option<(FacetKey, &[FacetKey])> {
        match self {
            Self::MissingReadyFacet(key) => Some((*key, &[])),
            Self::MissingDescriptorSources { first, siblings } => Some((*first, siblings)),
            _ => None,
        }
    }
}

impl From<jai_jir::BuildError> for LowerError {
    fn from(error: jai_jir::BuildError) -> Self {
        Self::Build(error)
    }
}

impl From<jai_vm::DataImageError> for LowerError {
    fn from(error: jai_vm::DataImageError) -> Self {
        Self::Data(Box::new(error))
    }
}

/// The original verifier evidence, with the producing body located where possible.
#[derive(Debug)]
pub struct VerificationFailure(
    pub Vec<(jai_jir::VerifyError, Option<jai_base::DiagnosticSourceSpan>)>,
);

impl std::fmt::Display for VerificationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JIR certification failed")?;
        for (error, span) in &self.0 {
            f.write_str("\n")?;
            if let Some(span) = span {
                let file = &span.source().source;
                let pos = file.lines.position(span.range().start);
                write!(
                    f,
                    "{}:{}:{}: ",
                    jai_base::path_display(&file.path),
                    pos.line + 1,
                    pos.column + 1
                )?;
            }
            write!(f, "{error}")?;
        }
        Ok(())
    }
}
