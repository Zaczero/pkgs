//! Source, scopes, declaration identity and the immutable facts workers borrow.

mod admission;
mod baking;
mod bootstrap;
mod context;
mod effects;
mod foreign;
mod guest_code;
mod impacts;
mod insertions;
mod inspect;
mod instantiation;
mod lints;
mod modify;
mod namespaces;
pub(crate) mod native_demands;
mod parameters;
mod plugins;
pub(crate) mod profile;
mod resumption;
mod tasks;
mod using;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

pub(crate) use admission::{
    ModuleEntry, PhysicalSource, classify_module_entry, is_regular_source, resolve_module_path,
    similar_module,
};
pub use admission::{module_candidate_identity, module_candidates};
pub(crate) use inspect::ExpansionCursor;
use jai_base::{
    FileId, InstanceSourceOwner, SourceRevision, TextRange, UnitId, UnitInstanceFingerprint,
};
use jai_check::{
    AggregateMember, AggregateShape, CheckWorld, CheckedBody, ContextRegistry, DefId,
    DefaultOrigin, DiagId, EvalId, EvalKey, FacetKey, Fact, Header, HeaderKey, LexicalRequest,
    LibraryHandle, ModuleInstanceId, MutatorId, NominalKey, PendingBypass, ProcId, ProcInstanceKey,
    ProcedureLinkage, ResolvedUsing, Scope, ScopeFileId, ScopeId, ScopeKind, TemplateDefaultKey,
    UsingEdge, UsingEdgeId, WaitTarget,
};
use jai_core::{ChunkedOnceTable, Diag, IndexVec, SymId, WorkerTelemetry};
use jai_engine::DeadCodeElimination;
use jai_intern::{ConstId, InternPool, ModuleKeyId, NominalId, TargetLayoutSpec, TypeId};
use jai_ir::{
    BranchId, DeclKind, Fragment, FragmentId, IrFile, LocalDeclId, MandatoryRoot, NodeRef,
};
use jai_lower_jir::{
    AbiType, BodyOrder, Callable, ForeignProcedure, Global, LowerFacts, LowerInputs, ReadyBody,
};
use jai_semantic_model::{
    ExecutableProviderDeclaration, ExecutableSourceIdentity, MetadataOwnerId, RuntimeDefinition,
    RuntimeDefinitionInputs, RuntimeStartupIntent, Target, TargetSpec,
};
use smallvec::SmallVec;

use crate::build::{SessionConfig, SessionError, StartupPlan};
use crate::ctfe::Comptime;
use crate::scheduler::{
    CausalPriorityKey, Executor, FacetSlot, FacetTable, Lane, Map, Opened, Outcome, Recheck,
    SelectorRead, Task, Work, diagnostic,
};
use crate::session::EntryRequest;

const PROGRAM: ModuleInstanceId = ModuleInstanceId::from_u32(0);
const PRELOAD: ScopeId = ScopeId::from_u32(0);

use jai_lower_jir::COMPILER_RECORD_NAMES as COMPILER_MESSAGE_RECORDS;

/// A stopped VM resumes the same frames. Once a hook has returned, only
/// its pure conversion to the selected signature may be retried.
enum PendingEvaluation {
    Methods(Box<native_demands::NativeDemands>),
    Code(Box<crate::ctfe::CodeWait>),
    ModifyOutputs(Vec<jai_intern::PolyArg>),
}

pub(crate) enum SelectedMembers {
    Roots(Box<[jai_check::StmtRef]>),
    Module(Box<ResolvedUsing>),
    Storage,
}

impl SelectedMembers {
    fn roots(&self) -> &[jai_check::StmtRef] {
        match self {
            Self::Roots(roots) => roots,
            Self::Module(_) | Self::Storage => &[],
        }
    }
}

pub(crate) enum Value {
    Unit,
    Module(ScopeId),
    Nominal(TypeId),
    Header(Box<Header>),
    Shape(Box<AggregateShape>),
    MemberSelection(SelectedMembers),
    FieldType(jai_check::FieldHeader),
    TemplateShape(Box<jai_check::TemplateShape>),
    Const(ConstId, TypeId),
    Run(Box<[jai_check::RunResult]>),
    Global(Box<Global>),
    Body(Box<CheckedBody>),
    BodyCheck(
        jai_check::BodyResult,
        Option<std::sync::Arc<jai_check::body::ProbeInputs>>,
    ),
    CodeType(TypeId),
    QuotedCall(Option<TypeId>),
    Modify(modify::Decision),
}

type Report = Work<Value>;

/// Retain admitted inputs, not line indices or IR for every checked file.
#[derive(Clone)]
pub(crate) struct SourceText {
    basis: SourceBasis,
    pub(crate) path: PathBuf,
    pub(crate) bytes: std::sync::Arc<[u8]>,
    pub(crate) origin: Option<std::sync::Arc<jai_base::SourceOrigin>>,
    owner: FileOwner,
}

/// A generated name is for display only. Its lexical directory is selected
/// at admission, independently of its diagnostic parent.
#[derive(Clone)]
enum SourceBasis {
    Authored,
    Generated(Option<PathBuf>),
    /// Path resolution follows the lexical site, while recursive loads
    /// refer back to the file executing the insertion.
    Insertion {
        directory: Option<PathBuf>,
        issuer: ScopeFileId,
    },
}

/// A file-only diagnostic cannot distinguish different module instances.
#[derive(Clone, Copy, Default)]
enum FileOwner {
    #[default]
    Unassigned,
    One(UnitInstanceFingerprint),
    Shared,
    /// A snapshot for diagnostics only, never a local source for compiler_report.
    Reported(Option<UnitInstanceFingerprint>),
}

impl SourceText {
    fn is_generated(&self) -> bool {
        !matches!(self.basis, SourceBasis::Authored)
    }

    pub(crate) fn same_snapshot(&self, other: &Self) -> bool {
        self.path == other.path
            && self.is_generated() == other.is_generated()
            && self.bytes == other.bytes
            && self.origin == other.origin
    }

    fn is_physical(&self) -> bool {
        !self.is_generated() && self.origin.is_none() && self.path.is_absolute()
    }

    fn snapshot(&self, id: FileId) -> jai_base::SourceFile {
        jai_base::SourceFile {
            id,
            path: jai_base::path_to_string(&self.path),
            kind: if self.is_physical() {
                jai_base::SourceKind::Physical
            } else {
                jai_base::SourceKind::Generated
            },
            revision: SourceRevision(0),
            source: self.bytes.clone(),
            lines: jai_base::LineIndex::new(&self.bytes),
            origin: self.origin.as_deref().cloned(),
        }
    }

    fn owned_snapshot(
        &self,
        id: FileId,
        instance: UnitInstanceFingerprint,
    ) -> jai_base::SourceOriginSnapshot {
        jai_base::SourceOriginSnapshot {
            owner: jai_base::SourceOwnerIdentity::Instance(instance),
            source: self.snapshot(id),
            parents: Vec::new(),
        }
    }

    pub(crate) fn capture(
        &self,
        id: FileId,
        arena: &mut jai_base::DiagnosticSourceArena,
    ) -> jai_base::DiagnosticSourceRef {
        match self.owner {
            FileOwner::One(instance) | FileOwner::Reported(Some(instance)) => {
                arena.capture_source_origin_snapshot(&self.owned_snapshot(id, instance))
            },
            _ => arena.capture_snapshot(&self.snapshot(id), &[]),
        }
    }
}

pub(crate) enum BuildStringTarget {
    Program { directory: Option<PathBuf> },
    Attachment((ScopeFileId, bool)),
}

struct Source {
    stock_basic: bool,
    lines: std::sync::OnceLock<jai_base::LineIndex>,
    text: SourceText,
    ir: Option<IrFile>,
    module_sites: Map<usize, usize>,
}
impl std::ops::Deref for Source {
    type Target = SourceText;
    fn deref(&self) -> &SourceText {
        &self.text
    }
}

impl Source {
    fn new(text: SourceText) -> Self {
        // Authenticate the immutable snapshot once, not at every lowered assert.
        let stock_basic = text.origin.is_none()
            && text.bytes.as_ref() == include_bytes!("../../../modules/Basic/module.jai");
        Self {
            stock_basic,
            text,
            lines: Default::default(),
            ir: None,
            module_sites: Map::default(),
        }
    }

    fn module_site(&self, token: usize) -> Option<&jai_ir::ModuleDirectiveSite> {
        self.ir
            .as_ref()?
            .module_directive(*self.module_sites.get(&token)?)
    }

    fn directory(&self) -> Option<&Path> {
        match &self.basis {
            SourceBasis::Authored => self.path.parent().filter(|path| path.is_absolute()),
            SourceBasis::Generated(directory) | SourceBasis::Insertion { directory, .. } => {
                directory.as_deref()
            },
        }
    }

    fn report_range(&self, location: &jai_engine::WorkspaceMessageLocation) -> Option<TextRange> {
        let line = u32::try_from(location.line_number.checked_sub(1)?).ok()?;
        let column = u32::try_from(location.character_number.checked_sub(1)?).ok()?;
        let row = self.lines().line_range(&self.bytes, line)?;
        let position = row
            .start
            .checked_add(column)
            .filter(|offset| *offset <= row.end)?;
        let position = usize::try_from(position).ok()?;
        Some(TextRange::new(position, position))
    }

    fn lines(&self) -> &jai_base::LineIndex {
        self.lines
            .get_or_init(|| jai_base::LineIndex::new(&self.bytes))
    }

    fn outline_ir(&self) -> &IrFile {
        self.ir
            .as_ref()
            .expect("only outlined units are admitted to source indexing")
    }
}
#[derive(Clone, Copy)]
struct FileUnit {
    file: FileId,
    module: ModuleInstanceId,
    scope: ScopeId,
    instance: UnitInstanceFingerprint,
}
#[derive(Clone, Copy)]
enum ModuleOrigin {
    Authored,
    Instance(ModuleKeyId),
    /// Block-local file sets own names and storage, not import policy.
    Local(ScopeFileId),
}

struct Module {
    /// Original import spelling and resolved entry. Further imports can alias
    /// this instance; nested #load files still belong to its first admission.
    import: Option<(SymId, FileId)>,
    exports: ScopeId,
    private: ScopeId,
    host_imports: Option<ScopeId>,
    arguments: Map<SymId, (ConstId, TypeId)>,
    origin: ModuleOrigin,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DeclarationSource {
    Outline(jai_ir::SyntaxAnchor),
    Fragment(FragmentId, LocalDeclId),
}

struct DeclarationBinding {
    source: DeclarationSource,
    target: u32,
    literal: Option<jai_check::MemberLiteral>,
}

impl DeclarationBinding {
    fn outline(syntax: jai_ir::SyntaxAnchor, target: u32) -> Self {
        Self {
            source: DeclarationSource::Outline(syntax),
            target,
            literal: None,
        }
    }
}

#[derive(Clone, Copy)]
struct Decl {
    file: ScopeFileId,
    authored: Option<LocalDeclId>,
    scope: ScopeId,
    name: SymId,
    kind: DeclKind,
    span: TextRange,
    header: FragmentId,
    proc: Option<ProcId>,
    nominal: Option<(NominalId, FragmentId)>,
}

#[derive(Clone, Copy)]
struct Procedure {
    origin: ProcOrigin,
    file: ScopeFileId,
    span: TextRange,
    body: FragmentId,
}
#[derive(Clone, Copy)]
enum ProcOrigin {
    Declaration(DefId),
    Run(EvalId),
    Assert(MutatorId),
    Modify(jai_check::ModifyKey),
    Specialized(jai_check::ProcInstId),
    Anonymous(u32),
    ParameterDefault(DefaultRecipeId),
}

jai_core::define_index!(struct DefaultRecipeId, unordered);

/// A recipe can only be issued by an admitted parameter list. A deferred
/// inline annotation has to resolve before its defaults can be registered.
#[derive(Clone, Copy)]
enum DefaultOwner {
    Procedure(ProcId),
    Foreign(DefId),
    Annotation(jai_check::ProcedureTypeId),
}

/// The defining interface supplies the lexical prefix for checking. Only
/// referenced inputs need storage in the caller.
struct DefaultRecipe {
    scope: ScopeId,
    signature: jai_intern::ProcSigId,
    binder: jai_check::ParameterBinder,
    owner: DefaultOwner,
    prefix: u32,
    /// Original fixed argument slots read by the checked expression.
    inputs: Box<[u32]>,
}

#[derive(Clone)]
struct RuntimeParameters {
    checks: jai_lower_jir::BodyChecks,
    fixed: Box<[jai_check::ParameterHeader]>,
    variadic: Option<jai_check::ParameterHeader>,
}
impl RuntimeParameters {
    fn as_call_parameters(&self) -> jai_check::CallParameters<'_> {
        jai_check::CallParameters {
            fixed: &self.fixed,
            variadic: self.variadic,
        }
    }
}
#[derive(Clone)]
struct AnonymousProc {
    scope: ScopeId,
    signature: jai_intern::ProcSigId,
    body_kind: jai_check::BodyKind,
    policy: jai_base::ProcedurePolicy,
    no_debug: bool,
    results: Box<[jai_check::ResultHeader]>,
    params: RuntimeParameters,
    proc: ProcId,
}
enum SelectorActivation {
    Start,
    Resume(EvalId),
}

#[derive(Clone, Copy)]
struct EvalSite {
    proc: ProcId,
    scope: ScopeId,
    source: EvalSource,
}
#[derive(Clone, Copy)]
enum EvalSource {
    Mandatory(MandatoryRoot),
    Local {
        request: jai_check::LocalRun,
        run_use: jai_ir::ResultUse,
        /// Lexical owner of a detached guard/insertion, including nested
        /// #runs in its operand. Shared declarations never inherit this.
        selector: Option<jai_check::StmtRef>,
        /// An assertion reuses any explicit #run already checked in the source frame.
        assertion: bool,
    },
}

impl EvalSource {
    fn selector(self) -> Option<jai_check::StmtRef> {
        match self {
            Self::Local { selector, .. } => selector,
            Self::Mandatory(_) => None,
        }
    }

    /// Authored directive associated with the evaluation and its checked operand.
    fn diagnostic_directive(self) -> &'static str {
        match self {
            Self::Local {
                assertion: true, ..
            } => "`#assert`",
            Self::Local { request, .. } if request.kind != jai_check::LocalRunKind::Ordinary => {
                "`#insert`"
            },
            _ => "`#run`",
        }
    }

    fn body_signature(self) -> Option<jai_intern::ProcSigId> {
        match self {
            Self::Local {
                request:
                    jai_check::LocalRun {
                        kind: jai_check::LocalRunKind::InsertBody(signature),
                        ..
                    },
                ..
            } => Some(signature),
            _ => None,
        }
    }
}

/// A shared linker namespace, retaining the source identity across body edits.
#[derive(Clone, Copy)]
enum ExportTarget {
    Procedure(ProcId),
    Global(DefId),
}

#[derive(Clone, Copy)]
struct Mutation {
    file: ScopeFileId,
    root: MandatoryRoot,
    scope: ScopeId,
    fragment: FragmentId,
    assertion: Option<ProcId>,
    declaration: Option<DefId>,
    local_import: Option<jai_check::LocalImport>,
}
enum AdmittedLocalImport {
    Import {
        mutation: MutatorId,
        /// A private capture for actuals, never the scope receiving the import.
        actuals: Option<ScopeId>,
    },
    Loads {
        module: ModuleInstanceId,
        scope: ScopeId,
        mutations: Box<[MutatorId]>,
    },
}
struct ImportEdge {
    edge: UsingEdge,
    resolved: ResolvedUsing,
}

type BranchLookup =
    Map<(ScopeFileId, jai_ir::SyntaxAnchor), SmallVec<[(jai_ir::ConditionalBranch, BranchId); 2]>>;

#[derive(Default)]
struct PreloadAbi {
    any: Option<NominalId>,
    context: Option<NominalId>,
    context_base: Option<NominalId>,
    type_info: Option<NominalId>,
}

struct PrefixReservation {
    anchor: ScopeId,
    owner: FacetKey,
    // Released when the source cursor publishes the complete level.
    pending: Option<Box<jai_check::PrefixFootprint>>,
}

pub(crate) struct Workspace {
    jobs: std::num::NonZeroU8,
    pub(crate) stack_trace: bool,
    pub(crate) maximum_polymorph_depth: i64,
    /// Needed only for runtime JIR, selected at native preparation.
    pub(crate) native_debug: bool,
    pool: Box<InternPool>,
    target: TargetSpec,
    owner: MetadataOwnerId,
    facets: FacetTable<Value>,
    sources: Vec<Source>,
    paths: Map<PathBuf, FileId>,
    protected_sources: Option<crate::InvocationSources>,
    remaining_source_bytes: usize,
    physical: Map<(u64, u64), FileId>,
    groups: Map<(ScopeFileId, Option<BranchId>), admission::Group>,
    branches: BranchLookup,
    pub(crate) import_remaps: Map<(String, String), String>,
    /// Reuse the answer for this exact mutator, including parameter waits.
    pub(crate) import_answers: Map<MutatorId, Option<FileId>>,
    module_resolutions: Map<String, FileId>,
    basic_resources: admission::BasicResources,
    compiler_file: Option<FileId>,
    placeholder_scopes: Vec<ScopeId>,
    intercept_names: jai_base::HashSet<SymId>,
    opened_names: Opened,
    bakes: baking::Bakes,
    descriptor_publisher: jai_lower_jir::DescriptorPublisher,
    /// One inverse mapping per issued procedure view, not per reader. A VM
    /// observation of the exact revision is required to consult it.
    pub(crate) code_result_types:
        Map<jai_codetree::CodeRevisionIdentity, jai_lower_jir::ResultTypes>,
    next_ctfe_cohort: usize,
    ctfe_batch: Option<crate::ctfe::PreparedEntries>,
    pending_evaluations: Map<FacetKey, PendingEvaluation>,
    ctfe_context: native_demands::ContextDemands,
    #[cfg(test)]
    ctfe_preparations: usize,
    compiler_records: Map<SymId, NominalId>,
    source_origins: ChunkedOnceTable<std::sync::Arc<jai_base::SourceOriginSnapshot>>,
    modules: IndexVec<ModuleInstanceId, Module>,
    module_paths: Map<ModuleKeyId, ModuleInstanceId>,
    runtime: Option<ModuleInstanceId>,
    pub(crate) argument_conversion_policy: Option<jai_base::ArgumentConversionPolicy>,
    pub(crate) runtime_definitions: RuntimeDefinitionInputs,
    runtime_bindings: SmallVec<[(RuntimeDefinition, DefId); 4]>,
    module_root_files: Map<ModuleInstanceId, ScopeFileId>,
    parameter_scopes: Map<FileId, parameters::ParameterScope>,
    parameter_guards: Map<ScopeFileId, parameters::ParameterGuards>,
    declaration_sources: Map<DefId, DeclarationBinding>,
    runtime_entry: Option<ProcId>,
    bindings: Map<DefId, bootstrap::Binding>,
    defaults: Map<NodeRef, ProcId>,
    default_recipes: IndexVec<DefaultRecipeId, DefaultRecipe>,
    program_parameters: Map<crate::scheduler::Setting, bootstrap::ProgramParameter>,
    setting_changes: crate::scheduler::SettingChanges,
    local_imports: Map<jai_check::LocalImport, AdmittedLocalImport>,
    local_load_sets: Map<(jai_ir::DirectiveRef, ScopeId), ModuleInstanceId>,
    local_namespace_scopes: Map<jai_check::LocalNamespaceUsing, ScopeId>,
    local_procs: Map<jai_check::LocalCallable, DefId>,
    captured_constants: Map<jai_check::StmtRef, DefId>,
    lexical_requests: Map<FragmentId, Vec<LexicalRequest>>,
    local_proc_owners: Map<DefId, jai_check::ExpansionOwner>,
    local_prefixes: Map<jai_check::LocalPrefix, PrefixReservation>,
    local_variants: Map<jai_check::LocalVariant, TypeId>,
    variant_modules: Map<NominalId, ModuleInstanceId>,
    local_proc_scopes: Map<(FragmentId, ScopeId, Option<jai_ir::LocalStmtId>), ScopeId>,
    anonymous_procs: Vec<AnonymousProc>,
    anonymous_proc_map: Map<jai_check::AnonymousProcRef, u32>,
    argument_contexts: jai_check::body::ArgumentContexts,
    procedure_types: Box<namespaces::ProcedureTypes>,
    foreign: foreign::ForeignBindings,
    provider_inputs: std::sync::Arc<jai_module_libraries::ProviderInputs>,
    aggregate_names: namespaces::AggregateNamespaces,
    no_reset_globals: Vec<DefId>,
    descriptors: Map<SymId, NominalId>,
    runtime_bridge: Option<DefId>,
    instances: IndexVec<jai_check::ProcInstId, instantiation::Instance>,
    specializations: Map<(DefId, jai_intern::PolyArgsId), instantiation::ProcedureRow>,
    generic_scopes: instantiation::GenericScopes,
    insertions: insertions::Insertions,
    modify_hooks: Map<jai_check::ModifyKey, modify::Hook>,
    expansions: Map<(jai_ir::ExprRef, ProcId), jai_check::ExpansionPlan>,
    expansion_scopes: Map<FragmentId, ScopeId>,
    syntax: jai_ir::SyntaxContextTable,
    files: IndexVec<ScopeFileId, FileUnit>,
    units: Map<(ModuleInstanceId, FileId), ScopeFileId>,
    scopes: IndexVec<ScopeId, Scope>,
    usings: IndexVec<UsingEdgeId, ImportEdge>,
    defs: IndexVec<DefId, Decl>,
    procs: IndexVec<ProcId, Procedure>,
    active_body_rev: IndexVec<ProcId, u16>,
    revised_bodies: Map<(ProcId, u16), FragmentId>,
    nominal_defs: Map<NominalId, DefId>,
    evaluations: IndexVec<EvalId, EvalSite>,
    eval_sites: Map<(ScopeFileId, u32), EvalId>,
    local_runs: namespaces::LocalRuns,
    retries: resumption::RetryFrames,
    resumed_inputs: Map<FragmentId, jai_check::body::ProbeFrame>,
    mutations: IndexVec<MutatorId, Mutation>,
    impacts: impacts::Impacts,
    member_views: Map<using::MemberSource, ScopeId>,
    bound_imports: Map<DefId, MutatorId>,
    import_files: Map<MutatorId, ScopeFileId>,
    /// An inline request owns its source before any instance arguments wait.
    inline_import_sources: Map<(FileId, usize), FileId>,
    import_actuals: Map<(FacetKey, jai_ir::SyntaxExpressionRef), DefId>,
    import_results: Map<MutatorId, ModuleInstanceId>,
    exports: Map<String, ExportTarget>,
    explicit_entry: Option<ProcId>,
    abi: PreloadAbi,
    context: Option<ContextRegistry>,
    context_pending: rustc_hash::FxHashSet<MutatorId>,
    fragments: ChunkedOnceTable<Box<Fragment>>,
    fragment_owners: IndexVec<FragmentId, ScopeFileId>,
    module_dirs: Vec<PathBuf>,
    pub(crate) checks: crate::checks::CheckSettings,
    plugins: plugins::Plugins,
    pub(crate) dead_code_elimination: DeadCodeElimination,
    check_unused: bool,
    cwd: Option<PathBuf>,
    diags: Vec<Diag>,
    guest_code: guest_code::GuestCode,
    intercept: Option<SourceIntercept>,
    observer: Option<(crate::checks::AutomaticCheck, SourceIntercept)>,
    trace: WorkerTelemetry,
    epoch: Option<Instant>,
    causal_birth: u64,
}

impl Workspace {
    fn request_lexical(&mut self, request: LexicalRequest, recheck: &mut Vec<Recheck>) {
        let (fragment, task) = match request {
            LexicalRequest::Procedure(site, owner) => (site.fragment, owner.task),
            LexicalRequest::Constant(value) => (value.producer(), value.owner.task),
            LexicalRequest::Prefix(key, _) => {
                let position = &self.local_prefixes[&key];
                (
                    key.producer(position.pending.as_ref().expect("pending position")),
                    position.owner,
                )
            },
        };
        let pending = self.lexical_requests.entry(fragment).or_default();
        if pending.contains(&request) {
            return;
        }
        pending.push(request);
        if let Some(parent) = request.replay_fragment() {
            self.lexical_requests
                .entry(parent)
                .or_default()
                .push(request);
        }
        recheck.push(Recheck::Partial(task));
    }

    // A settled fragment leaves no queue behind. Keep reader order even
    // when a single projected spelling opens ahead of the full position.
    fn retire_lexical(
        &mut self,
        fragment: FragmentId,
        mut ready: impl FnMut(LexicalRequest) -> bool,
    ) {
        if let Some(pending) = self.lexical_requests.get_mut(&fragment) {
            pending.retain(|&request| !ready(request));
            if pending.is_empty() {
                self.lexical_requests.remove(&fragment);
            }
        }
    }

    fn open_procedure(&mut self, site: jai_check::LocalProcRef, opened: &mut Opened) {
        // Take the live queue so the same publication can retire any
        // enclosing replay requests, in the original reader order.
        let Some(mut pending) = self.lexical_requests.remove(&site.fragment) else {
            return;
        };
        pending.retain(|&request| {
            if let LexicalRequest::Procedure(key, owner) = request
                && key == site
            {
                if let Some(parent) = request.replay_fragment() {
                    self.retire_lexical(parent, |r| r == request);
                }
                opened.push(WaitTarget::ReadLocalProcedure(site, owner));
                return false;
            }
            true
        });
        if !pending.is_empty() {
            self.lexical_requests.insert(site.fragment, pending);
        }
    }

    fn open_prefix(
        &mut self,
        key: jai_check::LocalPrefix,
        selected: Option<SymId>,
        opened: &mut Opened,
    ) {
        let Some(bound) = self.local_prefixes[&key].pending.as_ref() else {
            return;
        };
        self.retire_lexical(key.producer(bound), |request| {
            if let LexicalRequest::Prefix(site, name) = request
                && site == key
                && selected.is_none_or(|s| s == name)
            {
                opened.push(WaitTarget::ReadLocalPrefix(key, name));
                return true;
            }
            false
        });
    }
}

impl Workspace {
    pub(crate) fn new(
        entry: &Path,
        config: &SessionConfig,
        options: &crate::BuildOptions,
    ) -> Result<Self, SessionError> {
        let frozen_target = options
            .frozen_target()
            .map_err(crate::session::invalid_options)?;
        let target = *frozen_target.semantic();
        let cwd = (entry.is_relative() || config.module_dirs.iter().any(|dir| dir.is_relative()))
            .then(std::env::current_dir)
            .transpose()
            .map_err(|error| SessionError::source(entry, error))?;
        let module_dirs = config
            .module_dirs
            .iter()
            .map(|dir| admission::initial_path(cwd.as_deref(), dir))
            .collect::<Result<Vec<_>, _>>()?;
        static OWNER: AtomicU64 = AtomicU64::new(1);
        let target_layout = jai_lower_jir::target_layout(target.target());
        let mut scopes = IndexVec::new();
        scopes.push(Scope::new(PRELOAD, None, ScopeKind::Preload {
            runtime: None,
        }));
        let mut this = Self {
            jobs: config.jobs,
            stack_trace: options.commonly_propagated.stack_trace,
            maximum_polymorph_depth: options.commonly_propagated.maximum_polymorph_depth,
            native_debug: false,
            provider_inputs: std::sync::Arc::clone(&config.provider_inputs),
            target,
            pool: Box::new(InternPool::new(target_layout)),
            facets: FacetTable::default(),
            owner: MetadataOwnerId(OWNER.fetch_add(1, Ordering::Relaxed)),
            sources: Vec::new(),
            paths: Map::default(),
            protected_sources: config.protected_sources.clone(),
            remaining_source_bytes: admission::SOURCE_LIMIT.configured(),
            physical: Map::default(),
            groups: Map::default(),
            branches: Map::default(),
            import_remaps: Default::default(),
            import_answers: Default::default(),
            module_resolutions: Map::default(),
            basic_resources: Default::default(),
            compiler_file: None,
            placeholder_scopes: Vec::new(),
            intercept_names: Default::default(),
            opened_names: SmallVec::new(),
            bakes: Default::default(),
            descriptor_publisher: Default::default(),
            code_result_types: Default::default(),
            next_ctfe_cohort: 0,
            ctfe_batch: None,
            pending_evaluations: Map::default(),
            ctfe_context: Default::default(),
            #[cfg(test)]
            ctfe_preparations: 0,
            compiler_records: Map::default(),
            source_origins: ChunkedOnceTable::new(),
            modules: IndexVec::new(),
            module_paths: Map::default(),
            runtime: None,
            argument_conversion_policy: None,
            runtime_definitions: crate::session::runtime_definitions(options, &frozen_target, None),
            runtime_bindings: SmallVec::new(),
            module_root_files: Map::default(),
            parameter_scopes: Map::default(),
            parameter_guards: Map::default(),
            declaration_sources: Map::default(),
            runtime_entry: None,
            bindings: Map::default(),
            defaults: Map::default(),
            default_recipes: IndexVec::new(),
            program_parameters: Map::default(),
            setting_changes: crate::scheduler::SettingChanges::default(),
            local_imports: Map::default(),
            local_load_sets: Map::default(),
            local_namespace_scopes: Map::default(),
            local_procs: Map::default(),
            captured_constants: Map::default(),
            lexical_requests: Map::default(),
            local_proc_owners: Map::default(),
            local_prefixes: Map::default(),
            local_variants: Map::default(),
            variant_modules: Map::default(),
            local_proc_scopes: Map::default(),
            anonymous_procs: Vec::new(),
            anonymous_proc_map: Map::default(),
            argument_contexts: Default::default(),
            procedure_types: Box::default(),
            foreign: foreign::ForeignBindings::default(),
            aggregate_names: namespaces::AggregateNamespaces::default(),
            no_reset_globals: Vec::new(),
            descriptors: Map::default(),
            runtime_bridge: None,
            instances: IndexVec::new(),
            specializations: Map::default(),
            generic_scopes: Default::default(),
            insertions: Default::default(),
            modify_hooks: Map::default(),
            expansions: Map::default(),
            expansion_scopes: Map::default(),
            syntax: Default::default(),
            files: IndexVec::new(),
            units: Map::default(),
            scopes,
            usings: IndexVec::new(),
            defs: IndexVec::new(),
            procs: IndexVec::new(),
            active_body_rev: IndexVec::new(),
            revised_bodies: Map::default(),
            nominal_defs: Map::default(),
            evaluations: IndexVec::new(),
            eval_sites: Map::default(),
            local_runs: Default::default(),
            retries: Default::default(),
            resumed_inputs: Default::default(),
            mutations: IndexVec::new(),
            impacts: impacts::Impacts::default(),
            member_views: Map::default(),
            bound_imports: Map::default(),
            import_files: Map::default(),
            inline_import_sources: Map::default(),
            import_actuals: Map::default(),
            import_results: Map::default(),
            exports: Map::default(),
            explicit_entry: None,
            abi: PreloadAbi::default(),
            context: None,
            context_pending: Default::default(),
            fragments: ChunkedOnceTable::new(),
            fragment_owners: IndexVec::new(),
            module_dirs,
            plugins: plugins::Plugins::new(&config.arguments),
            checks: config.checks,
            dead_code_elimination: options.commonly_propagated.dead_code_elimination,
            check_unused: config.check_unused,
            cwd,
            diags: Vec::new(),
            guest_code: Default::default(),
            intercept: None,
            observer: None,
            trace: WorkerTelemetry::new(config.timing_mode),
            epoch: (config.timing_mode != crate::TimingMode::Off).then(Instant::now),
            causal_birth: 0,
        };
        if let Some(kind) = config.automatic_check {
            this.observe_checks(kind);
        }
        let program = this.new_module(false);
        assert_eq!(program, PROGRAM);
        Ok(this)
    }

    pub(crate) fn epoch(&self) -> Option<Instant> {
        self.epoch
    }
    /// Record foreground VM time in the current workspace, not in the shared
    /// machine's next workspace or in the scheduler's enclosing task span.
    pub(crate) fn measure_comptime_vm<T>(
        &mut self,
        machine: &mut jai_vm::machine::Machine,
        run: impl FnOnce(&mut jai_vm::machine::Machine) -> T,
    ) -> T {
        if self.epoch.is_none() {
            return run(machine);
        }
        let (result, count, ns) = machine.measure_foreground(run);
        if count != 0 {
            self.trace
                .record_total(jai_core::Phase::ComptimeVm, count, ns);
        }
        result
    }

    pub(crate) fn report_vm_warning(
        &mut self,
        site: Option<jai_base::DiagnosticSourceSpan>,
        message: String,
    ) {
        let location = site.and_then(|site| {
            let file = &site.source().source;
            let source = self.sources.get(file.id.0 as usize)?;
            std::sync::Arc::ptr_eq(&source.bytes, &file.source).then_some((file.id, site.range()))
        });
        self.push_diagnostic(Diag {
            location,
            message,
            code: "CTFE",
            severity: jai_core::DiagSeverity::Warning,
            label: None,
            notes: Vec::new(),
        });
    }

    pub(crate) fn compiler_report(
        &mut self,
        location: Option<(FileId, TextRange)>,
        severity: jai_core::DiagSeverity,
        message: String,
    ) -> Result<(), SessionError> {
        let report = self.report_diagnostic(location, severity, message)?;
        // A plugin can report the cause itself and then return false. Keep
        // the named failure as context, not a second primary in the registry.
        if severity == jai_core::DiagSeverity::Error
            && let Some((file, _)) = location
            && self.plugins.module == Some(file)
            && let Some(previous) = self.diags.last_mut()
            && previous.code == "COMPILER_REPORT"
            && previous.severity == severity
            && let Some((source, _)) = previous.location
            && self.plugins.names().any(|name| {
                std::str::from_utf8(name)
                    .is_ok_and(|name| self.module_resolutions.get(name) == Some(&source))
            })
        {
            previous
                .notes
                .push(jai_core::DiagNote::note(None, report.message));
            return Ok(());
        }
        self.push_diagnostic(report);
        Ok(())
    }

    pub(crate) fn push_diagnostic(&mut self, diagnostic: Diag) {
        self.diags.push(diagnostic);
    }

    pub(crate) fn report_diagnostic(
        &self,
        location: Option<(FileId, TextRange)>,
        severity: jai_core::DiagSeverity,
        message: String,
    ) -> Result<Diag, SessionError> {
        if let Some((file, range)) = location {
            let size = self
                .sources
                .get(file.0 as usize)
                .map(|source| source.bytes.len());
            if range.start > range.end || size.is_none_or(|size| range.end as usize > size) {
                return Err(SessionError::Entry(
                    "compiler report location is not in this workspace's sources".into(),
                ));
            }
        }
        Ok(Diag {
            location,
            severity,
            code: "COMPILER_REPORT",
            message,
            label: None,
            notes: Vec::new(),
        })
    }

    pub(crate) fn has_errors(&self) -> bool {
        self.diags
            .iter()
            .any(|diag| diag.severity == jai_core::DiagSeverity::Error)
    }
    pub(crate) fn take_workspace_telemetry(&mut self) -> WorkerTelemetry {
        std::mem::take(&mut self.trace)
    }
    pub(crate) fn diagnostics(&self) -> &[Diag] {
        &self.diags
    }

    pub(crate) fn resolve_placeholders(&mut self) {
        let mut unfulfilled: Vec<_> = self
            .placeholder_scopes
            .drain(..)
            .flat_map(|scope| self.scopes[scope].unfulfilled_placeholders())
            .collect();
        unfulfilled.sort_by_key(|&(_, file, span)| (file.0, span.start));
        for (symbol, file, span) in unfulfilled {
            self.diags.push(diagnostic(
                file,
                span,
                "PLACEHOLDER",
                format!("unfulfilled #placeholder `{symbol}`"),
            ));
        }
    }
    pub(crate) fn take_diagnostics(&mut self) -> Vec<Diag> {
        std::mem::take(&mut self.diags)
    }

    pub(crate) fn observe_checks(&mut self, kind: crate::checks::AutomaticCheck) {
        self.observer = Some((kind, SourceIntercept {
            signatures: None,
            specialized_bodies: kind == crate::checks::AutomaticCheck::Stock,
            skip_imports: self.checks.observer_mode_for(true) == crate::checks::CheckMode::Off,
            interest: jai_comptime_protocol::TypecheckedInterest::PROCEDURE_BODIES
                | jai_comptime_protocol::TypecheckedInterest::UNNOTED,
            events: Vec::new(),
        }));
    }

    pub(crate) fn entry_file(&self, path: &Path) -> Option<FileId> {
        self.paths.get(path).copied()
    }

    /// Only the distribution Check can use this filter. Its control-flow
    /// checks inspect immediate branch arms and the condition itself, not
    /// arbitrary defers or bitwise operations nested in the body. Leave the
    /// meaning of flags, formats and suppression notes to the Jai observer.
    fn check_candidate(&self, body: &CheckedBody) -> bool {
        use jai_ir::{ExprView, Operator, StmtView};

        use crate::checks::{Check, CheckMode};
        let Some(fragment) = self.fragments.get(body.fragment.to_u32()) else {
            return true;
        };
        let enabled = |check| self.checks.mode(check, false) != CheckMode::Off;
        let defer = enabled(Check::ImmediateDefer);
        let mask = enabled(Check::EnumFlagsZeroMask);
        let intersection = |id| {
            let ExprView::Binary {
                op: Operator::Ampersand,
                lhs,
                rhs,
            } = fragment.expr(id)
            else {
                return false;
            };
            // Neither two ordinary integers nor a nonzero constant mask
            // can be an enum-flags zero test. Preserve unknown values.
            let integer = |id| body.expr_type(id).default_literal_type().is_integer();
            let possible_mask = |id| {
                matches!(
                    fragment.expr(id),
                    ExprView::Literal { .. } | ExprView::Member { .. }
                ) && body
                    .values
                    .last_for(id)
                    .and_then(|&v| self.pool.const_view(v).integer_word())
                    .is_none_or(|(_, bits)| bits == 0)
            };
            !(integer(lhs) && integer(rhs)) && (possible_mask(lhs) || possible_mask(rhs))
        };
        let deferred = |id| matches!(fragment.stmt(id), StmtView::Defer { .. });
        if (defer || mask)
            && fragment.stmt_ids().any(|id| match fragment.stmt(id) {
                StmtView::If(branch) => {
                    (defer && (branch.yes.is_some_and(deferred) || branch.no.is_some_and(deferred)))
                        || (mask && branch.condition.is_some_and(intersection))
                },
                StmtView::While { condition, .. } => mask && condition.is_some_and(intersection),
                _ => false,
            })
        {
            return true;
        }
        // Both `ifx` and expression-position `if` reach Check as IF nodes.
        if mask
            && fragment.expr_ids().any(|id| {
                matches!(fragment.expr(id), ExprView::If(branch)
                if branch.phase == jai_ir::EvalPhase::Runtime && intersection(branch.condition))
            })
        {
            return true;
        }
        enabled(Check::FormatString)
            && body.calls.iter().any(|(expr, call)| {
                let signature = self.pool.proc_sig(call.signature);
                signature.varargs != jai_intern::Varargs::None
                    && self.print_like_provider(call)
                    && !self.plain_format_matches(body, fragment, *expr, call, signature)
            })
    }

    /// Prove the common positional case only. The last parameter before
    /// the pack is the format; trailing optional parameters (e.g. print's
    /// to_standard_error) consume no positional arguments. Never speculate
    /// about default formats, reordered arguments, spreads or overrides.
    fn plain_format_matches(
        &self,
        body: &CheckedBody,
        fragment: &Fragment,
        expr: jai_ir::LocalExprId,
        call: &jai_check::ResolvedCall,
        signature: &jai_intern::ProcSig,
    ) -> bool {
        use jai_intern::ConstView;
        use jai_ir::ExprView;
        let Some(pack) = signature.pack_index() else {
            return false;
        };
        let ExprView::Call { args, .. } = fragment.expr(expr) else {
            return false;
        };
        let Some(given) = call.args.len().checked_sub(signature.params.len()) else {
            return false;
        };
        if pack == 0
            || signature.params[pack - 1] != TypeId::STRING
            || signature.params[..pack - 1].contains(&TypeId::STRING)
            || fragment.list(args).len() != pack + given
            || fragment.list(args).any(|arg| {
                arg.name.is_some()
                    || arg.spread
                    || arg.after_context_separator
                    || matches!(fragment.expr(arg.value), ExprView::Uninitialized)
            })
        {
            return false;
        }
        let jai_check::ArgSource::Actual(format) = call.args[pack - 1].source else {
            return false;
        };
        if !matches!(fragment.expr(format), ExprView::Literal { .. }) {
            return false;
        }
        let Some(&value) = body.values.last_for(format) else {
            return false;
        };
        let bytes = match self.pool.const_view(value) {
            ConstView::String(sym) => sym.as_str().as_bytes(),
            ConstView::Bytes(bytes) => bytes,
            _ => return false,
        };
        // Every unescaped, unnumbered percent consumes exactly one actual.
        // Anything else, including a mismatch, goes to Check in Jai.
        !bytes
            .windows(2)
            .any(|pair| matches!(pair, b"\\%" | [b'%', b'0'..=b'9']))
            && bytes.iter().filter(|&&b| b == b'%').count() == given
    }

    /// Replacements define their own subscription. Hand them control before
    /// the first checking wave instead of recording a stock body batch.
    pub(crate) fn take_live_check(&mut self) -> bool {
        self.observer
            .take_if(|(kind, _)| *kind == crate::checks::AutomaticCheck::Replacement)
            .is_some()
    }

    pub(crate) fn take_check_events(
        &mut self,
    ) -> Option<(crate::checks::AutomaticCheck, Vec<crate::CompilerMessage>)> {
        let (kind, mut subscription) = self.observer.take()?;
        // Live subscribers observed each version as it was published. The
        // deferred checker observes only the program selected for delivery.
        if !self.revised_bodies.is_empty() {
            subscription.events.retain(|event| match event {
                crate::CompilerMessage::Typechecked {
                    facet: key @ FacetKey::Body(proc, _),
                    ..
                } => self.proc_facet(*proc) == *key,
                _ => true,
            });
        }
        self.guest_code.stock_batch =
            kind == crate::checks::AutomaticCheck::Stock && !subscription.events.is_empty();
        Some((kind, subscription.events))
    }

    /// Rebind every span to the original snapshot, including its generated
    /// source chain. Observer failures use the strongest requested mode;
    /// an unsupported body omitted by a batch issues no diagnostic.
    pub(crate) fn accept_check_reports(&mut self, checked: &crate::CheckResult) {
        use jai_core::DiagSeverity;
        self.guest_code.stock_batch = false;
        let required = self.checks.observer_mode() == crate::checks::CheckMode::Error;
        let diagnostics = checked
            .diagnostics()
            .iter()
            .cloned()
            .filter_map(|mut diagnostic| {
                if diagnostic.code != "COMPILER_REPORT" {
                    if diagnostic.severity != DiagSeverity::Error {
                        return None;
                    }
                    if !required {
                        diagnostic.severity = DiagSeverity::Warning;
                    }
                    diagnostic.message = format!("automatic Check failed: {}", diagnostic.message);
                }
                Some(diagnostic)
            });
        self.retain_foreign_diagnostics(diagnostics, |file| checked.source_text(file));
    }

    /// Add reports from another workspace, with locations rebound to the
    /// same source snapshots in this workspace's diagnostic namespace.
    pub(crate) fn retain_foreign_diagnostics<'a>(
        &mut self,
        diagnostics: impl IntoIterator<Item = Diag>,
        source_text: impl Fn(FileId) -> &'a SourceText,
    ) {
        let mut files = Map::default();
        for mut diagnostic in diagnostics {
            for (file, _) in diagnostic.location.iter_mut().chain(
                diagnostic
                    .notes
                    .iter_mut()
                    .filter_map(|note| note.location.as_mut()),
            ) {
                *file = *files.entry(*file).or_insert_with(|| {
                    let source = source_text(*file);
                    let index = self
                        .sources
                        .iter()
                        .position(|s| s.same_snapshot(source))
                        .unwrap_or_else(|| self.retain_report_source(source.clone()));
                    FileId(u32::try_from(index).expect("source ID overflow"))
                });
            }
            self.diags.push(diagnostic);
        }
    }

    pub(crate) fn issued_source(&self, def: DefId, load: Option<FileId>) -> (FileId, &SourceText) {
        let file = load.unwrap_or_else(|| self.files[self.defs[def].file].file);
        (file, &self.sources[file.0 as usize].text)
    }

    /// Keep diagnostic bytes and the original generated-source chain without
    /// admitting a path, module, or declarations in the reporting workspace.
    pub(crate) fn report_location(
        &mut self,
        location: &jai_engine::WorkspaceMessageLocation,
        issued: Option<SourceText>,
    ) -> Result<(FileId, TextRange), SessionError> {
        let invalid = || {
            SessionError::Entry("compiler_report needs a location in the requesting workspace or an issued node from its active intercept".into())
        };
        let local = self.sources.iter().position(|source| {
            !matches!(source.owner, FileOwner::Reported(_))
                && source.path.as_os_str().as_encoded_bytes() == location.fully_pathed_filename
        });
        let index = match (local, issued) {
            (Some(index), Some(text)) if !self.sources[index].same_snapshot(&text) => {
                return Err(SessionError::Entry(
                    "ambiguous compiler_report location across workspaces".into(),
                ));
            },
            (Some(index), _) => index,
            (None, Some(text)) => self.retain_report_source(text),
            (None, None) => return Err(invalid()),
        };
        let range = self.sources[index]
            .report_range(location)
            .ok_or_else(invalid)?;
        Ok((FileId(u32::try_from(index).map_err(|_| invalid())?), range))
    }

    fn retain_report_source(&mut self, mut text: SourceText) -> usize {
        if let Some(index) = self.sources.iter().position(|source| {
            matches!(source.owner, FileOwner::Reported(_)) && source.same_snapshot(&text)
        }) {
            return index;
        }
        text.owner = FileOwner::Reported(match text.owner {
            FileOwner::One(instance) => Some(instance),
            _ => None,
        });
        self.sources.push(Source::new(text));
        self.sources.len() - 1
    }

    pub(crate) fn source_texts(&self) -> Vec<SourceText> {
        self.sources
            .iter()
            .map(|source| source.text.clone())
            .collect()
    }
    pub(crate) fn target_spec(&self) -> TargetSpec {
        self.target
    }
    pub(crate) fn checked_type_info_abi(&self) -> Option<TypeId> {
        let nominal = self.abi_nominal(AbiType::TypeInfo)?;
        self.aggregate_shape(nominal).ok()?;
        Some(self.pool.nominal(nominal).ty)
    }

    /// The stock descriptor layouts belong to the observed workspace, not
    /// to the metaprogram that will receive the view.
    fn reflection_abi_demands(&self) -> impl Iterator<Item = FacetKey> + '_ {
        native_demands::reflection_descriptors()
            .chain(["Any_Struct", "Allocator", "Context"])
            .filter_map(|name| match self.preload_descriptor(name) {
                Ok(Some(nominal)) => Some(FacetKey::AggregateShape(nominal)),
                Ok(None) => None,
                Err(owner) => Some(owner),
            })
    }

    pub(crate) fn reflection_abi_prerequisites(&self) -> Vec<FacetKey> {
        native_demands::NativeDemands::reflection_abi_prerequisites(self)
    }

    /// All CTFE entry points, including guest observations, use the same
    /// descriptor issuer. Lowering borrows facts from the rest of the world.
    pub(crate) fn prepare_ctfe<T>(
        &mut self,
        lower: impl FnOnce(&LowerInputs<'_>, &mut jai_lower_jir::DescriptorPublisher) -> T,
    ) -> T {
        let mut publisher = std::mem::take(&mut self.descriptor_publisher);
        let result = lower(&self.lower_inputs(), &mut publisher);
        self.descriptor_publisher = publisher;
        result
    }

    pub(crate) fn lower_inputs(&self) -> LowerInputs<'_> {
        LowerInputs {
            pool: &self.pool,
            facts: self,
            target: self.target,
            execution_owner: self.owner,
        }
    }

    fn new_scope(&mut self, parent: Option<ScopeId>, kind: ScopeKind) -> ScopeId {
        let id = ScopeId::from_u32(u32::try_from(self.scopes.len()).expect("scope overflow"));
        self.scopes.push(Scope::new(id, parent, kind))
    }

    fn new_module(&mut self, preload: bool) -> ModuleInstanceId {
        let exports = if preload {
            PRELOAD
        } else {
            self.new_scope(Some(PRELOAD), ScopeKind::ModuleExport)
        };
        self.module_with_exports(exports, ModuleOrigin::Authored)
    }

    fn module_with_exports(&mut self, exports: ScopeId, origin: ModuleOrigin) -> ModuleInstanceId {
        let module =
            ModuleInstanceId::from_u32(u32::try_from(self.modules.len()).expect("module overflow"));
        let private = self.new_scope(Some(exports), ScopeKind::ModulePrivate(module));
        self.watch_new_module_pokes(private);
        self.modules.push(Module {
            import: None,
            exports,
            private,
            host_imports: None,
            arguments: Map::default(),
            origin,
        })
    }

    fn owning_module(&self, mut module: ModuleInstanceId) -> ModuleInstanceId {
        while let ModuleOrigin::Local(issuer) = self.modules[module].origin {
            module = self.files[issuer].module;
        }
        module
    }

    fn is_program_file(&self, file: ScopeFileId) -> bool {
        self.owning_module(self.files[file].module) == PROGRAM
    }

    fn load_issuer(&self, file: ScopeFileId) -> ScopeFileId {
        match self.source(file).basis {
            SourceBasis::Insertion { issuer, .. } => issuer,
            _ => file,
        }
    }

    fn load_destination(&self, mutation: Mutation) -> ModuleInstanceId {
        match self.scopes[mutation.scope].kind {
            ScopeKind::ModulePrivate(module) => module,
            _ => self.files[mutation.file].module,
        }
    }

    fn source(&self, unit: ScopeFileId) -> &Source {
        &self.sources[self.files[unit].file.0 as usize]
    }
    fn owner(&self, fragment: FragmentId) -> ScopeFileId {
        self.fragment_owners[fragment]
    }
    fn reserve_fragment(&mut self, file: ScopeFileId) -> FragmentId {
        self.fragment_owners.push(file)
    }

    fn fragment(
        &self,
        id: FragmentId,
        lower: impl FnOnce() -> Option<Fragment>,
    ) -> Option<&Fragment> {
        // A body can need its template or declaration, never the reverse.
        // Publish the immutable syntax once even if sibling facets race.
        self.fragments
            .get_or_try_init(id.to_u32(), || lower().map(Box::new).ok_or(()))
            .ok()
            .map(Box::as_ref)
    }

    /// The source declaration behind a named body, including a specialization.
    /// Unlike `procedure_declaration`, this does not imply the original signature.
    fn authored_definition(&self, origin: ProcOrigin) -> Option<DefId> {
        self.procedure_key(origin, HeaderKey::Instance)
            .map(|(def, _)| def)
    }

    fn issue_procedure(&mut self, procedure: Procedure) -> ProcId {
        let proc = self.procs.push(procedure);
        assert_eq!(self.active_body_rev.push(0), proc);
        proc
    }

    fn revision_fragment(&self, proc: ProcId, revision: u16) -> Option<FragmentId> {
        if revision == 0 {
            return Some(self.procs.get(proc)?.body);
        }
        self.revised_bodies.get(&(proc, revision)).copied()
    }

    /// Select a pre-admitted fragment at a wave boundary. Previous facts and
    /// parked drafts retain their exact producer key. The caller demands the
    /// new body after installation.
    pub(crate) fn install_body_revision(&mut self, proc: ProcId, fragment: FragmentId) -> u16 {
        assert!(
            self.fragments.get(fragment.to_u32()).is_some(),
            "edit fragment must be admitted"
        );
        self.ctfe_batch = None;
        let revision = self.active_body_rev[proc]
            .checked_add(1)
            .expect("body revision overflow");
        let procedure = self.procs[proc];
        self.register(
            procedure.file,
            procedure.span,
            FacetKey::Body(proc, revision),
            Lane::Pure,
            4,
            proc.to_u32(),
        );
        assert!(
            self.revised_bodies
                .insert((proc, revision), fragment)
                .is_none()
        );
        self.active_body_rev[proc] = revision;
        revision
    }

    fn register(
        &mut self,
        file: ScopeFileId,
        span: TextRange,
        key: FacetKey,
        lane: Lane,
        rank: u8,
        discriminator: u32,
    ) {
        let priority = CausalPriorityKey {
            causal_birth: self.causal_birth,
            file_admission: file.to_u32(),
            byte_offset: span.start,
            facet_rank: rank,
            body_rev: match key {
                FacetKey::Body(_, rev) | FacetKey::BodyCheck(_, rev) => rev,
                _ => 0,
            },
            inst_rank: discriminator,
        };
        self.facets.register(Task {
            key,
            priority,
            file: self.files[file].file,
            span,
            lane,
        });
    }

    fn ready<'a, T>(&'a self, key: FacetKey, pick: impl FnOnce(&'a Value) -> Option<T>) -> Fact<T> {
        match self.facets.get(key) {
            Some(FacetSlot::Ready(value)) => Ok(pick(value).expect("facet payload kind")),
            Some(FacetSlot::InferenceInput(owner, name)) => {
                Err(WaitTarget::InferenceInput(*owner, *name))
            },
            _ => Err(key.into()),
        }
    }

    // Signature-only queries have a reader. A declaration or executable
    // body can also be a required root: only relay those nested in this
    // particular default, and never an arbitrary executable procedure.
    fn probe_reader(&self, key: FacetKey, owner: ScopeId) -> bool {
        let scope = match key {
            FacetKey::CodeType(_) | FacetKey::BodyCheck(..) => return true,
            FacetKey::Header(HeaderKey::Decl(def))
            | FacetKey::ComptimeEval(EvalKey::SignatureType(TemplateDefaultKey {
                decl: def,
                ..
            })) => self.defs[def].scope,
            FacetKey::Header(HeaderKey::Instance(id) | HeaderKey::ArrowInputs(id)) => {
                self.defs[self.instances[id].def].scope
            },
            FacetKey::Body(proc, _)
                if let ProcOrigin::Run(eval) = self.procs[proc].origin
                    && matches!(self.evaluations[eval].source, EvalSource::Local { .. }) =>
            {
                // An insertion can reach its default through syntax hygiene,
                // not scope parents. Its local run inherits the exact stage
                // of the probe that admitted it.
                if self.generic_scopes.detached_default(self.procs[proc].body) == Some(owner) {
                    return true;
                }
                self.evaluations[eval].scope
            },
            _ => return false,
        };
        std::iter::successors(Some(scope), |&id| self.scopes[id].parent).any(|id| id == owner)
    }

    fn terminal(&self, target: WaitTarget) -> Option<&FacetSlot<Value>> {
        let WaitTarget::Facet(key) = target else {
            return None;
        };
        self.facets.get(key)
    }

    fn failed(&self, target: WaitTarget) -> Option<DiagId> {
        match self.terminal(target) {
            Some(FacetSlot::Failed(id)) => Some(*id),
            _ => None,
        }
    }

    fn wait(&self, target: WaitTarget, span: TextRange) -> Report {
        // An evaluation can ask for its executable body directly. Never
        // re-park it on a completed body or authorize execution without one.
        match self.terminal(target) {
            Some(FacetSlot::Failed(id)) => Outcome::Failed(*id),
            Some(FacetSlot::InferenceInput(owner, name)) => {
                Outcome::Blocked(WaitTarget::InferenceInput(*owner, *name), span)
            },
            _ => Outcome::Blocked(target, span),
        }
        .into()
    }

    fn unsupported(&self, task: Task, text: impl Into<String>) -> Report {
        Outcome::error(diagnostic(
            task.file,
            task.span,
            "CLEAN_UNSUPPORTED",
            text.into(),
        ))
        .into()
    }

    fn declaration_fragment(&self, def: DefId) -> Option<&Fragment> {
        let decl = self.defs[def];
        self.fragment(decl.header, || {
            if let Some(authored) = decl.authored {
                return self
                    .source(decl.file)
                    .outline_ir()
                    .lower_declaration(authored);
            }
            match self.declaration_sources.get(&def)?.source {
                DeclarationSource::Fragment(id, decl) => self
                    .fragments
                    .get(id.to_u32())?
                    .subfragment(jai_ir::FragmentRoot::Declaration(decl)),
                DeclarationSource::Outline(syntax) => self
                    .source(decl.file)
                    .outline_ir()
                    .lower_declaration_at(syntax),
            }
        })
    }

    fn program_scopes(&self) -> impl Iterator<Item = ScopeId> {
        // Build options may change after source admission. Consult only the
        // program's own active declarations, including file-private ones.
        let module = &self.modules[PROGRAM];
        let files = self
            .units
            .values()
            .map(|&unit| self.files[unit])
            .filter(|file| file.module == PROGRAM)
            .map(|file| file.scope);
        [module.exports, module.private].into_iter().chain(files)
    }

    /// Suggest only a unique, checked, hosted procedure. Do not demand any
    /// new headers to improve a diagnostic, or suggest an imported name.
    #[cold]
    pub(crate) fn missing_entry_hint(&self, request: EntryRequest, message: &str) -> Option<Diag> {
        if request.startup != RuntimeStartupIntent::Hosted || request.name != SymId::MAIN {
            return None;
        }
        let mut candidates = self
            .program_scopes()
            .flat_map(|scope| self.scopes[scope].direct_declarations())
            .filter(|(name, def)| {
                name.as_str().eq_ignore_ascii_case("main") && self.defs[*def].proc.is_some()
            });
        let (name, def) = candidates.next()?;
        if candidates.next().is_some() {
            return None;
        }
        let Header::Procedure(header) = self.header(HeaderKey::Decl(def)).ok()? else {
            return None;
        };
        if header.generic
            || header.foreign().is_some()
            || header.policy.is_no_call()
            || header.variadic.is_some()
        {
            return None;
        }
        let sig = self.pool.proc_sig(header.signature);
        if !sig.params.is_empty() || !matches!(sig.returns.as_slice(), [] | [TypeId::S32]) {
            return None;
        }
        let decl = self.defs[def];
        let file = self.files[decl.file].file;
        let root = self.source(decl.file).ir.as_ref()?.fragments().root();
        let token = root.token_spans(decl.span).next()?;
        if token.start != decl.span.start {
            return None;
        }
        let name_span = root.name_spans(token, name, Some(0)).next()?;
        let mut diag = diagnostic(file, name_span, "JAI_CHECK", message.into());
        diag.notes.push(jai_core::DiagNote::help(format!(
            "rename `{name}` to `main`"
        )));
        Some(diag)
    }

    pub(crate) fn program_entry(&self, name: SymId) -> Result<Option<FacetKey>, SessionError> {
        if let Some(proc) = self.explicit_entry {
            return Ok(Some(self.proc_facet(proc)));
        }
        let mut candidates = self
            .program_scopes()
            .flat_map(|scope| self.scopes[scope].direct_declarations_named(name))
            .filter_map(|&def| self.defs[def].proc);
        let first = candidates.next();
        if candidates.next().is_some() {
            return Err(SessionError::Entry(format!(
                "multiple active program procedures named {name}"
            )));
        }
        Ok(first.map(|proc| self.proc_facet(proc)))
    }

    pub(crate) fn has_program_run(&self) -> bool {
        self.evaluations
            .iter()
            .any(|site| self.is_program_file(self.procs[site.proc].file))
    }

    pub(crate) fn metadata_owner(&self) -> MetadataOwnerId {
        self.owner
    }

    pub(crate) fn checked_procedure(&self, name: SymId) -> Option<FacetKey> {
        use jai_check::{LookupAnswer, LookupKind, LookupRequest, LookupSite, lookup};
        let request = LookupRequest {
            site: LookupSite {
                scope: self.modules[PROGRAM].private,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            },
            backticks: 0,
            symbol: name,
            kind: LookupKind::Single,
            type_query: false,
            span: TextRange::new(0, 0),
            consumer: FacetKey::ModuleInstance(PROGRAM),
        };
        let LookupAnswer::Single(hit) = lookup(self, request, &mut Vec::new()).ok()? else {
            return None;
        };
        let decl = self.defs[hit.def];
        if self.files[decl.file].module != PROGRAM {
            return None;
        }
        let key = self.proc_facet(decl.proc?);
        LowerFacts::body(self, key)?;
        Some(key)
    }

    pub(crate) fn capture_authored_body(&self, key: FacetKey) -> Option<(ScopeFileId, Fragment)> {
        let FacetKey::Body(proc, 0) = key else {
            return None;
        };
        let procedure = self.procs[proc];
        let ProcOrigin::Declaration(_) = procedure.origin else {
            return None;
        };
        LowerFacts::body(self, key)?;
        let body = self.fragments.get(procedure.body.to_u32())?;
        Some((procedure.file, body.subfragment(body.root())?))
    }

    pub(crate) fn apply_body_edit(
        &mut self,
        expected: FacetKey,
        donor: ScopeFileId,
        fragment: Fragment,
    ) -> Result<(u16, FacetKey), SessionError> {
        let FacetKey::Body(proc, revision) = expected else {
            unreachable!("issued body handle")
        };
        if self.proc_facet(proc) != expected {
            return Err(SessionError::Entry(
                "the procedure body was already revised".into(),
            ));
        }
        if revision == u16::MAX {
            return Err(SessionError::Entry(
                "procedure body revision limit exceeded".into(),
            ));
        }
        let previous = self
            .revision_fragment(proc, revision)
            .expect("active body revision");
        let syntax = fragment.context();
        let edit = fragment.instantiated(
            jai_ir::FragmentOrigin::BodyRevision {
                previous,
                site: NodeRef {
                    fragment: previous,
                    index: 0,
                },
            },
            syntax,
        );
        let id = self.reserve_fragment(donor);
        assert!(self.fragments.insert(id.to_u32(), Box::new(edit)).is_ok());
        let revision = self.install_body_revision(proc, id);
        Ok((revision, self.proc_facet(proc)))
    }

    fn is_runtime_support(&self, decl: Decl) -> bool {
        decl.authored
            .and_then(|id| {
                self.source(decl.file)
                    .outline_ir()
                    .outline()
                    .declaration(id)
            })
            .is_some_and(|decl| decl.runtime_support)
    }

    /// A generic, expansion or foreign declaration has finished checking but
    /// supplied no native body. Look up its role only on failed selection;
    /// unrelated lazy declarations and outstanding demands are not errors here.
    pub(crate) fn unimplemented_check_hook(
        &self,
        plan: &jai_lower_jir::NativePlan,
        key: FacetKey,
    ) -> Option<jai_semantic_model::CheckHook> {
        if !matches!(self.facets.get(key), Some(FacetSlot::Ready(Value::Unit))) {
            return None;
        }
        plan.check_hooks
            .iter()
            .find_map(|&(hook, body)| (body == key).then_some(hook))
            .or_else(|| {
                plan.exports
                    .iter()
                    .filter(|export| export.body == key)
                    .find_map(|export| jai_semantic_model::CheckHook::from_symbol(&export.symbol))
            })
    }

    pub(crate) fn native_roots(
        &self,
        entry: Option<(EntryRequest, FacetKey)>,
    ) -> Result<(StartupPlan, jai_lower_jir::NativePlan), SessionError> {
        let mut plan = jai_lower_jir::NativePlan {
            globals: self
                .no_reset_globals
                .iter()
                .filter_map(|&def| {
                    self.global(def)
                        .filter(|global| {
                            !matches!(
                                global.initializer,
                                jai_lower_jir::GlobalInitializer::External { .. }
                            )
                        })
                        .cloned()
                })
                .collect(),
            ..Default::default()
        };
        let mut exports = self.exports.iter().collect::<Vec<_>>();
        exports.sort_unstable_by_key(|&(symbol, _)| symbol);
        for (symbol, &target) in exports {
            match target {
                ExportTarget::Procedure(proc) => {
                    plan.exports.push(jai_lower_jir::ProcedureExport {
                        body: self.proc_facet(proc),
                        symbol: symbol.clone(),
                    })
                },
                ExportTarget::Global(def) => {
                    let global = self.global(def).expect("exported storage was checked");
                    if !global.no_reset {
                        plan.globals.push(global.clone());
                    }
                    plan.global_exports.push(jai_jir::NativeGlobalExport {
                        storage_symbol: global.symbol.clone(),
                        exported_symbol: symbol.clone(),
                    });
                },
            }
        }
        // Backend-generated checks have no source edge. Select marked bodies
        // only in the active runtime, including for artifacts without an entry.
        // A public override claims the ABI symbol, not the source declaration:
        // ordinary calls to the original still use its own private body name.
        if let Some(runtime) = self.runtime {
            let scope = &self.scopes[self.modules[runtime].exports];
            for &hook in jai_semantic_model::CheckHook::ALL {
                let symbol = hook.symbol();
                if self.exports.contains_key(symbol) {
                    continue;
                }
                let mut providers = scope
                    .direct_declarations_named(SymId::intern(symbol))
                    .iter()
                    .filter_map(|&def| {
                        let decl = self.defs[def];
                        self.is_runtime_support(decl).then_some(decl.proc).flatten()
                    });
                if let Some(proc) = providers.next() {
                    if providers.next().is_some() {
                        return Err(SessionError::Entry(format!(
                            "multiple runtime check providers for `{symbol}`"
                        )));
                    }
                    plan.check_hooks.push((hook, self.proc_facet(proc)));
                }
            }
        }
        let Some((EntryRequest { name, startup }, user)) = entry else {
            return Ok((StartupPlan::NoEntry, plan));
        };
        plan.entry = Some(user);
        let startup = if startup == RuntimeStartupIntent::Direct {
            // A raw -e selects the public spelling rather than the lowerer's
            // private body name. Keep the two bound to the same revision.
            match self.exports.get(name.as_str()) {
                Some(&ExportTarget::Procedure(proc)) if self.proc_facet(proc) == user => {},
                Some(_) => {
                    return Err(SessionError::Entry(format!(
                        "direct entry `{name}` is exported by another declaration"
                    )));
                },
                None => plan.exports.push(jai_lower_jir::ProcedureExport {
                    body: user,
                    symbol: name.as_str().to_owned(),
                }),
            }
            StartupPlan::Direct
        } else if let Some(main) = plan.exports.iter().find(|e| e.symbol == "main") {
            if main.body != user {
                return Err(SessionError::Entry(
                    "another procedure exports `main`; the selected hosted entry must own that export".into(),
                ));
            }
            StartupPlan::AuthoredC
        } else if let Some(runtime) = self.runtime_entry {
            // An explicit procedure changes the callee, not the startup ABI.
            let runtime = self.proc_facet(runtime);
            plan.entry = Some(runtime);
            plan.runtime_main = Some(user);
            plan.exports.push(jai_lower_jir::ProcedureExport {
                body: runtime,
                symbol: "main".into(),
            });
            StartupPlan::RuntimeSupport
        } else if self
            .runtime_definitions
            .value(RuntimeDefinition::SystemEntryPoint)
            == jai_semantic_model::RuntimeDefinitionValue::Flag(true)
        {
            StartupPlan::MissingRuntime
        } else {
            StartupPlan::Direct
        };
        Ok((startup, plan))
    }

    fn body_order(&self, file: ScopeFileId, start: u32, instance: u32) -> BodyOrder {
        BodyOrder {
            file: self.files[file].file,
            start,
            instance,
        }
    }

    fn provider(
        &self,
        file: ScopeFileId,
        span: TextRange,
        declaration: u32,
    ) -> ExecutableProviderDeclaration {
        let unit = self.files[file];
        let mut fingerprint = unit.instance.as_bytes();
        for (byte, discriminator) in fingerprint.iter_mut().zip(
            span.start
                .to_le_bytes()
                .into_iter()
                .chain(span.end.to_le_bytes())
                .chain(declaration.to_le_bytes()),
        ) {
            *byte ^= discriminator;
        }
        ExecutableProviderDeclaration {
            source: ExecutableSourceIdentity {
                owner: InstanceSourceOwner {
                    unit: UnitId(file.to_u32()),
                    instance: unit.instance,
                }
                .into(),
                revision: SourceRevision(0),
            },
            declaration_slot: declaration,
            declaration_fingerprint: fingerprint,
        }
    }

    fn descriptor(&self, name: &str) -> Option<NominalId> {
        self.preload_descriptor(name).ok().flatten()
    }

    fn abi_nominal(&self, role: AbiType) -> Option<NominalId> {
        match role {
            AbiType::AnyStruct => self.abi.any,
            AbiType::Context => self.abi.context,
            AbiType::ContextBase => self.abi.context_base,
            AbiType::TypeInfo => self.abi.type_info,
            AbiType::Descriptor(name) if COMPILER_MESSAGE_RECORDS.contains(&name) => {
                self.compiler_records.get(&SymId::intern(name)).copied()
            },
            AbiType::Descriptor(name) => self.descriptor(name),
            AbiType::CallerLocation => self.descriptor("Source_Code_Location"),
        }
    }
}

impl Workspace {
    fn admit_local_variant(&mut self, request: jai_check::LocalVariant) -> Result<(), String> {
        if self.local_variants.contains_key(&request) {
            return Ok(());
        }
        let origin = self
            .fragments
            .get(request.site.fragment.to_u32())
            .and_then(|fragment| {
                fragment.subfragment(jai_ir::FragmentRoot::Declaration(request.site.decl))
            })
            .ok_or("local type alias source is not published")?;
        let nominal = self.pool.register_variant(
            jai_intern::NominalDecl {
                kind: jai_intern::NominalKind::DistinctAlias,
                name: request.name,
                file: origin.file(),
                range: origin.span(),
                parent: None,
                template: None,
            },
            request.underlying,
            request.flags,
        );
        // The defining module instance, not the underlying type's module,
        // supplies variant operators, including through a qualified import.
        let module = self.files[self.owner(request.site.fragment)].module;
        self.variant_modules.insert(nominal, module);
        self.local_variants
            .insert(request, self.pool.nominal(nominal).ty);
        Ok(())
    }
}

impl Workspace {
    fn module_request(
        &self,
        mutation: Mutation,
    ) -> Result<&jai_ir::ModuleDirectiveSite, &'static str> {
        let Some(local) = mutation.local_import else {
            return self
                .source(mutation.file)
                .module_site(mutation.root.token)
                .ok_or("module directive has no parser-owned request");
        };
        let fragment = self
            .fragments
            .get(mutation.fragment.to_u32())
            .ok_or("missing local import fragment")?;
        match &fragment.directive(local.site().id).payload {
            jai_ir::DirectivePayload::Module(site) => Ok(site),
            _ => Err("local import needs a parser-owned module request"),
        }
    }

    // Use the registered mutation's identity, the same key used to validate
    // this candidate against settled imports when rendering the diagnostic.
    fn registered_import_alias(&self, id: MutatorId) -> Option<jai_check::ImportAlias<'_>> {
        let mutation = self.mutations[id];
        if mutation.root.kind != jai_ir::MandatoryKind::Import {
            return None;
        }
        let site = self.module_request(mutation).ok()?;
        let module_name = match site.operand.as_ref().ok()?.as_ref()? {
            jai_ir::ModuleDirectiveOperand::Path(path)
                if path.kind == jai_ir::ModulePathKind::Named =>
            {
                Some(path.value.as_str())
            },
            _ => None,
        };
        Some(jai_check::ImportAlias {
            module_name,
            location: (self.files[mutation.file].file, mutation.root.span),
        })
    }

    // The exact expansion source determines whether the pack is read-only.
    // Keep the separate runtime provider check for lazy argument evaluation:
    // a file import can precede a named Basic import of the same file.
    fn basic_assertion_source(&self, proc: ProcId) -> Option<DefId> {
        let ProcOrigin::Declaration(def) = self.procs.get(proc)?.origin else {
            return None;
        };
        let decl = self.defs[def];
        (decl.name.as_str() == "assert" && self.source(decl.file).stock_basic).then_some(def)
    }
}

impl Workspace {
    fn consumer_local_run(&self, consumer: FacetKey) -> Option<jai_check::LocalRun> {
        let proc = consumer.enclosing_procedure()?;
        let ProcOrigin::Run(eval) = self.procs[proc].origin else {
            return None;
        };
        let EvalSource::Local { request, .. } = self.evaluations[eval].source else {
            return None;
        };
        Some(request)
    }
}

impl CheckWorld for Workspace {
    fn is_stock_assertion(&self, proc: ProcId) -> bool {
        self.basic_assertion_source(proc).is_some_and(|def| {
            matches!(
                self.runtime_service_source(def),
                Some((jai_semantic_model::CompilerRuntimeModule::Basic, _))
            )
        })
    }
    fn argument_conversion_policy(&self) -> jai_base::ArgumentConversionPolicy {
        // A standalone SessionRunner has no guest workspace or overrides.
        self.argument_conversion_policy.unwrap_or_default()
    }
    fn intercepting_source(&self) -> bool {
        self.intercept.is_some()
    }
    fn source_location(
        &self,
        file: FileId,
        offset: u32,
    ) -> Option<(&Path, jai_base::LinePosition)> {
        let source = self.sources.get(file.0 as usize)?;
        Some((&source.path, source.lines().position(offset)))
    }
    fn code_location(&self, code: jai_check::CodeId) -> Option<(&[u8], jai_base::LinePosition)> {
        self.retained_code_location(code)
    }
    fn pool(&self) -> &InternPool {
        &self.pool
    }
    fn target(&self) -> TargetLayoutSpec {
        self.pool.target()
    }
    fn scope(&self, id: ScopeId) -> &Scope {
        &self.scopes[id]
    }
    fn using_edge(&self, id: UsingEdgeId) -> &UsingEdge {
        &self.usings[id].edge
    }
    fn resolve_using(&self, id: UsingEdgeId) -> Fact<&ResolvedUsing> {
        Ok(&self.usings[id].resolved)
    }
    fn runtime_libc(
        &self,
        def: DefId,
        request: jai_check::LookupRequest,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Result<Option<DefId>, jai_check::LibraryError> {
        self.runtime_posix_library(def, request, bypasses)
    }
    fn import_alias(&self, def: DefId) -> Option<jai_check::ImportAlias<'_>> {
        self.registered_import_alias(*self.bound_imports.get(&def)?)
    }
    fn local_import_alias(&self, site: jai_ir::DirectiveRef) -> Option<jai_check::ImportAlias<'_>> {
        let AdmittedLocalImport::Import { mutation, .. } = self
            .local_imports
            .get(&jai_check::LocalImport::Named(site))?
        else {
            return None;
        };
        self.registered_import_alias(*mutation)
    }
    fn admitted_module(&self, def: DefId, consumer: FacetKey) -> Fact<Option<ModuleInstanceId>> {
        if let Some(&bootstrap::Binding::Module(module)) = self.bindings.get(&def) {
            return Ok(Some(module));
        }
        // Bound imports are already mandatory roots. A reader running in
        // parallel with their admission must not mistake unfinished work for
        // an unknown receiver. Never schedule a dormant local import here.
        let Some(&mutation) = self.bound_imports.get(&def) else {
            return Ok(None);
        };
        if let Some(&module) = self.import_results.get(&mutation) {
            return Ok(Some(module));
        }
        // If admitting M needs this very reader, we cannot prove that
        // `using M` would be irrelevant. Evaluate its guard instead. Real
        // module reads (including a selected arm) still wait on the import.
        if self.impacts.cyclic_reader(mutation, consumer) {
            return Ok(None);
        }
        Err(FacetKey::ScopeMutator(mutation).into())
    }
    fn struct_members(&self, def: DefId) -> Option<&Fragment> {
        let (_, id) = self.defs[def].nominal?;
        let header = self.declaration_fragment(def)?;
        let jai_ir::FragmentRoot::Declaration(decl) = header.root() else {
            return None;
        };
        let jai_ir::Initializer::Aggregate(aggregate) = header.declaration(decl).initializer else {
            return None;
        };
        let aggregate = header.aggregate(aggregate);
        if aggregate.kind != jai_ir::TypeSyntaxAggregateKind::Struct
            || aggregate.parameters.is_some()
            || aggregate.modify.is_some()
        {
            return None;
        }
        self.aggregate_fragment(def, id)
    }
    fn template_members(&self, def: DefId) -> Option<&Fragment> {
        let (_, fragment) = self.defs[def].nominal?;
        self.aggregate_fragment(def, fragment)
    }
    fn declaration_module(&self, def: DefId) -> Option<ModuleInstanceId> {
        let decl = self.defs.get(def)?;
        decl.authored?;
        Some(self.files[decl.file].module)
    }
    fn module_export_scope(&self, id: ModuleInstanceId) -> Fact<ScopeId> {
        // The program and local file sets have no import entry to publish
        // a ModuleInstance facet. Their export scopes exist at admission;
        // ordinary scope mutators guard names while files are indexed.
        if id == PROGRAM || matches!(self.modules[id].origin, ModuleOrigin::Local(_)) {
            return Ok(self.modules[id].exports);
        }
        self.ready(FacetKey::ModuleInstance(id), |value| {
            if let Value::Module(scope) = value {
                Some(*scope)
            } else {
                None
            }
        })
    }
    fn module_declaration_scope(&self, id: ModuleInstanceId) -> Option<ScopeId> {
        Some(self.modules[id].private)
    }
    fn header(&self, key: HeaderKey) -> Fact<&Header> {
        self.ready(FacetKey::Header(key), |value| {
            if let Value::Header(header) = value {
                Some(header.as_ref())
            } else {
                None
            }
        })
    }
    fn nominal(&self, key: NominalKey) -> Fact<TypeId> {
        self.ready(FacetKey::Nominal(key), |value| {
            if let Value::Nominal(ty) = value {
                Some(*ty)
            } else {
                None
            }
        })
    }
    fn aggregate_members(&self, site: jai_check::StmtRef) -> Fact<()> {
        self.aggregate_names
            .inline_regions
            .contains(&site)
            .then_some(())
            .ok_or(WaitTarget::AggregateMembers(site))
    }
    fn member_order(&self, scope: ScopeId) -> Fact<()> {
        self.await_member_order(scope)
    }
    fn member_selection(&self, site: jai_check::StmtRef) -> Fact<Option<&[jai_check::StmtRef]>> {
        let key = FacetKey::MemberSelection(site);
        if !self.facets.is_registered(key) {
            return Ok(None);
        }
        self.ready(key, |value| match value {
            Value::MemberSelection(SelectedMembers::Storage) => Some(None),
            Value::MemberSelection(selection) => Some(Some(selection.roots())),
            _ => None,
        })
    }
    fn automatic_variant(
        &self,
        owner: NominalId,
        reader: DefId,
        name: SymId,
    ) -> Fact<Option<jai_check::AutomaticVariant>> {
        self.lookup_automatic(owner, reader, name)
    }
    fn classify_member_lookup(
        &self,
        scope: ScopeId,
        name: SymId,
        request: jai_check::LookupRequest,
    ) -> jai_check::MutatorState {
        self.member_lookup(scope, name, request)
    }
    fn aggregate_scope(&self, nominal: NominalId) -> Fact<ScopeId> {
        self.ready_aggregate_scope(nominal)
    }
    fn is_aggregate_declaration(&self, def: DefId) -> bool {
        self.defs[def].nominal.is_some()
    }
    fn is_aggregate_static(&self, def: DefId) -> bool {
        let decl = self.defs[def];
        // Enum variants are projected from the shape with their nominal
        // type, never from their raw initializer declarations.
        self.is_aggregate_declaration(def)
            || (matches!(decl.kind, DeclKind::Const | DeclKind::Proc)
                && matches!(self.scopes[decl.scope].kind, ScopeKind::AggregateMembers(owner)
                    if self.pool.nominal(owner).kind != jai_intern::NominalKind::Enum))
    }
    fn aggregate_member(
        &self,
        nominal: NominalId,
        name: SymId,
        reader: Option<FacetKey>,
    ) -> Fact<Option<AggregateMember>> {
        let authored = self.ready_aggregate_member(nominal, name, reader)?;
        if authored.is_some() || Some(nominal) != self.abi_nominal(AbiType::Context) {
            return Ok(authored);
        }
        let Some(base) = self.abi_nominal(AbiType::ContextBase) else {
            return Err(FacetKey::AggregateShape(nominal).into());
        };
        if let Some(base) = self.ready_aggregate_member(base, name, reader)? {
            return Ok(Some(base));
        }
        let Some(registry) = &self.context else {
            return Ok(None);
        };
        match registry.lookup(name) {
            Ok(Some(jai_check::ContextMember::ExtConstant(def))) => {
                Ok(Some(AggregateMember::Single(def)))
            },
            // A namespace probe for `context.base.service` must let the
            // authored embedding resolve as storage even before sealing.
            Err(WaitTarget::ContextFrontier)
                if self.aggregate_shape(nominal)?.fields.named(name).is_some() =>
            {
                Ok(None)
            },
            Ok(_) => Ok(None),
            Err(wait) => Err(wait),
        }
    }
    fn project_template_member(
        &self,
        def: DefId,
        reader: &mut jai_check::ProjectionReader<'_>,
    ) -> Fact<Result<TypeId, jai_check::rules::generics::SpecializationError>> {
        let Some(fragment) = self.declaration_fragment(def) else {
            return Ok(Err(
                jai_check::rules::generics::SpecializationError::Invalid(
                    "selected template member source is unavailable".into(),
                ),
            ));
        };
        jai_check::body::project_template_member(
            self,
            (fragment, self.defs[def].header, self.defs[def].scope),
            reader,
            def,
        )
    }
    fn has_field_headers(&self, owner: NominalId) -> bool {
        self.aggregate_names.has_field_index(owner)
    }
    fn selected_field_header(
        &self,
        owner: NominalId,
        name: SymId,
    ) -> Option<jai_check::FieldHeader> {
        match self.facets.get(FacetKey::FieldType(owner, name)) {
            Some(FacetSlot::Ready(Value::FieldType(header))) => Some(*header),
            _ => None,
        }
    }
    fn aggregate_field_type(
        &self,
        owner: NominalId,
        consumer: FacetKey,
        name: SymId,
        span: TextRange,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Fact<Option<TypeId>> {
        self.query_field_type(owner, consumer, name, span, bypasses)
    }
    fn member_definition(
        &self,
        scope: ScopeId,
        source: jai_ir::TypedNodeRef<LocalDeclId>,
        target: usize,
        name: SymId,
    ) -> Option<DefId> {
        // Admission order can differ from source order for selections and
        // insertions. Use the same identity as member_rows, not an ordinal
        // within the overload set or a source range shared across instances.
        let source = DeclarationSource::Fragment(source.fragment, source.id);
        self.scopes[scope]
            .direct_declarations_named(name)
            .iter()
            .copied()
            .find(|def| {
                self.declaration_sources.get(def).is_some_and(|binding| {
                    binding.source == source && binding.target as usize == target
                })
            })
    }
    fn member_literal(&self, def: DefId) -> Option<jai_check::MemberLiteral> {
        let decl = &self.defs[def];
        if decl.authored.is_some() || decl.kind != DeclKind::Const {
            return None;
        }
        self.declaration_sources.get(&def)?.literal
    }
    fn aggregate_shape(&self, id: NominalId) -> Fact<&AggregateShape> {
        self.ready(FacetKey::AggregateShape(id), |value| {
            if let Value::Shape(shape) = value {
                Some(shape.as_ref())
            } else {
                None
            }
        })
    }
    fn value(&self, def: DefId) -> Fact<ConstId> {
        self.ready(FacetKey::Value(def), |value| match value {
            Value::Const(constant, _) => Some(*constant),
            Value::Global(plan) => match plan.initializer {
                jai_lower_jir::GlobalInitializer::Constant(id) => Some(id),
                _ => None,
            },
            _ => None,
        })
    }
    fn checked_run(&self, id: EvalId) -> Fact<Option<jai_check::CheckedRun>> {
        self.ready(self.proc_facet(self.evaluations[id].proc), |value| {
            let Value::Body(body) = value else {
                return None;
            };
            let jai_check::BodyResult::Run(run) = body.result else {
                unreachable!("an evaluation must publish its checked signature")
            };
            Some(Some(run))
        })
    }
    fn probe_run(&self, id: EvalId) -> Fact<Option<jai_check::CheckedRun>> {
        let site = &self.evaluations[id];
        if matches!(site.source, EvalSource::Mandatory(_)) {
            // These bodies are independently required at file admission.
            return self.checked_run(id);
        }
        let key = FacetKey::BodyCheck(site.proc, self.active_body_rev[site.proc]);
        self.ready(key, |value| match value {
            Value::BodyCheck(jai_check::BodyResult::Run(run), _) => Some(Some(*run)),
            _ => None,
        })
    }
    fn run_results(&self, site: EvalId) -> Fact<&[jai_check::RunResult]> {
        self.ready(FacetKey::ComptimeEval(EvalKey::Site(site)), |value| {
            if let Value::Run(results) = value {
                Some(results.as_ref())
            } else {
                None
            }
        })
    }
    fn proc_facet(&self, proc: ProcId) -> FacetKey {
        FacetKey::Body(proc, self.active_body_rev[proc])
    }
    fn local_run_kind(&self, consumer: FacetKey) -> Option<jai_check::LocalRunKind> {
        self.consumer_local_run(consumer)
            .map(|request| request.kind)
    }
    fn unavailable_run_parameter(&self, consumer: FacetKey, symbol: SymId) -> bool {
        let Some(request) = self.consumer_local_run(consumer) else {
            return false;
        };
        if !matches!(request.kind, jai_check::LocalRunKind::Ordinary) {
            return false;
        }
        let Some(parent) = self.procs.iter().find(|p| p.body == request.site.fragment) else {
            return false;
        };
        self.procedure_inputs(parent.origin)
            .ok()
            .flatten()
            .is_some_and(|(_, header)| {
                header.params.iter().any(|param| {
                    param.name == symbol && param.binder == jai_check::ParameterBinder::Runtime
                })
            })
    }
    fn local_run(
        &self,
        mut request: jai_check::LocalRun,
        usage: jai_ir::ResultUse,
    ) -> Fact<Option<EvalId>> {
        // The extra scope changes lexical lookup, not the occurrence of
        // the directive. Inline shape checking shares this activation.
        let scope = &self.scopes[request.activation];
        if matches!(scope.kind, ScopeKind::EnumInitializer(..)) {
            request.activation = scope.parent.expect("enum member scope");
        }
        if let Some(resumption::Run::Value(id)) = self.inferred_run(request) {
            return Ok(Some(id));
        }
        // A selected runtime recipe can have a different signature after
        // #modify. Reuse only the sites already admitted by its own probe.
        if let Some(&DefaultOrigin::Evaluated {
            fragment,
            scope: activation,
            ..
        }) = self
            .generic_scopes
            .default_origins
            .get(&request.site.fragment)
            && let Some(id) = self.local_runs.get(jai_check::LocalRun {
                site: jai_ir::DirectiveRef {
                    fragment,
                    ..request.site
                },
                activation,
                ..request
            })
        {
            return Ok(Some(id));
        }
        self.local_runs
            .get(request)
            .map(Some)
            .ok_or(WaitTarget::LocalRun(request, usage))
    }
    fn local_variant(&self, request: jai_check::LocalVariant) -> Fact<Option<TypeId>> {
        self.local_variants
            .get(&request)
            .copied()
            .map(Some)
            .ok_or(WaitTarget::LocalVariant(request))
    }
    fn assertion_parent(
        &self,
        consumer: FacetKey,
        fragment: FragmentId,
    ) -> Option<jai_check::LocalRun> {
        if let Some(proc) = consumer.enclosing_procedure()
            && self.procs[proc].body == fragment
            && let ProcOrigin::Run(eval) = self.procs[proc].origin
            && let EvalSource::Local {
                request,
                assertion: true,
                ..
            } = self.evaluations[eval].source
        {
            return Some(request);
        }
        None
    }
    fn literal_context(&self, fragment: FragmentId) -> Option<jai_check::ArgumentContextId> {
        self.local_runs.literal_context(fragment)
    }
    fn directive_eval_site(&self, node: jai_ir::DirectiveRef) -> Option<EvalId> {
        let fragment = self.fragments.get(node.fragment.to_u32())?;
        let directive = fragment.directive(node.id);
        self.eval_sites
            .get(&(self.owner(node.fragment), directive.span.start))
            .copied()
    }
    fn context_type(&self) -> TypeId {
        self.abi_nominal(AbiType::Context)
            .map_or(TypeId::CONTEXT_BASE, |id| self.pool.nominal(id).ty)
    }
    fn fixed_compile_time(&self, consumer: FacetKey) -> Option<bool> {
        match consumer {
            FacetKey::ComptimeEval(_) | FacetKey::ScopeMutator(_) | FacetKey::Value(_) => {
                Some(true)
            },
            FacetKey::Body(proc, _) | FacetKey::BodyCheck(proc, _) => {
                match self.procs.get(proc)?.origin {
                    ProcOrigin::Run(_) | ProcOrigin::Assert(_) | ProcOrigin::Modify(_) => {
                        Some(true)
                    },
                    // A `$` default selects the instance. An ordinary default runs
                    // at the call site and can execute under either stage.
                    ProcOrigin::ParameterDefault(id)
                        if self.default_recipes[id].binder
                            == jai_check::ParameterBinder::TypeParameter =>
                    {
                        Some(false)
                    },
                    _ => None,
                }
            },
            _ => Some(false),
        }
    }
    fn procedure_type(
        &self,
        site: jai_check::ProcedureTypeRef,
        header: &jai_check::ProcedureHeader,
        defer: bool,
    ) -> Fact<Option<jai_check::ProcedureTypeId>> {
        let id = self.procedure_types.describe(site, header);
        if !defer {
            self.procedure_types.parameters(id)?;
        }
        Ok(Some(id))
    }
    fn bind_procedure_type(
        &self,
        id: jai_check::ProcedureTypeId,
        scope: ScopeId,
        signature: jai_intern::ProcSigId,
    ) -> jai_check::ProcedureTypeId {
        self.procedure_types.bind(id, scope, signature)
    }
    fn result_interface(
        &self,
        source: jai_check::CallInterface,
        index: usize,
        ty: TypeId,
    ) -> Fact<Option<jai_check::CallInterface>> {
        use jai_check::CallInterface;
        let slot =
            |results: &[jai_check::ResultHeader]| results.get(index).and_then(|r| r.interface);
        let result = match source {
            CallInterface::Procedure(proc) => {
                let procedure = &self.procs[proc];
                let interface = match procedure.origin {
                    ProcOrigin::Anonymous(idx) => slot(&self.anonymous_procs[idx as usize].results),
                    origin => self
                        .procedure_inputs(origin)?
                        .and_then(|(_, h)| slot(&h.results)),
                };
                interface.map(|i| (i, self.procedure_scope(procedure.origin, procedure.file)))
            },
            CallInterface::Foreign(def) => match self.header(HeaderKey::Decl(def))? {
                Header::Procedure(header) => {
                    slot(&header.results).map(|i| (i, self.defs[def].scope))
                },
                _ => None,
            },
            CallInterface::Inline(id) | CallInterface::Annotation(id) => {
                self.procedure_types.result(id, index)
            },
            CallInterface::Erased => None,
        };
        Ok(result.map(|(interface, scope)| interface.bind(self, scope, ty)))
    }
    fn procedure_target(
        &self,
        proc: ProcId,
        observer: Option<FacetKey>,
    ) -> Option<(DefId, HeaderKey)> {
        self.procedure_key(self.procs.get(proc)?.origin, |id| {
            if observer == Some(FacetKey::BodyCheck(proc, 0)) {
                self.instance_inputs(id)
            } else {
                HeaderKey::Instance(id)
            }
        })
    }
    fn call_parameters(
        &self,
        source: jai_check::CallInterface,
    ) -> Fact<Option<jai_check::CallParameters<'_>>> {
        use jai_check::CallInterface;
        Ok(match source {
            CallInterface::Procedure(proc) => match self.procs[proc].origin {
                ProcOrigin::Anonymous(idx) => Some(
                    self.anonymous_procs[idx as usize]
                        .params
                        .as_call_parameters(),
                ),
                origin => self
                    .procedure_inputs(origin)?
                    .map(|(_, header)| header.call_parameters()),
            },
            CallInterface::Foreign(def) => match self.header(HeaderKey::Decl(def))? {
                Header::Procedure(header) => Some(header.call_parameters()),
                _ => None,
            },
            CallInterface::Erased => None,
            CallInterface::Inline(id) => {
                Some(self.procedure_types.parameters(id)?.as_call_parameters())
            },
            CallInterface::Annotation(id) => Some(self.procedure_types[id].as_call_parameters()),
        })
    }
    fn baked_procedure(&self, def: DefId, request: &jai_check::BakeRequest) -> Fact<Option<DefId>> {
        self.bakes.get(def, request)
    }
    fn bake_request(&self, def: DefId) -> Option<&jai_check::BakeRequest> {
        self.bakes.request(def)
    }
    fn specialized_header(&self, key: ProcInstanceKey) -> Fact<Option<HeaderKey>> {
        self.specialization_instance(key)
            .map(|id| Some(HeaderKey::Instance(id)))
            .ok_or(WaitTarget::Specialize(key))
    }
    fn specialized_struct(
        &self,
        def: DefId,
        args: jai_intern::PolyArgsId,
    ) -> Fact<Option<NominalId>> {
        let &id = self
            .generic_scopes
            .struct_keys
            .get(&(def, args))
            .ok_or(WaitTarget::SpecializeStruct(def, args))?;
        self.nominal(NominalKey::Instance(id))?;
        Ok(Some(self.generic_scopes.structs[id].header.nominal))
    }
    fn inference_input(&self, scope: ScopeId, name: SymId) -> bool {
        matches!(self.generic_scopes.bindings.get(&(scope, name)), Some(None))
    }
    fn polymorphic_binding(&self, mut scope: ScopeId, name: SymId) -> Option<jai_intern::PolyArg> {
        loop {
            if let Some(value) = self.generic_scopes.bindings.get(&(scope, name)) {
                return *value;
            }
            scope = self.scopes[scope].parent?;
        }
    }
    fn expand_call(
        &self,
        site: jai_ir::ExprRef,
        proc: ProcId,
    ) -> Fact<Option<&jai_check::ExpansionPlan>> {
        self.expansions
            .get(&(site, proc))
            .map(Some)
            .ok_or(WaitTarget::Expand(site, proc))
    }
    fn expansion_syntax(&self, proc: ProcId) -> Option<(ScopeId, Fragment)> {
        let procedure = self.procs.get(proc)?;
        let def = self.authored_definition(procedure.origin)?;
        Some((
            self.procedure_scope(procedure.origin, procedure.file),
            self.authored_procedure_fragment(def)?,
        ))
    }
    fn expansion_template(&self, def: DefId) -> Option<(ScopeId, Fragment)> {
        Some((
            self.defs.get(def)?.scope,
            self.authored_procedure_fragment(def)?,
        ))
    }
    fn expansion_modifier(&self, def: DefId) -> Option<bool> {
        self.authored_procedure_header(def).map(|proc| {
            proc.modifiers
                .iter()
                .any(|m| m.kind == jai_ir::DirectiveKind::Expand)
        })
    }
    fn expand_for(
        &self,
        site: jai_check::StmtRef,
        proc: ProcId,
    ) -> Fact<Option<&jai_check::ExpansionPlan>> {
        self.generic_scopes
            .for_expansions
            .get(&(site, proc))
            .map(Some)
            .ok_or(WaitTarget::ExpandFor(site, proc))
    }
    fn type_module_scope(&self, ty: TypeId) -> Fact<Option<ScopeId>> {
        use jai_intern::TypeView;
        let module = match self.pool.type_view(ty) {
            TypeView::Nominal(id) => self
                .nominal_defs
                .get(&id)
                .map(|&def| self.files[self.defs[def].file].module),
            TypeView::Variant { nominal, .. } => self.variant_modules.get(&nominal).copied(),
            _ => None,
        };
        module.map(|id| self.module_export_scope(id)).transpose()
    }
    fn for_flags_type(&self) -> Fact<Option<TypeId>> {
        Ok(self
            .descriptor("For_Flags")
            .map(|nominal| self.pool.nominal(nominal).ty))
    }
    fn template_default(&self, key: TemplateDefaultKey) -> Fact<Option<(TypeId, ConstId)>> {
        let key = EvalKey::SignatureType(key);
        self.ready(FacetKey::ComptimeEval(key), |value| match value {
            Value::Const(constant, ty) => Some(Some((*ty, *constant))),
            _ => None,
        })
    }
    fn modify(&self, key: jai_check::ModifyKey) -> Fact<jai_check::ModifyOutcome> {
        if !self.modify_hooks.contains_key(&key) {
            return Err(WaitTarget::ModifyHook(key));
        }
        self.modify_decision(key).map(|decision| match decision {
            modify::Decision::Accepted(args) => jai_check::ModifyOutcome::Accepted(*args),
            modify::Decision::Rejected(_) => jai_check::ModifyOutcome::Rejected,
        })
    }
    fn modify_input(&self, proc: ProcId, position: usize) -> Option<jai_intern::PolyArg> {
        let ProcOrigin::Modify(key) = self.procs.get(proc)?.origin else {
            return None;
        };
        self.pool
            .modify_inputs(key.inputs)
            .get(position)
            .copied()
            .flatten()
    }
    fn modify_reason(&self, key: jai_check::ModifyKey) -> Option<&str> {
        match self.modify_decision(key).ok()? {
            modify::Decision::Rejected(reason) if !reason.is_empty() => Some(reason),
            _ => None,
        }
    }
    fn argument_contexts(&self) -> Option<&jai_check::body::ArgumentContexts> {
        Some(&self.argument_contexts)
    }
    fn capture_code(&self, site: jai_check::CodeCapture) -> Fact<jai_check::CodeId> {
        self.insertions
            .sites
            .get(&site)
            .copied()
            .ok_or(WaitTarget::CaptureCode(site))
    }
    fn code_type(&self, code: jai_check::CodeId) -> Fact<TypeId> {
        self.ready(FacetKey::CodeType(code), |value| match value {
            Value::CodeType(ty) => Some(*ty),
            _ => None,
        })
    }
    fn insertion(&self, request: jai_check::InsertRequest) -> Fact<FragmentId> {
        self.insertions
            .requests
            .get(&request)
            .copied()
            .ok_or(WaitTarget::AdmitInsert(request))
    }
    fn graft_locals(
        &self,
        syntax: jai_intern::SyntaxContextId,
    ) -> Option<(jai_check::LookupSite, &jai_check::body::CodeLocals)> {
        self.graft_source(syntax)
    }
    fn insert_fragment(&self, fragment: FragmentId) -> Option<jai_check::InsertionSource<'_>> {
        self.ready_insertion(fragment)
    }
    fn expansion_source(&self, id: FragmentId) -> Option<jai_check::ExpansionSource<'_>> {
        let fragment = self.fragments.get(id.to_u32())?.as_ref();
        let jai_ir::SyntaxContextKind::Expand {
            def_scope,
            expand_local_scope,
            ..
        } = self.syntax.get(fragment.context())?
        else {
            return None;
        };
        Some(jai_check::ExpansionSource {
            fragment,
            signature_scope: *def_scope,
            body_scope: *expand_local_scope,
        })
    }
    fn hygiene(&self, syntax: jai_intern::SyntaxContextId) -> jai_check::HygieneFrame {
        use jai_ir::SyntaxContextKind;
        match self.syntax.get(syntax) {
            Some(SyntaxContextKind::Expand {
                caller_scope,
                caller_ctx,
                def_ctx,
                ..
            }) => jai_check::HygieneFrame::Expand {
                definition: *def_ctx,
                caller: jai_check::LookupSite {
                    scope: *caller_scope,
                    syntax: *caller_ctx,
                },
            },
            Some(SyntaxContextKind::Insert {
                insertion_ctx,
                insertion_scope,
                fragment_local_scope,
                text_splice,
                destination,
                ..
            }) => jai_check::HygieneFrame::Insert {
                fragment_scope: *fragment_local_scope,
                text_splice: *text_splice,
                insertion: jai_check::LookupSite {
                    scope: *insertion_scope,
                    syntax: *insertion_ctx,
                },
                destination: *destination,
            },
            _ => jai_check::HygieneFrame::Root,
        }
    }
    fn signature_fragment(&self, id: FragmentId) -> Option<&Fragment> {
        self.fragments.get(id.to_u32()).map(Box::as_ref)
    }
    fn signature_scope(&self, decl: DefId) -> Option<ScopeId> {
        Some(self.defs.get(decl)?.scope)
    }
    fn default_wait(
        &self,
        def: DefId,
        scope: ScopeId,
        source: NodeRef,
        operand: TextRange,
        wait: WaitTarget,
    ) -> WaitTarget {
        use std::hash::BuildHasher;
        if let WaitTarget::Facet(key) = wait
            && self.facets.is_registered(key)
        {
            return wait;
        }
        let frame = instantiation::DefaultWait {
            def,
            scope,
            source,
            operand,
            wait,
        };
        let hash = rustc_hash::FxBuildHasher;
        let id = self.default_waits().intern_with(
            hash.hash_one(frame),
            |other| *other == frame,
            |other| hash.hash_one(other),
            |_| frame,
        );
        WaitTarget::InlineDefault(jai_check::DefaultWaitId::from_u32(id))
    }

    fn default_scope(&self, key: jai_check::DefaultScope) -> Fact<Option<ScopeId>> {
        self.generic_scopes
            .default_scopes
            .get(&key)
            .copied()
            .map(Some)
            .ok_or(WaitTarget::DefaultScope(key))
    }
    fn resume_default(&self, site: NodeRef, origin: DefaultOrigin) -> Fact<NodeRef> {
        self.generic_scopes
            .resumed
            .get(&(site, origin))
            .copied()
            .ok_or(WaitTarget::ResumeDefault(site, origin))
    }
    fn default_inputs(&self, proc: ProcId) -> &[u32] {
        &self.default_recipe(proc).inputs
    }
    fn validate_default(&self, site: NodeRef) -> Fact<()> {
        let Some(&proc) = self.defaults.get(&site) else {
            return Ok(());
        };
        let key = FacetKey::BodyCheck(proc, self.active_body_rev[proc]);
        self.ready(key, |value| {
            matches!(value, Value::BodyCheck(..)).then_some(())
        })
    }
    fn default_argument(&self, site: NodeRef) -> Fact<Option<jai_check::ArgSource>> {
        let Some(&proc) = self.defaults.get(&site) else {
            return Ok(None);
        };
        let key = self.proc_facet(proc);
        let Some(FacetSlot::Ready(Value::Body(body))) = self.facets.get(key) else {
            return Err(key.into());
        };
        Ok(Some(match body.result {
            jai_check::BodyResult::Constant(value) => jai_check::ArgSource::DefaultConstant(value),
            jai_check::BodyResult::Ordinary => jai_check::ArgSource::DefaultProcedure {
                proc,
                signature: self.default_recipe(proc).signature,
            },
            _ => unreachable!("only a default recipe can supply an omitted argument"),
        }))
    }
    fn anonymous_type(
        &self,
        site: jai_check::AnonymousTypeRef,
        inferred: Option<ScopeId>,
    ) -> Fact<Option<TypeId>> {
        if let Some(ty) = self.inferred_aggregate(site) {
            return Ok(Some(ty));
        }
        // A second probe can see a more complete prefix than the first.
        // Preserve the first actual admission of this occurrence, without
        // using that prefix to declare a previously unseen type.
        let previous = |fragment, activation| {
            self.aggregate_names
                .anonymous
                .get(&jai_check::AnonymousTypeRef {
                    fragment,
                    activation,
                    ..site
                })
        };
        let retained = match self.generic_scopes.default_origins.get(&site.fragment) {
            Some(&DefaultOrigin::Inferred { fragment, input }) => previous(fragment, input.scope),
            Some(&DefaultOrigin::Evaluated {
                fragment,
                scope,
                inferred,
            }) => inferred
                .and_then(|first| previous(fragment, first.scope))
                .or_else(|| previous(fragment, scope)),
            None => inferred.and_then(|scope| previous(site.fragment, scope)),
        };
        let &id = retained
            .or_else(|| self.aggregate_names.anonymous.get(&site))
            .ok_or(WaitTarget::AnonymousType(site))?;
        // A local template is a constructor, not its first default instance.
        // Reuse the alias path so each use supplies its own arguments.
        if let Some(&def) = self.nominal_defs.get(&id)
            && let Header::Aggregate(header) = self.header(HeaderKey::Decl(def))?
            && let Some(template) = header.template_id()
        {
            return Ok(Some(self.pool.intern_type(
                jai_intern::TypeView::PolyApplication {
                    kind: jai_intern::ApplicationKind::Partial,
                    def: template,
                    args: self.pool.intern_poly_args(&[]),
                },
            )));
        }
        Ok(Some(self.pool.nominal(id).ty))
    }
    fn local_import(
        &self,
        request: jai_check::LocalImport,
    ) -> Fact<Option<jai_check::LocalImportBinding>> {
        let admission = self
            .local_imports
            .get(&request)
            .ok_or(WaitTarget::LocalImport(request))?;
        let id = match *admission {
            AdmittedLocalImport::Import { mutation, .. } => mutation,
            AdmittedLocalImport::Loads { module, scope, .. } => {
                return Ok(Some(jai_check::LocalImportBinding {
                    module,
                    scope: Some(scope),
                }));
            },
        };
        let &module = self
            .import_results
            .get(&id)
            .ok_or(FacetKey::ScopeMutator(id))?;
        let scope = matches!(request, jai_check::LocalImport::Bare { .. })
            .then(|| self.mutations[id].scope);
        Ok(Some(jai_check::LocalImportBinding { module, scope }))
    }
    fn local_namespace_scope(
        &self,
        request: jai_check::LocalNamespaceUsing,
    ) -> Fact<Option<ScopeId>> {
        self.local_namespace_scopes
            .get(&request)
            .copied()
            .map(Some)
            .ok_or(WaitTarget::LocalNamespaceUsing(request))
    }
    fn captured_constant(&self, site: jai_check::StmtRef) -> Option<DefId> {
        self.captured_constants.get(&site).copied()
    }
    fn lexical_requests(&self, fragment: FragmentId) -> &[LexicalRequest] {
        self.lexical_requests
            .get(&fragment)
            .map_or(&[], Vec::as_slice)
    }
    fn local_procedure(&self, site: jai_check::LocalCallable) -> Fact<Option<DefId>> {
        self.local_procs
            .get(&site)
            .copied()
            .map(Some)
            .ok_or(WaitTarget::LocalProcedure(site))
    }
    fn local_prefix(&self, key: jai_check::LocalPrefix) -> Fact<Option<ScopeId>> {
        self.local_prefixes
            .get(&key)
            .map(|position| Some(position.anchor))
            .ok_or(WaitTarget::AdmitLocalPrefix(key))
    }
    fn prefix_footprint(&self, key: jai_check::LocalPrefix) -> Option<&jai_check::PrefixFootprint> {
        self.local_prefixes.get(&key)?.pending.as_deref()
    }
    fn publish_local_prefix(
        &self,
        key: jai_check::LocalPrefix,
        layer: jai_check::LocalImportLayer,
        name: Option<SymId>,
    ) -> Fact<()> {
        if self.prefix_footprint(key).is_some() {
            return Err(WaitTarget::PublishLocalPrefix(key, layer, name));
        }
        Ok(())
    }
    fn anonymous_procedure(&self, site: jai_check::AnonymousProcRef) -> Fact<Option<ProcId>> {
        let Some(&idx) = self.anonymous_proc_map.get(&site) else {
            return Err(WaitTarget::AnonymousProcedure(site));
        };
        Ok(Some(self.anonymous_procs[idx as usize].proc))
    }
    fn inferred_signature(&self, proc: ProcId) -> Fact<jai_intern::ProcSigId> {
        self.ready(FacetKey::BodyCheck(proc, 0), |value| match value {
            Value::BodyCheck(jai_check::BodyResult::Inferred(signature), _) => Some(*signature),
            _ => None,
        })
    }
    fn tracks_default_inputs(&self, body: FragmentId) -> bool {
        self.generic_scopes.detached_default(body).is_some()
    }
    fn has_inferred_inputs(&self, proc: ProcId) -> bool {
        self.body_inputs(FacetKey::BodyCheck(proc, 0)).is_some()
    }
    fn inferred_run_revision(&self, eval: EvalId, check: jai_check::RunCheck) -> Option<u16> {
        let proc = self.evaluations[eval].proc;
        let revision = self.active_body_rev[proc];
        self.body_inputs(check.facet(proc, revision))
            .map(|_| revision)
    }
    fn infers_result(&self, def: DefId) -> bool {
        self.authored_procedure_header(def).is_some_and(|p| {
            !p.explicit_returns && matches!(p.body, jai_ir::ProcedureBody::Arrow { .. })
        })
    }
    fn procedure_declaration(&self, proc: ProcId) -> Option<DefId> {
        match self.procs.get(proc)?.origin {
            ProcOrigin::Declaration(def) => Some(def),
            _ => None,
        }
    }
    fn compiler_output_has_body(&self, proc: ProcId) -> Fact<bool> {
        let Some((def, _)) = self.procedure_signature(self.procs[proc].origin)? else {
            return Ok(false);
        };
        Ok(self.has_runtime_output_body(proc, def))
    }
    fn procedure_policy(&self, proc: ProcId) -> Fact<jai_base::ProcedurePolicy> {
        let origin = self.procs[proc].origin;
        Ok(if let ProcOrigin::Anonymous(idx) = origin {
            self.anonymous_procs[idx as usize].policy
        } else {
            self.procedure_inputs(origin)?
                .map_or_else(Default::default, |(_, header)| header.policy)
        })
    }
    fn proc_name(&self, proc: ProcId) -> Option<SymId> {
        let origin = self.procs.get(proc)?.origin;
        if matches!(origin, ProcOrigin::Anonymous(_)) {
            return Some(SymId::EMPTY);
        }
        Some(self.defs[self.authored_definition(origin)?].name)
    }
    fn location_type(&self) -> Option<TypeId> {
        self.abi_type(AbiType::CallerLocation)
    }
    fn any_type_info_pointer(&self) -> Fact<Option<TypeId>> {
        self.descriptor_pointer("Type_Info")
    }
    fn any_storage_type(&self) -> Option<TypeId> {
        self.abi_type(AbiType::AnyStruct)
    }
    fn reflection_type(&self, target: TypeId) -> Fact<Option<TypeId>> {
        use jai_intern::{NominalKind, TypeView};
        let name = match self.pool.type_view(target) {
            TypeView::Int { .. } | TypeView::UntypedInt => "Type_Info_Integer",
            TypeView::Float { .. } | TypeView::UntypedFloat => "Type_Info_Float",
            TypeView::String => "Type_Info_String",
            TypeView::Pointer { .. } => "Type_Info_Pointer",
            TypeView::Procedure(_) | TypeView::ProcedureTemplate { .. } => "Type_Info_Procedure",
            TypeView::Slice { .. } | TypeView::DynArray { .. } | TypeView::FixedArray { .. } => {
                "Type_Info_Array"
            },
            TypeView::Nominal(id) if self.pool.nominal(id).kind == NominalKind::Enum => {
                "Type_Info_Enum"
            },
            TypeView::Nominal(_) => "Type_Info_Struct",
            TypeView::Variant { .. } => "Type_Info_Variant",
            TypeView::Any => "Type_Info_Any",
            _ => "Type_Info",
        };
        self.descriptor_pointer(name)
    }
    fn builtin_signature(
        &self,
        builtin: jai_ir::Builtin,
    ) -> Option<(jai_intern::ProcSigId, TypeId)> {
        use jai_intern::{ProcFlags, ProcSig, TypeView};
        let make = |params: &[TypeId], returns: &[TypeId]| {
            self.pool.intern_proc_sig(&ProcSig {
                params: SmallVec::from_slice(params),
                returns: SmallVec::from_slice(returns),
                flags: ProcFlags::NO_CONTEXT,
                ..Default::default()
            })
        };
        match builtin {
            jai_ir::Builtin::TypeInfo => {
                let result = self
                    .abi_type(AbiType::TypeInfo)
                    .map(|pointee| self.pool.intern_type(TypeView::Pointer { pointee }))?;
                Some((make(&[TypeId::TYPE], &[result]), result))
            },
            jai_ir::Builtin::InitializerOf => {
                let result = self
                    .pool
                    .intern_type(TypeView::Procedure(make(&[TypeId::PTR_VOID], &[])));
                Some((make(&[TypeId::TYPE], &[result]), result))
            },
            _ => None,
        }
    }
    fn context(&self) -> Option<&ContextRegistry> {
        self.context.as_ref()
    }
    fn constant_declaration(&self, def: DefId) -> Option<jai_check::DeclInput<'_>> {
        if self.defs.get(def)?.kind != DeclKind::Const {
            return None;
        }
        self.decl_input(def)
    }
    fn procedure_source(&self, def: DefId) -> Option<(SymId, &Fragment, &jai_ir::Procedure)> {
        let decl = self.defs.get(def)?;
        let fragment = self.declaration_fragment(def)?;
        Some((decl.name, fragment, self.authored_procedure_header(def)?))
    }
    fn declaration_location(&self, def: DefId) -> Option<(FileId, TextRange)> {
        let decl = self.defs.get(def)?;
        (!decl.span.is_empty()).then(|| (self.files[decl.file].file, decl.span))
    }
    fn is_procedure(&self, def: DefId) -> bool {
        self.defs
            .get(def)
            .is_some_and(|decl| decl.kind == DeclKind::Proc)
    }
    fn declaration_outline(&self, def: DefId) -> Option<(&IrFile, &jai_ir::DeclOutline)> {
        let decl = self.defs.get(def)?;
        let id = decl.authored?;
        let file = self.source(decl.file).outline_ir();
        Some((file, file.outline().declaration(id)?))
    }
    fn may_alias_procedure(&self, def: DefId) -> bool {
        self.defs
            .get(def)
            .is_some_and(|decl| decl.kind == DeclKind::Const)
    }
    fn classify_scope_mutators(
        &self,
        consumer: FacetKey,
        scope: ScopeId,
    ) -> jai_check::MutatorState {
        let active = self.scopes[scope].active_mutators();
        match active {
            [] => jai_check::MutatorState::Settled,
            [id] if consumer == FacetKey::ScopeMutator(*id) => jai_check::MutatorState::Cyclic,
            _ => jai_check::MutatorState::Wait(WaitTarget::ScopeMutators(scope)),
        }
    }
    fn argument_import(&self, consumer: FacetKey) -> Option<FacetKey> {
        if let FacetKey::Value(def) = consumer
            && let Some(&bootstrap::Binding::Actual { import, .. }) = self.bindings.get(&def)
        {
            Some(import)
        } else {
            None
        }
    }
    fn classify_lookup_mutators(
        &self,
        consumer: FacetKey,
        scope: ScopeId,
        name: SymId,
    ) -> jai_check::MutatorState {
        self.classify_lookup(consumer, scope, name)
    }
    fn failure(&self, target: WaitTarget) -> Option<DiagId> {
        self.failed(target)
    }
}

fn procedure_checks(procedure: &jai_ir::Procedure) -> jai_lower_jir::BodyChecks {
    let mut checks = jai_lower_jir::BodyChecks::default();
    for directive in &procedure.modifiers {
        if let Some(check) = jai_ir::SuppressedCheck::from_directive(directive.kind) {
            checks.suppress(check);
        }
    }
    checks
}

fn procedure_no_debug(procedure: &jai_ir::Procedure) -> bool {
    procedure
        .modifiers
        .iter()
        .any(|modifier| modifier.kind == jai_ir::DirectiveKind::NoDebug)
}

impl LowerFacts for Workspace {
    fn descriptor_publisher(&self) -> Option<&jai_lower_jir::DescriptorPublisher> {
        Some(&self.descriptor_publisher)
    }

    fn default_inputs(&self, proc: ProcId) -> jai_lower_jir::DefaultInputs<'_> {
        let recipe = self.default_recipe(proc);
        jai_lower_jir::DefaultInputs {
            slots: &recipe.inputs,
            prefix: recipe.prefix,
            projection: match recipe.owner {
                DefaultOwner::Procedure(owner) => self.parameter_projection(owner),
                DefaultOwner::Foreign(_) | DefaultOwner::Annotation(_) => None,
            },
        }
    }

    fn type_table(&self) -> Vec<TypeId> {
        use jai_intern::TypeView as T;
        let mut seen = rustc_hash::FxHashSet::default();
        let mut types = Vec::new();
        let mut add = |ty| {
            if !seen.insert(ty) {
                return;
            }
            // The same closure rule governs TYPECHECKED and table publication.
            // A ready header, expression or outer shape need not have demanded
            // the layout behind each of its pointers, views or defaults.
            if let Some(
                T::Void
                | T::Bool
                | T::Int { .. }
                | T::Float { .. }
                | T::String
                | T::Type
                | T::Any
                | T::Code
                | T::CodeNode
                | T::Pointer { .. }
                | T::Slice { .. }
                | T::DynArray { .. }
                | T::FixedArray { .. }
                | T::Procedure(_)
                | T::Variant { .. }
                | T::Nominal(_),
            ) = self.pool.try_type_view(ty)
            {
                types.push(ty);
            }
        };
        for raw in 0..TypeId::FIRST_DYNAMIC {
            add(TypeId::from_u32(raw));
        }
        for value in self.facets.published() {
            match value {
                Value::Shape(shape) => add(self.pool.nominal(shape.nominal).ty),
                Value::Body(body) => {
                    // An annotated local need never occur in an expression.
                    for (_, slots) in &body.declarations {
                        for &slot in slots {
                            add(body.locals[slot].ty.default_literal_type());
                        }
                    }
                    for &ty in body.expr_types.as_slice() {
                        add(ty);
                    }
                    for &(_, ty) in &body.builtin_types {
                        add(ty);
                    }
                },
                Value::Const(c, ty) => {
                    add(*ty);
                    if let jai_intern::ConstView::Type(t) = self.pool.const_view(*c) {
                        add(t);
                    }
                },
                Value::Global(plan) => add(plan.ty),
                Value::Header(h) => match h.as_ref() {
                    Header::Procedure(p) if !p.generic => {
                        add(self.pool.intern_type(T::Procedure(p.callable_signature())))
                    },
                    Header::Alias(jai_check::TypeAnnotation { ty, .. }) => add(*ty),
                    _ => {},
                },
                _ => {},
            }
        }
        self.reflectable_types(types)
    }

    fn jobs(&self) -> std::num::NonZeroU8 {
        self.jobs
    }
    fn code_tree(
        &self,
        id: jai_check::CodeId,
    ) -> Result<Option<&jai_codetree::CodeGraphImage>, jai_lower_jir::LowerError> {
        self.published_code(id)
    }
    fn ctfe_result_use(&self, proc: ProcId) -> Option<jai_jir::CtfeResultUse> {
        match self.procs[proc].origin {
            ProcOrigin::Run(_) => Some(jai_jir::CtfeResultUse::Run),
            ProcOrigin::Modify(_) => Some(jai_jir::CtfeResultUse::Modify),
            _ => None,
        }
    }
    fn parameter_projection(&self, proc: ProcId) -> Option<&jai_check::CallableProjection> {
        self.selected_instance(proc, None)
            .ok()??
            .parameter_projection()
    }
    fn body(&self, key: FacetKey) -> Option<ReadyBody<'_>> {
        let FacetKey::Body(proc, revision) = key else {
            return None;
        };
        let FacetSlot::Ready(Value::Body(body)) = self.facets.get(key)? else {
            return None;
        };
        let fragment = self
            .fragments
            .get(self.revision_fragment(proc, revision)?.to_u32())?
            .as_ref();
        let procedure = self.procs[proc];
        let ordinary = jai_base::ProcedurePolicy::default();
        let (signature, policy) = match procedure.origin {
            ProcOrigin::Declaration(_) | ProcOrigin::Specialized(_) => {
                let (_, header) = self.procedure_signature(procedure.origin).ok()??;
                (header.callable_signature(), header.policy)
            },
            ProcOrigin::Assert(_) => return None,
            ProcOrigin::Modify(_) => (
                body.modify_signature().expect("checked #modify body"),
                ordinary,
            ),
            ProcOrigin::ParameterDefault(id) => (self.default_recipes[id].signature, ordinary),
            ProcOrigin::Run(_) => {
                let jai_check::BodyResult::Run(run) = body.result else {
                    unreachable!("checked evaluation body")
                };
                (run.signature, ordinary)
            },
            ProcOrigin::Anonymous(idx) => {
                let anon = &self.anonymous_procs[idx as usize];
                let signature = if anon.body_kind == jai_check::BodyKind::Inferred {
                    self.inferred_signature(proc).ok()?
                } else {
                    anon.signature
                };
                (signature, anon.policy)
            },
        };
        // ProcId is issued exactly once, in coordinator publication order.
        // Neither the physical byte offset nor an authored declaration slot
        // distinguishes two instances sharing this source or specialization.
        // Keep the ordinal across revisions; lowering records revision separately.
        let instance = proc.to_u32();
        Some(ReadyBody {
            policy,
            body,
            fragment,
            signature,
            provider: self.provider(procedure.file, procedure.span, instance),
            // The declaration remains the callable provider. The active body
            // (including an edit) owns instruction coordinates and ordering.
            order: if revision == 0 {
                self.body_order(procedure.file, procedure.span.start, instance)
            } else {
                BodyOrder {
                    file: fragment.file(),
                    start: fragment.span().start,
                    instance,
                }
            },
        })
    }

    fn reflected_declaration(
        &self,
        def: DefId,
    ) -> Result<jai_lower_jir::ReflectedDeclaration<'_>, jai_lower_jir::LowerError> {
        use jai_intern::{ProcFlags, TypeView};
        use jai_lower_jir::{LowerError, ReflectedDeclaration as Declaration};
        use jai_semantic_model::TypeInfoProcedureDeclarationAttributes;

        let constant = |ty, value| Declaration::Constant {
            ty: self.pool.operand_type(ty, Some(value)),
            value,
        };
        if let Some(literal) = self.member_literal(def) {
            return Ok(constant(literal.ty, literal.value));
        }
        let key = HeaderKey::Decl(def);
        let header = self
            .header(key)
            .map_err(|_| LowerError::MissingReadyFacet(FacetKey::Header(key)))?;
        let signature = match header {
            Header::Aggregate(aggregate) => return Ok(Declaration::Type(aggregate.ty)),
            Header::Alias(alias) => return Ok(Declaration::Type(alias.ty)),
            Header::Procedure(procedure) => procedure.callable_signature(),
            Header::Constant { ty, .. } => match self.pool.type_view(*ty) {
                // A procedure alias needs neither the address nor a specialization.
                TypeView::Procedure(signature) => signature,
                // ProcedureTemplate stores the declaration itself, never another alias.
                TypeView::ProcedureTemplate { def, .. } => {
                    return self.reflected_declaration(DefId::from_u32(def));
                },
                _ => {
                    let value = self
                        .value(def)
                        .map_err(|_| LowerError::MissingReadyFacet(FacetKey::Value(def)))?;
                    return Ok(constant(*ty, value));
                },
            },
            _ => {
                return Err(LowerError::InvalidInput(
                    "expected one associated declaration",
                ));
            },
        };
        let flags = self.pool.proc_sig(signature).flags;
        let mut attributes = TypeInfoProcedureDeclarationAttributes {
            intrinsic: flags.contains(ProcFlags::INTRINSIC),
            symmetric: flags.contains(ProcFlags::SYMMETRIC),
            expand_only: flags.contains(ProcFlags::EXPAND),
            ..Default::default()
        };
        // These modifiers are absent from structural signatures. Consult only
        // the syntax already retained by the declaration's header check.
        if matches!(header, Header::Procedure(_))
            && self.fragments.get(self.defs[def].header.to_u32()).is_some()
            && let Some(source) = self.authored_procedure_header(def)
        {
            for modifier in &source.modifiers {
                match modifier.kind {
                    jai_ir::DirectiveKind::Elsewhere => attributes.elsewhere = true,
                    jai_ir::DirectiveKind::CompileTime => attributes.compile_time_only = true,
                    jai_ir::DirectiveKind::CPPMethod => attributes.cpp_method = true,
                    _ => {},
                }
            }
        }
        if let Header::Procedure(header) = header
            && header.generic
        {
            attributes.polymorphic = true;
            return Ok(Declaration::Polymorphic {
                def,
                header,
                attributes,
            });
        }
        Ok(Declaration::Procedure {
            ty: self.pool.intern_type(TypeView::Procedure(signature)),
            attributes,
        })
    }

    fn callable(&self, declaration: DefId) -> Option<Callable> {
        let decl = *self.defs.get(declaration)?;
        let Header::Procedure(header) = self.header(HeaderKey::Decl(declaration)).ok()? else {
            return None;
        };
        let (symbol, library) = match &header.linkage {
            ProcedureLinkage::Defined => return Some(Callable::Body(self.proc_facet(decl.proc?))),
            ProcedureLinkage::Intrinsic(symbol) => (symbol, None),
            ProcedureLinkage::Foreign(linkage) => (&linkage.symbol, linkage.library),
        };
        Some(Callable::Foreign(ForeignProcedure {
            provider: self.provider(decl.file, decl.span, declaration.to_u32()),
            signature: header.signature,
            symbol: symbol
                .as_deref()
                .unwrap_or_else(|| decl.name.as_str())
                .into(),
            library: library.map(|handle| self.selected_library(handle).identity.clone()),
        }))
    }

    fn trace_procedure(&self, proc: ProcId) -> Option<&str> {
        if !self.stack_trace {
            return None;
        }
        self.diagnostic_procedure(proc)
    }

    fn diagnostic_procedure(&self, proc: ProcId) -> Option<&str> {
        let origin = self.procs[proc].origin;
        if matches!(origin, ProcOrigin::Anonymous(_)) {
            return Some("<anonymous>");
        }
        let def = self.authored_definition(origin)?;
        let decl = self.defs[def];
        if self.is_runtime_support(decl) {
            return None;
        }
        Some(decl.name.as_str())
    }
    fn debug_procedure(&self, body: FacetKey) -> Option<jai_lower_jir::DebugProcedure<'_>> {
        let FacetKey::Body(proc, revision) = body else {
            return None;
        };
        if !self.native_debug {
            return None;
        }
        let procedure = self.procs[proc];
        let def = match procedure.origin {
            ProcOrigin::Declaration(def) => def,
            ProcOrigin::Specialized(id) => self.instances[id].def,
            ProcOrigin::Anonymous(id) => {
                if self.anonymous_procs[id as usize].no_debug {
                    return None;
                }
                let source = self.debug_source(self.revision_fragment(proc, revision)?)?;
                return Some(jai_lower_jir::DebugProcedure {
                    name: "<anonymous>",
                    definition: jai_base::DiagnosticSourceSpan::new(source.clone(), procedure.span)
                        .ok()?,
                    parameters: Vec::new(),
                });
            },
            _ => return None,
        };
        let decl = self.defs[def];
        let fragment = self.declaration_fragment(def)?;
        let header = self.authored_procedure_header(def)?;
        if procedure_no_debug(header) {
            return None;
        }
        let source = match fragment.root() {
            jai_ir::FragmentRoot::Declaration(local) => {
                if fragment
                    .list(fragment.declaration(local).modifiers)
                    .any(|m| fragment.directive(m).kind == jai_ir::DirectiveKind::NoDebug)
                {
                    return None;
                }
                self.source_capture(decl.file)
            },
            // Generic and detached literals keep their authored header in
            // an expression fragment, not a declaration with outer modifiers.
            jai_ir::FragmentRoot::Expression(_) => self.debug_source(decl.header)?,
            _ => return None,
        };
        Some(jai_lower_jir::DebugProcedure {
            name: match decl.name {
                SymId::EMPTY => "<anonymous>",
                name => name.as_str(),
            },
            definition: jai_base::DiagnosticSourceSpan::new(source.clone(), decl.span).ok()?,
            parameters: header
                .params
                .iter()
                .flat_map(|p| p.bindings.iter().map(|b| (b.name.symbol, p.span)))
                .collect(),
        })
    }

    fn debug_source(
        &self,
        id: FragmentId,
    ) -> Option<&std::sync::Arc<jai_base::SourceOriginSnapshot>> {
        let fragment = self.fragments.get(id.to_u32())?;
        let owner = self.owner(id);
        // A scope owner is not itself proof that offsets into a fragment's
        // token buffer belong to the owner's source.
        if fragment.file() != self.files[owner].file
            || !std::ptr::eq(fragment.source(), self.source(owner).bytes.as_ref())
        {
            return None;
        }
        Some(self.source_capture(owner))
    }

    fn body_checks(&self, body: FacetKey) -> jai_lower_jir::BodyChecks {
        let FacetKey::Body(proc, _) = body else {
            return Default::default();
        };
        // A parameter recipe has its own synthetic procedure ID but uses
        // the checks of the interface that supplied the default.
        let origin = match self.procs[proc].origin {
            ProcOrigin::ParameterDefault(id) => match self.default_recipes[id].owner {
                DefaultOwner::Procedure(owner) => self.procs[owner].origin,
                DefaultOwner::Foreign(def) => ProcOrigin::Declaration(def),
                DefaultOwner::Annotation(id) => return self.procedure_types[id].checks,
            },
            origin => origin,
        };
        let def = match origin {
            ProcOrigin::Declaration(def) => def,
            ProcOrigin::Specialized(id) => self.instances[id].def,
            ProcOrigin::Anonymous(id) => return self.anonymous_procs[id as usize].params.checks,
            _ => return Default::default(),
        };
        self.authored_procedure_header(def)
            .map(procedure_checks)
            .unwrap_or_default()
    }
    fn foreign_authority(&self, def: DefId) -> Option<jai_lower_jir::ForeignAuthority<'_>> {
        self.selected_foreign_authority(def)
    }
    fn runtime_service_source(
        &self,
        def: DefId,
    ) -> Option<(
        jai_semantic_model::CompilerRuntimeModule,
        &jai_base::SourceFile,
    )> {
        let decl = self.defs[def];
        let unit = self.files[decl.file];
        use jai_semantic_model::CompilerRuntimeModule;
        let module = if self.modules[unit.module].exports == PRELOAD
            && self.module_resolutions.get("Preload") == Some(&unit.file)
        {
            CompilerRuntimeModule::Preload
        } else if self.module_resolutions.get("Basic") == Some(&unit.file) {
            CompilerRuntimeModule::Basic
        } else {
            return None;
        };
        Some((module, &self.source_capture(decl.file).source))
    }
    fn compiler_operation(&self, proc: ProcId) -> Option<jai_lower_jir::CompilerOperation> {
        let procedure = self.procs.get(proc)?;
        let file = self.files[procedure.file];
        let compiler = Some(file.file) == self.compiler_file;
        let runtime = Some(file.module) == self.runtime;
        let (def, header) = self.procedure_signature(procedure.origin).ok()??;
        if !self
            .pool
            .proc_sig(header.signature)
            .flags
            .contains(jai_intern::ProcFlags::COMPILER)
        {
            return None;
        }
        let name = self.defs[def].name.as_str();
        // A user #compiler declaration is not a provider. Authenticate the
        // selected module and its admitted bytes before granting host access.
        if let Some(dispatch) = jai_compiler_schema::dispatch_entry_by_name(name)
            && let Some(resource) = jai_lower_jir::ExecutionResource::from_dispatch(dispatch.id)
            && {
                use jai_compiler_schema::DispatchRole;
                let provider = |name: &str, bytes: &[u8]| {
                    let source = &self.sources[file.file.0 as usize];
                    self.module_resolutions.get(name) == Some(&file.file)
                        && source.is_physical()
                        && source.bytes.as_ref() == bytes
                };
                if dispatch.roles.contains(DispatchRole::Thread) {
                    provider(
                        "Thread",
                        include_bytes!("../../../modules/Thread/module.jai"),
                    )
                } else if dispatch.roles.contains(DispatchRole::SharedMemoryChannel) {
                    provider(
                        "Shared_Memory_Channel",
                        include_bytes!("../../../modules/Shared_Memory_Channel/module.jai"),
                    )
                } else {
                    self.basic_resources.contains(file.file)
                }
            }
        {
            return Some(jai_lower_jir::CompilerOperation::ExecutionResource(
                resource,
            ));
        }
        if runtime {
            use jai_intern::{ProcFlags, Varargs};
            let sig = self.pool.proc_sig(header.signature);
            let dispatch = jai_compiler_schema::dispatch_entry_by_name(name)?.id;
            if sig.flags != (ProcFlags::COMPILER | ProcFlags::NO_CONTEXT) || !sig.returns.is_empty()
            {
                return None;
            }
            match (dispatch, sig.params.as_slice(), sig.varargs) {
                (
                    jai_base::DISPATCH_WRITE_STRING,
                    [TypeId::STRING, TypeId::BOOL],
                    Varargs::None,
                )
                | (
                    jai_base::DISPATCH_WRITE_STRINGS,
                    [TypeId::BOOL],
                    Varargs::TypedAt {
                        element: TypeId::STRING,
                        index: 0,
                    },
                )
                | (
                    jai_base::DISPATCH_COMPILE_TIME_DEBUG_BREAK,
                    [] | [TypeId::STRING],
                    Varargs::None,
                ) => {
                    return jai_lower_jir::CompilerOperation::from_dispatch(dispatch);
                },
                _ => return None,
            }
        }
        if compiler {
            let dispatch = jai_compiler_schema::dispatch_entry_by_name(name)?;
            return jai_lower_jir::CompilerOperation::from_dispatch(dispatch.id);
        }
        None
    }
    fn is_wasm_image_directory(&self, def: DefId) -> bool {
        let decl = self.defs[def];
        if self.target.os() != jai_semantic_model::TargetOs::Wasm
            || decl.name.as_str() != "__jai_wasm_image_blocks"
        {
            return false;
        }
        // Authenticate the selected module and its loaded file from the admitted
        // snapshots. A same-named external in another module stays external.
        let unit = self.files[decl.file];
        let Some((_, entry)) = self.modules[unit.module].import else {
            return false;
        };
        let allocator = &self.sources[entry.0 as usize];
        let heap = &self.sources[unit.file.0 as usize];
        // Remapping can select these same files under a different search name.
        allocator.is_physical()
            && heap.is_physical()
            && allocator.bytes.as_ref()
                == include_bytes!("../../../modules/Default_Allocator/module.jai")
            && heap.bytes.as_ref() == include_bytes!("../../../modules/Default_Allocator/wasm.jai")
    }
    fn compiler_source_origin(&self, call: jai_ir::ExprRef) -> Option<jai_base::SourceOrigin> {
        let fragment = self.fragments.get(call.fragment.to_u32())?;
        let owner = self.owner(call.fragment);
        Some(jai_base::SourceOrigin {
            parent: jai_base::SourceOriginParent::External(self.source_capture(owner).clone()),
            call_site: fragment.expr_span(call.id),
            definition_site: None,
            label: "add_build_string".into(),
        })
    }
    fn expansion_fragment(&self, id: FragmentId) -> Option<&Fragment> {
        self.fragments.get(id.to_u32()).map(Box::as_ref)
    }
    fn runtime_entry_declaration(&self) -> Option<DefId> {
        self.runtime_bridge
    }
    fn procedure_facet(&self, proc: ProcId) -> Option<FacetKey> {
        self.procs.get(proc).map(|_| self.proc_facet(proc))
    }
    fn aggregate(&self, nominal: NominalId) -> Option<&AggregateShape> {
        match self.facets.get(FacetKey::AggregateShape(nominal))? {
            FacetSlot::Ready(Value::Shape(shape)) => Some(shape),
            _ => None,
        }
    }
    fn template_shape(
        &self,
        nominal: NominalId,
    ) -> Result<Option<&jai_check::TemplateShape>, FacetKey> {
        let key = FacetKey::TemplateShape(nominal);
        match self.facets.get(key) {
            Some(FacetSlot::Ready(Value::TemplateShape(shape))) => Ok(Some(shape)),
            _ if self.facets.is_registered(key) => Err(key),
            _ => Ok(None),
        }
    }
    fn template_nominal(&self, def: DefId) -> Option<NominalId> {
        Some(self.defs.get(def)?.nominal?.0)
    }
    fn reflected_type_argument(&self, ty: TypeId) -> Option<TypeId> {
        jai_check::body::reflected_type_argument(self, ty)
    }
    fn template_parameter_type(
        &self,
        instance: NominalId,
        template: &jai_check::TemplateShape,
        index: usize,
    ) -> Result<TypeId, jai_lower_jir::LowerError> {
        use jai_lower_jir::LowerError;
        let missing = || LowerError::InvalidInput("missing template parameter binding");
        let id = self
            .generic_scopes
            .struct_nominals
            .get(&instance)
            .ok_or_else(missing)?;
        let scope = self.generic_scopes.structs[*id].scope;
        let params = template.header.parameters();
        let name = params[index].name;
        // specialize_struct installs the complete row in order before admitting
        // members. Discarded or unnamed parameters can share a symbol.
        let direct = self.scopes[scope].direct_declarations_named(name);
        let def = match direct {
            [def] => *def,
            _ => {
                let ordinal = params[..index].iter().filter(|p| p.name == name).count();
                *direct.get(ordinal).ok_or_else(missing)?
            },
        };
        if !matches!(
            self.bindings.get(&def),
            Some(bootstrap::Binding::DependentConstant(..))
        ) {
            return Err(missing());
        }
        let key = FacetKey::Value(def);
        match self.facets.get(key) {
            Some(FacetSlot::Ready(Value::Const(_, ty))) => Ok(*ty),
            _ => Err(LowerError::MissingReadyFacet(key)),
        }
    }
    fn global(&self, def: DefId) -> Option<&Global> {
        match self.facets.get(FacetKey::Value(def))? {
            FacetSlot::Ready(Value::Global(plan)) => Some(plan),
            _ => None,
        }
    }
    fn debug_global(&self, def: DefId) -> Option<(&str, jai_base::DiagnosticSourceSpan)> {
        // Never attach stock heap metadata to an unrelated external of the same name.
        if !self.native_debug || self.is_wasm_image_directory(def) {
            return None;
        }
        let decl = self.defs[def];
        let name = decl.name.as_str();
        if name.is_empty() || name == "_" {
            return None;
        }
        let span =
            jai_base::DiagnosticSourceSpan::new(self.source_capture(decl.file).clone(), decl.span)
                .ok()?;
        Some((name, span))
    }
    fn compiler_reply_allocator(&self) -> Result<Option<(TypeId, ConstId)>, FacetKey> {
        let Some(context) = self.abi_nominal(AbiType::Context) else {
            return Ok(None);
        };
        // Checking the wrapper publishes the selected base, including a
        // replacement provider. This does not seal later #add_context fields.
        let base = self
            .abi_nominal(AbiType::ContextBase)
            .ok_or(FacetKey::AggregateShape(context))?;
        let shape = self
            .aggregate_shape(base)
            .map_err(|_| FacetKey::AggregateShape(base))?;
        Ok(shape
            .fields
            .iter()
            .find(|field| field.name.as_str() == "allocator")
            .and_then(|field| Some((field.ty, field.default?))))
    }
    fn global_storage_key(&self, def: DefId) -> Option<jai_jir::GlobalKey> {
        self.defs.get(def)?;
        // The shared VM may hold declarations with equal local indices from
        // multiple workspaces. Use the actual publishing workspace owner.
        Some(jai_jir::GlobalKey::new(
            UnitId(u32::try_from(self.owner.0).ok()?),
            jai_jir::GlobalDeclarationId(def.to_u32()),
        ))
    }

    fn global_by_storage_key(&self, key: &jai_jir::GlobalKey) -> Option<&Global> {
        let jai_jir::GlobalKey::File { declaration, .. } = key else {
            return None;
        };
        if declaration.0 == u32::MAX {
            return None;
        }
        let def = DefId::from_u32(declaration.0);
        (self.global_storage_key(def).as_ref() == Some(key))
            .then(|| self.global(def))
            .flatten()
    }

    fn source_path(&self, file: FileId) -> Option<&Path> {
        self.sources
            .get(file.0 as usize)
            .map(|source| source.path.as_path())
    }
    fn context_storage(&self) -> Option<jai_intern::FieldLayoutInput> {
        self.context.as_ref().map(ContextRegistry::current_storage)
    }
    fn context_extensions(&self) -> &[jai_check::ContextField] {
        self.context
            .as_ref()
            .map_or(&[], ContextRegistry::extension_fields)
    }
    fn context_field_index(&self, member: jai_check::ContextMemberRef) -> Option<u32> {
        match member {
            jai_check::ContextMember::BaseField(index) => Some(index),
            jai_check::ContextMember::ExtStorageField(index) => {
                let authored = self.abi_nominal(AbiType::Context)?;
                u32::try_from(self.aggregate_shape(authored).ok()?.fields.len())
                    .ok()?
                    .checked_add(index)
            },
            jai_check::ContextMember::ExtConstant(_) => None,
        }
    }
    fn abi_type(&self, role: AbiType) -> Option<TypeId> {
        self.abi_nominal(role).map(|id| self.pool.nominal(id).ty)
    }
}

impl Workspace {
    fn admit_request(
        &mut self,
        task: Task,
        target: WaitTarget,
        caller: &mut instantiation::Caller,
        draft: Option<&mut jai_check::BodyDraft>,
    ) -> Result<(), Diag> {
        let local = draft.and_then(|draft| {
            let mut local = draft.take_local_admission()?;
            for level in &mut local.levels {
                if let Some((fragment, table, changes)) =
                    draft
                        .resolve_level(self, level, |world| world.new_scope(None, ScopeKind::Block))
                {
                    self.publish_history(self.owner(fragment), table, task.span, changes);
                }
            }
            Some(local)
        });
        let result = match target {
            WaitTarget::InterceptName(name) => {
                self.intercept_names.insert(name);
                Ok(())
            },
            WaitTarget::ResumeDefault(site, origin) => self.admit_resumed_default(site, origin),
            WaitTarget::DefaultScope(key) => self.admit_default_scope(key),
            WaitTarget::Bake(def, id) => self.admit_bake(def, id, caller),
            WaitTarget::Specialize(key) => self.specialize(key, caller),
            WaitTarget::SpecializeStruct(def, args) => self.specialize_struct(def, args, caller),
            WaitTarget::Expand(site, proc) => self.admit_expansion(task, site, proc),
            WaitTarget::ExpandFor(site, proc) => self.admit_for_expansion(task, site, proc),
            WaitTarget::Facet(FacetKey::ComptimeEval(EvalKey::SignatureType(key))) => {
                self.admit_template_default(key, caller)
            },
            WaitTarget::ModifyHook(key) | WaitTarget::Facet(FacetKey::ModifyHook(key)) => {
                self.admit_modify(key, caller)
            },
            WaitTarget::CaptureCode(site) => self.admit_code(task, site, local.unwrap_or_default()),
            WaitTarget::Facet(key @ FacetKey::FieldType(owner, name)) => {
                if !self.facets.is_registered(key) {
                    let input = self.field_input(owner, name);
                    self.register(
                        self.owner(input.site.fragment),
                        input.fragment.stmt_span(input.site.id),
                        key,
                        Lane::Pure,
                        2,
                        owner.to_u32(),
                    );
                }
                Ok(())
            },
            WaitTarget::Facet(FacetKey::CodeType(code)) => self.admit_code_type(code),
            WaitTarget::Facet(key @ FacetKey::BodyCheck(proc, _)) => {
                if !self.facets.is_registered(key) {
                    let source = self.procs[proc];
                    self.register(source.file, source.span, key, Lane::Pure, 4, proc.to_u32());
                }
                Ok(())
            },
            WaitTarget::AdmitInsert(request) => match self.admit_insert(request) {
                Ok(()) => Ok(()),
                Err(insertions::InsertFailure::Admission(message)) => Err(message),
                Err(insertions::InsertFailure::Syntax(cause)) => return Err(cause),
            },
            WaitTarget::AggregateMembers(site) => self.admit_member_region(task, site),
            WaitTarget::LocalVariant(request) => self.admit_local_variant(request),
            WaitTarget::LocalRun(request, usage) => {
                self.admit_local_run(caller, request, usage, local.unwrap_or_default())
            },
            WaitTarget::LocalImport(site) => self.admit_local_import(task, site, local),
            WaitTarget::LocalNamespaceUsing(request) => {
                self.admit_local_namespace_using(task, request, local)
            },
            WaitTarget::LocalProcedure(site) => {
                self.admit_local_procedure(caller, site, local.unwrap_or_default())
            },
            WaitTarget::PublishLocalPrefix(key, layer, name) if !self.barrier_ready(target) => {
                // A forward reader publishes only its spelling. Keep this view
                // separate from the anchor until the full source position wins.
                let level = local.and_then(|mut request| request.levels.pop());
                let table = if let Some(symbol) = name {
                    let view = match layer {
                        jai_check::LocalImportLayer::Extend(view) if level.is_none() => view,
                        _ => self.local_import_layer(layer),
                    };
                    self.local_prefixes
                        .get_mut(&key)
                        .expect("admitted position")
                        .pending
                        .as_mut()
                        .expect("pending position")
                        .resolved
                        .insert(symbol, view);
                    view
                } else {
                    self.local_prefixes[&key].anchor
                };
                if let Some(level) = level {
                    let file = self.owner(key.site.fragment);
                    for (name, capture) in level.direct {
                        self.publish_local_capture(file, table, task.span, name, capture);
                    }
                    if level.promoted.is_empty() {
                        Ok(())
                    } else {
                        let target = self.new_scope(None, ScopeKind::Block);
                        for (name, capture) in level.promoted {
                            self.publish_local_capture(file, target, task.span, name, capture);
                        }
                        self.publish_using_edge(
                            task,
                            table,
                            ResolvedUsing::Scope {
                                target,
                                filter: jai_check::UsingFilter::All,
                            },
                            &Map::default(),
                        )
                    }
                } else {
                    Ok(())
                }
            },
            WaitTarget::AdmitLocalPrefix(key) => {
                if !self.local_prefixes.contains_key(&key) {
                    let bound = local
                        .and_then(|admission| admission.prefix_footprint)
                        .expect("a forward reservation includes its predecessor");
                    let parent = match bound.previous {
                        jai_check::LocalImportLayer::Extend(view) => self.scopes[view].parent,
                        jai_check::LocalImportLayer::Child(parent) => Some(parent),
                    };
                    let scope = self.new_scope(parent, ScopeKind::PendingImports(key));
                    self.local_prefixes.insert(key, PrefixReservation {
                        anchor: scope,
                        owner: task.key,
                        pending: Some(bound),
                    });
                }
                Ok(())
            },
            WaitTarget::AnonymousProcedure(site) => {
                self.admit_anonymous_procedure(caller, site, local.unwrap_or_default())
            },
            WaitTarget::ProcedureType(site) => {
                self.admit_procedure_type(site, local.unwrap_or_default())
            },
            WaitTarget::AnonymousType(site) => {
                self.admit_anonymous_type(caller, site, local.unwrap_or_default())
            },
            _ => return Ok(()),
        };
        result.map_err(|message| {
            let (file, span) = if target.is_specialization_request()
                || matches!(target, WaitTarget::AnonymousType(_))
                || caller.in_default()
            {
                caller.site
            } else {
                (task.file, task.span)
            };
            diagnostic(file, span, "ADMISSION", message)
        })
    }
}

impl Executor for Workspace {
    type Value = Value;
    type Coordinator = Comptime;
    fn facet_label(&self, key: FacetKey) -> String {
        let def = match key {
            FacetKey::Value(def)
            | FacetKey::Header(HeaderKey::Decl(def))
            | FacetKey::Nominal(NominalKey::Decl(def)) => Some(def),
            FacetKey::AggregateShape(id) | FacetKey::TemplateShape(id) => {
                self.nominal_defs.get(&id).copied()
            },
            FacetKey::FieldType(_, name) => return format!("type of field `{name}`"),
            FacetKey::BodyCheck(proc, _) => {
                return match self.procs[proc].origin {
                    ProcOrigin::Run(eval) => format!(
                        "result type of {}",
                        self.evaluations[eval].source.diagnostic_directive()
                    ),
                    ProcOrigin::ParameterDefault(_) => "parameter default".into(),
                    _ => "inferred result type".into(),
                };
            },
            FacetKey::ComptimeEval(EvalKey::Site(eval)) => {
                return self.evaluations[eval].source.diagnostic_directive().into();
            },
            FacetKey::ComptimeEval(EvalKey::SignatureType(key)) => {
                return format!("parameter type of `{}`", self.defs[key.decl].name);
            },
            FacetKey::MemberSelection(site) => {
                let ir = self
                    .fragments
                    .get(site.fragment.to_u32())
                    .expect("member site");
                let directive = match ir.stmt(site.id) {
                    jai_ir::StmtView::If(_) => "#if",
                    jai_ir::StmtView::Using { .. } => "using",
                    _ => "#insert",
                };
                return format!("aggregate `{directive}`");
            },
            FacetKey::Body(proc, _) => match self.procs[proc].origin {
                ProcOrigin::Declaration(def) => Some(def),
                ProcOrigin::Specialized(id) => Some(self.instances[id].def),
                ProcOrigin::Run(eval) => {
                    return format!(
                        "operand of {}",
                        self.evaluations[eval].source.diagnostic_directive()
                    );
                },
                ProcOrigin::Assert(_) => return "condition of `#assert`".into(),
                ProcOrigin::Modify(key) => {
                    return format!("`#modify` body for `{}`", self.defs[key.decl].name);
                },
                ProcOrigin::ParameterDefault(_) => return "parameter default".into(),
                ProcOrigin::Anonymous(_) => return "anonymous procedure".into(),
            },
            _ => None,
        };
        def.map_or_else(
            || format!("{key:?}"),
            |def| format!("`{}`", self.defs[def].name),
        )
    }
    fn facets(&self) -> &FacetTable<Value> {
        &self.facets
    }
    fn defer_selector(&mut self, site: jai_check::StmtRef) -> bool {
        self.defer_member(site, SelectorActivation::Start)
    }
    fn defer_selector_eval(&mut self, eval: EvalId) -> bool {
        self.evaluations[eval]
            .source
            .selector()
            .is_some_and(|site| self.defer_member(site, SelectorActivation::Resume(eval)))
    }
    fn has_deferred_selectors(&self) -> bool {
        self.aggregate_names.has_deferred_members()
    }
    fn take_selector_work(&mut self) -> Option<FacetKey> {
        self.next_member_work()
    }
    fn prepare_pure(&mut self, task: Task, draft: Option<&mut jai_check::BodyDraft>) {
        if let FacetKey::Value(def) = task.key {
            self.select_program_reader(def);
        }
        if let FacetKey::Value(def) = task.key
            && let Some(site) = self.enum_variant(def)
        {
            self.prepare_enum_reader(site.owner, def);
        }
        if let FacetKey::AggregateShape(owner) = task.key {
            self.resume_field_prefix(owner, draft);
        }
        if let FacetKey::AggregateShape(nominal) | FacetKey::TemplateShape(nominal) = task.key {
            self.index_aggregate_namespace(nominal);
        }
    }
    fn pure(&self, task: Task, draft: Option<Box<jai_check::BodyDraft>>) -> Report {
        let mut report = self.check(task, draft);
        self.constant_demands(&mut report);
        report
    }
    fn limit_optional_work(&mut self, scheduled_errors: usize) {
        if self.dead_code_elimination == DeadCodeElimination::NONE
            && scheduled_errors
                + self
                    .diags
                    .iter()
                    .filter(|d| d.severity == jai_core::DiagSeverity::Error)
                    .count()
                >= crate::diagnostics::PRIMARY_ERROR_LIMIT
        {
            // A failed build can shed future optional module work. Never
            // retract scheduled roots or change the published options.
            self.dead_code_elimination = DeadCodeElimination::MODULES_ONLY;
        }
    }
    fn coordinator(&mut self, ctfe: &mut Comptime, task: Task, opened: &mut Opened) -> Report {
        // In particular, Context contributions are scope mutators. Never
        // reuse a batch's descriptor snapshot after admitting a new field.
        if !matches!(task.key, FacetKey::ComptimeEval(EvalKey::Site(_))) {
            self.ctfe_batch = None;
        }
        self.causal_birth += 1;
        let report = self.effect(ctfe, task, opened);
        opened.extend(self.opened_names.drain(..));
        report
    }
    fn flush_bypasses(&mut self, bypasses: Vec<PendingBypass>) {
        for bypass in bypasses {
            if let jai_check::ObservedAnswer::FieldAbsent(site) = bypass.observed {
                self.record_field_fallback(bypass.scope, site, bypass.symbol);
            } else if matches!(
                self.scopes[bypass.scope].kind,
                ScopeKind::AggregateMembers(_)
            ) {
                self.protect_member(bypass.scope, bypass.symbol);
            } else {
                self.scopes[bypass.scope].record_bypass(bypass);
            }
        }
    }
    fn forward_partial(&mut self, caller: FacetKey, dependency: FacetKey) -> bool {
        self.forward_field_prefix(caller, dependency)
    }
    fn before_publish(
        &mut self,
        task: Task,
        report: &mut Report,
        opened: &mut Opened,
        recheck: &mut Vec<Recheck>,
    ) {
        // Pure work cannot mutate the registry. Admit new identities at
        // commit and park only on the underlying producer, never on a
        // caller's inline default path. Retain the path for diagnostics.
        let mut failed = None;
        if let Outcome::Blocked(WaitTarget::InferenceInput(owner, name), span) = report.outcome {
            report.outcome = if self.probe_reader(task.key, owner) {
                if let FacetKey::BodyCheck(proc, rev) | FacetKey::Body(proc, rev) = task.key
                    && let Some(draft) = &mut report.draft
                    && let Some(fragment) = self.revision_fragment(proc, rev)
                    && let Some(prefix) = draft.take_suspended_reads(fragment)
                {
                    self.retries.prefixes.insert(task.key, prefix);
                }
                Outcome::InferenceInput(owner, name)
            } else {
                // A running VM may have requested metadata, or a completed
                // hook may be checking its outputs. Neither can restart.
                self.pending_evaluations.remove(&task.key);
                Outcome::error(diagnostic(
                    task.file,
                    span,
                    "JAI_CHECK",
                    format!("cannot infer `${name}`"),
                ))
            };
        } else if let Outcome::Blocked(target, span) = &mut report.outcome {
            let mut caller = instantiation::Caller::new(task.key, (task.file, *span), *target);
            *target = self.underlying_wait(*target);
            if let Err(diag) =
                self.admit_request(task, *target, &mut caller, report.draft.as_deref_mut())
            {
                failed = Some(caller);
                report.outcome = Outcome::error(diag);
            }
        }
        // A detached reader can need this environment while its owner is
        // parked on the very same header or default. Ask once per position,
        // never on admission alone. The publisher wakes precisely its readers.
        if let Outcome::Blocked(target, span) = report.outcome {
            if self.check_unused {
                self.demand_unused_local(target, &mut report.demands);
            }
            match target {
                WaitTarget::LocalImport(request) => {
                    // Demand the whole group once, before resuming the block.
                    // Wildcard impacts hold dependent lookups until indexing;
                    // independent files need not restart the body one by one.
                    if let Some(AdmittedLocalImport::Loads { mutations, .. }) =
                        self.local_imports.get_mut(&request)
                    {
                        report.demands.extend(
                            std::mem::take(mutations)
                                .into_iter()
                                .map(FacetKey::ScopeMutator),
                        );
                    }
                },
                WaitTarget::AggregateNamespace(owner) => {
                    // The shape still owns field checks and assertions, but a
                    // field may depend on the very name we're looking up.
                    self.index_aggregate_namespace(owner);
                    if self.barrier_ready(target) {
                        report.demands.push(FacetKey::AggregateShape(owner));
                    } else {
                        // Body lowering failed. Wait for its source error, not
                        // the empty storage result of an unbound template.
                        let template = FacetKey::TemplateShape(owner);
                        let shape = if self.facets.is_registered(template) {
                            template
                        } else {
                            FacetKey::AggregateShape(owner)
                        };
                        report.outcome = self.wait(shape.into(), span).outcome;
                    }
                },
                WaitTarget::ReadLocalProcedure(site, owner) if !self.barrier_ready(target) => {
                    self.request_lexical(LexicalRequest::Procedure(site, owner), recheck);
                },
                WaitTarget::LocalProcedure(jai_check::LocalCallable::Named(site)) => {
                    self.open_procedure(site, opened);
                },
                WaitTarget::ReadLocalPrefix(key, name) if !self.barrier_ready(target) => {
                    self.request_lexical(LexicalRequest::Prefix(key, name), recheck);
                },
                WaitTarget::PublishLocalPrefix(key, _, Some(name)) => {
                    self.open_prefix(key, Some(name), opened);
                },
                WaitTarget::PublishLocalPrefix(key, layer, None) if !self.barrier_ready(target) => {
                    self.open_prefix(key, None, opened);
                    let reservation = self.local_prefixes.get_mut(&key).expect("admitted prefix");
                    let anchor = reservation.anchor;
                    reservation.pending = None;
                    let (parent, kind) = match layer {
                        jai_check::LocalImportLayer::Child(parent) => {
                            (Some(parent), ScopeKind::Block)
                        },
                        jai_check::LocalImportLayer::Extend(view) => {
                            (self.scopes[view].parent, ScopeKind::LocalImports(view))
                        },
                    };
                    self.scopes[anchor].parent = parent;
                    self.scopes[anchor].kind = kind;
                },
                _ => {},
            }
        }
        if let FacetKey::AggregateShape(owner) = task.key {
            self.commit_field_prefix(owner, report);
        }
        if let FacetKey::MemberSelection(site) = task.key
            && let Outcome::Ready(Value::MemberSelection(selection)) = &mut report.outcome
            && let Err(diag) = self.publish_selection(task, site, selection, recheck)
        {
            report.outcome = Outcome::error(diag);
        }
        self.commit_local_captures(task, report, recheck);
        if let FacetKey::Value(def) = task.key
            && let Outcome::Ready(Value::Const(id, ty)) = report.outcome
            && let Err(message) = self.publish_program_argument(def, (id, ty), recheck)
        {
            report.outcome =
                Outcome::error(diagnostic(task.file, task.span, "MODULE_ARGUMENT", message));
        }
        let result = &mut report.outcome;
        if let Outcome::Ready(Value::Header(header)) = result
            && let FacetKey::Header(HeaderKey::Decl(def)) = task.key
        {
            match header.as_mut() {
                Header::Aggregate(header) if !header.parameters().is_empty() => {
                    self.register(
                        self.defs[def].file,
                        task.span,
                        FacetKey::TemplateShape(header.nominal),
                        Lane::Pure,
                        2,
                        def.to_u32(),
                    );
                },
                Header::Procedure(header) => {
                    self.register_parameter_defaults(def, header);
                    if let Some(linkage) = header.foreign() {
                        let decl = self.defs[def];
                        if linkage.library.is_some() {
                            self.publish_foreign(def);
                        } else if Some(self.files[decl.file].module) == self.runtime
                            && decl.name.as_str() == "__jai_entry_point"
                        {
                            self.runtime_bridge = Some(def);
                        }
                    }
                },
                Header::ForeignLibrary {
                    path,
                    system,
                    link_always,
                    selection,
                } => {
                    if let Err(message) =
                        self.publish_library(def, path, *system, *link_always, *selection)
                    {
                        *result =
                            Outcome::error(diagnostic(task.file, task.span, "LIBRARY", message));
                    }
                },
                _ => {},
            }
        }
        if let Outcome::Ready(Value::Header(header)) = result
            && let FacetKey::Header(
                key @ (HeaderKey::Instance(instance) | HeaderKey::ArrowInputs(instance)),
            ) = task.key
            && let Header::Procedure(header) = header.as_mut()
        {
            if key == self.instance_inputs(instance) {
                self.register_instance_defaults(instance, header);
            }
            // Project once after registering defaults. Arrow inputs can already
            // answer a passive #this query; only Instance has the final result.
            header.finalize_callable(
                &self.pool,
                self.instances[instance].bindings(&self.instances),
            );
        }
        if let Outcome::Ready(Value::Body(body)) = result {
            self.diags.append(&mut body.warnings);
            if let ProcOrigin::ParameterDefault(id) = self.procs[body.proc].origin
                && matches!(body.result, jai_check::BodyResult::Ordinary)
            {
                self.default_recipes[id].publish(&self.pool, body);
            }
        }
        if let Outcome::Ready(Value::Shape(shape)) = result {
            if let Err(error) = self
                .pool
                .publish_nominal_layout(shape.ty, shape.layout.clone())
            {
                *result = Outcome::error(diagnostic(
                    task.file,
                    task.span,
                    "LAYOUT",
                    error.to_string(),
                ));
            } else if self.abi_nominal(AbiType::Context) == Some(shape.nominal)
                && let Err(error) = self.seed_context(shape)
            {
                *result = Outcome::error(diagnostic(task.file, task.span, "CONTEXT", error));
            } else {
                if self.check_unused {
                    self.demand_unused_members(shape.nominal, &mut report.demands);
                }
                self.publish_assertions(
                    shape.nominal,
                    &std::mem::take(&mut shape.assertions),
                    &mut report.demands,
                );
            }
        }
        if let Outcome::Ready(value) = result {
            self.publish_typechecked(task.key, value);
        } else if let Outcome::Error(errors) = result {
            for diag in errors.iter_mut() {
                self.explain_specialization(task.key, failed.as_ref(), diag);
            }
        }
    }
    fn permit_cyclic_read(
        &mut self,
        consumer: FacetKey,
        target: WaitTarget,
        span: TextRange,
        permission: SelectorRead,
    ) -> bool {
        match target {
            WaitTarget::Facet(FacetKey::ScopeMutator(producer)) => {
                self.permit_cyclic_lookup(consumer, producer)
            },
            WaitTarget::Facet(FacetKey::MemberSelection(site))
                if self
                    .active_owner(site)
                    .is_some_and(|owner| self.field_owner(consumer) == Some(owner)) =>
            {
                self.permit_member_input(site, consumer, span, permission)
            },
            _ => false,
        }
    }
    fn abandon(&mut self, task: Task) -> Opened {
        self.pending_evaluations.remove(&task.key);
        if let FacetKey::AggregateShape(owner) = task.key {
            self.resume_field_prefix(owner, None);
            self.finish_field_sources(owner);
        }
        if let FacetKey::ScopeMutator(id) = task.key {
            self.finish_context_producer(id);
            return self.finish_impact(id);
        }
        SmallVec::new()
    }
    fn barrier_ready(&self, target: WaitTarget) -> bool {
        match target {
            WaitTarget::ResumeDefault(site, origin) => {
                self.generic_scopes.resumed.contains_key(&(site, origin))
            },
            WaitTarget::DefaultScope(key) => self.generic_scopes.default_scopes.contains_key(&key),
            WaitTarget::Bake(def, id) => self.bakes.admitted.contains_key(&(def, id)),
            WaitTarget::Specialize(key) => self.specialized_header(key).is_ok(),
            WaitTarget::SpecializeStruct(def, args) => {
                self.generic_scopes.struct_keys.contains_key(&(def, args))
            },
            WaitTarget::Expand(site, proc) => self.expansions.contains_key(&(site, proc)),
            WaitTarget::ExpandFor(site, proc) => self
                .generic_scopes
                .for_expansions
                .contains_key(&(site, proc)),
            WaitTarget::ModifyHook(key) => self.modify_hooks.contains_key(&key),
            WaitTarget::CaptureCode(site) => self.insertions.sites.contains_key(&site),
            WaitTarget::AdmitInsert(request) => self.insertions.requests.contains_key(&request),
            WaitTarget::AggregateNamespace(owner) => self.ready_aggregate_scope(owner).is_ok(),
            WaitTarget::AggregateMembers(site) => {
                self.aggregate_names.inline_regions.contains(&site)
            },
            WaitTarget::LocalVariant(request) => self.local_variants.contains_key(&request),
            WaitTarget::LocalRun(request, _) => self.local_runs.get(request).is_some(),
            WaitTarget::LocalImport(site) => self.local_imports.contains_key(&site),
            WaitTarget::LocalNamespaceUsing(request) => {
                self.local_namespace_scopes.contains_key(&request)
            },
            WaitTarget::LocalProcedure(site) => self.local_procs.contains_key(&site),
            WaitTarget::ReadLocalProcedure(site, _) => self
                .local_procs
                .contains_key(&jai_check::LocalCallable::Named(site)),
            WaitTarget::AdmitLocalPrefix(key) => self.local_prefixes.contains_key(&key),
            WaitTarget::ReadLocalPrefix(key, name)
            | WaitTarget::PublishLocalPrefix(key, _, Some(name)) => self.local_prefixes[&key]
                .pending
                .as_ref()
                .is_none_or(|bound| bound.resolved.contains_key(&name)),
            WaitTarget::PublishLocalPrefix(key, _, None) => {
                self.local_prefixes[&key].pending.is_none()
            },
            WaitTarget::AnonymousProcedure(site) => self.anonymous_proc_map.contains_key(&site),
            WaitTarget::ProcedureType(id) => self.procedure_types.parameters(id).is_ok(),
            WaitTarget::AnonymousType(site) => self.aggregate_names.anonymous.contains_key(&site),
            WaitTarget::ScopeMutators(scope) => self.scopes[scope].pending_mutators() == 0,
            WaitTarget::Placeholder(scope, name) => !self.scopes[scope].has_placeholder(name),
            WaitTarget::ContextFrontier => self
                .context
                .as_ref()
                .is_some_and(|context| context.final_layout().is_ok()),
            _ => false,
        }
    }
    fn program_default(&self, key: FacetKey) -> Option<crate::scheduler::Setting> {
        self.unsupplied_program_parameter(key)
    }
    fn take_setting_changes(&mut self) -> crate::scheduler::SettingChanges {
        std::mem::take(&mut self.setting_changes)
    }
    fn possible_offers(
        &self,
        id: MutatorId,
        offers: &mut crate::scheduler::PossibleOffers,
    ) -> bool {
        self.collect_program_offers(id, offers)
    }
    fn alternative_producers(&self, reader: FacetKey) -> &[FacetKey] {
        self.program_suppliers(reader)
    }
    fn barrier_producers(&self, target: WaitTarget) -> SmallVec<[FacetKey; 4]> {
        match target {
            WaitTarget::ReadLocalProcedure(_, owner) => {
                smallvec::smallvec![owner.task]
            },
            WaitTarget::ReadLocalPrefix(key, _) => self
                .local_prefixes
                .get(&key)
                .map(|position| position.owner)
                .into_iter()
                .collect(),
            WaitTarget::ScopeMutators(scope) => self.scopes[scope]
                .active_mutators()
                .iter()
                .copied()
                .map(FacetKey::ScopeMutator)
                .collect(),
            _ => SmallVec::new(),
        }
    }
    fn seal_barrier(&mut self, target: WaitTarget, blame: Task) -> bool {
        if target != WaitTarget::ContextFrontier {
            return false;
        }
        self.context.as_mut().is_some_and(|context| {
            context.open_producers() == 0
                && context.final_layout().is_err()
                && context
                    .seal(jai_check::ContextSealer {
                        file: blame.file,
                        span: blame.span,
                    })
                    .is_ok()
        })
    }
}

const _: () = {
    const fn assert_shared<T: Send + Sync>() {}
    assert_shared::<Workspace>();
};

/// Filtering applies only to TYPECHECKED. Even SKIP_ALL must receive file events.
struct SourceIntercept {
    // Unobserved header transitions for a signatures-only subscription.
    // A Decl header has one terminal facet, identified by DefId alone.
    signatures: Option<Vec<DefId>>,
    specialized_bodies: bool,
    skip_imports: bool,
    interest: jai_comptime_protocol::TypecheckedInterest,
    events: Vec<crate::session::CompilerMessage>,
}
