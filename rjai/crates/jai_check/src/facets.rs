//! Write-once fact keys and the nonblocking boundary to the coordinator.

use jai_base::{FileId, TextRange};
use jai_core::{SymId, define_index};
use jai_intern::{
    ConstId, InternPool, ModifyInputsId, NominalId, PolyArg, PolyArgsId, ProcSigId,
    SyntaxContextId, TargetLayoutSpec, TypeId,
};
use jai_ir::{
    Builtin, DirectiveRef, ExprRef, Fragment, FragmentId, InsertHooks, LocalStmtId, NodeRef,
    TypedNodeRef,
};
use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::scope::{LookupKind, ObservedAnswer};
use crate::{AggregateShape, ContextRegistry, Header, ResolvedUsing, Scope, UsingEdge};

macro_rules! handles {
    ($($name:ident),* $(,)?) => { $(define_index!(pub struct $name, unordered);)* };
}
pub use jai_intern::{CodeId, DefId, ProcId};
pub use jai_ir::ScopeId;

handles!(
    ModuleInstanceId,
    ScopeFileId,
    UsingEdgeId,
    MutatorId,
    PokeId,
    ProcedureTypeId,
    ProcInstId,
    PolyStructInstId,
    EvalId,
    DefaultWaitId,
    ArgumentContextId,
    WorkspaceId,
    DiagId,
    LocalSlotId
);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NominalKey {
    Decl(DefId),
    Instance(PolyStructInstId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HeaderKey {
    Decl(DefId),
    Instance(ProcInstId),
    /// Parameter list shared by an inferred arrow's body and its defaults.
    /// Only `Instance` has the completed result, inferred by `BodyCheck(proc, 0)`.
    ArrowInputs(ProcInstId),
}

/// A default in an aggregate template, evaluated with a specific argument prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TemplateDefaultKey {
    pub decl: DefId,
    param: u32,
    pub prefix: PolyArgsId,
}

impl TemplateDefaultKey {
    /// `param` is the flattened authored parameter index in `decl`.
    pub fn new(decl: DefId, prefix: PolyArgsId, param: u32) -> Self {
        Self {
            decl,
            param,
            prefix,
        }
    }

    pub fn parameter_index(self) -> usize {
        self.param as usize
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EvalKey {
    Site(EvalId),
    SignatureType(TemplateDefaultKey),
}

const _: () = assert!(size_of::<EvalKey>() <= 12);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ModifyKey {
    pub decl: DefId,
    pub inputs: ModifyInputsId,
}

/// The same literal and type arguments can produce different executable ABIs.
/// `signature` is the template before substitution, never a caller's type hint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ProcInstanceKey {
    pub decl: DefId,
    pub args: PolyArgsId,
    pub signature: ProcSigId,
}

pub type StmtRef = TypedNodeRef<LocalStmtId>;

/// A selected assertion belongs to its concrete member or insertion scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AggregateAssertion {
    pub site: StmtRef,
    pub scope: ScopeId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalCallable {
    Named(LocalProcRef),
    Literal {
        fragment: FragmentId,
        expr: jai_ir::LocalExprId,
        owner_scope: ScopeId,
        context: Option<ArgumentContextId>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LocalProcRef {
    pub fragment: FragmentId,
    pub decl: jai_ir::LocalDeclId,
    pub owner_scope: ScopeId,
}

/// A live block can admit its indexed site directly. After a temporary
/// selection ends, only its enclosing statement can reproduce the site.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LocalDeclOwner {
    pub task: FacetKey,
    pub(crate) container: Option<StmtRef>,
}

/// The declaring site is in the generated fragment, but only the owner of
/// the enclosing projection can replay it once the child draft is gone.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RequestedConstant {
    pub site: StmtRef,
    pub name: SymId,
    pub owner: LocalDeclOwner,
}

/// Detached work for a fragment. A temporary declaration is reached via
/// its containing statement, which may be in a different fragment. A live
/// procedure can also be admitted directly in the declaring activation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LexicalRequest {
    Constant(RequestedConstant),
    Procedure(LocalProcRef, LocalDeclOwner),
    Prefix(LocalPrefix, SymId),
}

impl RequestedConstant {
    pub fn producer(self) -> FragmentId {
        self.owner.container.unwrap_or(self.site).fragment
    }
}

impl LexicalRequest {
    pub fn replay_fragment(self) -> Option<FragmentId> {
        let Self::Procedure(site, owner) = self else {
            return None;
        };
        let fragment = owner.container?.fragment;
        (fragment != site.fragment).then_some(fragment)
    }
}

/// Import contributions preceding a particular declaration in one activation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LocalPrefix {
    pub site: StmtRef,
    pub activation: ScopeId,
}

impl LocalPrefix {
    pub fn producer(self, footprint: &crate::PrefixFootprint) -> FragmentId {
        footprint.container.unwrap_or(self.site).fragment
    }
}

/// A registered alias for diagnostics, even if its module is still pending.
/// Only a name-based import supplies a second spelling for the alias.
pub struct ImportAlias<'a> {
    pub module_name: Option<&'a str>,
    pub location: (FileId, TextRange),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalImport {
    Named(DirectiveRef),
    Bare {
        site: DirectiveRef,
        layer: LocalImportLayer,
    },
    Load {
        site: DirectiveRef,
        /// Prefix projection can omit unrelated views. Only the activation
        /// and first directive identify the files, not their lexical layer.
        activation: ScopeId,
        layer: LocalImportLayer,
    },
}

impl LocalImport {
    pub fn site(self) -> DirectiveRef {
        match self {
            Self::Named(site) | Self::Bare { site, .. } | Self::Load { site, .. } => site,
        }
    }
}

/// A new block shadows outer views. Within a block each successive snapshot
/// extends the preceding one without changing the rank of earlier imports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalImportLayer {
    Child(ScopeId),
    Extend(ScopeId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalNamespace {
    Module(ModuleInstanceId),
    Aggregate(NominalId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LocalNamespaceUsing {
    /// A formal has no using statement; its unfiltered view depends only on layer and target.
    pub site: Option<StmtRef>,
    pub layer: LocalImportLayer,
    pub filter_constant: Option<ConstId>,
    pub target: LocalNamespace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalImportBinding {
    pub module: ModuleInstanceId,
    /// A private lexical layer for a bare import or local file set.
    pub scope: Option<ScopeId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LocalRun {
    pub site: DirectiveRef,
    /// The enclosing activation, not its current import snapshot. A forward
    /// read may omit unrelated views; the views needed by this operand are
    /// captured at admission, not part of the effect's identity.
    pub activation: ScopeId,
    pub context: Option<ArgumentContextId>,
    pub kind: LocalRunKind,
}

/// The same evaluation machinery serves ordinary local `#run` and generators.
/// Blocks need a result contract while checking returns; expressions infer it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalRunKind {
    Ordinary,
    InsertExpression,
    InsertBody(ProcSigId),
}

/// A signature check and an executable body can consume different children
/// before either can finish checking the same #run occurrence.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RunCheck {
    Signature,
    Executable,
}

impl RunCheck {
    pub fn facet(self, proc: ProcId, revision: u16) -> FacetKey {
        match self {
            Self::Signature => FacetKey::BodyCheck(proc, revision),
            Self::Executable => FacetKey::Body(proc, revision),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RunResult {
    pub ty: TypeId,
    pub value: ConstId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LocalVariant {
    pub site: LocalProcRef,
    pub name: jai_core::SymId,
    pub underlying: TypeId,
    pub flags: jai_intern::VariantFlags,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BakeBinding {
    pub name: SymId,
    pub ty: TypeId,
    pub value: ConstId,
    /// Callback annotation retained when the formal becomes a lexical constant.
    pub interface: Option<crate::ParameterInterface>,
    /// A formal is removed from the callable surface. A binder only fixes its type/value.
    pub formal: bool,
}

/// Type deduction and remapping can demand an embedded aggregate shape.
/// Complete both before asking the coordinator to publish a baked callable.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BakeRequest {
    pub bound: Box<[BakeBinding]>,
    /// Deductions remain binding even for unsupplied $ formals.
    pub names: Box<[(SymId, PolyArg)]>,
    /// Captured slots awaiting type evidence from a later bake or call.
    pub pending_types: Box<[TypeId]>,
    pub signature: ProcSigId,
}

/// A signature fragment can be shared by different parameter prefixes.
/// The nominal belongs to one activation, not to the source alone or to
/// a particular import view used while checking it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AnonymousTypeRef {
    pub fragment: FragmentId,
    pub id: jai_ir::LocalAggregateId,
    pub activation: ScopeId,
    pub context: Option<ArgumentContextId>,
}

/// A type probe can establish a nominal identity, or infer the body of an
/// arrow. Only a callback with committed inputs needs the latter link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InferredDefault {
    pub scope: ScopeId,
    pub callback: Option<ProcId>,
}

/// Runtime recipes use the selected prefix, preserving occurrences already
/// consumed during type inference or evaluation, never a speculative probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DefaultOrigin {
    Inferred {
        fragment: FragmentId,
        input: InferredDefault,
    },
    Evaluated {
        fragment: FragmentId,
        scope: ScopeId,
        inferred: Option<InferredDefault>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AnonymousProcRef {
    pub fragment: FragmentId,
    pub expr: jai_ir::LocalExprId,
    pub owner_scope: ScopeId,
    /// An inline default can be inferred and then captured at a more
    /// complete prefix, even before a runtime recipe exists.
    pub inferred: Option<ProcId>,
    pub context: Option<ArgumentContextId>,
    pub signature: ProcSigId,
    pub infer_return: bool,
    pub policy: jai_base::ProcedurePolicy,
}

/// A procedure annotation belongs to its lexical instance, not the shared ABI.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ProcedureTypeRef {
    pub fragment: FragmentId,
    pub header: jai_ir::LocalProcId,
    pub scope: ScopeId,
    pub context: Option<ArgumentContextId>,
    pub signature: ProcSigId,
}

/// Capture identity is a source occurrence in a fragment, not its spelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CodeSite {
    Quoted(ExprRef),
    /// Definition syntax belongs to the resolved declaration, not the querying expression.
    Definition(DefId),
    Argument(ExprRef),
    ForBody(StmtRef),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CodeCapture {
    pub site: CodeSite,
    /// A declaration fragment is shared by signature default probes. Retain
    /// the row that owns the quote rather than the task that requested it.
    pub default_activation: Option<ScopeId>,
    pub context: Option<ArgumentContextId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum InsertOperand {
    Code(CodeId),
    Text(ConstId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InsertRequest {
    pub site: DirectiveRef,
    /// Effective lexical scope at the insertion, including local imports.
    pub insertion_scope: ScopeId,
    pub operand: InsertOperand,
    pub scope: jai_ir::InsertScope<CodeId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FacetKey {
    ModuleInstance(ModuleInstanceId),
    FileIndex(ScopeFileId),
    ScopeMutator(MutatorId),
    UsingEdge(UsingEdgeId),
    PokeDirective(PokeId),
    Nominal(NominalKey),
    Header(HeaderKey),
    AggregateShape(NominalId),
    /// Active aggregate directive; publishes its selected child roots, not layout.
    MemberSelection(StmtRef),
    /// A named storage target whose type is needed before selection ends.
    FieldType(NominalId, SymId),
    /// A source template's symbolic members, never instance storage.
    TemplateShape(NominalId),
    AggregateAssert(AggregateAssertion),
    Value(DefId),
    Body(ProcId, u16),
    /// Validate a detached expression in its defining environment without
    /// materializing its runtime arguments or publishing an executable body.
    BodyCheck(ProcId, u16),
    ComptimeEval(EvalKey),
    ModifyHook(ModifyKey),
    CodeType(CodeId),
    /// Optional callback result for an observed, unevaluated call.
    QuotedCall(CodeId),
}

impl FacetKey {
    /// Lexical owner only. Different checks of the same expression have
    /// independent drafts, waits and products.
    pub fn enclosing_procedure(self) -> Option<ProcId> {
        match self {
            Self::Body(proc, _) | Self::BodyCheck(proc, _) => Some(proc),
            _ => None,
        }
    }
}

/// Only a suspended provider may carry its previous activation to a new
/// row. A call reaching the same inputs independently has no such history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DefaultScope {
    pub decl: DefId,
    pub inputs: ModifyInputsId,
    pub retry: Option<(NodeRef, ScopeId)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WaitTarget {
    Facet(FacetKey),
    ScopeMutators(ScopeId),
    /// A declaration promised by an active `#placeholder`, possibly by a guest.
    Placeholder(ScopeId, SymId),
    PokeBarrier(ModuleInstanceId),
    ProgramParamBarrier,
    ContextFrontier,
    /// An interceptor may supply this missing name. Unlike a placeholder,
    /// the wait reserves no namespace; every retry does ordinary lookup.
    InterceptName(SymId),
    /// A default needs a Type identity absent from its immutable input row.
    /// Carry the declaring scope, not the scope where lookup began. This
    /// request returns to the provider; it never parks a scheduler task.
    InferenceInput(ScopeId, SymId),
    CompilerMessage(WorkspaceId),
    Bake(DefId, u32),
    DefaultScope(DefaultScope),
    ResumeDefault(NodeRef, DefaultOrigin),
    Specialize(ProcInstanceKey),
    SpecializeStruct(DefId, PolyArgsId),
    ModifyHook(ModifyKey),
    Expand(ExprRef, ProcId),
    ExpandFor(StmtRef, ProcId),
    CaptureCode(CodeCapture),
    AdmitInsert(InsertRequest),
    /// Index the owner's immediate declarations without waiting for layout.
    AggregateNamespace(NominalId),
    AggregateMembers(StmtRef),
    AnonymousType(AnonymousTypeRef),
    LocalImport(LocalImport),
    LocalNamespaceUsing(LocalNamespaceUsing),
    LocalProcedure(LocalCallable),
    /// A detached lookup needs the declaring activation to admit this sibling.
    ReadLocalProcedure(LocalProcRef, LocalDeclOwner),
    AdmitLocalPrefix(LocalPrefix),
    ReadLocalPrefix(LocalPrefix, SymId),
    PublishLocalPrefix(LocalPrefix, LocalImportLayer, Option<SymId>),
    LocalVariant(LocalVariant),
    /// Consumption travels with the request, not the activation's identity.
    LocalRun(LocalRun, jai_ir::ResultUse),
    /// Inline default frames around a specialization request. Admission
    /// restores the underlying wait before the scheduler records its edge.
    InlineDefault(DefaultWaitId),
    AnonymousProcedure(AnonymousProcRef),
    ProcedureType(ProcedureTypeId),
}

impl WaitTarget {
    /// Only a new producer escaping the probe can make the default its
    /// parent. Detached lexicals belong to the activation that owns them,
    /// not to a later reader. A nested inline request carries its own path.
    pub(crate) fn activates_default(self, activation: ScopeId) -> bool {
        match self {
            Self::AnonymousType(site) => site.activation == activation,
            Self::AnonymousProcedure(site) => site.owner_scope == activation,
            Self::LocalProcedure(LocalCallable::Named(site)) => site.owner_scope == activation,
            Self::LocalProcedure(LocalCallable::Literal { owner_scope, .. }) => {
                owner_scope == activation
            },
            Self::LocalRun(site, _) => site.activation == activation,
            _ => self.is_specialization_request(),
        }
    }

    pub fn inline_default(self) -> Option<DefaultWaitId> {
        match self {
            Self::InlineDefault(id) => Some(id),
            _ => None,
        }
    }

    /// These requests can fail specialization admission at the use site.
    pub fn is_specialization_request(self) -> bool {
        matches!(
            self,
            Self::Specialize(..)
                | Self::SpecializeStruct(..)
                | Self::Bake(..)
                | Self::InlineDefault(_)
                | Self::Facet(FacetKey::ComptimeEval(EvalKey::SignatureType(_)))
                | Self::ModifyHook(_)
                | Self::Facet(FacetKey::ModifyHook(_))
        )
    }
}

impl From<FacetKey> for WaitTarget {
    fn from(key: FacetKey) -> Self {
        Self::Facet(key)
    }
}

pub type Fact<T> = Result<T, WaitTarget>;

#[derive(Debug)]
pub enum CheckOutcome<T> {
    Ready(T),
    Blocked {
        target: WaitTarget,
        span: TextRange,
        pending_bypasses: Vec<PendingBypass>,
    },
    Failed(DiagId),
}

/// First-use order of the prerequisites read while checking a facet. Unlike
/// speculative expression rows, these observations survive rollback and waits.
#[derive(Default)]
pub struct FacetReads {
    keys: SmallVec<[FacetKey; 8]>,
    index: FxHashSet<FacetKey>,
}

impl FacetReads {
    pub(crate) fn record(&mut self, key: FacetKey) {
        // Most small bodies need neither a table allocation nor a hash lookup.
        if self.keys.spilled() {
            if self.index.insert(key) {
                self.keys.push(key);
            }
        } else if !self.keys.contains(&key) {
            self.keys.push(key);
            if self.keys.spilled() {
                self.index.extend(self.keys.iter().copied());
            }
        }
    }

    pub(crate) fn extend(&mut self, keys: &[FacetKey]) {
        for &key in keys {
            self.record(key);
        }
    }

    pub fn as_slice(&self) -> &[FacetKey] {
        &self.keys
    }

    pub(crate) fn take(&mut self) -> SmallVec<[FacetKey; 8]> {
        self.index.clear();
        std::mem::take(&mut self.keys)
    }
}

/// A generic selector observes the namespace on behalf of the actual
/// requesting facet, even during an unsuccessful inference probe.
pub struct ProjectionReader<'a> {
    pub consumer: FacetKey,
    pub span: TextRange,
    pub type_query: bool,
    pub bypasses: &'a mut Vec<PendingBypass>,
    pub reads: &'a mut FacetReads,
}

/// Which contributions could have changed the answer at a bypassed level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookupView {
    /// A named module's private declarations, excluding pokes and promotions.
    Authored,
    /// A direct binding (including a poke) shadowed all promotions.
    Direct,
    /// The lookup also consulted promotions.
    All,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingBypass {
    pub scope: ScopeId,
    pub symbol: SymId,
    pub kind: LookupKind,
    pub type_query: bool,
    pub view: LookupView,
    pub observed: ObservedAnswer,
    pub span: TextRange,
    pub consumer: FacetKey,
}

/// The coordinator's exact classification of the active mutators of a scope.
/// `Cyclic` requires *every* remaining mutator to depend on this consumer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutatorState {
    /// A cyclic wildcard producer. Use and record an existing binding, but
    /// keep the dependency if no binding is visible.
    Provisional(WaitTarget),
    Settled,
    Cyclic,
    Wait(WaitTarget),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModifyOutcome {
    Accepted(PolyArgsId),
    Rejected,
}

/// Namespace anchors for a syntax context, after the coordinator maps IR
/// capture/call sites to semantic scopes. These mappings are immutable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HygieneFrame {
    Root,
    Expand {
        definition: SyntaxContextId,
        caller: LookupSite,
    },
    Insert {
        fragment_scope: ScopeId,
        text_splice: bool,
        insertion: LookupSite,
        destination: InsertDestination,
    },
}

pub use jai_ir::{InsertDestination, LookupSite};

/// The active lexical environment of a local expansion. Only loops up to
/// `enclosing_loop` in this fragment enclose the definition; a later call may
/// have entered more loops, even ones with the same label.
#[derive(Clone, Copy)]
pub struct ExpansionOwner {
    pub fragment: FragmentId,
    /// Innermost lexical block, or the fragment root.
    pub block: Option<LocalStmtId>,
    /// Import snapshot of this block at the definition. Runtime slots can
    /// still be borrowed from its activation when the expansion is called.
    pub imports: Option<ScopeId>,
    pub enclosing_loop: Option<LocalStmtId>,
}

/// Lexical identity of a coordinator-admitted expansion. The checked body
/// determines which arguments need evaluation.
pub struct ExpansionPlan {
    pub fragment: FragmentId,
    /// This expansion accepts a constant empty pack. Ordinary runtime packs
    /// remain mutable even when the caller supplied no variadic arguments.
    pub constant_empty_pack: bool,
    pub lexical_owner: Option<ExpansionOwner>,
}

pub struct ExpansionSource<'a> {
    pub fragment: &'a Fragment,
    /// A declaration or selected specialization owns the signature once.
    pub signature_scope: ScopeId,
    /// Each occurrence gets its own hygienic body scope.
    pub body_scope: ScopeId,
}

/// The immutable result of insert admission and scope selection. Hooks stay
/// qualified to the original insertion fragment, never the inserted one.
pub struct InsertionSource<'a> {
    pub fragment: &'a Fragment,
    pub scope: ScopeId,
    pub destination: InsertDestination,
    /// The donor fragment identifies the live author frame independently of
    /// which imports were visible when the Code was captured.
    pub locals: Option<(FragmentId, &'a crate::body::CodeLocals)>,
    /// A loop body transfers control from its author, not its lookup target.
    pub for_owner: Option<FragmentId>,
    pub hooks: InsertHooks,
}

/// Only a settled, unique declaration needs no further lookup. Keep the
/// namespace for multiple candidates and open procedure families, so even
/// one visible bootstrap callee records a conflict-checked observation.
#[derive(Clone, Copy, Debug)]
pub enum AggregateMember {
    Single(DefId),
    Candidates(ScopeId),
}

/// A declaration-order binding in an enum initializer. The last explicit
/// reset is a value dependency only if this lookup actually needs a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutomaticVariant {
    Published {
        backing: TypeId,
        value: ConstId,
    },
    Pending {
        backing: TypeId,
        flags: bool,
        specified: bool,
        previous: Option<DefId>,
        count: std::num::NonZeroU32,
        file: jai_base::FileId,
        span: TextRange,
    },
}

/// Read-only access to the snapshot admitted for this pure wave. Implementors
/// must not block, take coordinator locks or run effects from these methods.
/// `Err` is a demand, never a language diagnostic. A facet with a producer
/// diagnostic is returned by `failure` before parking the consumer.
pub trait CheckWorld: Sync {
    /// Immutable across all checking waves in this workspace.
    fn argument_conversion_policy(&self) -> jai_base::ArgumentConversionPolicy {
        jai_base::ArgumentConversionPolicy::default()
    }
    /// Can an active interceptor still supply source at the next frontier?
    fn intercepting_source(&self) -> bool {
        false
    }
    fn pool(&self) -> &InternPool;
    fn target(&self) -> TargetLayoutSpec;
    fn scope(&self, id: ScopeId) -> &Scope;
    fn using_edge(&self, id: UsingEdgeId) -> &UsingEdge;
    fn resolve_using(&self, id: UsingEdgeId) -> Fact<&ResolvedUsing> {
        Err(FacetKey::UsingEdge(id).into())
    }
    /// Compatibility for an unqualified `libc` missing in the active Linux
    /// runtime. The workspace verifies the runtime and its authored POSIX import.
    fn runtime_libc(
        &self,
        _def: DefId,
        _request: crate::LookupRequest,
        _bypasses: &mut Vec<PendingBypass>,
    ) -> Result<Option<DefId>, crate::LibraryError> {
        Ok(None)
    }
    /// Registered alias of a declaration, without demanding its header.
    fn import_alias(&self, _def: DefId) -> Option<ImportAlias<'_>> {
        None
    }
    /// Registered local alias, without requesting an import or checking its exports.
    fn local_import_alias(&self, _site: DirectiveRef) -> Option<ImportAlias<'_>> {
        None
    }
    /// Read-only bounds for an unselected `using`. Neither operation can
    /// request a header, admit a module or select an aggregate member.
    fn admitted_module(&self, _def: DefId, _consumer: FacetKey) -> Fact<Option<ModuleInstanceId>> {
        Ok(None)
    }
    /// A non-template struct's member syntax, not the result of checking it.
    fn struct_members(&self, _def: DefId) -> Option<&Fragment> {
        None
    }
    /// Original template member syntax, without checking fields or selecting instance branches.
    fn template_members(&self, _def: DefId) -> Option<&Fragment> {
        None
    }
    /// Module instance of a source declaration, not a reconstruction from its path.
    fn declaration_module(&self, _def: DefId) -> Option<ModuleInstanceId> {
        None
    }
    fn module_export_scope(&self, id: ModuleInstanceId) -> Fact<ScopeId> {
        Err(FacetKey::ModuleInstance(id).into())
    }
    /// Direct declarations in addition to the export table for an explicit
    /// module alias. Consult only after the module instance is ready.
    fn module_declaration_scope(&self, _id: ModuleInstanceId) -> Option<ScopeId> {
        None
    }
    /// Admit only the immediate declarations of an active branch or
    /// insertion before resolving names inside it.
    fn aggregate_members(&self, _site: StmtRef) -> Fact<()> {
        Ok(())
    }
    /// Settle active selectors in order before enumerating fields. Readers
    /// needed by a selector can demand individual prerequisites separately.
    fn member_order(&self, _scope: ScopeId) -> Fact<()> {
        Ok(())
    }
    /// Concrete selectors have an independent producer. A symbolic template
    /// instead checks its closed expressions against its own binder environment.
    fn member_selection(&self, _site: StmtRef) -> Fact<Option<&[StmtRef]>> {
        Ok(None)
    }
    fn automatic_variant(
        &self,
        _owner: NominalId,
        _reader: DefId,
        _name: SymId,
    ) -> Fact<Option<AutomaticVariant>> {
        Ok(None)
    }
    fn classify_member_lookup(
        &self,
        _scope: ScopeId,
        _name: SymId,
        _request: crate::LookupRequest,
    ) -> MutatorState {
        MutatorState::Settled
    }
    fn aggregate_scope(&self, id: NominalId) -> Fact<ScopeId> {
        Err(FacetKey::AggregateShape(id).into())
    }
    fn nominal(&self, key: NominalKey) -> Fact<TypeId> {
        Err(FacetKey::Nominal(key).into())
    }
    fn header(&self, key: HeaderKey) -> Fact<&Header> {
        Err(FacetKey::Header(key).into())
    }
    /// The binding of this selected declaration, without checking its header.
    /// A namespace supporting overloads must disambiguate by source and target.
    fn member_definition(
        &self,
        scope: ScopeId,
        _source: TypedNodeRef<jai_ir::LocalDeclId>,
        _target: usize,
        name: SymId,
    ) -> Option<DefId> {
        match self.scope(scope).direct_declarations_named(name) {
            [def] => Some(*def),
            _ => None,
        }
    }
    /// A complete fact available with the name, without a separate task.
    fn member_literal(&self, _def: DefId) -> Option<crate::MemberLiteral> {
        None
    }
    fn aggregate_shape(&self, id: NominalId) -> Fact<&AggregateShape> {
        Err(FacetKey::AggregateShape(id).into())
    }
    /// Check once on resumption whether a forward query could have
    /// established any field header outside the layout cursor.
    fn has_field_headers(&self, _owner: NominalId) -> bool {
        false
    }
    /// A named member or selector can demand a field type before layout.
    fn selected_field_header(&self, _owner: NominalId, _name: SymId) -> Option<crate::FieldHeader> {
        None
    }
    /// A sibling's declared type for an unevaluated operand, never instance storage.
    fn aggregate_field_type(
        &self,
        owner: NominalId,
        _consumer: FacetKey,
        name: SymId,
        _span: TextRange,
        _bypasses: &mut Vec<PendingBypass>,
    ) -> Fact<Option<TypeId>> {
        Ok(self
            .aggregate_shape(owner)?
            .fields
            .named(name)
            .map(|(_, f)| f.ty))
    }
    fn value(&self, def: DefId) -> Fact<ConstId> {
        Err(FacetKey::Value(def).into())
    }
    /// Result interfaces from the body that produced the observed values.
    fn checked_run(&self, _id: EvalId) -> Fact<Option<crate::CheckedRun>> {
        Ok(None)
    }
    /// Signature only. This must not demand the executable body: constructing
    /// that body can itself activate nested `#run` expressions.
    fn probe_run(&self, _id: EvalId) -> Fact<Option<crate::CheckedRun>> {
        Ok(None)
    }
    /// All typed results of a single activation in signature order. An empty
    /// slice is an effect, not a result whose type happens to be `void`.
    fn run_results(&self, site: EvalId) -> Fact<&[RunResult]> {
        Err(FacetKey::ComptimeEval(EvalKey::Site(site)).into())
    }
    fn modify(&self, key: ModifyKey) -> Fact<ModifyOutcome> {
        Err(WaitTarget::ModifyHook(key))
    }
    /// Incoming binder value, before the #modify body can observe mutable storage.
    fn modify_input(&self, _proc: ProcId, _position: usize) -> Option<jai_intern::PolyArg> {
        None
    }
    fn modify_reason(&self, _key: ModifyKey) -> Option<&str> {
        None
    }
    /// Allocate these site identities at source admission, not on worker demand.
    fn directive_eval_site(&self, _site: DirectiveRef) -> Option<EvalId> {
        None
    }
    fn proc_at(&self, _node: NodeRef) -> Option<ProcId> {
        None
    }
    fn proc_facet(&self, proc: ProcId) -> FacetKey {
        FacetKey::Body(proc, 0)
    }
    /// Signature expressions live in the declaration fragment, not the procedure body.
    fn signature_fragment(&self, _id: FragmentId) -> Option<&Fragment> {
        None
    }
    /// Lexical owner of a signature before its specialization exists.
    fn signature_scope(&self, _decl: DefId) -> Option<ScopeId> {
        None
    }
    /// Lexical activation for a default that selects an instance. Delayed
    /// expressions such as #run must not share captures across prefixes.
    fn default_scope(&self, key: DefaultScope) -> Fact<Option<ScopeId>> {
        Ok(self.signature_scope(key.decl))
    }
    /// Preserve the operand location and default activation even for checks
    /// that do not park a body draft. The returned wait is admission-only.
    fn default_wait(
        &self,
        _def: DefId,
        _scope: ScopeId,
        _source: NodeRef,
        _span: TextRange,
        wait: WaitTarget,
    ) -> WaitTarget {
        wait
    }
    /// Continue checking in the selected signature, retaining only the
    /// identities established by this operand's earlier probes.
    fn resume_default(&self, site: NodeRef, _origin: DefaultOrigin) -> Fact<NodeRef> {
        Ok(site)
    }
    fn default_argument(&self, _site: NodeRef) -> Fact<Option<crate::ArgSource>> {
        Ok(None)
    }
    /// Check an omitted argument on a statically skipped call. Do not
    /// construct the executable recipe or activate its ordinary operands.
    fn validate_default(&self, _site: NodeRef) -> Fact<()> {
        Ok(())
    }
    /// Earlier fixed slots read by a published default procedure.
    fn default_inputs(&self, _proc: ProcId) -> &[u32] {
        &[]
    }
    /// The stock Basic assert checks its condition before formatting failure arguments.
    fn is_stock_assertion(&self, _proc: ProcId) -> bool {
        false
    }

    fn baked_procedure(&self, _def: DefId, _request: &BakeRequest) -> Fact<Option<DefId>> {
        Ok(None)
    }
    /// The plan that produced this declaration, if it is a baked procedure.
    fn bake_request(&self, _def: DefId) -> Option<&BakeRequest> {
        None
    }
    fn specialized_header(&self, key: ProcInstanceKey) -> Fact<Option<HeaderKey>> {
        Err(WaitTarget::Specialize(key))
    }
    /// Does this exact parameter scope declare a not-yet-grounded Type?
    /// The lexical walker, not this query, handles shadowing and hygiene.
    fn inference_input(&self, _scope: ScopeId, _name: SymId) -> bool {
        false
    }
    /// Binders admitted in a concrete specialization's parameter scope.
    /// A similarly spelled ordinary source declaration is not a binder.
    fn polymorphic_binding(&self, _scope: ScopeId, _name: SymId) -> Option<PolyArg> {
        None
    }
    /// Evaluate the default at flattened authored `index` in the declaration
    /// scope with the incoming row ordered as `AggregateHeader::binders_before`.
    /// Both index and prefix belong to the key: equal constants can have
    /// different inferred types. A slot introducing a type receives no expected
    /// type; the caller matches its result just like a supplied argument.
    fn template_default(&self, _key: TemplateDefaultKey) -> Fact<Option<(TypeId, ConstId)>> {
        Ok(None)
    }
    fn specialized_struct(&self, def: DefId, args: PolyArgsId) -> Fact<Option<NominalId>> {
        Err(WaitTarget::SpecializeStruct(def, args))
    }
    /// Detached identities are shared across repeated trials only when the
    /// preceding publications also agree. Outline-only worlds have no such
    /// registry and never publish a detached body.
    fn argument_contexts(&self) -> Option<&crate::body::ArgumentContexts> {
        None
    }
    fn capture_code(&self, site: CodeCapture) -> Fact<CodeId> {
        Err(WaitTarget::CaptureCode(site))
    }
    /// Only a query for `.type` demands checking the captured expression.
    fn code_type(&self, code: CodeId) -> Fact<TypeId> {
        Err(FacetKey::CodeType(code).into())
    }
    /// Filename bytes and zero-based position of the retained Code occurrence.
    /// A location query does not check the captured syntax or publish a CodeTree.
    fn code_location(&self, _code: CodeId) -> Option<(&[u8], jai_base::LinePosition)> {
        None
    }
    /// Admit the checked operand once, returning its destination-specific fragment.
    fn insertion(&self, request: InsertRequest) -> Fact<FragmentId> {
        Err(WaitTarget::AdmitInsert(request))
    }
    /// Only a grafted occurrence can override the root's lexical environment.
    fn graft_locals(
        &self,
        _syntax: SyntaxContextId,
    ) -> Option<(LookupSite, &crate::body::CodeLocals)> {
        None
    }
    fn insert_fragment(&self, _id: FragmentId) -> Option<InsertionSource<'_>> {
        None
    }
    fn expand_call(&self, site: ExprRef, proc: ProcId) -> Fact<Option<&ExpansionPlan>> {
        Err(WaitTarget::Expand(site, proc))
    }
    /// Inspect possible caller bindings without opening an expansion scope or
    /// checking its body. A #modify hook may still quote the entire operand.
    fn expansion_syntax(&self, _proc: ProcId) -> Option<(ScopeId, Fragment)> {
        None
    }
    /// Before a contextual operand has a type there is no selected instance.
    fn expansion_template(&self, _def: DefId) -> Option<(ScopeId, Fragment)> {
        None
    }
    /// Whether a call could alter its caller's lexical frame. Do not select
    /// an overload or demand a checked signature to answer this query.
    fn may_expand(&self, def: DefId) -> bool {
        self.expansion_modifier(def).unwrap_or(true)
    }
    /// None means no authored procedure syntax is available, not a known expansion.
    fn expansion_modifier(&self, _def: DefId) -> Option<bool> {
        None
    }
    fn expand_for(&self, site: StmtRef, proc: ProcId) -> Fact<Option<&ExpansionPlan>> {
        Err(WaitTarget::ExpandFor(site, proc))
    }
    /// The type's module export scope, for type-directed overload lookup.
    fn type_module_scope(&self, _ty: TypeId) -> Fact<Option<ScopeId>> {
        Ok(None)
    }
    fn for_flags_type(&self) -> Fact<Option<TypeId>> {
        Ok(None)
    }
    fn expansion_source(&self, _fragment: FragmentId) -> Option<ExpansionSource<'_>> {
        None
    }
    /// Retain checked parameter and result annotations, but do not admit an
    /// inline callback's defaults until a call needs the interface.
    fn procedure_type(
        &self,
        _site: ProcedureTypeRef,
        _header: &crate::ProcedureHeader,
        _defer: bool,
    ) -> Fact<Option<ProcedureTypeId>> {
        Ok(None)
    }
    fn bind_procedure_type(
        &self,
        id: ProcedureTypeId,
        _scope: ScopeId,
        _signature: ProcSigId,
    ) -> ProcedureTypeId {
        id
    }
    /// Project a declared callback result without admitting parameter defaults.
    fn result_interface(
        &self,
        _source: crate::CallInterface,
        _index: usize,
        _ty: TypeId,
    ) -> Fact<Option<crate::CallInterface>> {
        Ok(None)
    }
    /// The authored declaration and its exact header. A selected instance
    /// must never be specialized again from a use of the captured procedure.
    /// Pass an observer only for an unevaluated type query.
    fn procedure_target(
        &self,
        proc: ProcId,
        _observer: Option<FacetKey>,
    ) -> Option<(DefId, HeaderKey)> {
        self.procedure_declaration(proc)
            .map(|def| (def, HeaderKey::Decl(def)))
    }
    /// Only an unevaluated observation of the original body's own `#this`
    /// can use projected inputs before that body establishes an arrow result.
    fn selected_instance(
        &self,
        proc: ProcId,
        observer: Option<FacetKey>,
    ) -> Fact<Option<&crate::ProcedureHeader>> {
        if let Some((_, key @ (HeaderKey::Instance(_) | HeaderKey::ArrowInputs(_)))) =
            self.procedure_target(proc, observer)
            && let Header::Procedure(header) = self.header(key)?
        {
            return Ok(Some(header));
        }
        Ok(None)
    }
    /// Declared arguments, including captures in a procedure's lexical scope.
    fn call_parameters(
        &self,
        _source: crate::CallInterface,
    ) -> Fact<Option<crate::CallParameters<'_>>> {
        Ok(None)
    }
    fn variadic_param(&self, proc: ProcId) -> Option<crate::ParameterHeader> {
        self.call_parameters(crate::CallInterface::Procedure(proc))
            .ok()??
            .variadic
    }
    fn builtin_signature(&self, _builtin: Builtin) -> Option<(ProcSigId, TypeId)> {
        None
    }
    /// Authored path and zero-based byte position for source directives.
    fn source_location(
        &self,
        _file: jai_base::FileId,
        _offset: u32,
    ) -> Option<(&std::path::Path, jai_base::LinePosition)> {
        None
    }
    fn location_type(&self) -> Option<TypeId> {
        None
    }
    fn context_type(&self) -> TypeId {
        TypeId::CONTEXT_BASE
    }
    /// The fixed `#compile_time` value, or `None` for a body that can execute
    /// in either stage. The first caller to demand a body cannot select it.
    fn fixed_compile_time(&self, consumer: FacetKey) -> Option<bool> {
        consumer.enclosing_procedure().is_none().then_some(false)
    }
    fn anonymous_type(
        &self,
        _site: AnonymousTypeRef,
        _inferred: Option<ScopeId>,
    ) -> Fact<Option<TypeId>> {
        Ok(None)
    }
    /// One identity per declaration site, shared by detached lexical readers.
    fn captured_constant(&self, _site: StmtRef) -> Option<DefId> {
        None
    }
    /// Immutable during this check. Live constants are shared by fragment,
    /// even when the detached reader belongs to a different task.
    fn lexical_requests(&self, _fragment: FragmentId) -> &[LexicalRequest] {
        &[]
    }
    fn local_procedure(&self, _site: LocalCallable) -> Fact<Option<DefId>> {
        Ok(None)
    }
    /// Reserving a lexical position is distinct from reading a name there.
    fn local_prefix(&self, _key: LocalPrefix) -> Fact<Option<ScopeId>> {
        Ok(None)
    }
    fn prefix_footprint(&self, _key: LocalPrefix) -> Option<&crate::PrefixFootprint> {
        None
    }
    fn publish_local_prefix(
        &self,
        _key: LocalPrefix,
        _layer: LocalImportLayer,
        _name: Option<SymId>,
    ) -> Fact<()> {
        Ok(())
    }
    fn anonymous_procedure(&self, _site: AnonymousProcRef) -> Fact<Option<ProcId>> {
        Ok(None)
    }
    /// The original expression establishes one callable type for both
    /// inspection and execution. Querying it never selects an executable.
    fn inferred_signature(&self, proc: ProcId) -> Fact<ProcSigId> {
        Err(FacetKey::BodyCheck(proc, 0).into())
    }
    /// Detached signature checks under an omitted default can feed a
    /// runtime recipe checked later at a different lexical activation.
    fn tracks_default_inputs(&self, _body: FragmentId) -> bool {
        false
    }
    /// A completed probe or an exact prefix of a suspended arrow.
    fn has_inferred_inputs(&self, _proc: ProcId) -> bool {
        false
    }
    /// Only revisions with consumed child inputs can resume a run body.
    fn inferred_run_revision(&self, _eval: EvalId, _check: RunCheck) -> Option<u16> {
        None
    }
    /// An arrow template's result is inferred from its specialized body.
    /// A zero-result prototype is not a declaration of a void return.
    fn infers_result(&self, _def: DefId) -> bool {
        false
    }
    /// Authored declaration of a procedure constant (also when reached through an alias).
    fn procedure_declaration(&self, _proc: ProcId) -> Option<DefId> {
        None
    }
    /// Whether this compiler operation also owns an authored callable body.
    /// A compiler service or native lowering primitive alone has no address.
    fn compiler_output_has_body(&self, _proc: ProcId) -> Fact<bool> {
        Ok(false)
    }
    /// Definition policy for an explicit inline request on a procedure
    /// constant. An annotation can change the call interface, not the body.
    fn procedure_policy(&self, proc: ProcId) -> Fact<jai_base::ProcedurePolicy> {
        if let Some(def) = self.procedure_declaration(proc)
            && let Header::Procedure(header) = self.header(HeaderKey::Decl(def))?
        {
            return Ok(header.policy);
        }
        Ok(Default::default())
    }
    fn proc_name(&self, _proc: ProcId) -> Option<SymId> {
        None
    }
    /// The authored detached operation, independently of inherited scopes.
    fn local_run_kind(&self, _consumer: FacetKey) -> Option<LocalRunKind> {
        None
    }
    /// Diagnostic-only: never add runtime parameters to a `#run` scope.
    fn unavailable_run_parameter(&self, _consumer: FacetKey, _symbol: SymId) -> bool {
        false
    }
    fn local_run(&self, _request: LocalRun, _usage: jai_ir::ResultUse) -> Fact<Option<EvalId>> {
        Ok(None)
    }
    fn local_variant(&self, _request: LocalVariant) -> Fact<Option<TypeId>> {
        Ok(None)
    }
    fn local_import(&self, _request: LocalImport) -> Fact<Option<LocalImportBinding>> {
        Ok(None)
    }
    fn local_namespace_scope(&self, _request: LocalNamespaceUsing) -> Fact<Option<ScopeId>> {
        Ok(None)
    }
    /// Whether a declaration introduces a nominal aggregate. This is known
    /// at admission, even for an unspecialized parent with no storage layout.
    fn is_aggregate_declaration(&self, _def: DefId) -> bool {
        false
    }
    /// Nested type or value constant eligible for local `using`. Classify at
    /// admission without forcing a header, initializer or compile-time run.
    fn is_aggregate_static(&self, def: DefId) -> bool {
        self.is_aggregate_declaration(def)
    }
    /// Direct nested declaration lookup. Implementors must not search a file-wide scope.
    fn aggregate_member(
        &self,
        _nominal: NominalId,
        _name: SymId,
        _reader: Option<FacetKey>,
    ) -> Fact<Option<AggregateMember>> {
        Ok(None)
    }
    /// Instantiate the defaults of a selected nested template member.
    fn project_template_member(
        &self,
        _def: DefId,
        _reader: &mut ProjectionReader<'_>,
    ) -> Fact<Result<TypeId, crate::rules::generics::SpecializationError>> {
        Ok(Err(crate::rules::generics::SpecializationError::Invalid(
            "selected template member requires application".into(),
        )))
    }
    fn any_type_info_pointer(&self) -> Fact<Option<TypeId>> {
        Ok(None)
    }
    /// Specific pointer type of the Preload descriptor for `target`.
    fn any_storage_type(&self) -> Option<TypeId> {
        None
    }
    fn reflection_type(&self, _target: TypeId) -> Fact<Option<TypeId>> {
        Ok(None)
    }
    /// Origin of a detached assertion condition, if any.
    fn assertion_parent(&self, _consumer: FacetKey, _fragment: FragmentId) -> Option<LocalRun> {
        None
    }
    /// Different lexical interpretations of a literal need different
    /// bodies. A nested #run may nevertheless have identical inputs.
    fn literal_context(&self, _fragment: FragmentId) -> Option<ArgumentContextId> {
        None
    }
    fn context(&self) -> Option<&ContextRegistry> {
        None
    }
    /// A declaration's outline class, not a demand for its checked header.
    fn is_procedure(&self, def: DefId) -> bool;
    /// Read an admitted outline for a diagnostic. In particular, do not depend
    /// on whether another worker has already lowered its signature.
    fn declaration_outline(&self, _def: DefId) -> Option<(&jai_ir::IrFile, &jai_ir::DeclOutline)> {
        None
    }
    /// Whether this non-procedure outline could name a procedure constant.
    fn may_alias_procedure(&self, _def: DefId) -> bool {
        true
    }
    /// Authored constant syntax without requesting its header or value.
    fn constant_declaration(&self, _def: DefId) -> Option<crate::DeclInput<'_>> {
        None
    }
    /// Authored signature without demanding the procedure's type or body.
    fn procedure_source(&self, _def: DefId) -> Option<(SymId, &Fragment, &jai_ir::Procedure)> {
        None
    }
    fn declaration_location(&self, _def: DefId) -> Option<(jai_base::FileId, TextRange)> {
        None
    }
    fn hygiene(&self, _syntax: SyntaxContextId) -> HygieneFrame {
        HygieneFrame::Root
    }
    fn classify_scope_mutators(&self, _consumer: FacetKey, scope: ScopeId) -> MutatorState {
        MutatorState::Wait(WaitTarget::ScopeMutators(scope))
    }
    /// Enclosing import of a separately scheduled module argument. The
    /// argument itself remains the consumer for dependencies and effects.
    fn argument_import(&self, _consumer: FacetKey) -> Option<FacetKey> {
        None
    }
    fn classify_lookup_mutators(
        &self,
        consumer: FacetKey,
        scope: ScopeId,
        _name: SymId,
    ) -> MutatorState {
        self.classify_scope_mutators(consumer, scope)
    }
    fn classify_pokes(&self, _consumer: FacetKey, _module: ModuleInstanceId) -> MutatorState {
        MutatorState::Settled
    }
    fn failure(&self, _target: WaitTarget) -> Option<DiagId> {
        None
    }
}

/// A parked body is exclusively owned by its scheduler entry.
/// Flush bypasses before publishing the consumer.
pub use crate::body::BodyDraft;
