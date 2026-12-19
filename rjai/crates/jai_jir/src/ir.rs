//! The JIR data model: identifiers, signatures, places, instructions, blocks and functions.

use std::cmp::Ordering;
use std::ops::{Add, Div, Mul, Rem, Sub};

use jai_base::scalar::{IntBinaryOp, IntFault, IntRepr, IntResult, Word, eval_neg, eval_word};

use super::*;

macro_rules! id_type {
    ($name:ident) => {
        #[derive(
            Clone,
            Copy,
            Debug,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            serde::Serialize,
            serde::Deserialize,
        )]
        #[repr(transparent)]
        pub struct $name(pub u32);
    };
}

id_type!(SignatureId);
id_type!(BlockId);
id_type!(ValueId);
id_type!(PlaceId);
id_type!(InstId);
// Opaque source-owner-local storage identity, not a physical HIR declaration row.
id_type!(GlobalDeclarationId);
id_type!(DebugScopeId);
// Opaque function-local storage group assigned by lowering, independent of debug scopes.
id_type!(StorageScopeId);

/// Storage roots owned by a source declaration or an original retained value.
#[derive(
    Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum GlobalKey {
    File {
        owner: jai_base::UnitId,
        /// Owner-local logical storage identity, independent of the current HIR row.
        declaration: GlobalDeclarationId,
    },
    /// By-value backing admitted by the current native output attempt.
    PreparedNativeRoot { index: u32 },
    #[serde(skip)]
    OriginalValue {
        origin: jai_semantic_model::OriginalResultIdentity,
        slot: u32,
        view: OriginalValueView,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OriginalValueView {
    Original,
    Normalized(std::sync::Arc<jai_semantic_model::NormalizedValueKey>),
}

impl GlobalKey {
    pub const fn new(owner: jai_base::UnitId, declaration: GlobalDeclarationId) -> Self {
        Self::File { owner, declaration }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueClass {
    Runtime,
    CompileTimeOnly,
}

/// The defining owner and execution class. Only the owner's parameters or
/// results list records the position of this value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueDefinition {
    BlockParameter {
        block: BlockId,
        class: ValueClass,
    },
    Instruction {
        instruction: InstId,
        class: ValueClass,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Value {
    pub id: ValueId,
    pub ty: TypeId,
    pub definition: ValueDefinition,
}

impl Value {
    pub fn class(&self) -> ValueClass {
        match self.definition {
            ValueDefinition::BlockParameter { class, .. }
            | ValueDefinition::Instruction { class, .. } => class,
        }
    }
}

const _: () = assert!(size_of::<ValueDefinition>() == 8);
const _: () = assert!(size_of::<Value>() == 16);

const _: () = assert!(size_of::<Instruction>() <= 96);

const _: () = assert!(size_of::<Block>() <= 128);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AddressSpace {
    Generic,
    Stack,
    Global,
    External,
    DataImage,
}

/// A COFF import library and a direct archive can have identical names.
/// Preserve the declaration's linkage choice alongside its link input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalDataLibrary {
    /// The data declaration, distinct from the library directive used for loading.
    pub provider: jai_semantic_model::ExecutableProviderDeclaration,
    pub identity: jai_semantic_model::ResolvedLibraryRequest,
    pub dll_import: bool,
    /// A metaprogram uses the host image of the same handle. Neither its
    /// filename nor an address resolved there is a target link input.
    pub host: jai_semantic_model::ResolvedLibraryRequest,
    pub declaration: jai_base::DiagnosticSourceSpan,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlaceRoot {
    Stack,
    Global {
        key: GlobalKey,
        symbol: String,
    },
    /// Read-only slice descriptor for the stock wasm heap, not a linker input.
    WasmImageDirectory,
    External {
        symbol: String,
        /// The defining declaration's selected input, or `None` for an implicit external.
        library: Option<std::sync::Arc<ExternalDataLibrary>>,
    },
    DataImage {
        key: GlobalKey,
        symbol: String,
    },
    Pointer {
        value: ValueId,
    },
}

/// The source binding whose value is requested by a generated evaluator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BinderInputIdentity {
    Generic(jai_semantic_model::GenericParameterId),
    Formal(u32),
}

/// The source provider and binding that own one deferred binder input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BinderInputKey {
    pub provider: jai_semantic_model::ExecutableProviderDeclaration,
    pub parameter: BinderInputIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlaceInitialization {
    /// The verifier requires a store before this place is read.
    Tracked,
    /// A tracked copy for a scoped Context. Its mutable trace head must not
    /// become native-visible just because a sibling local is passed to C.
    ContextCopy,
    /// Contents start unspecified (`---` or a compiler-generated raw snapshot).
    ExplicitlyUninitialized,
    /// A selected generated binder can receive its value on first read.
    /// Keep provider and parameter fingerprints out of ordinary place rows.
    BinderInput(Box<BinderInputKey>),
}

const _: () = assert!(size_of::<PlaceInitialization>() <= 2 * size_of::<usize>());

/// The same declaration key as `AggregateMemberId`, sharing the source
/// across all projections of one nominal, including its Context extensions.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProjectedMemberId {
    pub source: std::sync::Arc<jai_semantic_model::AggregateSourceId>,
    pub range: TextRange,
    pub ordinal: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Projection {
    /// A statically addressed aggregate field. `byte_offset` is part of the
    /// verified JIR contract so native emitters do not have to reconstruct
    /// target-specific padding from source-level names.
    Member {
        // Lowering already owns process-lifetime spellings. Path prefixes
        // share those and the full declaration identity across subplaces.
        field: std::borrow::Cow<'static, str>,
        member: Option<ProjectedMemberId>,
        ty: TypeId,
        union_tag: Option<ConstId>,
        byte_offset: u64,
        byte_size: u64,
        role: LayoutFieldRole,
    },
    Tag {
        field: std::borrow::Cow<'static, str>,
        ty: TypeId,
        byte_offset: u64,
        byte_size: u64,
    },
    /// An indexed element with target-derived byte stride.
    Index {
        index: ValueId,
        ty: TypeId,
        element_size: u64,
    },
    Dereference {
        ty: TypeId,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub id: PlaceId,
    /// Stable identity of the allocation represented by this place. Projected
    /// places retain their base allocation so backends can make repeated
    /// member projections alias without reverse-engineering `PlaceRoot`.
    pub storage_root: PlaceId,
    pub ty: TypeId,
    /// Alignment the place was declared with, including an explicit `#align`
    /// that differs from the type's natural alignment.
    pub declared_alignment: u32,
    pub alignment: u32,
    /// Source declaration name for backend diagnostics when debug metadata is disabled.
    pub declaration_name: Option<String>,
    pub address_space: AddressSpace,
    /// Whether reads require a store or inherit the source's `---` contract.
    pub initialization: PlaceInitialization,
    pub root: PlaceRoot,
    pub projections: Vec<Projection>,
}

/// Primitive shifts use the value's width; negative signed counts
/// fail independently of arithmetic overflow checks, oversized left/logical
/// right shifts yield zero, arithmetic right shifts sign-fill, and rotates
/// retain modulo-width counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
    And,
    Or,
    Xor,
    /// Valid counts shift the declared-width bitvector; lost high
    /// bits are discarded rather than treated as arithmetic overflow.
    Shl,
    Shr,
    Rotl,
    Rotr,
}

impl BinaryOp {
    /// A primitive shift or rotation keeps its count's source integer type until the
    /// consumer has checked its sign and range.
    pub const fn has_independent_count(self) -> bool {
        matches!(self, Self::Shl | Self::Shr | Self::Rotl | Self::Rotr)
    }

    /// Integer division and remainder fault on zero independently of overflow
    /// policy. Float operations do not use this rule.
    pub const fn can_fault_on_zero_integer_divisor(self) -> bool {
        matches!(self, Self::Div | Self::Rem)
    }

    /// Evaluate at the declared widths, returning wrapped bits and overflow
    /// independently of the caller's check policy. Both representations must
    /// fit `W` and agree except for independent shift and rotation counts.
    pub fn integer<W: Word>(
        self,
        lhs: (IntRepr, W),
        rhs: (IntRepr, W),
    ) -> Result<IntResult<W>, IntFault> {
        let op = match self {
            // JIR represents unary minus as subtraction from zero.
            Self::Sub if lhs.1.to_u128() == 0 => return Ok(eval_neg(lhs.0, rhs.1)),
            Self::Add => IntBinaryOp::Add,
            Self::Sub => IntBinaryOp::Sub,
            Self::Mul => IntBinaryOp::Mul,
            Self::Div => IntBinaryOp::Div,
            Self::Rem => IntBinaryOp::Rem,
            Self::And => IntBinaryOp::BitAnd,
            Self::Or => IntBinaryOp::BitOr,
            Self::Xor => IntBinaryOp::BitXor,
            Self::Shl => IntBinaryOp::Shl,
            Self::Shr => IntBinaryOp::Shr,
            Self::Rotl => IntBinaryOp::Rotl,
            Self::Rotr => IntBinaryOp::Rotr,
        };
        eval_word(op, lhs, rhs)
    }

    /// Evaluate one operation at the operand precision (`f32` or `f64`).
    /// `None` denotes an invalid operator, not a nonfinite result.
    pub fn float<T>(self, lhs: T, rhs: T) -> Option<T>
    where
        T: Add<Output = T> + Sub<Output = T> + Mul<Output = T> + Div<Output = T> + Rem<Output = T>,
    {
        Some(match self {
            Self::Add => lhs + rhs,
            Self::Sub => lhs - rhs,
            Self::Mul => lhs * rhs,
            Self::Div => lhs / rhs,
            Self::Rem => lhs % rhs,
            Self::And | Self::Or | Self::Xor | Self::Shl | Self::Shr | Self::Rotl | Self::Rotr => {
                return None;
            },
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CompareOp {
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

impl CompareOp {
    /// Test an ordered pair. For unordered floats only `NotEqual` is true.
    pub fn test(self, ordering: Ordering) -> bool {
        match self {
            Self::Equal => ordering == Ordering::Equal,
            Self::NotEqual => ordering != Ordering::Equal,
            Self::Less => ordering == Ordering::Less,
            Self::LessEqual => ordering != Ordering::Greater,
            Self::Greater => ordering == Ordering::Greater,
            Self::GreaterEqual => ordering != Ordering::Less,
        }
    }
}

/// Overflow policy for arithmetic operations. Primitive bit operations use
/// fixed-width bitvector semantics and must not interpret `Checked` as
/// requiring a mathematical-fit guard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OverflowMode {
    Checked,
    Wrapping,
    Undefined,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CastKind {
    /// Snapshot a value into payload storage and pair its address with Type_Info.
    BoxAny(ConstId),
    /// Pair an existing place address with its pointee's Type_Info. No payload
    /// read, copy or lifetime extension. A *void marker address may be null.
    BorrowAny(ConstId),
    LiteralFit,
    Numeric,
    Pointer,
    /// Changes only nominal type identity while preserving the representation.
    Distinct,
    Explicit,
    AutoCoerce,
    Unchecked,
    /// Suppresses the range check, but the native nonfinite guard still needs a site.
    UncheckedFloatToInt,
    Truncate,
    /// Copies an equal-sized value's representation without converting it.
    Reinterpret,
}

impl CastKind {
    /// The physical Type_Info constant demanded by an Any construction.
    pub fn any_descriptor(self) -> Option<ConstId> {
        match self {
            Self::BoxAny(id) | Self::BorrowAny(id) => Some(id),
            _ => None,
        }
    }

    /// Type the descriptor must witness. Borrowing strips exactly one
    /// pointer, even for a place whose value is itself a pointer.
    pub fn any_payload_type(self, input: TypeId, ty: &Type) -> Option<TypeId> {
        match self {
            Self::BoxAny(_) => Some(input),
            Self::BorrowAny(_) => Some(ty.pointer_parts()?.0),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NullCheckSite {
    Dereference,
    /// The original one-based source call-argument ordinal.
    Argument(std::num::NonZeroU32),
}

impl NullCheckSite {
    pub const fn argument_ordinal(self) -> Option<std::num::NonZeroU32> {
        match self {
            Self::Dereference => None,
            Self::Argument(ordinal) => Some(ordinal),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CheckKind {
    Null(NullCheckSite),
    Overflow,
    Assert,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Callee {
    Direct {
        symbol: String,
        signature: SignatureId,
    },
    Indirect {
        value: ValueId,
        signature: SignatureId,
    },
}

/// Source-backed fields exposed by live compiler CodeTree nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CodeNodeSourceField {
    Location,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CodeLiteralValuesPlan {
    pub values_ty: TypeId,
    pub info_ty: TypeId,
    pub array_info_ty: TypeId,
    pub argument_ty: TypeId,
    pub arguments_ty: TypeId,
}

/// Typed operations exposed by the canonical Compiler Code schema. This is
/// consumed by ordinary-view materialization and capture. Syntax
/// inputs are distinct from checked descriptions; neither needs field-name
/// rediscovery at execution time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CodeMember {
    Node,
    NodeKind,
    NodeFlags,
    NodeType,
    NodeSerial,
    OperatorType,
    NodeSource(CodeNodeSourceField),
    ProcedureFlags,
    LiteralString,
    LiteralValueType,
    LiteralValues { plan: CodeLiteralValuesPlan },
    LiteralValueFlags { plan: CodeLiteralValuesPlan },
    Child(jai_codetree::CodeChildRole),
    ChildList(jai_codetree::CodeChildRole),
    NodeDataField(jai_codetree::CodeNodeField),
    NodeDescriptionField(jai_codetree::CodeNodeField),
    NodeReferenceField(jai_codetree::CodeNodeReferenceField),
    NodeDescriptionReferenceField(jai_codetree::CodeNodeReferenceField),
    IdentName,
    NodeName,
    DeclarationExpression,
    DeclarationTypeInst,
    DeclarationNotes,
    ProcedureExpression,
    ResolvedProcedureExpression,
    ArgumentsSorted,
    MacroExpansionBlock,
    NumReturnValuesReceived,
    ProcedureArguments,
    ReturnArguments,
    ProcedureHeaderArguments,
    ProcedureHeaderReturns,
    ProcedureHeaderNotes,
    ProcedureHeaderBody,
    StructNotes,
    EnumNotes,
    BlockMembers,
    BlockStatements,
    CommaSeparatedArguments,
    TypeInstantiationResult,
}

/// Operations executable only by the compile-time VM domain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompileTimeOp {
    /// Invoke a machine-owned operation authorized by its admitted source ABI.
    RuntimeService {
        witness: std::sync::Arc<jai_semantic_model::RuntimeServiceWitness>,
        arguments: Vec<ValueId>,
    },
    CompilerCreateWorkspace {
        name: ValueId,
    },
    CompilerDestroyWorkspace {
        workspace: ValueId,
    },
    CompilerCurrentWorkspace,
    CompilerWaitForMessage,
    CompilerArgCount,
    CompilerArg {
        index: ValueId,
    },
    CompilerGetCommandLineArguments,
    CompilerGetTopLevelCommandLine,
    CompilerGetSourceFiles,
    CompilerGetBasePath,
    CompilerGetVersionInfo {
        out_info: PlaceId,
    },
    CompilerGetBuildOptions {
        workspace: ValueId,
    },
    CompilerGetTypeTable {
        workspace: ValueId,
        current: ConstId,
    },
    CompilerGetHostBuildOptions,
    CompilerSetBuildOptions {
        options: ValueId,
        workspace: ValueId,
        during_compile: bool,
    },
    CompilerReport {
        message: ValueId,
        location: ValueId,
        mode: ValueId,
    },
    CompilerAddBuildString {
        source: ValueId,
        workspace: ValueId,
        target: ValueId,
        /// `None` is used only by the compiler-supplied procedure-value stub,
        /// which resolves the active caller's call-origin metadata in the VM.
        origin: Option<Box<jai_base::SourceOrigin>>,
    },
    CompilerRemapImport {
        workspace: ValueId,
        importer: ValueId,
        name: ValueId,
        replacement: ValueId,
    },
    CompilerProvideImport {
        workspace: ValueId,
        message: ValueId,
        kind: ValueId,
        payload: ValueId,
    },
    CompilerAddBuildFile {
        path: ValueId,
        workspace: ValueId,
    },
    CompilerAddLibrarySearchDirectory {
        path: ValueId,
        workspace: ValueId,
    },
    CompilerAddDataSegment {
        name: ValueId,
        flags: ValueId,
    },
    CompilerAddGlobalData {
        bytes: ValueId,
        flags: ValueId,
        segment: ValueId,
    },
    CompilerSetCheckMode {
        workspace: ValueId,
        name: ValueId,
        mode: ValueId,
        imported: ValueId,
    },
    CompilerGetCheckMode {
        workspace: ValueId,
        name: ValueId,
        imported: ValueId,
    },
    CompilerSetWorkspaceStatus {
        status: ValueId,
        workspace: ValueId,
    },
    CompilerBeginIntercept {
        workspace: ValueId,
        flags: ValueId,
    },
    CompilerEndIntercept {
        workspace: ValueId,
    },
    CompilerCustomLinkComplete {
        workspace: ValueId,
        exit_code: ValueId,
    },
    CompilerGetCode {
        root: ValueId,
        /// Code whose lookup scope to copy, or null to preserve the nodes' scopes.
        scope: ValueId,
    },
    /// Submit an edit of an issued procedure body to its owning workspace.
    CompilerModifyProcedure {
        workspace: ValueId,
        body: ValueId,
    },
    CompilerGetNodes {
        code: ValueId,
    },
    CompilerCodeToString {
        code: ValueId,
    },
    CompilerCodeNodeLocation {
        node: ValueId,
    },
    CompilerCodeNodeCast {
        node: ValueId,
        expected: jai_codetree::CodeNodeKind,
    },
    CompilerCodeArgumentExpression {
        argument: ValueId,
    },
    CompilerCodeArgumentName {
        argument: ValueId,
    },
    CompilerCodeDeclarationNotes {
        node: ValueId,
    },
    CompilerCodeNoteText {
        note: ValueId,
    },
    CompilerRejectInput {
        reason: ValueId,
        value: ValueId,
    },
    AssertionFailed {
        message: ValueId,
    },
}

/// Owner-bound resources used by stock modules.
///
/// The VM registers resources with the current CTFE owner, while
/// native code receives inactive/unowned results and retains local ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionResourceOp {
    ThreadAcquire {
        word: ValueId,
        nanoseconds: ValueId,
    },
    ThreadRelease {
        word: ValueId,
        limit: ValueId,
    },
    ThreadWake {
        condition: ValueId,
        all: ValueId,
    },
    ThreadConditionWait {
        condition: ValueId,
        mutex: ValueId,
    },
    /// Opaque host thread identity, or zero when lifecycle calls are forbidden.
    ThreadCaller,
    ThreadStart {
        thread: ValueId,
        entry: ValueId,
    },
    ThreadJoin {
        thread: ValueId,
        handle: ValueId,
        milliseconds: ValueId,
    },
    Release {
        owner: ValueId,
        resource: ValueId,
    },
    Owner,
    /// Private Basic writer, admitted only inside a publisher update.
    ConnectPublisherWriter {
        name: ValueId,
    },
    ChannelOpen {
        name: ValueId,
        extent: ValueId,
    },
    ChannelStep {
        owner: ValueId,
        resource: ValueId,
    },
    ChannelAlive {
        owner: ValueId,
        resource: ValueId,
    },
    ChannelRelease {
        owner: ValueId,
        resource: ValueId,
        reset: ValueId,
    },
    AcquirePublisherGate,
    BeginObservation,
    BeginPriorWriteObservation,
    ObserveRange {
        scope: ValueId,
        address: ValueId,
        length: ValueId,
        tag: ValueId,
    },
    PollObservation {
        scope: ValueId,
    },
    EndObservation {
        scope: ValueId,
    },
}

impl ExecutionResourceOp {
    /// Resource arguments in call order, shared by verification and VM decoding.
    pub fn operands(&self) -> impl Iterator<Item = (ValueId, &'static str)> {
        let mut args = smallvec::SmallVec::<[_; 4]>::new();
        match *self {
            Self::Owner
            | Self::ThreadCaller
            | Self::AcquirePublisherGate
            | Self::BeginObservation
            | Self::BeginPriorWriteObservation => (),
            Self::Release { owner, resource } => {
                args.push((owner, "visualization resource owner"));
                args.push((resource, "visualization resource ID"));
            },
            Self::ConnectPublisherWriter { name } => args.push((name, "publisher channel name")),
            Self::ThreadAcquire { word, nanoseconds } => {
                args.push((word, "thread synchronization word"));
                args.push((nanoseconds, "thread synchronization nanoseconds"));
            },
            Self::ThreadRelease { word, limit } => {
                args.push((word, "thread synchronization word"));
                args.push((limit, "thread synchronization limit"));
            },
            Self::ThreadWake { condition, all } => {
                args.push((condition, "thread synchronization condition"));
                args.push((all, "thread synchronization all"));
            },
            Self::ThreadConditionWait { condition, mutex } => {
                args.push((condition, "thread synchronization condition"));
                args.push((mutex, "thread synchronization mutex"));
            },
            Self::ThreadStart { thread, entry } => {
                args.push((thread, "thread storage"));
                args.push((entry, "thread entry"));
            },
            Self::ThreadJoin {
                thread,
                handle,
                milliseconds,
            } => {
                args.push((thread, "thread storage"));
                args.push((handle, "thread handle"));
                args.push((milliseconds, "join timeout in milliseconds"));
            },
            Self::ChannelOpen { name, extent } => {
                args.push((name, "channel name"));
                args.push((extent, "channel mapping extent"));
            },
            Self::ChannelStep { owner, resource }
            | Self::ChannelAlive { owner, resource }
            | Self::ChannelRelease {
                owner, resource, ..
            } => {
                args.push((owner, "channel owner"));
                args.push((resource, "channel resource ID"));
                if let Self::ChannelRelease { reset, .. } = *self {
                    args.push((reset, "reset listener"));
                }
            },
            Self::ObserveRange {
                scope,
                address,
                length,
                tag,
            } => {
                args.push((scope, "observation scope"));
                args.push((address, "observed address"));
                args.push((length, "observed extent"));
                args.push((tag, "observation tag"));
            },
            Self::PollObservation { scope } | Self::EndObservation { scope } => {
                args.push((scope, "observation scope"))
            },
        }
        args.into_iter()
    }

    pub const fn result_count(&self) -> usize {
        match self {
            Self::Owner
            | Self::ConnectPublisherWriter { .. }
            | Self::ChannelOpen { .. }
            | Self::AcquirePublisherGate
            | Self::PollObservation { .. } => 2,
            Self::BeginObservation
            | Self::BeginPriorWriteObservation
            | Self::ObserveRange { .. } => 1,
            Self::ChannelStep { .. } => 3,
            Self::ThreadCaller
            | Self::ThreadStart { .. }
            | Self::ThreadJoin { .. }
            | Self::ChannelAlive { .. } => 1,
            Self::ThreadAcquire { .. } | Self::ThreadRelease { .. } => 1,
            Self::ThreadWake { .. }
            | Self::ThreadConditionWait { .. }
            | Self::ChannelRelease { .. }
            | Self::Release { .. }
            | Self::EndObservation { .. } => 0,
        }
    }
}

impl CompileTimeOp {
    pub fn result_count(&self) -> usize {
        match self {
            Self::RuntimeService { witness, .. } => witness.signature().returns.len(),
            Self::CompilerDestroyWorkspace { .. }
            | Self::CompilerSetBuildOptions { .. }
            | Self::CompilerRejectInput { .. }
            | Self::AssertionFailed { .. }
            | Self::CompilerReport { .. }
            | Self::CompilerAddBuildString { .. }
            | Self::CompilerRemapImport { .. }
            | Self::CompilerProvideImport { .. }
            | Self::CompilerAddBuildFile { .. }
            | Self::CompilerAddLibrarySearchDirectory { .. }
            | Self::CompilerSetCheckMode { .. }
            | Self::CompilerSetWorkspaceStatus { .. }
            | Self::CompilerBeginIntercept { .. }
            | Self::CompilerEndIntercept { .. }
            | Self::CompilerCustomLinkComplete { .. }
            | Self::CompilerModifyProcedure { .. } => 0,
            Self::CompilerCreateWorkspace { .. }
            | Self::CompilerCurrentWorkspace
            | Self::CompilerWaitForMessage
            | Self::CompilerGetCheckMode { .. }
            | Self::CompilerArgCount
            | Self::CompilerArg { .. }
            | Self::CompilerGetTopLevelCommandLine
            | Self::CompilerGetBasePath
            | Self::CompilerGetVersionInfo { .. }
            | Self::CompilerGetBuildOptions { .. }
            | Self::CompilerGetTypeTable { .. }
            | Self::CompilerGetHostBuildOptions
            | Self::CompilerAddGlobalData { .. }
            | Self::CompilerGetCode { .. }
            | Self::CompilerCodeToString { .. }
            | Self::CompilerCodeNodeLocation { .. }
            | Self::CompilerCodeNodeCast { .. }
            | Self::CompilerCodeArgumentExpression { .. }
            | Self::CompilerCodeArgumentName { .. }
            | Self::CompilerCodeDeclarationNotes { .. }
            | Self::CompilerCodeNoteText { .. } => 1,
            Self::CompilerGetCommandLineArguments
            | Self::CompilerGetSourceFiles
            | Self::CompilerAddDataSegment { .. }
            | Self::CompilerGetNodes { .. } => 2,
        }
    }
}

/// Library selected by a source-declared foreign procedure reference.
/// A foreign procedure value retains the same library binding as a
/// direct call, including when compile-time code returns that value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForeignProcedureLibrary {
    pub binding: jai_semantic_model::ForeignBindingRequest,
    pub declaration: Option<jai_base::DiagnosticSourceSpan>,
}

/// The second operand of a byte transfer, in SSA values or decoded locations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ByteSource<T> {
    /// A pointer to a disjoint range, including any indeterminate lanes.
    Copy(T),
    /// A pointer to a possibly overlapping range, read as if snapshotted.
    Move(T),
    /// An initialized u8 to repeat.
    Fill(T),
}

impl<T> ByteSource<T> {
    pub fn operand(self) -> T {
        match self {
            Self::Copy(value) | Self::Move(value) | Self::Fill(value) => value,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstructionKind {
    FunctionRef {
        symbol: String,
        signature: SignatureId,
        foreign_library: Option<Box<ForeignProcedureLibrary>>,
    },
    Constant {
        constant: ConstId,
    },
    Binary {
        op: BinaryOp,
        lhs: ValueId,
        rhs: ValueId,
        overflow: OverflowMode,
    },
    /// Mask the byte address with a u64, preserving the pointer's type,
    /// allocation and view. No pointee layout or access is required.
    PointerMask {
        pointer: ValueId,
        mask: ValueId,
    },
    PointerOffset {
        pointer: ValueId,
        offset: ValueId,
        subtract: bool,
    },
    Compare {
        op: CompareOp,
        lhs: ValueId,
        rhs: ValueId,
    },
    /// Choose between already evaluated values without introducing control flow.
    Select {
        condition: ValueId,
        then_value: ValueId,
        else_value: ValueId,
    },
    Cast {
        value: ValueId,
        to: TypeId,
        kind: CastKind,
    },
    /// On every visit reserve one fresh, uninitialized object of the typed
    /// result pointer's pointee type (properly aligned, at least one byte).
    /// Failure faults. Suspension preserves all groups; exiting or cancelling
    /// this activation retires them.
    AcquireScoped {
        scope: StorageScopeId,
    },
    /// Transfer all live reservations from this activation's `from` group
    /// into a distinct `to` group, preserving identity and existing borrows.
    /// Leaves `from` empty and reusable even if it was already empty.
    PromoteScope {
        from: StorageScopeId,
        to: StorageScopeId,
    },
    /// End every reservation currently owned by this activation's group
    /// (possibly none). Like local addresses, aliases must not be
    /// dereferenced afterwards. Other groups and the temporary stack remain
    /// live; reclaim released storage as soon as it forms a free suffix.
    ReleaseScope {
        scope: StorageScopeId,
    },
    /// Reserve uninitialized, aligned storage for `count: s64` elements of
    /// the result's pointee type. Lowering guards nonnegative, representable
    /// extents including alignment. Even a zero extent gets an addressable
    /// sentinel. Failure faults; suspension preserves the activation's stack.
    /// Unlike fixed places, this executes at the instruction on every visit.
    AcquireTemporary {
        count: ValueId,
    },
    /// End the innermost temporary. `pointer` names the exact acquisition
    /// result, never a computed restore address. Borrowers (including copies
    /// of descriptors in user memory) must not access the storage afterwards.
    /// Ordinary exits must release or retain; faults unwind the activation.
    ReleaseTemporary {
        pointer: ValueId,
    },
    /// Consume the exact innermost temporary as in `ReleaseTemporary`, but
    /// transfer its storage to `scope` without moving it. The SSA token and
    /// forwarded addresses expire; stored aliases and descriptors can keep
    /// borrowing until `ReleaseScope` of the current owner or activation exit.
    RetainTemporary {
        pointer: ValueId,
        scope: StorageScopeId,
    },
    AllocStack {
        place: PlaceId,
    },
    AddressOf {
        place: PlaceId,
        to: TypeId,
    },
    ArrayCount {
        place: PlaceId,
    },
    /// Produce a typed pointer to the first element of an array-like place.
    ArrayData {
        place: PlaceId,
    },
    /// Form a view descriptor over a fixed-array place without copying it.
    ArrayViewFromPlace {
        place: PlaceId,
        to: TypeId,
    },
    /// Form a bounded view over an array-like place without copying its elements.
    ArrayViewFromArray {
        place: PlaceId,
        offset: ValueId,
        count: ValueId,
        to: TypeId,
    },
    /// Form a view descriptor from an existing typed data pointer and count.
    ArrayViewFromData {
        data: ValueId,
        count: ValueId,
        to: TypeId,
    },
    /// Produce a byte pointer to the data of a target-layout string place.
    StringData {
        place: PlaceId,
    },
    StringFromData {
        data: ValueId,
        count: ValueId,
    },
    /// Create a zero-initialized canonical runtime context and return its pointer.
    /// The backend owns the storage representation; the value is always the
    /// generated context pointer type supplied by the semantic layer.
    ContextCreate {
        ty: TypeId,
    },
    /// Fill selected Context defaults into fresh local storage during CTFE.
    /// The recipe names members and places, not an activation or a causal cut.
    ContextLocalDefaults {
        writes: Vec<(jai_semantic_model::AggregateMemberId, PlaceId)>,
    },
    Load {
        place: PlaceId,
    },
    /// Observe a binder's written lanes without requesting unanswered input.
    ObserveBinder {
        place: PlaceId,
    },
    Store {
        place: PlaceId,
        value: ValueId,
    },
    /// Naturally aligned scalar load with acquire ordering.
    AtomicLoadAcquire {
        place: PlaceId,
    },
    /// Naturally aligned scalar store with release ordering.
    AtomicStoreRelease {
        place: PlaceId,
        value: ValueId,
    },
    /// Strong, sequentially consistent compare-and-exchange. The destination
    /// must be naturally aligned. Compare raw scalar representations, return
    /// the observed old value, and write `desired` only on a match.
    AtomicCmpXchg {
        place: PlaceId,
        expected: ValueId,
        desired: ValueId,
    },
    ProjectMember {
        result: PlaceId,
        base: PlaceId,
    },
    /// Select an element place here, before later instructions can rebind the
    /// descriptor. Any logical bounds check belongs to this selection, not
    /// to a subsequent load, store or address operation.
    ProjectIndex {
        result: PlaceId,
        base: PlaceId,
        index: ValueId,
        /// Whether this source-level access enforces the collection's logical
        /// count. The VM still validates the backing allocation independently.
        bounds_check: bool,
    },
    ProjectDereference {
        result: PlaceId,
        pointer: ValueId,
    },
    Check {
        kind: CheckKind,
        value: ValueId,
    },
    DebugBreak,
    /// Lexicographic unsigned byte order as s16 (-1, 0, 1). Read two initialized,
    /// possibly overlapping ranges, or neither when the s64 count is nonpositive.
    ByteCompare {
        lhs: ValueId,
        rhs: ValueId,
        count: ValueId,
    },
    /// Write `count` bytes through `dest`. A nonpositive s64 count does not
    /// dereference either pointer. No alignment beyond one byte is required.
    ByteTransfer {
        dest: ValueId,
        source: ByteSource<ValueId>,
        count: ValueId,
    },
    /// A pure operation on one scalar or three same-width funnel operands.
    /// Zero counts are always defined, a valid refinement of LLVM's poison flag.
    ScalarIntrinsic {
        op: crate::ScalarIntrinsic,
        value: ValueId,
        funnel: Option<[ValueId; 2]>,
    },
    /// Publish `value` and return the displaced, possibly null Context pointer
    /// of the same type. Publication is independent of the lexical Context.
    ContextPush {
        value: ValueId,
    },
    /// Publish a saved Context pointer (possibly null). The caller owns the
    /// save and may skip expired activations rather than unwind a stack.
    ContextRestore {
        value: ValueId,
    },
    CompileTime(CompileTimeOp),
    ExecutionResource(ExecutionResourceOp),
    Call {
        callee: Callee,
        context: Option<ValueId>,
        arguments: Box<[ValueId]>,
        inlining: jai_base::Inlining,
    },
    /// Selected inline assembly with its values, outputs, and source ownership.
    /// Compile-time execution uses the VM; native execution lowers it through
    /// LLVM inline assembly.
    InlineAsm {
        region: Box<InlineAsmRegion>,
        inputs: Vec<ValueId>,
        clobbers: Vec<TextRange>,
    },
    /// Target-specific literal bytes, emitted through the native LLVM backend.
    ///
    /// A linear body containing only RawBytes is a naked function
    /// consisting of its byte stream and, unless `#no_call`, a plain return.
    /// Mixed bodies emit bytes in place and clobber all allocatable registers
    /// except stack/frame pointers; no Jai value is bound to those registers.
    RawBytes {
        bytes: Vec<u8>,
    },
    DebugValue {
        value: ValueId,
    },
}

impl InstructionKind {
    /// All input and result places named by this instruction, including
    /// destinations whose addresses never appear as SSA operands.
    pub fn visit_places(&self, mut visit: impl FnMut(PlaceId)) {
        match self {
            Self::AllocStack { place }
            | Self::ArrayCount { place }
            | Self::ArrayData { place }
            | Self::ArrayViewFromPlace { place, .. }
            | Self::ArrayViewFromArray { place, .. }
            | Self::StringData { place }
            | Self::Load { place }
            | Self::AtomicLoadAcquire { place }
            | Self::ObserveBinder { place }
            | Self::Store { place, .. }
            | Self::AtomicStoreRelease { place, .. }
            | Self::AtomicCmpXchg { place, .. }
            | Self::AddressOf { place, .. } => visit(*place),
            Self::ContextLocalDefaults { writes } => {
                for (_, place) in writes {
                    visit(*place);
                }
            },
            Self::ProjectMember { result, base } | Self::ProjectIndex { result, base, .. } => {
                visit(*result);
                visit(*base);
            },
            Self::ProjectDereference { result, .. } => visit(*result),
            Self::CompileTime(CompileTimeOp::CompilerGetVersionInfo { out_info }) => {
                visit(*out_info);
            },
            Self::CompileTime(_) => {},
            Self::InlineAsm { region, .. } => {
                for binding in &region.bindings {
                    if let Some(place) = binding.destination.source_place() {
                        visit(place);
                    }
                }
            },
            Self::Constant { .. }
            | Self::FunctionRef { .. }
            | Self::Binary { .. }
            | Self::PointerMask { .. }
            | Self::AcquireScoped { .. }
            | Self::PromoteScope { .. }
            | Self::ReleaseScope { .. }
            | Self::AcquireTemporary { .. }
            | Self::ReleaseTemporary { .. }
            | Self::RetainTemporary { .. }
            | Self::PointerOffset { .. }
            | Self::Compare { .. }
            | Self::Select { .. }
            | Self::Cast { .. }
            | Self::ArrayViewFromData { .. }
            | Self::StringFromData { .. }
            | Self::ContextCreate { .. }
            | Self::Check { .. }
            | Self::ByteCompare { .. }
            | Self::ByteTransfer { .. }
            | Self::ScalarIntrinsic { .. }
            | Self::ContextPush { .. }
            | Self::ContextRestore { .. }
            | Self::ExecutionResource(_)
            | Self::Call { .. }
            | Self::RawBytes { .. }
            | Self::DebugValue { .. }
            | Self::DebugBreak => {},
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Instruction {
    pub id: InstId,
    pub kind: InstructionKind,
    pub results: smallvec::SmallVec<[ValueId; 1]>,
}

/// Source projections are independent: an explicit runtime location need not
/// be the diagnostic location, and suppressed debug sites still carry faults.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InstructionMetadata {
    pub source: Option<SourceSpan>,
    pub diagnostic_source: Option<jai_base::DiagnosticSourceSpan>,
    pub runtime_source: Option<jai_base::RuntimeSourceSite>,
    pub debug_location: DebugLocationState,
}

impl InstructionMetadata {
    /// The immutable source projection used by compile-time fault diagnostics.
    pub fn diagnostic_source(&self) -> Option<jai_base::DiagnosticSourceSpan> {
        self.diagnostic_source.clone()
    }
}

/// Whether an instruction inherits a source-map or unattributed debug
/// location, or lowering explicitly suppresses its source location.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DebugLocationState {
    #[default]
    Inherit,
    Suppress,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockParam {
    pub value: ValueId,
    pub ty: TypeId,
    pub class: ValueClass,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwitchCase {
    pub value: i128,
    pub target: BlockId,
    pub arguments: Vec<ValueId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Terminator {
    Branch {
        target: BlockId,
        arguments: Vec<ValueId>,
    },
    ConditionalBranch {
        condition: ValueId,
        then_target: BlockId,
        then_arguments: Vec<ValueId>,
        else_target: BlockId,
        else_arguments: Vec<ValueId>,
    },
    Switch {
        value: ValueId,
        cases: Vec<SwitchCase>,
        default: BlockId,
        default_arguments: Vec<ValueId>,
    },
    Return {
        values: Vec<ValueId>,
    },
    Suspend {
        dependency: String,
        resume: BlockId,
        resume_arguments: Vec<ValueId>,
    },
    /// Issue a typed host effect and continue at the explicit resume edge once
    /// the coordinator has completed it. Additional result values occupy the
    /// trailing resume parameters after the primary result.
    HostEffect(Box<HostEffect>),
    Trap {
        kind: CheckKind,
    },
    Unreachable,
}

/// Payload of a host effect. Only blocks that suspend for a host request own one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostEffect {
    pub request: HostEffectRequest,
    pub arguments: Vec<ValueId>,
    pub result: Option<ValueId>,
    pub additional_results: Vec<ValueId>,
    pub resume: BlockId,
    pub resume_arguments: Vec<ValueId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Block {
    pub id: BlockId,
    pub parameters: Vec<BlockParam>,
    pub instructions: Vec<InstId>,
    pub terminator: Option<Terminator>,
    pub(crate) metadata: Option<Box<TerminatorMetadata>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TerminatorMetadata {
    /// Diagnostic source for errors and CTFE frames, independent of native debug data.
    pub source: Option<SourceSpan>,
    pub diagnostic_source: Option<jai_base::DiagnosticSourceSpan>,
    pub runtime_source: Option<jai_base::RuntimeSourceSite>,
    /// Selected native-debug location. `None` is authoritative: never recover it from
    /// `source`, which remains available for diagnostics.
    pub debug_location: Option<DebugSourceLocation>,
}

impl TerminatorMetadata {
    pub(crate) fn into_optional(self) -> Option<Box<Self>> {
        (self != Self::default()).then(|| Box::new(self))
    }
}

impl Block {
    pub fn terminator_metadata(&self) -> &TerminatorMetadata {
        self.metadata.as_deref().unwrap_or(&TerminatorMetadata {
            source: None,
            runtime_source: None,
            diagnostic_source: None,
            debug_location: None,
        })
    }
    pub fn terminator_metadata_mut(&mut self) -> &mut TerminatorMetadata {
        self.metadata.get_or_insert_with(Default::default)
    }
    /// The immutable source projection used by compile-time fault diagnostics.
    pub fn diagnostic_source(&self) -> Option<jai_base::DiagnosticSourceSpan> {
        self.terminator_metadata().diagnostic_source.clone()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceSpan {
    pub file: FileId,
    pub range: TextRange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugSourceLocation {
    pub position: DebugSourcePosition,
    pub scope: Option<DebugScopeId>,
    pub owner: DebugSourceOwner,
}

impl DebugSourceLocation {
    pub fn authored_buffer(
        span: SourceSpan,
        scope: Option<DebugScopeId>,
        context: std::sync::Arc<jai_base::SourceCoordinateContext>,
    ) -> Result<Self, jai_base::SourceProjectionError> {
        Ok(Self {
            position: DebugSourcePosition::buffer(span, context)?,
            scope,
            owner: DebugSourceOwner::Authored,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DebugSourcePosition {
    Buffer {
        span: SourceSpan,
        context: std::sync::Arc<jai_base::SourceCoordinateContext>,
    },
    Source(jai_base::DiagnosticSourceSpan),
}

impl DebugSourcePosition {
    pub fn context(&self) -> Option<&std::sync::Arc<jai_base::SourceCoordinateContext>> {
        match self {
            Self::Buffer { context, .. } => Some(context),
            Self::Source(_) => None,
        }
    }

    pub fn project_debugger(
        &self,
        projections: &jai_base::DebuggerSourceProjections,
    ) -> Result<jai_base::ProjectedSourceRange, jai_base::SourceProjectionError> {
        match self {
            Self::Buffer { span, context } => projections.get(context)?.range(span.range),
            Self::Source(_) => self.project(),
        }
    }

    pub fn buffer(
        span: SourceSpan,
        context: std::sync::Arc<jai_base::SourceCoordinateContext>,
    ) -> Result<Self, jai_base::SourceProjectionError> {
        if span.file != context.origin().source.id {
            return Err(jai_base::SourceProjectionError::WrongBuffer {
                file: span.file,
                revision: context.origin().source.revision,
            });
        }
        context.materialized_range(span.range)?;
        Ok(Self::Buffer { span, context })
    }

    pub fn source(span: jai_base::DiagnosticSourceSpan) -> Self {
        Self::Source(span)
    }

    pub fn span(&self) -> SourceSpan {
        match self {
            Self::Buffer { span, .. } => *span,
            Self::Source(span) => SourceSpan {
                file: span.source().source.id,
                range: span.range(),
            },
        }
    }

    pub fn coordinates(&self) -> DebugSourceCoordinates {
        match self {
            Self::Buffer { .. } => DebugSourceCoordinates::Buffer,
            Self::Source(_) => DebugSourceCoordinates::Source,
        }
    }

    pub fn project(
        &self,
    ) -> Result<jai_base::ProjectedSourceRange, jai_base::SourceProjectionError> {
        match self {
            Self::Buffer { span, context } => context.materialized_range(span.range),
            Self::Source(span) => Ok(jai_base::ProjectedSourceRange {
                primary: span.clone(),
                related: Vec::new(),
            }),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DebugSourceCoordinates {
    /// Offsets into the semantic source buffer; generated origins still apply.
    #[default]
    Buffer,
    /// Offsets already resolved against the source file snapshot.
    Source,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DebugSourceOwner {
    #[default]
    Authored,
    Expansion(DebugScopeId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DebugExpansionKind {
    OrdinaryMacro,
    CustomFor,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DebugScopeKind {
    Lexical,
    /// An expansion activation; `DebugScope::owner` identifies its caller.
    Expansion {
        name: String,
        kind: DebugExpansionKind,
    },
}

/// Lexical source scope retained for native debugger metadata. `None` as a
/// variable's scope means the function's `DISubprogram`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugScope {
    pub id: DebugScopeId,
    pub parent: Option<DebugScopeId>,
    pub location: DebugSourcePosition,
    pub kind: DebugScopeKind,
    /// For lexical scopes, the source owner of their instructions. For expansion
    /// scopes, the owner of the call site that created the expansion.
    pub owner: DebugSourceOwner,
    /// Call sites from the innermost expansion outward.
    pub inlined_at: Vec<DebugInlineLocation>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugInlineLocation {
    pub position: DebugSourcePosition,
    pub scope: Option<DebugScopeId>,
    pub owner: DebugSourceOwner,
}

/// A generated source interval, its expansion label and nesting depth, and the
/// call site that produced it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugInlineOrigin {
    pub region: jai_base::GeneratedDebugSourceBinding,
    pub name: String,
    pub expansion_depth: usize,
    pub call_site: DebugSourcePosition,
}

/// Source-declared value that a native debugger should expose.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugVariable {
    pub name: String,
    pub ty: TypeId,
    pub declared_at: DebugSourcePosition,
    pub scope: Option<DebugScopeId>,
    pub owner: DebugSourceOwner,
    pub binding: DebugVariableBinding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DebugVariableBinding {
    Storage {
        place: PlaceId,
        kind: DebugVariableKind,
        /// Instruction after which the stack slot holds this source value.
        available_after: Option<InstId>,
    },
    Constant {
        constant: ConstId,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DebugVariableKind {
    Parameter {
        argument_index: u32,
        incoming_value: ValueId,
    },
    Local,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugGlobal {
    pub name: String,
    pub ty: TypeId,
    pub declared_at: DebugSourcePosition,
    /// Symbol of the selected storage, independent of the authored name.
    pub symbol: String,
    /// True for storage defined in this product; false for foreign storage.
    pub is_definition: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CtfeResultUse {
    /// Read the values as source constants on return from `#run`.
    Run,
    /// Read acceptance, then either the rejection text or the new bindings.
    Modify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FunctionFlags {
    /// A value-consuming operation only at the selected evaluation entry.
    /// Merely returning a descriptor from a procedure does not read its data.
    pub ctfe_result_use: Option<CtfeResultUse>,
    pub policy: jai_base::ProcedurePolicy,
    pub runtime: bool,
    /// Whether source locations and value-debug markers are retained for this function.
    pub debug: bool,
    /// Request deterministic compiler output for this function's JIR.
    pub dump: bool,
}

impl Default for FunctionFlags {
    fn default() -> Self {
        Self {
            ctfe_result_use: None,
            policy: Default::default(),
            runtime: true,
            debug: true,
            dump: false,
        }
    }
}

/// A consuming operation in one function, independent of bytecode layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationSite {
    Instruction(InstId),
    Terminator(BlockId),
}

impl OperationSite {
    pub fn instruction(self) -> Option<InstId> {
        match self {
            Self::Instruction(id) => Some(id),
            Self::Terminator(_) => None,
        }
    }
}

/// The lexical entry that explains an inline source site, not a VM call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineKind {
    Expansion,
    Insertion,
    ArgumentDefault,
    ResultDefault,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OperationContext {
    pub(crate) snapshot: std::sync::Arc<jai_base::SourceOriginSnapshot>,
    pub(crate) caller: Option<(OperationSource, TextRange, InlineKind)>,
}

/// A CTFE body retains its source snapshots once, not once per operation.
/// Instructions have exclusive run ends in emission order, with None for
/// gaps. Block IDs index the independent sites of consuming terminators.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub(crate) struct OperationLocations {
    pub(crate) sources: smallvec::SmallVec<[OperationContext; 1]>,
    pub(crate) instructions: Vec<(InstId, Option<(OperationSource, TextRange)>)>,
    pub(crate) terminators: Vec<Option<(OperationSource, TextRange)>>,
}

impl OperationLocations {
    pub(crate) fn set_terminator(
        &mut self,
        block: BlockId,
        location: (OperationSource, TextRange),
    ) {
        let index = block.0 as usize;
        if index >= self.terminators.len() {
            self.terminators.resize(index + 1, None);
        }
        self.terminators[index] = Some(location);
    }

    fn location(&self, site: OperationSite) -> Option<(OperationSource, TextRange)> {
        match site {
            OperationSite::Instruction(id) => {
                let run = self.instructions.partition_point(|(end, _)| end.0 <= id.0);
                self.instructions.get(run)?.1
            },
            OperationSite::Terminator(id) => *self.terminators.get(id.0 as usize)?,
        }
    }

    fn span(
        &self,
        (slot, range): (OperationSource, TextRange),
    ) -> Option<jai_base::DiagnosticSourceSpan> {
        jai_base::DiagnosticSourceSpan::new(self.sources[slot.index()].snapshot.clone(), range).ok()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NativeTrace {
    pub(crate) initialization: InstId,
    // Inclusive instruction starts. None resumes the procedure's own lines.
    pub(crate) invocations: Vec<(InstId, Option<std::num::NonZeroU32>)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Function {
    pub signature: SignatureId,
    /// Resolve this function's own signature and every call/reference in it
    /// here. IDs are local to the issuing product, not body identities or
    /// portable ABI keys. Compare definitions within their semantic universe.
    pub signatures: BTreeMap<SignatureId, ExecutableSignature>,
    pub constants: BTreeSet<ConstId>,
    pub blocks: Vec<Block>,
    pub values: Vec<Value>,
    pub places: Vec<Place>,
    pub instructions: Vec<Instruction>,
    // Sorted by instruction ID. Sourceless, inheriting instructions have no row.
    pub(crate) instruction_metadata: Vec<(InstId, InstructionMetadata)>,
    pub(crate) ctfe: Option<Box<OperationLocations>>,
    pub(crate) native_trace: Option<Box<NativeTrace>>,
    /// Compiler-emitted straight-line stack-trace operations, in emission order.
    /// A VM may group these PCs but may not omit guest-visible effects.
    pub(crate) trace_groups: Vec<std::ops::Range<InstId>>,
    /// Authenticated semantic identities for direct calls. This metadata
    /// survives imported-body remapping without making backends interpret
    /// linker symbols as semantic dispatch names.
    pub call_dispatches: BTreeMap<InstId, DispatchId>,
    /// Source-owned call sites needed by compile-time callees that create
    /// generated source. These survive body remapping.
    pub call_origins: BTreeMap<InstId, std::sync::Arc<jai_base::SourceOrigin>>,
    pub source_map: Vec<SourceMapEntry>,
    /// Native-only source bindings; excluded from executable graph identity
    /// and effect derivation, but structurally verified before backend use.
    pub debug_scopes: Vec<DebugScope>,
    pub debug_variables: Vec<DebugVariable>,
    pub debug_globals: Vec<DebugGlobal>,
    /// Source-facing procedure identity retained for diagnostic call stacks.
    /// `flags.debug` controls DWARF emission, not whether the name exists.
    pub debug_name: Option<String>,
    pub debug_definition: Option<DebugSourcePosition>,
    /// Locally derived effects published at construction. Call-graph consumers
    /// must use `EffectSummary::for_call_graph` for transitive effects.
    pub effects: EffectSummary,
    pub flags: FunctionFlags,
}

impl Function {
    /// A complete native byte stream has no generated operations around it.
    /// Classify the selected JIR, not source syntax: constant declarations,
    /// conditional compilation and typed empty fragments can disappear.
    pub fn is_raw_body(&self) -> bool {
        let [block] = self.blocks.as_slice() else {
            return false;
        };
        if !matches!(block.terminator, Some(Terminator::Return { .. })) {
            return false;
        }
        let mut nonempty = false;
        for instruction in &self.instructions {
            match &instruction.kind {
                InstructionKind::RawBytes { bytes } => nonempty |= !bytes.is_empty(),
                InstructionKind::DebugValue { .. } => {},
                _ => return false,
            }
        }
        nonempty
    }

    /// Generated checks suspend this frame at the outermost invocation,
    /// or at the operation itself when not inside an expansion.
    pub fn trace_check_site(&self, id: InstId) -> Option<(PlaceId, Option<std::num::NonZeroU32>)> {
        let trace = self.native_trace.as_ref()?;
        let InstructionKind::Store { place, .. } =
            self.instructions.get(trace.initialization.0 as usize)?.kind
        else {
            return None;
        };
        let runs = &trace.invocations;
        let line = runs[..runs.partition_point(|(start, _)| *start <= id)]
            .last()
            .and_then(|(_, line)| *line);
        Some((place, line))
    }

    pub fn stack_trace_groups(&self) -> &[std::ops::Range<InstId>] {
        &self.trace_groups
    }
    pub fn instruction_metadata(&self, id: InstId) -> &InstructionMetadata {
        self.instruction_metadata
            .binary_search_by_key(&id, |(key, _)| *key)
            .ok()
            .map(|index| &self.instruction_metadata[index].1)
            .unwrap_or(&InstructionMetadata {
                source: None,
                diagnostic_source: None,
                runtime_source: None,
                debug_location: DebugLocationState::Inherit,
            })
    }

    /// Explicit instruction attribution wins over an enclosing expression.
    /// Resolve only on failure, not during bytecode generation or dispatch.
    pub fn instruction_diagnostic_source(
        &self,
        id: InstId,
    ) -> Option<jai_base::DiagnosticSourceSpan> {
        self.instruction_metadata(id)
            .diagnostic_source()
            .or_else(|| {
                let ctfe = self.ctfe.as_ref()?;
                ctfe.span(ctfe.location(OperationSite::Instruction(id))?)
            })
    }

    pub fn terminator_diagnostic_source(
        &self,
        id: BlockId,
    ) -> Option<jai_base::DiagnosticSourceSpan> {
        let index = id.0 as usize;
        self.blocks.get(index)?.diagnostic_source().or_else(|| {
            let ctfe = self.ctfe.as_ref()?;
            ctfe.span(ctfe.location(OperationSite::Terminator(id))?)
        })
    }

    /// Innermost invocation first. Explicit attribution of the primary span
    /// does not replace the operation's lexical ancestry.
    pub fn inline_sites(
        &self,
        site: OperationSite,
    ) -> impl Iterator<Item = (InlineKind, jai_base::DiagnosticSourceSpan)> + '_ {
        self.ctfe.iter().flat_map(move |ctfe| {
            let mut slot = ctfe.location(site).map(|(slot, _)| slot);
            std::iter::from_fn(move || {
                let (parent, range, kind) = ctfe.sources[slot?.index()].caller?;
                slot = Some(parent);
                Some((kind, ctfe.span((parent, range))?))
            })
        })
    }

    /// Edit a single site's projections without changing other instructions.
    pub fn instruction_metadata_mut(&mut self, id: InstId) -> &mut InstructionMetadata {
        let index = self
            .instruction_metadata
            .binary_search_by_key(&id, |(key, _)| *key)
            .unwrap_or_else(|index| {
                self.instruction_metadata
                    .insert(index, (id, InstructionMetadata::default()));
                index
            });
        &mut self.instruction_metadata[index].1
    }

    /// Callable procedure values and opaque procedure addresses in this
    /// function's constant tree.
    pub fn constant_procedure_references(
        &self,
        constants: &ConstantInterner,
    ) -> jai_semantic_model::ProcedureConstantReferences {
        constants.procedure_references(self.constants.iter().copied())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceMapEntry {
    pub instruction: InstId,
    pub span: SourceSpan,
    pub location: DebugSourceLocation,
}

impl Function {
    /// The type a place's projections start from: the pointee of a pointer
    /// root, otherwise the type of its storage root.
    pub fn place_root_type(&self, types: &TypeInterner, place: &Place) -> Option<TypeId> {
        let root = self.places.get(place.storage_root.0 as usize)?;
        match &root.root {
            PlaceRoot::Pointer { value } => {
                let ty = self.values.get(value.0 as usize)?.ty;
                match types.get(ty) {
                    Some(Type::Pointer { pointee, .. }) => Some(*pointee),
                    _ => Some(ty),
                }
            },
            _ => Some(root.ty),
        }
    }

    /// Explain why a function body is unsuitable for the corpus execution
    /// lane. Entry-point argument admission is checked by the VM separately;
    /// callees may have parameters supplied by an admitted caller.
    pub fn self_contained_execution_rejection(&self) -> Option<&'static str> {
        let Some(signature) = self.signatures.get(&self.signature) else {
            return Some("missing function signature");
        };
        if !self.flags.runtime {
            return Some("compile-time-only function");
        }
        if signature.has_context() {
            return Some("requires context");
        }
        if self.derived_effects().effects.iter().any(|effect| {
            matches!(
                effect,
                Effect::ForeignCall
                    | Effect::CompileTimeMutation
                    | Effect::ResourceManagement
                    | Effect::Suspend
                    | Effect::Output
                    | Effect::DebugBreak
                    | Effect::IndirectCall
                    | Effect::UnresolvedCall
                    | Effect::InlineAsm
                    | Effect::RawBytes
            )
        }) {
            return Some(
                "has host, foreign, native, compile-time, output, math, suspend, or debug-break effects",
            );
        }
        if self.instructions.iter().any(|instruction| {
            matches!(
                instruction.kind,
                InstructionKind::FunctionRef { .. }
                    | InstructionKind::ContextCreate { .. }
                    | InstructionKind::ContextPush { .. }
                    | InstructionKind::ContextRestore { .. }
                    | InstructionKind::CompileTime(_)
                    | InstructionKind::InlineAsm { .. }
                    | InstructionKind::RawBytes { .. }
            )
        }) {
            return Some("uses host, compiler, context, foreign, or unsupported state");
        }
        None
    }

    pub fn print(&self) -> String {
        let mut output = String::new();
        writeln!(
            output,
            "function %sig{} runtime={} no_call={} debug={} dump={}",
            self.signature.0,
            self.flags.runtime,
            self.flags.policy.is_no_call(),
            self.flags.debug,
            self.flags.dump
        )
        .expect("writing to a String cannot fail");
        for block in &self.blocks {
            write!(output, "bb{}(", block.id.0).expect("writing to a String cannot fail");
            for (index, parameter) in block.parameters.iter().enumerate() {
                if index != 0 {
                    output.push_str(", ");
                }
                write!(output, "%v{}:t{}", parameter.value.0, parameter.ty.0)
                    .expect("writing to a String cannot fail");
            }
            output.push_str("):\n");
            for instruction_id in &block.instructions {
                let instruction = &self.instructions[instruction_id.0 as usize];
                output.push_str("  ");
                if !instruction.results.is_empty() {
                    for (index, result) in instruction.results.iter().enumerate() {
                        if index != 0 {
                            output.push_str(", ");
                        }
                        write!(output, "%v{}", result.0).expect("writing to a String cannot fail");
                    }
                    output.push_str(" = ");
                }
                writeln!(output, "i{} {:?}", instruction.id.0, instruction.kind)
                    .expect("writing to a String cannot fail");
            }
            if let Some(terminator) = &block.terminator {
                writeln!(output, "  {:?}", terminator).expect("writing to a String cannot fail");
            }
        }
        output
    }
}
