//! Immutable facts for lowering. IDs in side tables belong to `fragment`;
//! defaults and expansions that live elsewhere carry qualified references.

mod selection;

use jai_core::{IndexVec, SymId};
use jai_intern::{ConstId, NominalId, ProcSigId, TypeId, TypeView};
use jai_ir::{Builtin, FragmentId, LocalExprId, LocalStmtId, Operator};
pub(crate) use selection::SelectionError;
use smallvec::SmallVec;

pub use crate::rules::conversions::ConversionPlan;
use crate::{ContextMemberRef, DefId, FacetKey, LocalSlotId, ProcId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Binding {
    Local(LocalSlotId),
    OuterLocal {
        depth: u8,
        slot: LocalSlotId,
    },
    /// Static storage identity without a runtime read, e.g. `type_of(x)`.
    UnevaluatedLocal(OuterLocal),
    Global(DefId),
    Const(ConstId),
    /// `#compile_time` in an executable expression shared by CTFE and native code.
    ExecutionStage,
    ProcValue(ProcId),
    ForeignProcValue(DefId),
    Context,
    EnumVariant {
        nominal: NominalId,
        index: u32,
        value: ConstId,
    },
    Discard,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AtomicOperation {
    LoadAcquire,
    StoreRelease,
    CompareExchange { return_success: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallTarget {
    Direct(ProcId),
    Indirect {
        value: LocalExprId,
        signature: ProcSigId,
    },
    Foreign(DefId),
    Intrinsic(DefId),
    Builtin(Builtin),
    Atomic {
        representation: TypeId,
        op: AtomicOperation,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArgSource {
    /// A declaration-bound procedure template, consumed in the specialization
    /// key. There is no runtime argument until the template itself is applied.
    Template,
    Actual(LocalExprId),
    /// Address of the receiver place for a mutating operator.
    Address(LocalExprId),
    Default(crate::ParameterDefault),
    DefaultConstant(ConstId),
    DefaultProcedure {
        proc: ProcId,
        signature: ProcSigId,
    },
}

#[derive(Debug)]
pub struct ResolvedArg {
    pub source: ArgSource,
    /// For a written capture, converts to the incoming type. Only the
    /// selected binding supplies its replacement at the final type.
    pub conversion: ConversionPlan,
    pub spread: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackPlan {
    None,
    /// A trailing range of arguments forms Jai's variadic view. A spread
    /// entry is an already formed view, not an element to box.
    Any {
        start: u32,
    },
    AnyAt {
        start: u32,
        index: u16,
    },
    Typed {
        start: u32,
        element: TypeId,
    },
    C {
        start: u32,
    },
    TypedAt {
        start: u32,
        index: u16,
        element: TypeId,
    },
}

#[derive(Debug)]
pub struct ResolvedCall {
    pub target: CallTarget,
    pub signature: ProcSigId,
    /// Fixed parameters in declaration order, then variadic arguments in
    /// caller order. `evaluation_order` preserves written side-effect order.
    pub args: SmallVec<[ResolvedArg; 4]>,
    pub evaluation_order: SmallVec<[u32; 4]>,
    pub pack: PackPlan,
}

/// Demand for an actual, indexed like `ResolvedCall::args`. An exported
/// declaration can require execution without a conversion or pack element.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArgumentDemand {
    Skip,
    Effect,
    Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlaceStep {
    Dereference,
    Field(u32),
    AnyType,
    AnyValue,
    Data,
    Count,
    Capacity,
    Allocator,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// Context storage comes from the workspace registry, not just the
    /// authored aggregate. The receiver can be any Context or *Context.
    ContextProjection {
        base: LocalExprId,
        member: ContextMemberRef,
    },
    GlobalProjection {
        base: DefId,
        ty: TypeId,
        path: SmallVec<[PlaceStep; 3]>,
    },
    /// Promoted through an immutable value, but requiring memory access
    /// (for example a dereference or overlapping fields).
    /// The receiver is a dependency only for evaluated reads.
    ConstantProjection {
        value: ConstId,
        ty: TypeId,
        path: SmallVec<[PlaceStep; 3]>,
    },
    Projection {
        base: LocalExprId,
        path: SmallVec<[PlaceStep; 3]>,
    },
    LocalProjection {
        base: OuterLocal,
        evaluated: bool,
        ty: TypeId,
        path: SmallVec<[PlaceStep; 3]>,
    },
    Index {
        base: LocalExprId,
        index: LocalExprId,
    },
    Dereference(LocalExprId),
    /// The inserted root denotes storage. Its bindings and projections are
    /// relative to the selected insertion's lexical frame, not this body.
    Insertion(jai_ir::LocalDirectiveId),
    /// `operator *[]` supplies the address of the indexed element.
    SubscriptCall,
}

// Type-only references must fit the existing row budgets: a tag and
// three IDs for bindings, the same plus a projection path for places.
const _: () = {
    assert!(size_of::<Binding>() <= 16);
    assert!(size_of::<Place>() <= 16 + size_of::<SmallVec<[PlaceStep; 3]>>());
};

jai_core::define_index!(
    /// Position in the checked signature, including the pack at its declared position.
    pub struct FormalId, unordered
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalInfo {
    pub name: SymId,
    pub ty: TypeId,
    pub mutable: bool,
    /// On a reserved export slot, the number of frames still separating the
    /// first scope that hid the name from this receiver. An unnamed export
    /// starts hidden. Visible exports and ordinary locals have no cutoff.
    pub hidden_at: Option<std::num::NonZeroU8>,
    pub parameter: Option<FormalId>,
    pub initializer: Option<LocalExprId>,
}

// Keep the export boundary in the padding beside the mutability flag.
const _: () = assert!(size_of::<LocalInfo>() <= 20);

#[derive(Debug)]
pub struct CheckedExpansion {
    pub fragment: FragmentId,
    /// Storage read by the body or a lexical descendant, indexed by formal
    /// position (one bit for the entire variadic pack). Excludes outer aliases.
    pub live_formals: jai_core::RawBitSet,
    /// Per-actual decisions after closing over defaults and escaped storage.
    pub arguments: SmallVec<[ArgumentDemand; 8]>,
    /// Evaluate only the condition on the passing path of a stock assertion.
    pub assertion: bool,
    pub body: Box<CheckedBody>,
}

/// The child's declaration runs its initializer into this enclosing local.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OuterLocal {
    pub depth: u8,
    pub slot: LocalSlotId,
}

impl OuterLocal {
    pub(crate) fn binding(self) -> Binding {
        let Self { depth, slot } = self;
        if depth == 0 {
            Binding::Local(slot)
        } else {
            Binding::OuterLocal { depth, slot }
        }
    }
}

impl Binding {
    /// Resolve storage identity even for a type-only reference.
    pub fn identity(self) -> Self {
        match self {
            Self::UnevaluatedLocal(target) => target.binding(),
            other => other,
        }
    }
}

#[derive(Debug)]
pub struct CheckedInsertion {
    /// From the inserted loop body to the lexical frame that authored it.
    pub for_author: Option<std::num::NonZeroU8>,
    pub body: Box<CheckedBody>,
}

#[derive(Debug)]
pub struct CheckedForExpansion {
    pub iteration: LocalExprId,
    pub address: bool,
    pub call: ResolvedCall,
    pub expansion: CheckedExpansion,
}

/// The presence of an incoming Context is lexical, not a property of the
/// physical call ABI alone (a push can itself be inside another push).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextSource {
    Explicit(LocalExprId),
    /// The lexical pointer is proven present on every entering path.
    Current,
    /// Copy the lexical Context if present, else use typed defaults. A
    /// repeated or conditional push can see both at a single site.
    Inherit,
}

/// Region over which a caller cleanup can be registered more than once.
/// The test of an owner's own while loop runs outside its iteration scopes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CleanupCycle {
    Invocation,
    WhileTest(LocalStmtId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckedControl {
    /// `depth` is the enclosing frame that owns the pop; zero is local.
    PushContext {
        source: ContextSource,
        depth: u8,
        cycle: Option<CleanupCycle>,
    },
    For(CheckedFor),
    Switch(CheckedSwitch),
    StaticBranch(Option<LocalStmtId>),
    StaticCases(StaticCases),
    /// Physical distance to the procedure or expansion that owns the results.
    ExpandReturn(u8),
    /// Physical distance to the frame that owns the deferred action.
    ExpandDefer {
        depth: u8,
        cycle: Option<CleanupCycle>,
    },
    /// Exact destination in the frame `depth` ancestors away: the for/while
    /// statement, or the switch body block for a switch-only break.
    LoopTransfer {
        depth: u8,
        target: LocalStmtId,
    },
    /// Exact replacement selected instead of a built-in loop operation.
    LoopHook(jai_ir::InsertHook),
    ForExpansion,
    /// Exact removable loop in the frame `depth` ancestors away.
    Remove {
        depth: u8,
        target: LocalStmtId,
    },
}

/// Contiguous active arms of a compile-time switch. The interval includes
/// explicit fallthrough and is empty when there is no match or default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StaticCases {
    pub(crate) first: u32,
    pub(crate) end: u32,
}

impl StaticCases {
    pub fn ordinals(self) -> std::ops::Range<u32> {
        self.first..self.end
    }

    /// Case markers and #through belong to selection, not the emitted body.
    /// A colon form carries its first statement on the case itself.
    pub fn statements(
        self,
        ir: &jai_ir::Fragment,
        body: LocalStmtId,
    ) -> impl Iterator<Item = LocalStmtId> {
        let jai_ir::StmtView::Block { statements } = ir.stmt(body) else {
            unreachable!("checked switch has a block body")
        };
        let mut next = 0;
        let mut active = false;
        ir.list(statements)
            .map_while(move |stmt| {
                use jai_ir::StmtView;
                Some(match ir.stmt(stmt) {
                    StmtView::Case { body, .. } => {
                        if next >= self.end {
                            return None;
                        }
                        active = next >= self.first;
                        next += 1;
                        body.filter(|_| active)
                    },
                    StmtView::Directive { directive }
                        if ir.directive(directive).kind == jai_ir::DirectiveKind::Through =>
                    {
                        None
                    },
                    _ => active.then_some(stmt),
                })
            })
            .flatten()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckedSwitch {
    pub selector: LocalExprId,
    pub body: LocalStmtId,
    /// Otherwise each constant label keys the selected equality call.
    pub builtin_equality: bool,
    /// An arm, including code checked inline, may break to the continuation.
    pub(crate) may_break: bool,
}

/// One runtime case owns a cleanup scope even when it falls through to the
/// next case. The colon form's inline statement precedes its block siblings.
pub struct SwitchArm {
    pub case: LocalStmtId,
    pub labels: jai_ir::List<LocalExprId>,
    pub statements: SmallVec<[LocalStmtId; 2]>,
    pub through: bool,
}

impl CheckedSwitch {
    /// Group the checked flat statement list without copying label expressions.
    pub fn arms(self, ir: &jai_ir::Fragment) -> impl Iterator<Item = SwitchArm> {
        use jai_ir::StmtView;
        let StmtView::Block { statements } = ir.stmt(self.body) else {
            unreachable!("checked switch has a block body")
        };
        let mut items = ir.list(statements).peekable();
        std::iter::from_fn(move || {
            let (case, labels, first) = items.find_map(|id| match ir.stmt(id) {
                StmtView::Case { values, body } => Some((id, values, body)),
                _ => None,
            })?;
            let mut arm = SwitchArm {
                case,
                labels,
                statements: first.into_iter().collect(),
                through: false,
            };
            while let Some(&next) = items.peek() {
                match ir.stmt(next) {
                    StmtView::Case { .. } => break,
                    StmtView::Directive { directive }
                        if ir.directive(directive).kind == jai_ir::DirectiveKind::Through =>
                    {
                        arm.through = true
                    },
                    _ => arm.statements.push(next),
                }
                items.next();
            }
            Some(arm)
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckedForKind {
    Range {
        lhs: LocalExprId,
        rhs: LocalExprId,
    },
    Indexed {
        /// The checked source expression, evaluated once per loop entry.
        iteration: LocalExprId,
        source: IndexedSource,
        index_slot: LocalSlotId,
        binding: IterationBinding,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexedSource {
    Slice,
    FixedArray(u64),
    String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IterationBinding {
    Copy,
    /// An aggregate names its element in place. Its address can be taken,
    /// but direct assignment requires explicit pointer iteration.
    Alias,
    Pointer,
}

impl IterationBinding {
    pub(crate) fn element(pool: &jai_intern::InternPool, mut ty: TypeId) -> Self {
        // Even a single-field struct is an aggregate; ABI size is irrelevant.
        loop {
            match pool.type_view(ty) {
                TypeView::Variant { underlying, .. } => ty = underlying,
                TypeView::Nominal(id)
                    if matches!(
                        pool.nominal(id).kind,
                        jai_intern::NominalKind::Struct | jai_intern::NominalKind::Union
                    ) =>
                {
                    return Self::Alias;
                },
                TypeView::String
                | TypeView::Any
                | TypeView::Slice { .. }
                | TypeView::DynArray { .. }
                | TypeView::FixedArray { .. } => return Self::Alias,
                _ => return Self::Copy,
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckedFor {
    pub value_slot: LocalSlotId,
    pub kind: CheckedForKind,
    pub reverse: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PointerOperation {
    Add,
    Subtract,
    Difference,
    AddAssign,
    SubtractAssign,
    /// Keep these bits of the byte address, or evaluate the checked u64
    /// right operand when the mask is not constant.
    Mask {
        constant_mask: Option<ConstId>,
    },
    MaskAssign {
        constant_mask: Option<ConstId>,
    },
}

#[derive(Debug)]
pub enum CheckedOperation {
    /// The implicit true arm retains the left input of a comparison.
    IfxComparison,
    /// A unary predicate retains its argument, even under logical negation.
    IfxPredicate(LocalExprId),
    NegateEquality,
    Compound(Operator),
    /// The result is bool, but both operands convert to the common enum type.
    FlagIntersectionNonzero {
        flags: TypeId,
        backing: TypeId,
    },
    PointerOffset(PointerOperation),
}

/// Storage ordinals from the constructed value to an initialized subobject.
/// Unlike a member projection, an initializer never follows a pointer.
pub type InitializerPath = SmallVec<[u32; 3]>;
/// Explicit initializers in source evaluation order.
pub type InitializerOrder = SmallVec<[(InitializerPath, LocalExprId); 4]>;

/// Evaluate all destinations and inputs before writing any result.
#[derive(Debug)]
pub struct CheckedMultiAssignment {
    pub source: MultiSource,
    pub outputs: Box<[MultiOutput]>,
}

#[derive(Debug)]
pub enum MultiSource {
    /// One call, possibly through `#insert`. Keep the enclosing expression
    /// so lowering enters the call's lexical frame. Excess results are discarded.
    Call(LocalExprId),
    /// A single scalar input shared across destinations; never re-run it per store.
    Broadcast(LocalExprId),
    /// One expression per destination, evaluated in source order.
    Values(Box<[LocalExprId]>),
    /// Value snapshots from a completed #run; lowering never calls the guest.
    Comptime {
        expr: LocalExprId,
        results: Box<[crate::RunResult]>,
    },
}

/// Forward all results of one call, including an empty result list.
#[derive(Clone, Debug)]
pub struct CheckedMultiReturn {
    pub call: LocalExprId,
    pub conversions: Box<[ConversionPlan]>,
}

/// A void local marker supplies no operands. Otherwise labels or omissions
/// determine result association. Operands are in
/// source evaluation order; `position` is the index in the result signature.
#[derive(Debug)]
pub struct CheckedReturnPlan {
    pub supplied: Box<[(usize, LocalExprId)]>,
    pub defaults: Box<[CheckedResultDefault]>,
}

/// One omitted result, checked in the defining procedure's parameter scope.
#[derive(Debug)]
pub struct CheckedResultDefault {
    pub position: usize,
    pub ty: TypeId,
    pub expr: LocalExprId,
    pub body: Box<CheckedBody>,
}

#[derive(Debug)]
pub enum MultiOutput {
    Discard,
    Store {
        target: MultiTarget,
        conversion: ConversionPlan,
    },
    /// Capture this place and read its old value before evaluating the next place.
    Compound {
        place: LocalExprId,
        ty: TypeId,
        op: Operator,
        rhs: CompoundOperand,
    },
}

/// The selected right operand of a compound update. A broadcast can interpret
/// the same radix literal differently for destinations of different widths.
#[derive(Debug)]
pub enum CompoundOperand {
    Convert(ConversionPlan),
    Constant { ty: TypeId, value: ConstId },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MultiTarget {
    Local(LocalSlotId),
    Place(LocalExprId),
}

#[derive(Debug)]
pub struct CheckedAsmBinding {
    pub spec: jai_asm_x64::InlineAsmPlanBinding,
    pub range: jai_base::TextRange,
    pub source: AsmBindingSource,
}

/// Selected instructions, not just declarations, determine which Jai
/// values have to reach the region. A fresh scratch may outlive it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsmBindingSource {
    Local(LocalSlotId),
    Scratch(LocalSlotId),
    Constant { ty: TypeId, value: ConstId },
    Unused,
}

#[derive(Debug)]
pub enum CheckedAssembly {
    RawBytes(Box<[u8]>),
    Instructions(CheckedInstructions),
}

impl CheckedAssembly {
    pub fn bindings(&self) -> &[CheckedAsmBinding] {
        match self {
            Self::RawBytes(_) => &[],
            Self::Instructions(region) => &region.bindings,
        }
    }
}

#[derive(Debug)]
pub struct CheckedInstructions {
    pub body: jai_base::TextRange,
    pub features: Vec<jai_asm_x64::InlineAsmFeature>,
    pub bindings: Vec<CheckedAsmBinding>,
    pub instructions: Vec<(jai_base::TextRange, jai_asm_x64::InlineAsmInstructionPlan)>,
}

/// A checked value whose representation can require another facet.
#[derive(Clone, Copy)]
pub enum ValueDependency {
    Constant(ConstId),
    Global(DefId),
    Procedure(ProcId),
    ForeignProcedure(DefId),
}

/// Exceptional numeric storage. A tail can only replace a result after
/// normal completion, never the evaluation that produces it.
#[derive(Clone, Copy, Debug)]
pub struct NumericMaterialization {
    pub storage: TypeId,
    pub tail: Option<ConstId>,
}

// One declaration drives speculative journals, publication and empty checked bodies.
macro_rules! sparse_fields {
    ($emit:ident) => {
        $emit! {
            // These operands retain their semantic facts but have no
            // executable representation in this frame.
            check_only: LocalExprId => (),
            calls: LocalExprId => ResolvedCall,
            // A known target does not own the defaults omitted through an annotation.
            default_annotations: LocalExprId => crate::ProcedureTypeId,
            values: LocalExprId => ConstId,
            numeric_materialization: LocalExprId => NumericMaterialization,
            builtin_types: LocalExprId => TypeId,
            operations: LocalExprId => CheckedOperation,
            expr_branches: LocalExprId => Option<LocalExprId>,
            initializers: LocalExprId => InitializerOrder,
            // Selected union payloads in default-construction order, before
            // any explicit initializer writes to possibly shared storage.
            payload_defaults: LocalExprId => (InitializerPath, ConstId),
            bindings: LocalExprId => Binding,
            places: LocalExprId => Place,
            conversions: LocalExprId => ConversionPlan,
            declarations: jai_ir::LocalDeclId => Box<[LocalSlotId]>,
            anonymous_locals: LocalStmtId => LocalSlotId,
            multi_declarations: jai_ir::LocalDeclId => CheckedMultiAssignment,
            multi_assignments: LocalExprId => CheckedMultiAssignment,
            multi_returns: LocalStmtId => CheckedMultiReturn,
            return_plans: LocalStmtId => CheckedReturnPlan,
            assemblies: LocalStmtId => CheckedAssembly,
            controls: LocalStmtId => CheckedControl,
            context_overrides: LocalExprId => ContextMemberRef,
            context_uses: LocalExprId => &'static str,
            expansions: LocalExprId => CheckedExpansion,
            insertions: jai_ir::LocalDirectiveId => CheckedInsertion,
            for_expansions: LocalStmtId => CheckedForExpansion,
            outer_declarations: LocalSlotId => OuterLocal,
        }
    };
}
pub(crate) use sparse_fields;

/// Stable, fragment-local rows. Equal keys retain checker emission order.
#[derive(Debug)]
#[repr(transparent)]
pub struct FrozenFacts<K, V>(Vec<(K, V)>);

impl<K: jai_core::PodU32, V> From<Vec<(K, V)>> for FrozenFacts<K, V> {
    fn from(mut rows: Vec<(K, V)>) -> Self {
        rows.sort_by_key(|(id, _)| id.to_u32());
        Self(rows)
    }
}

impl<K, V> FrozenFacts<K, V> {
    pub fn as_slice(&self) -> &[(K, V)] {
        &self.0
    }
}

impl<K, V> From<FrozenFacts<K, V>> for Vec<(K, V)> {
    fn from(rows: FrozenFacts<K, V>) -> Self {
        rows.0
    }
}

impl<K, V> std::ops::Deref for FrozenFacts<K, V> {
    type Target = [(K, V)];
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<'a, K, V> IntoIterator for &'a FrozenFacts<K, V> {
    type Item = &'a (K, V);
    type IntoIter = std::slice::Iter<'a, (K, V)>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<K: jai_core::PodU32, V> FrozenFacts<K, V> {
    /// The last published decision, or `None` when the key was not selected.
    pub fn last_for(&self, key: K) -> Option<&V> {
        let end = self
            .0
            .partition_point(|(id, _)| id.to_u32() <= key.to_u32());
        let (id, value) = self.0[..end].last()?;
        (id.to_u32() == key.to_u32()).then_some(value)
    }

    pub fn equal_rows(&self, key: K) -> &[(K, V)] {
        let start = self.0.partition_point(|(id, _)| id.to_u32() < key.to_u32());
        let rest = &self.0[start..];
        &rest[..rest.partition_point(|(id, _)| id.to_u32() == key.to_u32())]
    }
}

/// A checked `#run` has a context-free entry signature, not the ABI of
/// the call it evaluates. Preserve that call's static interface separately:
/// two results may contain the same procedure with different defaults.
#[derive(Clone, Copy, Debug)]
pub struct CheckedRun {
    pub signature: ProcSigId,
    pub(crate) source: RunSource,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum RunSource {
    /// Binding requirements come from the selected producer, not from
    /// the context-free entry signature used to execute it.
    Call(ProcSigId, crate::CallInterface),
    Value(Option<crate::CallInterface>),
}

/// Additional facts belonging to the body root, never to its individual
/// expression rows. Default recipes, `#modify` and `#run` are distinct bodies.
#[derive(Clone, Copy, Debug)]
pub enum BodyResult {
    Ordinary,
    /// The completed callable type of an arrow with inferred results.
    Inferred(ProcSigId),
    /// Constant after return conversion. The operand in `values` may
    /// instead be e.g. the source bytes of a C string conversion.
    Constant(ConstId),
    Modify(ProcSigId),
    Run(CheckedRun),
}

macro_rules! checked_body {
    ($($name:ident: $key:ty => $value:ty),* $(,)?) => {
        #[derive(Debug)]
        pub struct CheckedBody {
            pub proc: ProcId,
            pub revision: u16,
            /// A selected operation here or in an inline descendant needs the
            /// root's incoming Context. Uses satisfied by local pushes do not count.
            pub requires_context: bool,
            /// Fixed parameters read by a selected expression recipe.
            pub(crate) parameter_reads: Box<[u32]>,
            pub fragment: FragmentId,
            pub result: BodyResult,
            /// Pending diagnostics for the coordinator, only after successful selection.
            pub warnings: Vec<jai_core::Diag>,
            /// `ERROR` marks expressions outside the selected body or a pruned branch.
            pub expr_types: IndexVec<LocalExprId, TypeId>,
            $(pub $name: FrozenFacts<$key, $value>,)*
            pub locals: IndexVec<LocalSlotId, LocalInfo>,
            /// Addressable result slots, indexed by result position; empty for unnamed signatures.
            pub named_results: Box<[Option<LocalSlotId>]>,
            pub demanded_deps: SmallVec<[FacetKey; 8]>,
        }
        impl CheckedBody {
            pub fn empty(
                proc: ProcId,
                revision: u16,
                fragment: FragmentId,
                expression_count: usize,
            ) -> Self {
                Self {
                    proc,
                    revision,
                    requires_context: false,
                    parameter_reads: Box::new([]),
                    fragment,
                    result: BodyResult::Ordinary,
                    warnings: Vec::new(),
                    expr_types: IndexVec::from_storage(vec![TypeId::ERROR; expression_count]),
                    $($name: FrozenFacts(Vec::new()),)*
                    named_results: Box::new([]),
                    locals: IndexVec::new(),
                    demanded_deps: SmallVec::new(),
                }
            }
        }
    };
}
sparse_fields!(checked_body);

impl FrozenFacts<LocalStmtId, CheckedControl> {
    /// Omitted results evaluate under the target of the return, not the
    /// expansion that happens to contain its statement.
    pub fn return_depth(&self, stmt: LocalStmtId) -> u8 {
        match self.last_for(stmt) {
            Some(CheckedControl::ExpandReturn(depth)) => *depth,
            _ => 0,
        }
    }
}

impl CheckedBody {
    /// Both tables are sorted by occurrence. Skip check-only operands
    /// without building a second index or looking up every row separately.
    fn executable<'a, T>(
        &'a self,
        rows: &'a FrozenFacts<LocalExprId, T>,
    ) -> impl Iterator<Item = &'a T> {
        let mut skipped = self.check_only.as_slice();
        rows.iter().filter_map(move |(id, row)| {
            while let Some(((check, ()), rest)) = skipped.split_first() {
                if check == id {
                    return None;
                }
                if check.to_u32() > id.to_u32() {
                    break;
                }
                skipped = rest;
            }
            Some(row)
        })
    }

    pub fn executable_calls(&self) -> impl Iterator<Item = &ResolvedCall> {
        self.executable(&self.calls)
    }

    /// Value dependencies retained by this frame. Visit `children()` for
    /// dependencies of owned inline bodies.
    pub fn value_dependencies(&self) -> impl Iterator<Item = ValueDependency> + '_ {
        use ValueDependency::{Constant, ForeignProcedure, Global, Procedure};

        self.executable(&self.values)
            .map(|&value| Constant(value))
            .chain(
                self.executable(&self.payload_defaults)
                    .map(|(_, value)| Constant(*value)),
            )
            .chain(
                self.executable(&self.bindings)
                    .filter_map(|&binding| match binding {
                        Binding::Const(value) => Some(Constant(value)),
                        Binding::Global(def) => Some(Global(def)),
                        Binding::ProcValue(proc) => Some(Procedure(proc)),
                        Binding::ForeignProcValue(def) => Some(ForeignProcedure(def)),
                        _ => None,
                    }),
            )
            .chain(
                self.executable(&self.places)
                    .filter_map(|place| match place {
                        Place::ConstantProjection { value, .. } => Some(Constant(*value)),
                        _ => None,
                    }),
            )
            .chain(
                self.assemblies
                    .iter()
                    .flat_map(|(_, asm)| asm.bindings())
                    .filter_map(|binding| match binding.source {
                        AsmBindingSource::Constant { value, .. } => Some(Constant(value)),
                        _ => None,
                    }),
            )
    }

    pub fn modify_signature(&self) -> Option<ProcSigId> {
        match self.result {
            BodyResult::Modify(signature) => Some(signature),
            _ => None,
        }
    }

    /// #modify parameters are seeded first in formal order. Those same mutable
    /// locals supply the final binder values after (accepted, reason).
    pub fn modify_slots(
        &self,
        pool: &jai_intern::InternPool,
    ) -> Option<impl ExactSizeIterator<Item = LocalSlotId> + use<>> {
        let count = pool.proc_sig(self.modify_signature()?).params.len();
        Some((0..count as u32).map(LocalSlotId::from_u32))
    }

    /// Earlier fixed arguments read by this default or its live inline children.
    pub fn default_inputs(&self, prefix: u32) -> Box<[u32]> {
        self.parameter_reads
            .iter()
            .copied()
            .take_while(|&i| i < prefix)
            .collect()
    }

    /// Owned execution frames. A for-expansion also executes its selected call.
    pub fn children(&self) -> impl Iterator<Item = CheckedChild<'_>> {
        self.expansions
            .iter()
            .map(|(_, row)| CheckedChild::plain(&row.body))
            .chain(self.for_expansions.iter().map(|(_, row)| CheckedChild {
                body: &row.expansion.body,
                for_call: Some(&row.call),
                skip: 0,
            }))
            .chain(
                self.insertions
                    .iter()
                    .map(|(_, row)| CheckedChild::plain(&row.body)),
            )
            .chain(self.return_plans.iter().flat_map(move |(stmt, plan)| {
                let skip = self.controls.return_depth(*stmt);
                plan.defaults.iter().map(move |row| CheckedChild {
                    skip,
                    ..CheckedChild::plain(&row.body)
                })
            }))
    }

    pub fn expr_type(&self, id: LocalExprId) -> TypeId {
        self.expr_types[id]
    }

    /// Concrete representation for an operand, as opposed to a contextual
    /// conversion or the fixed default of an unannotated storage declaration.
    pub fn operand_type(
        &self,
        pool: &jai_intern::InternPool,
        id: LocalExprId,
        source: TypeId,
        constant: Option<ConstId>,
    ) -> TypeId {
        if !matches!(source, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT) {
            return source.default_literal_type();
        }
        self.numeric_materialization
            .last_for(id)
            .map_or_else(|| pool.operand_type(source, constant), |row| row.storage)
    }

    /// A predicate known in *both* executable stages. This is also a
    /// promise to the expansion checker: lowering will not emit the other
    /// edge. Don't infer truth from a relocation or a runtime descriptor. A
    /// decimal tested directly has no float32 storage boundary: use the
    /// same truth conversion as `#if`. A typed value was already rounded.
    pub fn constant_condition(
        &self,
        pool: &jai_intern::InternPool,
        id: LocalExprId,
    ) -> Option<bool> {
        let value = *self.values.last_for(id)?;
        let ty = self.expr_type(id);
        match ty {
            TypeId::BOOL => crate::rules::const_eval::condition(pool, value).ok(),
            TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT | TypeId::STRING | TypeId::NULL => {
                crate::rules::const_eval::typed_truth(pool, ty, value)
            },
            ty if ty.is_numeric()
                || matches!(
                    pool.type_view(ty),
                    TypeView::FixedArray { .. } | TypeView::Slice { .. }
                ) =>
            {
                crate::rules::const_eval::typed_truth(pool, ty, value)
            },
            _ => None,
        }
    }
    /// Both cast and ambient conversion plans may apply to an expression.
    pub fn conversions_for(
        &self,
        id: LocalExprId,
    ) -> impl DoubleEndedIterator<Item = &ConversionPlan> + Clone {
        self.conversions.equal_rows(id).iter().map(|(_, plan)| plan)
    }

    pub fn addressable(&self, id: LocalExprId) -> bool {
        self.place(id).is_some()
            || matches!(
                self.binding(id),
                Some(
                    Binding::Local(_)
                        | Binding::OuterLocal { .. }
                        | Binding::Global(_)
                        | Binding::Context
                )
            )
    }

    pub fn call(&self, id: LocalExprId) -> Option<&ResolvedCall> {
        self.calls.last_for(id)
    }
    /// Resolved identity, independent of whether the expression is evaluated.
    pub fn binding(&self, id: LocalExprId) -> Option<Binding> {
        self.bindings.last_for(id).copied().map(Binding::identity)
    }
    pub fn place(&self, id: LocalExprId) -> Option<&Place> {
        self.places.last_for(id)
    }
}

/// Structural child of a checked execution frame.
pub struct CheckedChild<'a> {
    pub body: &'a CheckedBody,
    pub for_call: Option<&'a ResolvedCall>,
    /// Structural ancestors skipped to reach this child's lexical parent.
    pub skip: u8,
}

impl<'a> CheckedChild<'a> {
    fn plain(body: &'a CheckedBody) -> Self {
        Self {
            body,
            for_call: None,
            skip: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn freeze_preserves_order_of_all_conversions_for_one_expression() {
        let id = LocalExprId::from_u32;
        let mut body = CheckedBody::empty(ProcId::from_u32(0), 0, FragmentId::ROOT, 3);
        body.conversions = vec![
            (id(2), ConversionPlan::identity(TypeId::U8)),
            (id(0), ConversionPlan::identity(TypeId::F64)),
            (id(2), ConversionPlan::identity(TypeId::U32)),
        ]
        .into();
        assert_eq!(body.conversions[0].0, id(0));
        assert!(body.conversions_for(id(1)).next().is_none());
        assert!(
            body.conversions_for(id(2))
                .map(|p| p.to)
                .eq([TypeId::U8, TypeId::U32])
        );
    }
}
