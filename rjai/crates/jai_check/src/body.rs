//! A body draft owns completed statement results while a worker is parked.
//! A blocked statement or switch arm retries from its beginning. Earlier rows
//! and slots survive; effects are never evaluated inside the checker.

mod assembly;
mod blocks;
mod calls;
mod code;
mod deferred;
mod descriptor;
mod detached;
mod diagnostics;
mod expr;
mod initializer;
mod inline;
mod modify;
mod multi;
mod probe;
mod switch;
mod template;

use std::sync::Arc;

use blocks::{BlockProgress, LocalBlock};
pub use code::{CodeArgumentFact, CodeLocals, SlotOrigin, check_code_type, check_quoted_call};
pub use detached::{LocalChange, LocalEntry, LocalLevel};
pub(crate) use diagnostics::CallbackContextKind;
use diagnostics::{CheckReason, NameUse};
pub use expr::reflected_type_argument;
pub(crate) use expr::{FieldInitializer, project_member_type};
pub(crate) use initializer::{FieldScope, InitializerFields};
pub use inline::ArgumentContexts;
use inline::{FrameView, PendingExports};
use jai_base::{FileId, TextRange};
use jai_core::{Diag, DiagSeverity, DiagSink, IndexVec, SymId};
use jai_intern::{ConstId, InternPool, ProcSigId, TypeId, TypeView};
use jai_ir::{
    DeclarationKind, EvalPhase, ExprView, Fragment, FragmentId, FragmentRoot, Initializer,
    LocalExprId, LocalStmtId, NodeRef, Operator, ResultUse, StmtView,
};
pub use modify::check_modify_outputs;
pub(crate) use multi::BindingInput;
pub use probe::{InferredInput, InlineSource, ProbeFrame, ProbeInputs, RunRead};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::flow::Fallthrough;
use crate::rules::const_eval;
use crate::rules::conversions::ConversionMode;
use crate::rules::generics::SpecializationError;
use crate::*;

#[derive(Clone, Copy)]
pub struct BodyInput<'a> {
    pub proc: ProcId,
    pub revision: u16,
    pub fragment_id: FragmentId,
    pub fragment: &'a Fragment,
    pub scope: ScopeId,
    pub signature: ProcSigId,
    pub params: &'a [ParameterHeader],
    pub results: &'a [ResultHeader],
}

#[derive(Clone, Copy)]
struct LocalProcSite {
    decl: jai_ir::LocalDeclId,
    block: Option<LocalStmtId>,
    /// A call may precede the import views at the declaration site.
    forward: Option<(usize, LocalStmtId)>,
    enclosing_loop: Option<LocalStmtId>,
}

type LocalProcs = FxHashMap<SymId, SmallVec<[LocalProcSite; 2]>>;

/// Immutable syntax index shared by live and detached readers. The first
/// declaration distinguishes transparent selections sharing a lexical level.
pub struct SiblingIndex {
    block: Option<LocalStmtId>,
    first: jai_ir::LocalDeclId,
    procs: LocalProcs,
    fragment: FragmentId,
    activation: ScopeId,
    owner: LocalDeclOwner,
}

impl SiblingIndex {
    pub fn shared_by(&self, fragment: FragmentId, activation: ScopeId) -> bool {
        self.owner.container.is_none() && self.fragment == fragment && self.activation == activation
    }

    pub(crate) fn same_source(&self, other: &Self) -> bool {
        self.fragment == other.fragment
            && self.activation == other.activation
            && self.first == other.first
    }

    pub(crate) fn request(&self, decl: jai_ir::LocalDeclId) -> (LocalProcRef, LocalDeclOwner) {
        (
            LocalProcRef {
                fragment: self.fragment,
                owner_scope: self.activation,
                decl,
            },
            self.owner,
        )
    }

    pub(crate) fn procedures(
        &self,
        name: SymId,
    ) -> impl Iterator<Item = (LocalProcRef, LocalDeclOwner)> + '_ {
        self.procs
            .get(&name)
            .into_iter()
            .flatten()
            .map(move |site| self.request(site.decl))
    }

    pub(crate) fn pending(&self, world: &dyn CheckWorld, name: SymId) -> Option<WaitTarget> {
        self.procedures(name).find_map(|(key, owner)| {
            matches!(
                world.local_procedure(LocalCallable::Named(key)),
                Err(WaitTarget::LocalProcedure(_))
            )
            .then_some(WaitTarget::ReadLocalProcedure(key, owner))
        })
    }
}

struct DraftMark {
    rows: RowMark,
    locals: usize,
    lexical: usize,
    exports: usize,
    blocks: usize,
}

#[derive(Default)]
pub struct BodyDraft {
    identity: Option<(ProcId, u16, FragmentId)>,
    cursor: usize,
    root_block: Option<LocalBlock>,
    progress: Vec<BlockProgress>,
    parked_switch: Option<Box<switch::ParkedSwitch>>,
    local_blocks: Vec<LocalBlock>,
    procedure_names_bound: bool,
    named_results: Vec<Option<LocalSlotId>>,
    locals: Vec<LocalInfo>,
    lexical: Vec<LexicalChange>,
    // Even a lexical-only rewind can replace bindings without removing rows.
    scope_revision: u64,
    quoted: code::QuotedScope,
    // Materializing a donated binding can allocate a slot. Keep its occurrence
    // index with those slots while a body is parked between statements.
    grafts: Option<Box<code::GraftLocals>>,
    // End of the materialized donor prefix, before any iteration aliases
    // or declarations owned by this insertion.
    donor_end: usize,
    import_scope: Option<ScopeId>,
    // A generated list at the insertion site or a bare `using` continues the
    // receiving block. The child journals its own changes until it succeeds.
    splice: Option<LocalImportLayer>,
    // Indices into the lexical log distinguish direct peers from outer bindings.
    scope_start: usize,
    visible: FxHashMap<SymId, usize>,
    type_params: FxHashMap<SymId, TypeId>,
    template: Option<Box<template::TemplateInputs>>,
    pub(crate) shape: Option<Box<crate::header::ShapeProgress>>,
    pub(crate) field_initializer: Option<Box<FieldInitializer>>,
    aggregate_field_types: FxHashMap<SymId, TypeId>,
    template_parameter_indices: FxHashMap<DefId, FxHashMap<SymId, usize>>,
    local_values: Vec<LocalValue>,
    outer_targets: Vec<Option<OuterLocal>>,
    pending_exports: PendingExports,
    local_admission: Option<LocalAdmission>,
    // Completed initializer facts survive a subsequent wait, even when the
    // enclosing statement has to roll back its runtime rows.
    captured_constants: Vec<(DefId, CapturedConstant)>,
    reads: FacetReads,
    rows: Rows,
    pub(crate) bypasses: Vec<PendingBypass>,
}

enum LexicalChange {
    Scope {
        block: Option<LocalStmtId>,
        start: usize,
        exports: usize,
        imports: Option<ScopeId>,
    },
    Name(SymId, Option<usize>, LocalName),
    // A selected arm can add a forward family without opening a new level.
    Siblings(Arc<SiblingIndex>),
    Restore(SymId, usize),
    Import(Option<ScopeId>),
}

/// Only procedures indexed by this draft are also in its sibling table.
#[derive(Clone, Copy)]
enum ProcOrigin {
    Indexed,
    Captured,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SignatureOwner {
    Procedure,
    Aggregate,
    Callback,
}

/// Only a declaration has a specialization row. The slots of a nested
/// procedure type shadow outer names, but do not add values to that row.
#[derive(Clone, Copy)]
enum SignatureValue {
    Runtime(TypeId),
    Constant(TypeId),
    Callback,
    Pack(Option<TypeId>),
}

#[derive(Clone)]
enum LocalName {
    Poisoned,
    Forward {
        container: Option<StmtRef>,
        stmt: LocalStmtId,
        block: usize,
    },
    // A splice borrows an already checked lexical entry, not a new local.
    Captured {
        depth: u8,
        index: usize,
    },
    Expired,
    Namespace,
    // Lexical: a callback's own formals cannot escape into the enclosing
    // signature. Only constant parameters supply template values or extents.
    SignatureParameter {
        value: SignatureValue,
        receiver: Option<TypeId>,
    },
    /// Only a default probe needs this view; the executable recipe has
    /// concrete parameters after specialization.
    Incoming {
        ty: ReceiverType,
        interface: Option<ParameterInterface>,
        scope: ScopeId,
    },
    // Runtime shadow in a declaration prefix. Never a storage slot.
    Projected(RuntimeReceiver),
    Storage(LocalSlotId, Option<SlotOrigin>),
    Register(RegisterLocal),
    Procedure(DefId, ProcOrigin),
    // Like Header::Overloads, this is a declaration, not a local slot.
    Overloads(Arc<[LookupHit]>),
    // Resolved in the original activation, only on a read of this binding.
    PendingProcedure(LocalProcRef, LocalDeclOwner),
    Type(TypeAnnotation),
    Const(TypeId, ConstId, Option<CallInterface>),
    /// An admitted, direct forward constant from a quotation.
    Pending(DefId),
    UsingStatic(DefId),
    AmbiguousStatics(DefId, DefId),
    AmbiguousUsing(Option<[SymId; 2]>),
    ConstantProjection(ConstantProjection),
    UsingPlace {
        site: Option<StmtRef>,
        base: LocalSlotId,
        path: SmallVec<[PlaceStep; 3]>,
        ty: TypeId,
        interface: Option<CallInterface>,
        value: Option<ConstId>,
    },
}

impl LocalName {
    fn promoted_constant(&self) -> Option<(TypeId, ConstId, Option<CallInterface>)> {
        match *self {
            Self::Const(ty, value, interface)
            | Self::UsingPlace {
                ty,
                interface,
                value: Some(value),
                ..
            } => Some((ty, value, interface)),
            _ => None,
        }
    }

    /// Enumeration variants, like aggregate members, enter the lexical
    /// environment through a `using`, never through a direct declaration.
    fn is_promoted(&self) -> bool {
        matches!(
            self,
            Self::UsingStatic(_)
                | Self::UsingPlace { .. }
                | Self::ConstantProjection(_)
                | Self::Const(..)
                | Self::AmbiguousUsing(_)
                | Self::AmbiguousStatics(..)
        )
    }
}

/// A promoted name whose receiver is a value but whose field requires
/// a load. Unlike an alias of a local place this survives its activation.
#[derive(Clone, Debug)]
pub struct ConstantProjection {
    value: ConstId,
    base_ty: TypeId,
    path: SmallVec<[PlaceStep; 3]>,
    ty: TypeId,
    interface: Option<CallInterface>,
}

impl ConstantProjection {
    fn writable(&self) -> bool {
        // Only a dereference exposes writable storage behind the receiver.
        self.path.contains(&PlaceStep::Dereference)
    }

    fn read(self) -> (Place, Val) {
        let result = if self.writable() {
            Val::place(self.ty)
        } else {
            Val::new(self.ty)
        };
        (
            Place::ConstantProjection {
                value: self.value,
                ty: self.base_ty,
                path: self.path,
            },
            Val {
                interface: self.interface,
                ..result
            },
        )
    }
}

#[derive(Clone, Copy)]
struct RegisterLocal {
    slot: LocalSlotId,
    fixed: Option<jai_asm_x64::InlineAsmFixedRegister>,
}

#[derive(Clone)]
pub enum CapturedConstant {
    Overloads(Arc<[LookupHit]>),
    Alias(TypeAnnotation),
    Value {
        ty: TypeId,
        value: ConstId,
        mask_bits: Option<u16>,
        interface: Option<CallInterface>,
    },
    Module(ModuleInstanceId),
}

/// Detached scopes retain a declaration identity, not initializer syntax.
#[derive(Clone)]
pub enum LocalCapture {
    Declaration(DefId),
    ConstantProjection(Arc<ConstantProjection>),
    PendingProcedure(LocalProcRef, LocalDeclOwner),
    Constant(
        CapturedConstant,
        Option<jai_ir::TypedNodeRef<jai_ir::LocalDeclId>>,
    ),
    Pending {
        site: StmtRef,
        owner: LocalDeclOwner,
    },
    Receiver(RuntimeReceiver),
}

/// A checked contribution to a fresh lexical view.
pub enum LocalView {
    Namespace(Box<UsingFilter>),
    /// Direct #loads share a declaration namespace. Admit the entire group
    /// before the first file can ask for a name supplied by a sibling.
    Loads(Box<[jai_ir::LocalDirectiveId]>),
}

/// Compile-time values visible at a local declaration; runtime locals are
/// intentionally not captured by a type or a non-closure procedure.
#[derive(Default)]
pub struct LocalAdmission {
    /// Continuation outside the projected levels (not the last import).
    pub parent: Option<ScopeId>,
    /// Inside out, starting at the definition, never its first caller.
    pub levels: Vec<LocalLevel>,
    pub view: Option<LocalView>,
    /// Only for reservation, never a published namespace.
    pub prefix_footprint: Option<Box<PrefixFootprint>>,
    /// Innermost loop at the declaration, used only when expanding a local procedure.
    pub enclosing_loop: Option<LocalStmtId>,
    pub name: Option<SymId>,
    /// Named local types retain their declaration for template header checking.
    pub aggregate: Option<(jai_ir::LocalDeclId, TextRange)>,
    /// Pending identities retained by a Code capture.
    pub constants: Vec<(SymId, LocalCapture)>,
    /// Checked interfaces for fixed parameters of an anonymous procedure.
    pub parameter_interfaces: Vec<Option<ParameterInterface>>,
    /// Anonymous procedure results, including the checked callback annotations.
    pub results: Box<[ResultHeader]>,
    /// Code additionally retains lexical types, never runtime storage.
    pub code: CodeLocals,
}

impl BodyDraft {
    pub(crate) fn has_local_admission(&self) -> bool {
        self.local_admission.is_some()
    }

    pub fn take_local_admission(&mut self) -> Option<LocalAdmission> {
        self.local_admission.take()
    }

    pub fn has_captured_constants(&self) -> bool {
        !self.captured_constants.is_empty()
    }

    pub fn take_captured_constants(&mut self) -> Vec<(DefId, CapturedConstant)> {
        std::mem::take(&mut self.captured_constants)
    }

    fn promoted_mutable(&self, base: LocalSlotId, path: &[PlaceStep]) -> bool {
        self.locals[base.index()].mutable || path.contains(&PlaceStep::Dereference)
    }

    fn constant_projection(&self, binding: &LocalName) -> Option<ConstantProjection> {
        match binding {
            LocalName::ConstantProjection(projection) => Some(projection.clone()),
            LocalName::UsingPlace {
                base,
                path,
                ty,
                interface,
                value: None,
                ..
            } => Some(ConstantProjection {
                value: self.local_values[base.index()].constant()?,
                base_ty: self.locals[base.index()].ty,
                path: path.clone(),
                ty: *ty,
                interface: *interface,
            }),
            _ => None,
        }
    }

    fn captured_constant(&self, pool: &InternPool, binding: &LocalName) -> Option<LocalCapture> {
        if let Some(projection) = self.constant_projection(binding) {
            return Some(LocalCapture::ConstantProjection(Arc::new(projection)));
        }
        let value = self.constant_binding(pool, binding)?;
        // Siblings and generated text can have different source buffers.
        let location = match *binding {
            LocalName::Storage(_, Some(SlotOrigin::Declaration { fragment, id, .. })) => {
                Some(jai_ir::TypedNodeRef { fragment, id })
            },
            _ => None,
        };
        Some(LocalCapture::Constant(value, location))
    }

    fn constant_binding(&self, pool: &InternPool, binding: &LocalName) -> Option<CapturedConstant> {
        let (ty, value, mask_bits, interface) = match *binding {
            LocalName::Overloads(ref hits) => {
                return Some(CapturedConstant::Overloads(Arc::clone(hits)));
            },
            LocalName::Type(alias) => return Some(CapturedConstant::Alias(alias)),
            LocalName::Storage(slot, _) => {
                let local = self.local_values[slot.index()];
                let ty = self.locals[slot.index()].ty;
                match local {
                    LocalValue::Module(module) => return Some(CapturedConstant::Module(module)),
                    LocalValue::ProcedureAlias(value, site) => {
                        return Val::procedure_alias(value, site)
                            .type_annotation(pool)
                            .map(CapturedConstant::Alias);
                    },
                    LocalValue::Constant(value, mask_bits) => (ty, value, mask_bits, None),
                    LocalValue::Callback(value, interface) => (ty, value, None, Some(interface)),
                    LocalValue::Runtime(_) => return None,
                }
            },
            _ => {
                let (ty, value, interface) = binding.promoted_constant()?;
                (ty, value, None, interface)
            },
        };
        Some(CapturedConstant::Value {
            interface,
            ty,
            value,
            mask_bits,
        })
    }

    // Direct declarations win at this level. Reaching the same declaration
    // twice is harmless; a conflict matters only at an unqualified read.
    fn bind_promoted(&mut self, name: SymId, binding: LocalName, frames: &[FrameView<'_, '_>]) {
        let mut owner = &*self;
        let mut parents = frames.iter().rev();
        let peer = loop {
            if let Some(&index) = owner.visible.get(&name)
                && index >= owner.scope_start
            {
                break owner.binding_at(index);
            }
            if owner.names().splice().is_none() {
                self.bind_name(name, binding);
                return;
            }
            owner = parents.next().expect("splice receiver").draft;
        };
        // Slot numbers are local to the physical draft, even within a level.
        match (peer, &binding) {
            (LocalName::UsingStatic(a), LocalName::UsingStatic(b)) => {
                if a != b {
                    self.bind_name(name, LocalName::AmbiguousStatics(*a, *b));
                }
            },
            (
                LocalName::UsingPlace {
                    base: a, path: p, ..
                },
                LocalName::UsingPlace {
                    base: b, path: q, ..
                },
            ) if std::ptr::eq(owner, self) && a == b && p == q => (),
            (LocalName::Const(a, ..), LocalName::Const(b, ..)) if a == b => (),
            (
                LocalName::Const(..)
                | LocalName::ConstantProjection(_)
                | LocalName::UsingStatic(_)
                | LocalName::UsingPlace { .. },
                _,
            ) => {
                let sources = match (peer, &binding) {
                    (
                        LocalName::UsingPlace { base: a, .. },
                        LocalName::UsingPlace { base: b, .. },
                    ) => Some([owner.locals[a.index()].name, self.locals[b.index()].name]),
                    _ => None,
                };
                self.bind_name(name, LocalName::AmbiguousUsing(sources));
            },
            _ => {},
        }
    }

    fn bind_name(&mut self, name: SymId, binding: LocalName) {
        let old = self.visible.insert(name, self.lexical.len());
        self.lexical.push(LexicalChange::Name(name, old, binding));
    }

    fn binding_at(&self, index: usize) -> &LocalName {
        let LexicalChange::Name(_, _, binding) = &self.lexical[index] else {
            unreachable!("visible name points to binding")
        };
        binding
    }

    fn binding(&self, name: SymId) -> Option<&LocalName> {
        Some(self.binding_at(*self.visible.get(&name)?))
    }

    fn enter_import(&mut self, scope: ScopeId) {
        let previous = self.import_scope.replace(scope);
        self.lexical.push(LexicalChange::Import(previous));
    }

    fn names(&self) -> ScopedNames<'_> {
        ScopedNames {
            draft: self,
            end: self.lexical.len(),
            start: self.scope_start,
            imports: self.import_scope,
        }
    }

    fn enter_scope(&mut self, block: LocalStmtId) -> usize {
        self.begin_level(Some(block))
    }

    /// Seal one enclosing layer before materializing the next. A captured
    /// level contributes to ranking, not to the insertion's statement index.
    fn enter_capture_level(&mut self, imports: Option<ScopeId>) {
        if let Some(view) = imports {
            self.enter_import(view);
        }
        self.begin_level(None);
    }

    fn begin_level(&mut self, block: Option<LocalStmtId>) -> usize {
        let mark = self.lexical.len();
        self.lexical.push(LexicalChange::Scope {
            block,
            imports: self.import_scope,
            start: self.scope_start,
            exports: self.pending_exports.len(),
        });
        self.scope_start = self.lexical.len();
        mark
    }

    /// Whether this draft owns a selected aggregate and can resume its layout.
    pub fn has_shape_progress(&self) -> bool {
        self.shape.is_some()
    }

    /// Return the map lent to sibling readers while this draft was parked.
    pub fn restore_field_types(&mut self, types: FxHashMap<SymId, TypeId>) {
        debug_assert!(self.aggregate_field_types.is_empty());
        self.aggregate_field_types = types;
    }

    /// Transfer the type-only bindings visible when an aggregate needs a
    /// member declaration before its layout is complete.
    pub fn take_field_types(&mut self) -> FxHashMap<SymId, TypeId> {
        std::mem::take(&mut self.aggregate_field_types)
    }

    /// Drain after `Ready`, before the coordinator publishes the body. A
    /// `Blocked` outcome already carries the trail out of the draft.
    pub fn take_bypasses(&mut self) -> Vec<PendingBypass> {
        std::mem::take(&mut self.bypasses)
    }
}

/// Borrow a live block, not the whole activation. The first nested scope
/// marks the exclusive end of the defining block. Follow only the shadow
/// chain of the requested name; do not copy all bindings per expansion.
#[derive(Clone, Copy)]
struct ScopedNames<'d> {
    draft: &'d BodyDraft,
    start: usize,
    end: usize,
    imports: Option<ScopeId>,
}

impl<'d> ScopedNames<'d> {
    fn enclosing(self) -> Option<(Option<LocalStmtId>, Self)> {
        let end = self.start.checked_sub(1)?;
        let LexicalChange::Scope {
            block,
            start,
            imports,
            ..
        } = self.draft.lexical[end]
        else {
            // Captures also precede the root of a splice.
            return None;
        };
        Some((block, Self {
            draft: self.draft,
            start,
            end,
            imports,
        }))
    }

    fn block(self) -> Option<LocalStmtId> {
        self.enclosing().and_then(|(block, _)| block)
    }

    fn at(mut self, block: Option<LocalStmtId>) -> Option<Self> {
        while self.block() != block {
            self = self.enclosing()?.1;
        }
        Some(self)
    }

    fn index(self, mut index: usize) -> Option<usize> {
        while index >= self.end {
            let LexicalChange::Name(_, previous, _) = self.draft.lexical[index] else {
                unreachable!("visible name points to binding")
            };
            index = previous?;
        }
        Some(index)
    }

    fn is_forward(self, name: SymId, requested: LocalStmtId, depth: usize) -> bool {
        matches!(self.binding(name), Some(&LocalName::Forward { stmt, block, .. })
            if stmt == requested && block == depth)
    }

    fn binding(self, name: SymId) -> Option<&'d LocalName> {
        let index = self.index(*self.draft.visible.get(&name)?)?;
        Some(self.draft.binding_at(index))
    }
}

// A selection can inspect the same invocation in several trials. Each trial
// journals a reference at the point where its ordinary rows would have gone.
// Positions count only direct rows, never descendants of earlier references.
struct InvocationRows {
    at: RowMark,
    rows: Arc<Rows>,
}

macro_rules! rows {
    ($($name:ident: $key:ty => $value:ty),* $(,)?) => {
        #[derive(Default)]
        struct Rows {
            $($name: Vec<($key, $value)>,)*
            children: Vec<InvocationRows>,
        }
        #[derive(Clone, Copy, Default)]
        struct RowMark { $($name: usize,)* children: usize }
        impl Rows {
            fn checkpoint(&self) -> RowMark {
                RowMark {
                    $($name: self.$name.len(),)*
                    children: self.children.len(),
                }
            }
            fn rollback(&mut self, mark: RowMark) {
                $(self.$name.truncate(mark.$name);)*
                self.children.truncate(mark.children);
            }
            fn take_after(&mut self, mark: RowMark) -> Self {
                let mut children = self.children.split_off(mark.children);
                for child in &mut children {
                    $(child.at.$name -= mark.$name;)*
                    child.at.children -= mark.children;
                }
                Self {
                    $($name: if mark.$name == self.$name.len() { Vec::new() } else { self.$name.split_off(mark.$name) },)*
                    children,
                }
            }
            fn append(&mut self, mut rows: Self) {
                for child in &mut rows.children {
                    $(child.at.$name += self.$name.len();)*
                    child.at.children += self.children.len();
                }
                $(self.$name.extend(rows.$name);)*
                self.children.extend(rows.children);
            }

            // Stream the winner once, including nested selections. Preserve
            // emission order even for repeated keys, warnings and hooks.
            fn emit(self, out: &mut Self) {
                if self.children.is_empty() {
                    $(out.$name.extend(self.$name);)*
                    return;
                }
                $(let mut $name = self.$name.into_iter();)*
                let mut previous = RowMark::default();
                for child in self.children {
                    $(out.$name.extend($name.by_ref().take(child.at.$name - previous.$name));)*
                    previous = child.at;
                    Arc::into_inner(child.rows).expect("unique winning invocation").emit(out);
                }
                $(out.$name.extend($name);)*
            }
        }
    };
}

impl Rows {
    fn attach(&mut self, rows: &Arc<Self>) {
        self.children.push(InvocationRows {
            at: self.checkpoint(),
            rows: Arc::clone(rows),
        });
    }

    fn flatten(&mut self) {
        if let Some(first) = self.children.first() {
            let mark = first.at;
            self.take_after(mark).emit(self);
        }
    }

    // Live readers must see the trial in the same order as publication.
    fn last_matching<T>(
        &self,
        field: fn(&Self) -> &[T],
        position: fn(&RowMark) -> usize,
        matches: impl Fn(&T) -> bool + Copy,
    ) -> Option<&T> {
        let mut prefix = field(self);
        for child in self.children.iter().rev() {
            let (before, after) = prefix.split_at(position(&child.at));
            if let Some(row) = after
                .iter()
                .rfind(|row| matches(row))
                .or_else(|| child.rows.last_matching(field, position, matches))
            {
                return Some(row);
            }
            prefix = before;
        }
        prefix.iter().rfind(|row| matches(row))
    }

    fn last_call(&self) -> Option<&(LocalExprId, ResolvedCall)> {
        self.last_matching(|rows| &rows.calls, |mark| mark.calls, |_| true)
    }

    fn value(&self, id: LocalExprId) -> Option<ConstId> {
        self.last_matching(|rows| &rows.values, |mark| mark.values, |row| row.0 == id)
            .map(|row| row.1)
    }

    fn any_since(&self, mark: &RowMark, test: impl Fn(&Self, &RowMark) -> bool + Copy) -> bool {
        test(self, mark)
            || self.children[mark.children..]
                .iter()
                .any(|child| child.rows.any_since(&RowMark::default(), test))
    }
}

// Transfers, like other call results, only reach enclosing control flow
// through the winning trial. A switch exit names the active target in
// the physical frame stack, not the innermost switch in the callee.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingTransfer {
    Hook(jai_ir::InsertHook),
    SwitchExit { frame: usize, body: LocalStmtId },
}

macro_rules! draft_rows {
    ($($sparse:tt)*) => { rows! {
        expr_types: LocalExprId => TypeId,
        body_edges: ProcId => FacetKey,
        // Warnings belong to the selected trial just like its resolutions.
        warnings: () => Diag,
        // Forward demand through inline frames only for surviving trials.
        pending_transfers: () => PendingTransfer,
        // A selected signature can also retain type-producing operations.
        inputs: () => probe::Observation,
        $($sparse)*
    } };
}
sparse_fields!(draft_rows);

#[derive(Clone, Copy, Debug, Default)]
pub enum ExpectedType {
    #[default]
    None,
    Concrete(TypeId),
    /// A sibling or shift value can guide a contextual operand (e.g. `xx`)
    /// without requiring an independently typed number to fit its width.
    OperandHint(TypeId),
    /// Supply the width of an otherwise untyped choice under a unary
    /// operator. Fit the completed operation, not its typed input.
    UnaryOperand(TypeId),
    /// An explicit descriptor cast can name a generic declaration without
    /// applying it. Its destination is not the operand's expected type.
    DescriptorCast(TypeId),
    /// Arithmetic contributing to an enum member must fit its backing type.
    EnumBacking(TypeId),
    /// Only the direct binary operand of a cast sees its destination, not
    /// e.g. a shift producing one operand of a mask or a sum.
    BinaryCast(TypeId),
    /// Recognize quoted bytes. Only a sibling, not the cast, can also
    /// supply a numeric operand hint inside the arithmetic expression.
    ByteCast(Option<TypeId>),
    /// Only the immediate complement sees this width, not its operand.
    ComplementCast {
        width: TypeId,
        quoted_byte: bool,
    },
    /// A byte switch label has both the quoted syntax and a known selector type.
    ByteCase,
    BooleanCondition,
}

impl ExpectedType {
    fn ty(self) -> Option<TypeId> {
        match self {
            Self::None
            | Self::BinaryCast(_)
            | Self::DescriptorCast(_)
            | Self::ComplementCast { .. } => None,
            Self::ByteCast(hint) => hint,
            Self::Concrete(ty)
            | Self::OperandHint(ty)
            | Self::UnaryOperand(ty)
            | Self::EnumBacking(ty) => Some(ty),
            Self::ByteCase => Some(TypeId::U8),
            Self::BooleanCondition => Some(TypeId::BOOL),
        }
    }

    /// These contexts guide syntax without fixing the type of either arm.
    fn infers_choice(self) -> bool {
        matches!(self, Self::None | Self::OperandHint(_)) || self.accepts_quoted_byte()
    }

    fn accepts_quoted_byte(self) -> bool {
        matches!(self, Self::ByteCast(_) | Self::ByteCase)
    }

    fn with_sibling(self, hint: Self) -> Self {
        match (self, hint) {
            (Self::ByteCast(_), Self::OperandHint(ty)) => Self::ByteCast(Some(ty)),
            (_, Self::None) => self,
            _ => hint,
        }
    }
}

/// What a selector must supply, not the type of its receiver. This is carried
/// only across the direct identifier read; it must not guide base inference.
#[derive(Clone, Copy)]
enum MemberUse {
    Type,
    Value(Option<TypeId>),
    Callee(LocalExprId),
}

/// A splice forwards its consumer's use to the expression in its own frame.
/// In particular `operator []` and `operator *[]` may both be present.
#[derive(Clone, Copy)]
enum Operand {
    /// A statement, unevaluated query or inferred root can accept no result.
    Optional(ResultUse),
    /// An evaluation entry may produce no results or the whole call tuple.
    RunRoot,
    Value(ExpectedType),
    /// An identifier read as the head of a direct dotted expression.
    MemberBase(SymId, MemberUse),
    /// A nonterminal selector whose required namespace is not known yet.
    MemberPath,
    /// Preserve the call site for a failed callee read, not its result type.
    Callee(LocalExprId),
    /// An automatic or explicit bake can bind a declaration without storing it.
    Capture(ExpectedType),
    /// A `$` argument can additionally quote `Code` fields of its initializer.
    BakedArgument(ExpectedType),
    /// A field of a baked initializer can quote syntax but still needs storage.
    BakedField(ExpectedType),
    /// A modifying procedure may consume this destination only
    /// for a capture. Forward it through result positions, not operands
    /// of operations with their own conversion requirements.
    Incoming(TypeId, deferred::IncomingId),
    /// Only the root of a `:=` initializer may infer an identity `xx`.
    InferredInitializer,
    /// Keep a root call's result list, including through expression splices.
    /// Only scalar expressions use the shared destination hint.
    MultiInput(ExpectedType),
    /// A binary operator needs the range of all untyped integer arms.
    /// Its syntax hint (including quoted bytes) remains independent.
    BinaryChoice(ExpectedType),
    /// Direct cast operand of == or !=, not a nested expression.
    EqualityCast(ExpectedType),
    /// A constant binding can keep a partially applied type template.
    Alias(ExpectedType),
    /// Address selection can borrow a declaration without making it writable.
    Address,
    Place,
}

impl Operand {
    /// These uses can resolve a known declaration without creating a pointer.
    /// A runtime automatic argument is checked again as a value after selection.
    fn accepts_identity(self) -> bool {
        matches!(
            self,
            Self::Alias(_)
                | Self::Callee(_)
                | Self::Capture(_)
                | Self::BakedArgument(_)
                | Self::Incoming(..)
        )
    }

    fn result_use(self) -> ResultUse {
        match self {
            Self::Optional(usage) => usage,
            _ => ResultUse::Prefix(1),
        }
    }

    fn hint(self) -> ExpectedType {
        match self {
            Self::Incoming(to, _) => ExpectedType::Concrete(to),
            Self::Value(expected)
            | Self::MultiInput(expected)
            | Self::Capture(expected)
            | Self::BakedArgument(expected)
            | Self::BakedField(expected)
            | Self::Alias(expected)
            | Self::BinaryChoice(expected)
            | Self::EqualityCast(expected) => expected,
            Self::Optional(_)
            | Self::RunRoot
            | Self::InferredInitializer
            | Self::Address
            | Self::Place
            | Self::MemberBase(..)
            | Self::MemberPath
            | Self::Callee(_) => ExpectedType::None,
        }
    }
}

#[derive(Clone, Copy)]
enum LocalInput {
    Value(LocalExprId),
    Type(jai_ir::LocalTypeId, TypeAnnotation),
    Module(ModuleInstanceId),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum LocalValue {
    Module(ModuleInstanceId),
    Runtime(Option<CallInterface>),
    Constant(ConstId, Option<u16>),
    // `Alias :: Callback` is still a checked local Type constant. Keep the
    // annotation alongside its structural value, never on the interned Type.
    ProcedureAlias(ConstId, ProcedureTypeId),
    Callback(ConstId, CallInterface),
}

impl LocalValue {
    fn from_initializer(
        value: Option<Val>,
        declared: Option<CallInterface>,
        span: TextRange,
    ) -> Checked<Self> {
        let Some((value, id)) = value.and_then(|v| Some((v, v.known()?))) else {
            return Err(invalid(span, "local constant needs a constant initializer"));
        };
        Ok(match (value.ty, declared.or(value.interface)) {
            (TypeId::TYPE, Some(CallInterface::Annotation(site))) => Self::ProcedureAlias(id, site),
            (_, Some(interface)) => Self::Callback(id, interface),
            _ => Self::Constant(id, value.mask_bits()),
        })
    }

    // Learning the target of an expansion or specialization does not
    // replace the static interface of its parameter.
    fn with_constant(self, value: ConstId) -> Self {
        match self {
            Self::Runtime(Some(interface)) | Self::Callback(_, interface) => {
                Self::Callback(value, interface)
            },
            _ => Self::Constant(value, None),
        }
    }

    fn interface(self) -> Option<CallInterface> {
        match self {
            Self::Runtime(interface) => interface,
            Self::Callback(_, interface) => Some(interface),
            _ => None,
        }
    }

    fn constant(self) -> Option<ConstId> {
        match self {
            Self::Constant(value, _)
            | Self::ProcedureAlias(value, _)
            | Self::Callback(value, _) => Some(value),
            Self::Runtime(_) | Self::Module(_) => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ValueCategory {
    /// Has type `void` for queries and control flow, but supplies no marker.
    Effect,
    Value,
    /// A value made `Any` by an implicit conversion within this expression.
    ContextuallyBoxedAny,
    /// Float64 arithmetic whose width depends on an enclosing context rather
    /// than a float64 operand. Absent that context the operation defaults
    /// to float32. Width provenance is independent of whether the operation
    /// has a value, a deferred fold or a runtime operand.
    ContextualFloat64Arithmetic,
    /// A fit for every arm at this destination, possibly conditional on
    /// projected constants. Never use a selected value in place of the proof.
    ChoiceFits(TypeId, Option<deferred::FitId>),
    /// A folded integer selection can supply a value, not a narrower peer type.
    IntegerChoice,
    /// Keep the static callee until result projection, even across a splice.
    /// The call belongs to the frame that checked it, not necessarily this one.
    CallResults(ProcSigId, CallInterface),
    /// The cast can compare procedure addresses but cannot supply a callable.
    ProcedureIdentity,
    /// A declaration selected by an explicit descriptor cast has no storage type.
    TemplateSource(TypeId),
    /// A constant flags-to-*void cast supplies the enum for a following `|`.
    FlagPointer(TypeId),
    /// A quoted literal has type string, but can also construct a string variant.
    StringLiteral,
    /// Retain the checked initializer even if relocations prevent folding it.
    NamedConstant(DefId, ConstId),
    LocalConstant(OuterLocal),
    /// A named string or aggregate used by value is still a structural constant, but
    /// borrowing it must select the declaration, not the use expression.
    BorrowedConstant(jai_intern::consts::ViewOwner),
    Place,
    /// An aggregate iteration element or its inline storage. Taking its
    /// address is permitted, but assignment through the binding is not.
    IteratorPlace,
    LocalPlace(OuterLocal),
    /// The entire file allocation. Projections and dereferences are plain places.
    GlobalPlace(DefId),
    /// A descriptor's table is still a place. Keep its origin only until
    /// selection so `.count` can fold without materializing the table.
    DescriptorTable {
        target: TypeId,
        table: SymId,
    },
    /// A fixed extent whose receiver still has to execute. The extent is
    /// known for integer fit but cannot replace the expression in lowering.
    FixedCount(ConstId),
    /// Known literal bits that can be used only after its prefix executes.
    LiteralTail(ConstId),
    /// Storage evidence from all arms, independent of which arm is selected.
    LiteralChoice {
        storage: expr::ChoiceStorage,
        tail: Option<ConstId>,
    },
    /// An implicit numeric conversion at a choice arm. Preserve its argument
    /// rank without giving the resulting typed value literal fit.
    LiteralRank(crate::rules::conversions::ConversionRank),
    /// A field selected through its type, with no instance to evaluate.
    TypeField,
}

/// The availability of a value is independent of its origin, interface and
/// overload rank. In particular a projected expression can have a checked
/// conversion without having a constant that can be published or lowered.
#[derive(Clone, Copy)]
enum ConstEvidence {
    Runtime,
    Known(ConstId),
    /// A radix mask constrains width even after a nonconstant block prefix.
    Mask(Option<ConstId>, u16),
    Deferred(deferred::FoldId),
}

impl ConstEvidence {
    fn numeric(value: Option<ConstId>, mask: Option<u16>) -> Self {
        match mask {
            Some(bits) => Self::Mask(value, bits),
            None => value.into(),
        }
    }

    fn known(self) -> Option<ConstId> {
        match self {
            Self::Known(value) => Some(value),
            Self::Mask(value, _) => value,
            Self::Runtime | Self::Deferred(_) => None,
        }
    }
}

impl From<Option<ConstId>> for ConstEvidence {
    fn from(value: Option<ConstId>) -> Self {
        value.map_or(Self::Runtime, Self::Known)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Val {
    pub(crate) interface: Option<CallInterface>,
    pub(crate) ty: TypeId,
    constant: ConstEvidence,
    category: ValueCategory,
}

impl Val {
    fn literal_source(self) -> Option<(jai_intern::consts::ViewOwner, ConstId)> {
        use jai_intern::consts::ViewOwner;
        match self.category {
            ValueCategory::NamedConstant(def, backing) => {
                Some((ViewOwner::Declaration(def.to_u32()), backing))
            },
            ValueCategory::BorrowedConstant(owner) => Some((owner, self.known()?)),
            _ => None,
        }
    }

    pub(crate) fn known(self) -> Option<ConstId> {
        self.constant.known()
    }

    fn contextual_float64(self) -> bool {
        self.category == ValueCategory::ContextualFloat64Arithmetic
    }

    pub(crate) fn mask_bits(self) -> Option<u16> {
        match self.constant {
            ConstEvidence::Mask(_, bits) => Some(bits),
            _ => None,
        }
    }

    fn contextually_boxed_any(self) -> bool {
        self.category == ValueCategory::ContextuallyBoxedAny
    }

    fn make_rvalue(&mut self) {
        if !matches!(
            self.category,
            ValueCategory::ContextuallyBoxedAny
                | ValueCategory::ContextualFloat64Arithmetic
                | ValueCategory::ChoiceFits(..)
                | ValueCategory::IntegerChoice
                | ValueCategory::LiteralTail(_)
                | ValueCategory::LiteralChoice { .. }
                | ValueCategory::LiteralRank(_)
        ) {
            self.category = ValueCategory::Value;
        }
    }

    fn with_contextual_boxing(mut self, boxed: bool) -> Self {
        if boxed {
            debug_assert_eq!(self.ty, TypeId::ANY);
            self.category = ValueCategory::ContextuallyBoxedAny;
        }
        self
    }

    /// Range and representation evidence, never permission to skip evaluation.
    fn numeric_value(self) -> Option<ConstId> {
        self.known().or_else(|| self.literal_tail())
    }

    fn literal_tail(self) -> Option<ConstId> {
        match self.category {
            ValueCategory::LiteralTail(tail) => Some(tail),
            ValueCategory::LiteralChoice { tail, .. } => tail,
            _ => None,
        }
    }

    fn with_literal_tail(mut self, tail: ConstId) -> Self {
        self.category = match self.choice_storage() {
            Some(storage) => ValueCategory::LiteralChoice {
                storage,
                tail: Some(tail),
            },
            None => ValueCategory::LiteralTail(tail),
        };
        self
    }

    fn choice_storage(self) -> Option<expr::ChoiceStorage> {
        match self.category {
            ValueCategory::LiteralChoice { storage, .. } => Some(storage),
            _ => None,
        }
    }

    fn operand_type(self, pool: &InternPool) -> TypeId {
        self.choice_storage().map_or_else(
            || pool.operand_type(self.ty, self.numeric_value()),
            expr::ChoiceStorage::ty,
        )
    }

    /// Fixed extents also participate as untyped integers in arithmetic.
    fn numeric_fit(self) -> Self {
        match self.category {
            ValueCategory::FixedCount(count) => Self::constant(TypeId::UNTYPED_INT, count),
            _ => Self {
                constant: self.numeric_value().into(),
                ..self
            },
        }
    }

    fn is_place(self) -> bool {
        self.category == ValueCategory::IteratorPlace || self.is_writable()
    }

    fn is_writable(self) -> bool {
        matches!(
            self.category,
            ValueCategory::Place
                | ValueCategory::LocalPlace(_)
                | ValueCategory::GlobalPlace(_)
                | ValueCategory::DescriptorTable { .. }
        )
    }

    fn procedure_alias(value: ConstId, site: ProcedureTypeId) -> Self {
        Self {
            interface: Some(CallInterface::Annotation(site)),
            ..Self::constant(TypeId::TYPE, value)
        }
    }

    pub(crate) fn type_annotation(self, pool: &InternPool) -> Option<TypeAnnotation> {
        let jai_intern::ConstView::Type(ty) = pool.const_view(self.known()?) else {
            return None;
        };
        let interface = match self.interface {
            Some(CallInterface::Annotation(id)) => Some(id),
            _ => None,
        };
        Some(TypeAnnotation { ty, interface })
    }

    fn call_interface(self, pool: &InternPool) -> Option<CallInterface> {
        if self.interface.is_some() {
            return self.interface;
        }
        match self.known().map(|id| pool.const_view(id)) {
            Some(jai_intern::ConstView::Proc(id)) => Some(CallInterface::Procedure(id)),
            Some(jai_intern::ConstView::ForeignProc(id)) => Some(CallInterface::Foreign(id)),
            _ => None,
        }
    }

    pub(crate) fn new(ty: TypeId) -> Self {
        Self {
            interface: None,
            ty,
            constant: ConstEvidence::Runtime,
            category: ValueCategory::Value,
        }
    }
    pub(crate) fn constant(ty: TypeId, value: ConstId) -> Self {
        Self {
            constant: ConstEvidence::Known(value),
            ..Self::new(ty)
        }
    }
    fn effect() -> Self {
        Self {
            category: ValueCategory::Effect,
            ..Self::new(TypeId::VOID)
        }
    }
    fn place(ty: TypeId) -> Self {
        Self {
            category: ValueCategory::Place,
            ..Self::new(ty)
        }
    }

    fn projection(self, ty: TypeId, indirect: bool) -> Self {
        if indirect || self.is_writable() {
            Self::place(ty)
        } else if self.category == ValueCategory::IteratorPlace {
            Self {
                category: ValueCategory::IteratorPlace,
                ..Self::new(ty)
            }
        } else {
            Self::new(ty)
        }
    }

    fn type_field(ty: TypeId) -> Self {
        Self {
            category: ValueCategory::TypeField,
            ..Self::new(ty)
        }
    }
}

#[derive(Clone)]
pub(crate) enum CheckError {
    /// A declaration-only request encountered an input that requires application.
    OpenTemplate,
    /// A statement needs a value declared later in a still-active lexical block.
    Forward {
        frame: usize,
        block: usize,
        stmt: LocalStmtId,
        name: SymId,
    },
    Wait(WaitTarget, TextRange),
    Failed(DiagId),
    /// A read of a binding whose declaration already failed in this body.
    Poisoned,
    Lexical(Box<Diag>),
    Invalid(TextRange, CheckReason, Option<Box<ErrorDetails>>),
}
pub(crate) type Checked<T> = Result<T, CheckError>;

/// Complete an already-selected nested template with its ordinary defaults.
/// The result carries exact prerequisites for the facet requesting it.
pub fn project_template_member(
    world: &dyn CheckWorld,
    source: (&Fragment, FragmentId, ScopeId),
    reader: &mut ProjectionReader<'_>,
    def: DefId,
) -> Fact<Result<TypeId, SpecializationError>> {
    project_with_checker(world, source, reader, |check, span| {
        let header = check.header_for(def, span)?;
        Ok(check.header_type(def, header, false, span)?.ty)
    })
}

/// A projection has no lexical operands of its own. Forward even a failed
/// prerequisite as a dependency so the requesting facet observes its error.
fn project_with_checker<T>(
    world: &dyn CheckWorld,
    source: (&Fragment, FragmentId, ScopeId),
    reader: &mut ProjectionReader<'_>,
    project: impl FnOnce(&mut BodyChecker<'_, '_>, TextRange) -> Checked<T>,
) -> Fact<Result<T, SpecializationError>> {
    let mut draft = BodyDraft::default();
    let mut check = BodyChecker::new(
        world,
        source.0,
        source.1,
        source.2,
        reader.consumer,
        &mut draft,
    );
    check.projection = true;
    if reader.type_query {
        check.demand = ExpressionDemand::TypeQuery;
    }
    let result = project(&mut check, reader.span);
    reader.bypasses.extend(check.take_bypasses());
    reader.reads.extend(check.draft.reads.as_slice());
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(CheckError::Wait(target, _)) => Err(target),
        Err(CheckError::Invalid(_, CheckReason::Modify(key), _)) => {
            Ok(Err(SpecializationError::Rejected(key)))
        },
        Err(CheckError::Invalid(_, reason, _)) => {
            Ok(Err(SpecializationError::Invalid(reason.render(world))))
        },
        Err(_) => unreachable!("projection has no lexical expression"),
    }
}

/// Shared by mandatory file runs and demanded local runs, including generators.
pub fn invalid_run_modifier(source: &[u8], span: TextRange) -> String {
    match &source[span.start as usize..span.end as usize] {
        b"," => "expected `host` or `stallable` after `,` in #run".into(),
        b"assert" => "unsupported #run modifier `assert`; use `#assert condition;` instead".into(),
        name => format!(
            "unsupported #run modifier `{}`; expected `host` or `stallable`",
            String::from_utf8_lossy(name)
        ),
    }
}

pub(crate) fn invalid(span: TextRange, message: impl Into<Box<str>>) -> CheckError {
    CheckError::Invalid(span, CheckReason::Text(message.into()), None)
}

#[derive(Clone, Default)]
pub(crate) struct ErrorDetails {
    /// Once the error leaves its checker, its range is no longer caller-relative.
    inline_file: Option<FileId>,
    missing_name: Option<SymId>,
    /// A rejected actual independent of the formal selected for that trial.
    invalid_actual: Option<jai_ir::ExprRef>,
    /// An overload passed to Any may still match a competing typed parameter.
    overload_for_any: Option<jai_ir::ExprRef>,
    formal: Option<SymId>,
    label: Option<String>,
    notes: Vec<jai_core::DiagNote>,
}

fn missing_context(span: TextRange, operation: &str, inline_file: Option<FileId>) -> CheckError {
    CheckError::Invalid(
        span,
        format!("{operation} requires an active Context").into(),
        Some(Box::new(ErrorDetails {
            inline_file,
            notes: vec![jai_core::DiagNote::help(
                "#c_call and #no_context procedures receive no Context; use push_context { ... } around this code",
            )],
            ..ErrorDetails::default()
        })),
    )
}

impl From<SelectionError> for CheckError {
    fn from(error: SelectionError) -> Self {
        let ((file, span), declaration, message, help) = match error {
            SelectionError::MissingContext {
                at: (file, span),
                operation,
            } => return missing_context(span, operation, Some(file)),
            SelectionError::Conditional { read, declaration } => (
                read,
                declaration,
                "this local is initialized by an expansion that may be skipped",
                "move the expansion before the conditional expression, or use the local only on the same path",
            ),
            SelectionError::EarlyReturn { read, declaration } => (
                read,
                declaration,
                "this expansion can return before initializing the local",
                "initialize the local before the early return",
            ),
        };
        Self::Invalid(
            span,
            CheckReason::Text(message.into()),
            Some(Box::new(ErrorDetails {
                inline_file: Some(file),
                notes: vec![
                    jai_core::DiagNote::note(
                        Some(declaration),
                        "the expansion declares the local here",
                    ),
                    jai_core::DiagNote::help(help),
                ],
                ..ErrorDetails::default()
            })),
        )
    }
}

impl CheckError {
    fn with_inline_site(
        mut self,
        file: FileId,
        caller: (FileId, TextRange),
        message: &str,
    ) -> Self {
        let notes = match &mut self {
            Self::Invalid(_, _, details) => {
                let details = details.get_or_insert_with(Box::default);
                details.inline_file.get_or_insert(file);
                &mut details.notes
            },
            Self::Lexical(diag) => &mut diag.notes,
            // The admitting task owns spans in its own file. For a call inside a
            // foreign expansion, report the outer use rather than foreign offsets.
            Self::Wait(target, span) if caller.0 != file && target.is_specialization_request() => {
                *span = caller.1;
                return self;
            },
            Self::Poisoned
            | Self::OpenTemplate
            | Self::Forward { .. }
            | Self::Wait(..)
            | Self::Failed(_) => {
                return self;
            },
        };
        if !notes
            .iter()
            .any(|note| note.location == Some(caller) && note.message == message)
        {
            notes.push(jai_core::DiagNote::note(Some(caller), message));
        }
        self
    }

    pub(crate) fn with_note(mut self, note: jai_core::DiagNote) -> Self {
        if let Self::Invalid(_, _, details) = &mut self {
            details.get_or_insert_with(Box::default).notes.push(note);
        }
        self
    }

    fn with_label(mut self, label: String) -> Self {
        if let Self::Invalid(_, _, details) = &mut self {
            details.get_or_insert_with(Box::default).label = Some(label);
        }
        self
    }
}

pub(crate) fn outcome<T>(
    world: &dyn CheckWorld,
    diagnostics: &mut DiagSink,
    file: FileId,
    bypasses: &mut Vec<PendingBypass>,
    result: Checked<T>,
) -> CheckOutcome<T> {
    match result {
        Ok(result) => CheckOutcome::Ready(result),
        Err(CheckError::Poisoned) => unreachable!("poison escaped its failed body"),
        Err(CheckError::OpenTemplate) => unreachable!("open binder escaped its template"),
        Err(CheckError::Forward { .. }) => unreachable!("local demand escaped its block"),
        Err(CheckError::Failed(diag)) => CheckOutcome::Failed(diag),
        Err(CheckError::Wait(target, span)) => match world.failure(target) {
            Some(diag) => CheckOutcome::Failed(diag),
            None => CheckOutcome::Blocked {
                target,
                span,
                pending_bypasses: std::mem::take(bypasses),
            },
        },
        Err(CheckError::Lexical(diag)) => {
            let id = DiagId::from_u32(
                u32::try_from(diagnostics.as_slice().len()).expect("diagnostic count overflow"),
            );
            diagnostics.push(*diag);
            CheckOutcome::Failed(id)
        },
        Err(CheckError::Invalid(range, message, details)) => {
            // Only defer a failed lookup that escaped checking. A rejected
            // overload trial or an absent #exists result is not a demand.
            if let Some(name) = details.as_ref().and_then(|d| d.missing_name)
                && world.intercepting_source()
            {
                return CheckOutcome::Blocked {
                    target: WaitTarget::InterceptName(name),
                    span: range,
                    pending_bypasses: std::mem::take(bypasses),
                };
            }
            // This ID is local to the supplied sink; the coordinator remaps
            // diagnostics when it publishes a Failed facet.
            let id = DiagId::from_u32(
                u32::try_from(diagnostics.as_slice().len()).expect("diagnostic count overflow"),
            );
            let ErrorDetails {
                inline_file,
                label,
                notes,
                ..
            } = details.map(|details| *details).unwrap_or_default();
            diagnostics.push(Diag {
                location: Some((inline_file.unwrap_or(file), range)),
                severity: DiagSeverity::Error,
                code: "JAI_CHECK",
                message: message.render(world),
                label,
                notes,
            });
            CheckOutcome::Failed(id)
        },
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BodyKind {
    Procedure,
    /// An unannotated callback arrow in a no-result context uses its body as a statement.
    EffectArrow,
    /// An arrow with concrete inputs whose expression determines the result.
    Inferred,
    /// Use `modify_signature`: the source supplies acceptance and reason,
    /// while the remaining results come from the mutable binder slots.
    Modify,
    Run,
}

impl BodyKind {
    /// On local failure, the returned ID names the first new diagnostic.
    /// Further independent statement errors follow it in the same sink.
    pub fn check(
        self,
        world: &dyn CheckWorld,
        input: BodyInput<'_>,
        draft: &mut BodyDraft,
        diagnostics: &mut DiagSink,
    ) -> CheckOutcome<CheckedBody> {
        jai_base::run_on_compiler_stack(|| check_body_inner(self, world, input, draft, diagnostics))
    }
}

pub fn modify_signature(pool: &InternPool, params: &[ParameterHeader]) -> ProcSigId {
    let params: SmallVec<[TypeId; 4]> = params.iter().map(|param| param.ty).collect();
    let returns = [TypeId::BOOL, TypeId::STRING]
        .into_iter()
        .chain(params.iter().copied())
        .collect();
    pool.intern_proc_sig(&jai_intern::ProcSig {
        params,
        returns,
        flags: jai_intern::ProcFlags::NO_CONTEXT,
        ..jai_intern::ProcSig::default()
    })
}

fn procedure_checker<'a, 'd>(
    kind: BodyKind,
    world: &'a dyn CheckWorld,
    input: BodyInput<'a>,
    draft: &'d mut BodyDraft,
    consumer: FacetKey,
) -> BodyChecker<'a, 'd> {
    let identity = (input.proc, input.revision, input.fragment_id);
    if let Some(old) = draft.identity {
        assert_eq!(old, identity, "parked draft belongs to another body");
    } else {
        draft.identity = Some(identity);
        draft.seed_parameters(
            world,
            input.scope,
            input.signature,
            input.params,
            world.variadic_param(input.proc),
        );
        draft.bind_results(world, input);
    }
    let mut check = BodyChecker::new(
        world,
        input.fragment,
        input.fragment_id,
        input.scope,
        consumer,
        draft,
    );
    // A generated CTFE entry receives no hidden argument: the VM entry
    // lowerer supplies its initial Context on demand.
    if !world.pool().proc_sig(input.signature).has_context()
        && world.fixed_compile_time(check.consumer) != Some(true)
    {
        check.ambient_context = false;
    }
    check.signature = Some(input.signature);
    check.procedure = Some(input);
    check.kind = kind;
    check
}

impl BodyKind {
    /// A check-only consumer shares the lexical owner, never the active
    /// draft. No lowered code, body edges or runtime inputs are published.
    pub fn probe(
        self,
        world: &dyn CheckWorld,
        input: BodyInput<'_>,
        draft: &mut BodyDraft,
        diagnostics: &mut DiagSink,
    ) -> CheckOutcome<BodyResult> {
        jai_base::run_on_compiler_stack(|| {
            let consumer = FacetKey::BodyCheck(input.proc, input.revision);
            let mut check = procedure_checker(self, world, input, draft, consumer);
            check.track_inputs = matches!(self, BodyKind::Inferred | BodyKind::Run)
                && world.tracks_default_inputs(input.fragment_id);
            if self == BodyKind::Run {
                check.demand = ExpressionDemand::InferArgument;
            }
            let result = check.check_result(input);
            outcome(
                world,
                diagnostics,
                input.fragment.file(),
                &mut check.draft.bypasses,
                result,
            )
        })
    }
}

fn check_body_inner(
    kind: BodyKind,
    world: &dyn CheckWorld,
    input: BodyInput<'_>,
    draft: &mut BodyDraft,
    diagnostics: &mut DiagSink,
) -> CheckOutcome<CheckedBody> {
    let consumer = FacetKey::Body(input.proc, input.revision);
    let mut check = procedure_checker(kind, world, input, draft, consumer);
    // Even an executable run can stop during body checking, before the VM
    // starts. Its already consumed children then belong to the same probe.
    check.track_inputs = kind == BodyKind::Run && world.tracks_default_inputs(input.fragment_id);
    // Only the owning procedure can commit statement failures. Inline checks,
    // trials and probes still return their error to the enclosing operation.
    if kind == BodyKind::Procedure && !world.intercepting_source() {
        check.recovery = Some(BodyRecovery {
            sink: diagnostics,
            reported: Vec::new(),
            first: None,
        });
    }
    let result = check.check_result(input).and_then(|result| {
        let mut body = check.draft.finish(input, result);
        body.publish_expansion_inputs(world, input.fragment, check.ambient_context)?;
        Ok(body)
    });
    drop(check);
    outcome(
        world,
        diagnostics,
        input.fragment.file(),
        &mut draft.bypasses,
        result,
    )
}

impl BodyDraft {
    // Signature slots, constants and unbound temporaries have no statement origin.
    fn add_local(&mut self, info: LocalInfo) -> LocalSlotId {
        self.add_binding(info, None)
    }

    fn add_binding(&mut self, info: LocalInfo, source: Option<SlotOrigin>) -> LocalSlotId {
        let slot = self.add_slot(info);
        self.bind_slot(slot, source);
        slot
    }

    fn bind_slot(&mut self, slot: LocalSlotId, source: Option<SlotOrigin>) {
        let name = self.locals[slot.index()].name;
        if name != SymId::EMPTY && name.as_str() != "_" {
            self.bind_name(name, LocalName::Storage(slot, source));
        }
    }

    fn add_slot(&mut self, info: LocalInfo) -> LocalSlotId {
        let slot =
            LocalSlotId::from_u32(u32::try_from(self.locals.len()).expect("local count overflow"));
        self.locals.push(info);
        self.local_values.push(LocalValue::Runtime(None));
        self.outer_targets.push(None);
        slot
    }

    fn baked_type(&self, slot: LocalSlotId, pool: &InternPool) -> Option<TypeAnnotation> {
        let info = self.locals[slot.index()];
        if info.mutable || info.ty != TypeId::TYPE {
            return None;
        }
        // Inlining may freeze a runtime argument too. Only a declared
        // type binding opens a namespace, independent of call-site folding.
        if info.parameter.is_some() {
            return self.type_params.get(&info.name).map(|&ty| TypeAnnotation {
                ty,
                interface: None,
            });
        }
        Val::constant(info.ty, self.local_values[slot.index()].constant()?).type_annotation(pool)
    }

    fn seed_parameters(
        &mut self,
        world: &dyn CheckWorld,
        scope: ScopeId,
        signature: ProcSigId,
        params: &[ParameterHeader],
        variadic: Option<ParameterHeader>,
    ) {
        let pool = world.pool();
        let signature = pool.proc_sig(signature);
        if signature.varargs == jai_intern::Varargs::C
            && let Some(ParameterHeader { name, .. }) = variadic
            && !matches!(name, SymId::EMPTY | SymId::UNDERSCORE)
        {
            self.bind_name(name, LocalName::Projected(RuntimeReceiver::CVarargs(name)));
        }
        let variadic_index = signature.pack_index();
        let mut fixed = params.iter();
        for i in 0..params.len() + usize::from(variadic_index.is_some()) {
            let (name, ty, constant, interface) = if variadic_index == Some(i) {
                let elem = signature.varargs.element().expect("Jai variadic elements");
                let constant = variadic
                    .and_then(ParameterHeader::constant_pack_binder)
                    .and_then(|name| world.polymorphic_binding(scope, name))
                    .and_then(|arg| match arg {
                        jai_intern::PolyArg::Const(value) => Some(value),
                        jai_intern::PolyArg::Type(_) => None,
                    });
                (
                    variadic.map_or(SymId::EMPTY, |param| param.name),
                    pool.intern_type(TypeView::Slice { elem }),
                    constant,
                    None,
                )
            } else {
                let param = fixed.next().expect("fixed parameter");
                let constant = if pool.is_procedure_template(param.ty) {
                    Some(pool.intern_const(jai_intern::ConstView::Default(param.ty)))
                } else if matches!(
                    param.binder,
                    ParameterBinder::Runtime | ParameterBinder::Register
                ) {
                    None
                } else {
                    world
                        .polymorphic_binding(scope, param.name)
                        .map(|arg| match arg {
                            jai_intern::PolyArg::Type(ty) => {
                                self.type_params.insert(param.name, ty);
                                pool.intern_const(jai_intern::ConstView::Type(ty))
                            },
                            jai_intern::PolyArg::Const(value) => {
                                if let jai_intern::ConstView::Type(ty) = pool.const_view(value) {
                                    self.type_params.insert(param.name, ty);
                                }
                                value
                            },
                        })
                };
                let interface = param
                    .interface
                    .map(|source| source.bind(world, scope, param.ty));
                let ty = if param.binder == ParameterBinder::TypeParameter
                    && let Some(value) = constant
                {
                    crate::rules::captured_parameter_type(world, value, param.ty)
                } else {
                    param.ty
                };
                (param.name, ty, constant, interface)
            };
            let slot = self.add_local(LocalInfo {
                name,
                ty,
                mutable: constant.is_none(),
                hidden_at: None,
                parameter: Some(crate::FormalId::from_u32(i as u32)),
                initializer: None,
            });
            let local = LocalValue::Runtime(interface);
            self.local_values[slot.index()] = constant.map_or(local, |id| local.with_constant(id));
        }
    }

    fn bind_results(&mut self, world: &dyn CheckWorld, input: BodyInput<'_>) {
        let tys = &world.pool().proc_sig(input.signature).returns;
        for (result, &ty) in input.results.iter().zip(tys) {
            let slot = result.name.map(|name| {
                // A result label can repeat an input name. Keep separate storage for
                // omission, but ordinary body references still denote the input.
                let name = match self.binding(name) {
                    Some(LocalName::Storage(slot, _))
                        if self.locals[slot.index()].parameter.is_some() =>
                    {
                        SymId::EMPTY
                    },
                    _ => name,
                };
                let slot = self.add_local(LocalInfo {
                    name,
                    ty,
                    mutable: true,
                    hidden_at: None,
                    parameter: None,
                    initializer: None,
                });
                if let Some(interface) = result.interface {
                    self.local_values[slot.index()] =
                        LocalValue::Runtime(Some(interface.bind(world, input.scope, ty)));
                }
                slot
            });
            self.named_results.push(slot);
        }
    }

    fn checkpoint(&self) -> DraftMark {
        DraftMark {
            rows: self.rows.checkpoint(),
            locals: self.locals.len(),
            lexical: self.lexical.len(),
            exports: self.pending_exports.len(),
            blocks: self.local_blocks.len(),
        }
    }

    fn rollback(&mut self, mark: DraftMark) {
        self.local_blocks.truncate(mark.blocks);
        self.rows.rollback(mark.rows);
        self.locals.truncate(mark.locals);
        self.local_values.truncate(mark.locals);
        self.outer_targets.truncate(mark.locals);
        self.pending_exports.rollback(mark.exports);
        self.unwind_scope(mark.lexical, |_, _| {});
    }

    fn leave_scope(&mut self, mark: usize) {
        self.unwind_scope(mark, |_, _| {});
    }

    /// Return live bindings to a speculative caller in reverse declaration order.
    fn unwind_scope(&mut self, mark: usize, mut unbind: impl FnMut(SymId, LocalName)) {
        // Also covers trial extraction and rollback of unnamed slots or
        // pending exports, which need not have added a lexical entry.
        self.scope_revision = self
            .scope_revision
            .checked_add(1)
            .expect("scope revision overflow");
        self.quoted.rollback(mark);
        while self.lexical.len() > mark {
            match self.lexical.pop().expect("owned lexical change") {
                LexicalChange::Scope { start, exports, .. } => {
                    self.scope_start = start;
                    self.pending_exports.hide_after(exports);
                },
                LexicalChange::Name(name, previous, binding) => {
                    if let Some(old) = previous {
                        self.visible.insert(name, old);
                    } else {
                        self.visible.remove(&name);
                    }
                    unbind(name, binding);
                },
                LexicalChange::Restore(name, old) => {
                    self.visible.insert(name, old);
                },
                LexicalChange::Siblings(_) => {},
                LexicalChange::Import(old) => self.import_scope = old,
            }
        }
    }

    fn finish(&mut self, input: BodyInput<'_>, result: BodyResult) -> CheckedBody {
        let rows = std::mem::take(&mut self.rows);
        let mut types =
            IndexVec::from_storage(vec![TypeId::ERROR; input.fragment.expr_ids().len()]);
        for (id, ty) in rows.expr_types {
            types[id] = ty;
        }
        for (_, key) in rows.body_edges {
            self.reads.record(key);
        }
        self.cursor = 0;
        self.root_block = None;
        self.progress.clear();
        self.parked_switch = None;
        self.local_blocks.clear();
        self.procedure_names_bound = false;
        self.identity = None;
        self.lexical.clear();
        self.quoted = Default::default();
        self.grafts = None;
        self.scope_start = 0;
        self.import_scope = None;
        self.splice = None;
        self.visible.clear();
        self.type_params.clear();
        self.aggregate_field_types.clear();
        self.template_parameter_indices.clear();
        self.local_values.clear();
        self.outer_targets.clear();
        self.pending_exports.rollback(0);
        macro_rules! publish {
            ($($name:ident: $key:ty => $value:ty),* $(,)?) => { CheckedBody {
                proc: input.proc,
                revision: input.revision,
                fragment: input.fragment_id,
                expr_types: types,
                result,
                warnings: rows.warnings.into_iter().map(|(_,diag)|diag).collect(),
                named_results: std::mem::take(&mut self.named_results).into_boxed_slice(),
                locals: IndexVec::from_storage(std::mem::take(&mut self.locals)),
                $($name: rows.$name.into(),)*
                demanded_deps: self.reads.take(),
                requires_context: false,
                parameter_reads: Box::new([]),
            } };
        }
        sparse_fields!(publish)
    }
}

struct ActiveLoop {
    statement: LocalStmtId,
    label: Option<SymId>,
    kind: LoopKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LoopKind {
    While,
    Range,
    Collection,
    Slice,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LoopOperation {
    Break,
    Continue,
    Remove,
}

#[derive(Clone, Copy, Default)]
enum LoopParent {
    #[default]
    None,
    Insertion,
    /// The iterator owns transfers to this loop. Outer labels and returns
    /// belong to the author, even when another iterator inserts the body.
    ForBody {
        depth: u8,
        label: SymId,
    },
    Definition {
        depth: u8,
        enclosing_loop: Option<LocalStmtId>,
    },
}

#[derive(Default)]
struct LoopScope {
    loops: SmallVec<[ActiveLoop; 4]>,
    cleanup: Option<CallerCleanup>,
    // Repeated evaluation, but not a break/continue target yet.
    while_test: Option<LocalStmtId>,
    parent: LoopParent,
    switch: Option<LocalStmtId>,
    hooks: jai_ir::InsertHooks,
}

/// A caller cleanup keeps its lexical bindings, but runs after the registering
/// expansion and intervening frames have exited. Only control scopes opened
/// inside the action itself survive on this side of `owner`.
struct CallerCleanup {
    owner: u8,
    loops: usize,
    switch: Option<LocalStmtId>,
}

enum ControlTarget {
    Scope,
    Return,
    Loop(LocalStmtId),
    Switch,
}

impl LoopScope {
    fn enclosing_loop(&self) -> Option<LocalStmtId> {
        self.loops.last().map(|active| active.statement)
    }
}

struct DefaultInference<'a> {
    inferred: Option<InferredDefault>,
    retain_sites: std::cell::Cell<bool>,
    suspended_arrow: std::cell::Cell<Option<ProcId>>,
    folding: bool,
    constant: bool,
    source: NodeRef,
    parent: Option<&'a DefaultInference<'a>>,
}

/// Only executable expressions need a selected call's defaults and expansion.
/// Unlike a type query, default inference still uses ordinary name lookup.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ExpressionDemand {
    Value,
    /// A runtime expression can still become quoted syntax. Its signature
    /// needs numeric literal values, not the result of a #run.
    InferArgument,
    InferDefault,
    TypeQuery,
}

/// A nested static argument requires a check-time value even when its
/// enclosing initializer may contain addresses resolved only at placement.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum EvaluationContext {
    Ordinary,
    Static,
    /// Checked as a constant but also materialized, e.g. a runtime case
    /// label or a static argument transported to the procedure.
    StaticOperand,
    GlobalInitializer,
}

impl EvaluationContext {
    fn is_static(self) -> bool {
        matches!(self, Self::Static | Self::StaticOperand)
    }
}

pub(crate) type SignatureExtents = FxHashMap<jai_intern::PolyExtent, ParameterExtent>;

// Recovery sites outlive lexical rollback: a forward read can replay
// an entire child scope, even after it has already reported an error.
#[derive(PartialEq, Eq)]
enum RecoverySite {
    Statement(LocalStmtId),
    ReturnValue(LocalExprId),
}

struct BodyRecovery<'d> {
    sink: &'d mut DiagSink,
    reported: Vec<RecoverySite>,
    first: Option<DiagId>,
}

pub(crate) struct BodyChecker<'a, 'd> {
    pub(crate) world: &'a dyn CheckWorld,
    pub(crate) fragment: &'a Fragment,
    pub(crate) fragment_id: FragmentId,
    pub(crate) scope: ScopeId,
    consumer: FacetKey,
    requests: &'a [LexicalRequest],
    draft: &'d mut BodyDraft,
    recovery: Option<BodyRecovery<'d>>,
    default_inference: Option<&'d DefaultInference<'d>>,
    signature_owner: Option<SignatureOwner>,
    signature_extents: Option<SignatureExtents>,
    signature: Option<ProcSigId>,
    ambient_context: bool,
    demand: ExpressionDemand,
    procedure: Option<BodyInput<'a>>,
    control: LoopScope,
    frames: SmallVec<[FrameView<'a, 'd>; 4]>,
    for_names: Option<(SymId, SymId)>,
    lexical_parent: Option<(u8, ScopedNames<'d>)>,
    lexical_capture: Option<u8>,
    kind: BodyKind,
    fold: bool,
    pub(crate) evaluation: EvaluationContext,
    unreachable_arm: bool,
    projection: bool,
    invocations: Option<calls::OperandInvocations>,
    supplied_arrows: calls::SuppliedArrows,
    track_inputs: bool,
    folds: Option<Box<deferred::Folds>>,
}

impl<'a, 'd> BodyChecker<'a, 'd> {
    pub(crate) fn new(
        world: &'a dyn CheckWorld,
        fragment: &'a Fragment,
        fragment_id: FragmentId,
        scope: ScopeId,
        consumer: FacetKey,
        draft: &'d mut BodyDraft,
    ) -> Self {
        Self {
            world,
            fragment,
            fragment_id,
            scope,
            consumer,
            requests: world.lexical_requests(fragment_id),
            draft,
            recovery: None,
            default_inference: None,
            signature_owner: None,
            signature_extents: None,
            signature: None,
            ambient_context: true,
            demand: ExpressionDemand::Value,
            procedure: None,
            control: LoopScope::default(),
            frames: SmallVec::new(),
            for_names: None,
            lexical_parent: None,
            lexical_capture: None,
            kind: BodyKind::Procedure,
            fold: true,
            evaluation: EvaluationContext::Ordinary,
            unreachable_arm: false,
            projection: false,
            invocations: None,
            supplied_arrows: Default::default(),
            track_inputs: false,
            folds: None,
        }
    }

    pub(crate) fn library_handle(
        &mut self,
        input: &DeclInput<'_>,
        expr: LocalExprId,
    ) -> Checked<LibraryHandle> {
        input
            .library_handle(self.world, expr, self.consumer, &mut self.draft.bypasses)
            .map_err(|error| {
                let span = self.fragment.expr_span(expr);
                match error {
                    LibraryError::Wait(wait) => CheckError::Wait(wait, span),
                    LibraryError::Invalid(message) => invalid(span, message),
                }
            })
    }

    pub(crate) fn take_bypasses(&mut self) -> Vec<PendingBypass> {
        self.draft.take_bypasses()
    }

    pub(crate) fn pool(&self) -> &'a InternPool {
        self.world.pool()
    }

    pub(crate) fn dependency<T>(
        &mut self,
        key: FacetKey,
        span: TextRange,
        value: Fact<T>,
    ) -> Checked<T> {
        self.draft.reads.record(key);
        self.fact(span, value)
    }

    fn projection_fact<T>(
        &mut self,
        span: TextRange,
        read: impl FnOnce(&dyn CheckWorld, &mut ProjectionReader<'_>) -> Fact<T>,
    ) -> Checked<T> {
        let result = read(self.world, &mut self.projection_reader(span));
        self.fact(span, result)
    }

    fn projection_reader(&mut self, span: TextRange) -> ProjectionReader<'_> {
        ProjectionReader {
            consumer: self.consumer,
            span,
            type_query: self.demand == ExpressionDemand::TypeQuery,
            bypasses: &mut self.draft.bypasses,
            reads: &mut self.draft.reads,
        }
    }

    pub(crate) fn fact<T>(&self, span: TextRange, value: Fact<T>) -> Checked<T> {
        value.map_err(|target| match self.world.failure(target) {
            Some(diag) if !self.projection => CheckError::Failed(diag),
            _ => CheckError::Wait(target, span),
        })
    }

    fn lexical_scope(&self) -> ScopeId {
        self.draft.import_scope.unwrap_or(self.scope)
    }

    fn procedure_name(&self) -> SymId {
        self.consumer
            .enclosing_procedure()
            .and_then(|proc| self.world.proc_name(proc))
            .unwrap_or(SymId::EMPTY)
    }

    fn expansion_span(&self, decl: &jai_ir::Declaration) -> Option<TextRange> {
        if let Initializer::Procedure(header) = decl.initializer
            && self
                .fragment
                .procedure(header)
                .modifiers
                .iter()
                .any(|modifier| modifier.kind == jai_ir::DirectiveKind::Expand)
        {
            self.fragment.syntax_span(decl.syntax)
        } else {
            None
        }
    }

    fn local_proc_id(&mut self, declaration: LocalProcSite, span: TextRange) -> Checked<DefId> {
        self.admit_procedure_at(declaration, span, None)
    }

    fn admit_procedure_at(
        &mut self,
        declaration: LocalProcSite,
        span: TextRange,
        projected: Option<ScopeId>,
    ) -> Checked<DefId> {
        // A declaration belongs to this activation, not to the moving
        // import snapshot at whichever call first requested it.
        let site = LocalProcRef {
            fragment: self.fragment_id,
            decl: declaration.decl,
            owner_scope: self.scope,
        };
        let fact = self.world.local_procedure(LocalCallable::Named(site));
        if matches!(fact, Err(WaitTarget::LocalProcedure(_))) {
            let pending = match declaration.forward {
                Some((depth, stmt)) => self.forward_prefix(depth, stmt)?,
                None => projected,
            };
            // A local #expand borrows the defining activation. Its detached
            // children use receiver types at this cut, not the call site.
            let decl = self.fragment.declaration(declaration.decl);
            let receivers = if self.expansion_span(decl).is_some() {
                ReceiverPolicy::All
            } else {
                ReceiverPolicy::None
            };
            let capture = self.capture_bindings(None, Some(declaration), receivers);
            if let Some(view) = pending {
                capture.levels[0].imports = Some(view);
            }
        }
        self.fact(span, fact)?
            .ok_or_else(|| invalid(span, "local procedure was not admitted"))
    }

    fn check_fallthrough(&mut self, root: LocalStmtId) -> Checked<()> {
        let Some(input) = self
            .procedure
            .filter(|p| p.fragment_id == self.fragment_id && self.kind != BodyKind::Modify)
        else {
            return Ok(());
        };
        let results = &self.pool().proc_sig(input.signature).returns;
        if results.is_empty() {
            return Ok(());
        }
        let flow = self.falls_through(root);
        if flow == Fallthrough::Closed {
            return Ok(());
        }
        let end = self.fragment.stmt_span(root).end as usize;
        let span = TextRange::new(end.saturating_sub(1), end);
        for (i, &ty) in results.iter().enumerate() {
            if input
                .results
                .get(i)
                .is_none_or(|r| r.name.is_none() && r.default.is_none())
            {
                // Opaque control transfers (e.g. returning through an expansion)
                // are not evidence of a path to the closing brace.
                if flow == Fallthrough::Unknown {
                    return Ok(());
                }
                let name = self
                    .world
                    .proc_name(input.proc)
                    .map_or_else(|| "procedure".to_owned(), |name| format!("`{name}`"));
                return Err(invalid(
                    span,
                    format!(
                        "{name} can reach the end without returning `{}`",
                        self.pool().display_type(ty)
                    ),
                ));
            }
        }
        // A reachable closing brace is an implicit `return;`. Key the
        // omission plan by the block so cleanup runs after result capture.
        self.transaction(|this| {
            this.bind_return_operands(
                root,
                jai_ir::List::EMPTY,
                Some(input),
                results,
                false,
                false,
                span,
            )
        })
    }

    fn falls_through(&self, id: LocalStmtId) -> Fallthrough {
        if jai_base::stack_exhausted_with_reserve(96 * 1024) {
            return Fallthrough::Unknown;
        }
        Fallthrough::statement(
            self.fragment,
            id,
            || {
                self.draft
                    .rows
                    .last_matching(|r| &r.controls, |m| m.controls, |row| row.0 == id)
                    .map(|row| row.1)
            },
            |expr| {
                let rows = &self.draft.rows;
                let &(_, ty) =
                    rows.last_matching(|r| &r.expr_types, |m| m.expr_types, |row| row.0 == expr)?;
                const_eval::typed_truth(self.pool(), ty, rows.value(expr)?)
            },
            |stmt| self.falls_through(stmt),
        )
    }

    fn run_signature(&self, entry: ProcSigId, value: Option<Val>) -> CheckedRun {
        let Some(value) = value.filter(|v| v.category != ValueCategory::Effect) else {
            return CheckedRun {
                signature: entry,
                source: RunSource::Value(None),
            };
        };
        let pool = self.pool();
        // The call can live in an inserted child. Its checked value, not
        // a search for the outer expression in this frame, owns its arity.
        let (returns, source) = match value.category {
            ValueCategory::CallResults(sig, source) => (
                pool.proc_sig(sig).returns.clone(),
                RunSource::Call(sig, source),
            ),
            _ => (
                smallvec::smallvec![value.operand_type(pool)],
                RunSource::Value(self.storage_interface(value.ty, None, Some(value))),
            ),
        };
        CheckedRun {
            signature: pool.intern_proc_sig(&jai_intern::ProcSig {
                flags: jai_intern::ProcFlags::NO_CONTEXT,
                returns,
                ..Default::default()
            }),
            source,
        }
    }

    fn check_result(&mut self, input: BodyInput<'a>) -> Checked<BodyResult> {
        self.bind_procedure_names(input.params)?;
        let value = match input.fragment.root() {
            // A block #run has no expression results. Its statements are
            // checked only when the evaluator demands the executable body.
            FragmentRoot::Statement(_) if matches!(self.consumer, FacetKey::BodyCheck(..)) => None,
            root => self.check_root(root)?,
        };
        Ok(match self.kind {
            BodyKind::Inferred => {
                let pool = self.pool();
                let signature = pool.proc_sig(input.signature);
                let result = value
                    .filter(|v| v.ty != TypeId::VOID)
                    .map(|v| v.operand_type(pool));
                if matches!(self.consumer, FacetKey::BodyCheck(..)) {
                    // Unlike #run, an arrow takes only the first result and retains
                    // the input signature's ABI, including any variadic parameter.
                    BodyResult::Inferred(if let Some(ty) = result {
                        let mut signature = signature.clone();
                        signature.returns.push(ty);
                        pool.intern_proc_sig(&signature)
                    } else {
                        input.signature
                    })
                } else {
                    if signature.returns.as_slice() != result.as_slice() {
                        return Err(invalid(
                            input.fragment.span(),
                            "arrow result type changed after inference; specify the result type explicitly",
                        ));
                    }
                    BodyResult::Ordinary
                }
            },
            BodyKind::Procedure | BodyKind::EffectArrow => value
                .and_then(Val::known)
                .map_or(BodyResult::Ordinary, BodyResult::Constant),
            BodyKind::Modify => BodyResult::Modify(input.signature),
            BodyKind::Run => BodyResult::Run(self.run_signature(input.signature, value)),
        })
    }

    fn check_root(&mut self, root: FragmentRoot) -> Checked<Option<Val>> {
        if self.kind == BodyKind::Procedure
            && let Some(input) = self.procedure
            && input.fragment_id == self.fragment_id
            && let [result] = input.results
            && let Some(source) = result.default
            && self.pool().proc_sig(input.signature).returns.is_empty()
        {
            let span = self
                .world
                .signature_fragment(source.fragment)
                .filter(|header| header.file() == input.fragment.file())
                .map_or_else(
                    || input.fragment.span(),
                    |header| header.expr_span(LocalExprId::from_u32(source.index)),
                );
            return Err(invalid(
                span,
                "a procedure returning no values cannot have a result default",
            ));
        }
        match root {
            FragmentRoot::Statement(id) => {
                if let StmtView::Block { statements } = self.fragment.stmt(id) {
                    let result = self.check_blocks(statements);
                    // A terminal error outside a statement (e.g. resolving a
                    // demand in an ancestor) is independent of prior failures.
                    // A wait, however, cannot revive a failed procedure.
                    if let Some(first) = self.recovery.as_ref().and_then(|r| r.first) {
                        if let Err(error @ (CheckError::Invalid(..) | CheckError::Lexical(_))) =
                            result
                        {
                            self.recover_statement(id, error)?;
                        }
                        return Err(CheckError::Failed(first));
                    }
                    result?;
                    self.check_fallthrough(id)?;
                } else {
                    self.transaction(|this| this.stmt(id))?;
                }
                Ok(None)
            },
            FragmentRoot::Expression(id) => self.transaction(|this| {
                // A previously inferred result is an output, not a contextual
                // hint. Feeding it back can change overloads and rounding.
                let expected = this
                    .signature
                    .filter(|_| this.kind != BodyKind::Inferred)
                    .and_then(|sig| this.pool().proc_sig(sig).returns.first().copied());
                let result = match expected {
                    Some(ty) => this.check_expected(id, ExpectedType::Concrete(ty))?,
                    None if this.kind == BodyKind::Run => this.operand(id, Operand::RunRoot)?,
                    None if this.kind == BodyKind::EffectArrow => {
                        this.operand(id, Operand::Optional(ResultUse::Prefix(0)))?
                    },
                    // A procedure arrow with a known empty result list cannot
                    // silently turn its body into a discard. Inference and
                    // expression splices do not have that constraint.
                    None if this.kind == BodyKind::Procedure
                        && this
                            .procedure
                            .is_some_and(|p| p.fragment_id == this.fragment_id) =>
                    {
                        let value = this.operand(id, Operand::Optional(ResultUse::Prefix(0)))?;
                        if value.category != ValueCategory::Effect
                            && !(value.ty == TypeId::VOID
                                && matches!(value.category, ValueCategory::LocalPlace(_)))
                        {
                            return Err(invalid(
                                this.fragment.expr_span(id),
                                "procedure returns no values, but its arrow body produces a value",
                            ));
                        }
                        value
                    },
                    None => this.operand(id, Operand::Optional(ResultUse::Prefix(1)))?,
                };
                Ok(Some(result))
            }),
            _ => Err(invalid(
                self.fragment.span(),
                "expected a procedure body fragment",
            )),
        }
    }

    pub(crate) fn transaction<T>(
        &mut self,
        run: impl FnOnce(&mut Self) -> Checked<T>,
    ) -> Checked<T> {
        let mark = self.draft.checkpoint();
        let result = run(self);
        if self.track_inputs
            && matches!(
                result,
                Err(CheckError::Wait(WaitTarget::InferenceInput(..), _))
            )
        {
            // Preserve only the live observation log. A ranked candidate
            // rolls back separately, including if its selection is pending.
            self.discard_evidence(mark);
        } else if result.is_err() {
            self.draft.rollback(mark);
        }
        result
    }

    // A check-time operand still needs values, name resolution and #run,
    // but not the enclosing procedure's runtime storage. A #run body has
    // its own executable frame. Ordinary runtime branches, even constant
    // ones, still select a referenced expansion formal at call entry.
    fn evaluated(&self) -> bool {
        self.demand == ExpressionDemand::Value && !self.evaluation.is_static()
    }

    // A type query and a static initializer both retain checked expressions
    // for inspection. Neither needs to emit their contents in this frame.
    fn materializes(&self) -> bool {
        self.demand == ExpressionDemand::Value
            && self.fold
            && self.evaluation != EvaluationContext::Static
            && !matches!(self.consumer, FacetKey::BodyCheck(..))
    }

    fn record_expression_use(&mut self, id: LocalExprId) {
        if !self.materializes() {
            self.draft.rows.check_only.push((id, ()));
        }
    }

    // Journal the use at its expression, alongside other speculative rows.
    // Only the chosen invocation and evaluated operands require a Context.
    fn require_context(&mut self, expr: LocalExprId, operation: &'static str) {
        if self.evaluated() {
            self.draft.rows.context_uses.push((expr, operation));
        }
    }

    fn nested(&mut self, stmt: Option<LocalStmtId>) -> Checked<()> {
        let Some(stmt) = stmt else { return Ok(()) };
        let lexical = self.draft.enter_scope(stmt);
        let result = self.stmt(stmt);
        self.draft.leave_scope(lexical);
        result
    }

    /// Validate the selected *physical* destination. Filtering lexical lookup
    /// instead could silently redirect a transfer to a different loop or hook.
    fn require_live_target(
        &self,
        depth: u8,
        target: ControlTarget,
        span: TextRange,
    ) -> Checked<()> {
        let scopes = std::iter::once(&self.control)
            .chain(self.frames.iter().rev().map(|frame| frame.control));
        for (scope, remaining) in scopes.zip((0..=depth).rev()) {
            let Some(cleanup) = &scope.cleanup else {
                continue;
            };
            if remaining >= cleanup.owner {
                continue;
            }
            let live = remaining == 0
                && match target {
                    ControlTarget::Scope => true,
                    ControlTarget::Return => false,
                    ControlTarget::Loop(id) => scope.loops[cleanup.loops..]
                        .iter()
                        .any(|active| active.statement == id),
                    ControlTarget::Switch => {
                        scope.switch.is_some() && scope.switch != cleanup.switch
                    },
                };
            if !live {
                let message = match target {
                    ControlTarget::Scope => "target scope has exited before this caller defer runs",
                    ControlTarget::Return => "expansion has returned before this caller defer runs",
                    ControlTarget::Loop(_) => "loop has ended before this caller defer runs",
                    ControlTarget::Switch => "switch has ended before this caller defer runs",
                };
                return Err(invalid(span, message));
            }
        }
        Ok(())
    }

    fn cleanup_cycle(&self, owner: u8) -> Option<CleanupCycle> {
        // All exports of the same invocation to this suspended caller can
        // interleave, even a one-shot action between two loops. Its own loop
        // body, in contrast, leaves a fresh scope on each iteration.
        if let Some(test) = self.ancestor(owner)?.control.while_test {
            return Some(CleanupCycle::WhileTest(test));
        }
        std::iter::once(&self.control)
            .chain(self.frames.iter().rev().map(|frame| frame.control))
            .take(usize::from(owner))
            .any(|scope| !scope.loops.is_empty() || scope.while_test.is_some())
            .then_some(CleanupCycle::Invocation)
    }

    fn loop_body(&mut self, active: ActiveLoop, body: Option<LocalStmtId>) -> Checked<()> {
        self.control.loops.push(active);
        let result = self.nested(body);
        self.control.loops.pop();
        result
    }

    /// During its own initializer, a declaration still sees the previous
    /// binding (`N :: N + 1` in an inner block). Use the lexical log so that
    /// a failed trial or parked statement restores the forward entry too.
    fn begin_initializer(&mut self, stmt: LocalStmtId, decl: jai_ir::LocalDeclId) {
        let [jai_ir::DeclTarget::Bind { name, .. }] =
            self.fragment.declaration(decl).targets.as_ref()
        else {
            return;
        };
        let Some(&index) = self.draft.visible.get(&name.symbol) else {
            return;
        };
        if let LexicalChange::Name(symbol, previous, LocalName::Forward { stmt: site, .. }) =
            self.draft.lexical[index]
            && site == stmt
        {
            self.draft
                .lexical
                .push(LexicalChange::Restore(symbol, index));
            if let Some(previous) = previous {
                self.draft.visible.insert(symbol, previous);
            } else {
                self.draft.visible.remove(&symbol);
            }
        }
    }

    fn constant_statement(
        &mut self,
        id: LocalStmtId,
        decl: jai_ir::LocalDeclId,
        span: TextRange,
    ) -> Checked<Option<LocalSlotId>> {
        self.constant_at(id, decl, span, None)
    }

    fn constant_at(
        &mut self,
        id: LocalStmtId,
        decl: jai_ir::LocalDeclId,
        span: TextRange,
        position: Option<ScopeId>,
    ) -> Checked<Option<LocalSlotId>> {
        self.begin_initializer(id, decl);
        let slot = self.in_static_context(|this| this.local_declaration(decl, span, position))?;
        if let Some(def) = self.world.captured_constant(StmtRef {
            fragment: self.fragment_id,
            id,
        }) && let [jai_ir::DeclTarget::Bind { name, .. }] =
            self.fragment.declaration(decl).targets.as_ref()
            && let Some(binding) = self.draft.binding(name.symbol)
            && let Some(value) = self.draft.constant_binding(self.pool(), binding)
        {
            self.draft.captured_constants.push((def, value));
        }
        Ok(slot)
    }

    fn statement_span(&self, id: LocalStmtId) -> Checked<TextRange> {
        let span = self.fragment.stmt_span(id);
        if jai_base::stack_exhausted_with_reserve(96 * 1024) {
            if let Some(body) = self.procedure
                && self.frames.iter().any(|frame| {
                    frame
                        .procedure
                        .is_some_and(|parent| parent.proc == body.proc)
                })
            {
                return Err(invalid(span, "recursive `#expand` nesting is too deep"));
            }
            return Err(invalid(span, "statement nesting is too deep"));
        }
        Ok(span)
    }

    #[inline(never)]
    pub(crate) fn stmt(&mut self, id: LocalStmtId) -> Checked<()> {
        let span = self.statement_span(id)?;
        match self.fragment.stmt(id) {
            StmtView::Assembly(asm) => self.assembly(id, asm.body, asm.features)?,
            StmtView::Directive { directive }
                if self.fragment.directive(directive).kind == jai_ir::DirectiveKind::Bytes =>
            {
                self.raw_bytes(id, self.fragment.directive(directive).arguments)?;
            },
            StmtView::Empty => {},
            StmtView::Decl { decl }
                if self.fragment.declaration(decl).kind == DeclarationKind::Constant =>
            {
                self.constant_statement(id, decl, span)?;
            },
            StmtView::Decl { decl } => {
                self.local_declaration(decl, span, None)?;
            },
            StmtView::EmbeddedAggregate { aggregate } => {
                let ty = self.aggregate_type(aggregate, span, None)?;
                self.check_implicit_default(ty, span)?;
                self.anonymous_using(id, Val::place(ty), None, span, None)?;
            },
            StmtView::Expr { values } => {
                for value in self.fragment.list(values) {
                    self.operand(value, Operand::Optional(ResultUse::Prefix(0)))?;
                }
            },
            StmtView::If(node) if node.is_switch => self.switch(id, node, span)?,
            StmtView::Block { .. } | StmtView::SuppressCheck { .. } | StmtView::If(_) => {
                // A failed arm may park the statement or retry a forward read.
                let outer = self.unreachable_arm;
                let result = self.statements(id);
                self.unreachable_arm = outer;
                result?;
            },
            StmtView::While { condition, body } => {
                if let Some(cond) = condition {
                    let previous = self.control.while_test.replace(id);
                    let result = self.check_expected(cond, ExpectedType::BooleanCondition);
                    self.control.while_test = previous;
                    result?;
                }
                self.loop_body(
                    ActiveLoop {
                        statement: id,
                        label: self.fragment.while_label(id),
                        kind: LoopKind::While,
                    },
                    body,
                )?;
            },
            StmtView::For(node) => {
                let iteration = node
                    .iteration
                    .ok_or_else(|| invalid(span, "missing for iteration source"))?;
                let iter = if node.selector.is_some() {
                    self.check_expected(iteration, ExpectedType::None)?
                } else {
                    self.check_builtin_for_source(iteration)?
                };
                let ty = iter.ty;
                let mode = |this: &mut Self, condition, fallback| -> Checked<bool> {
                    match condition {
                        Some(expr) => this.check_static_condition(expr, span),
                        None => Ok(fallback),
                    }
                };
                let pointer = mode(
                    self,
                    node.pointer_condition,
                    node.flags.contains(jai_ir::ForFlags::POINTER),
                )?;
                let reverse = mode(
                    self,
                    node.reverse_condition,
                    node.flags.contains(jai_ir::ForFlags::REVERSE),
                )?;
                if node.selector.is_some() {
                    return self.for_expansion(
                        id,
                        node,
                        (iteration, iter),
                        (pointer, reverse),
                        span,
                    );
                }
                let site = StmtRef {
                    fragment: self.fragment_id,
                    id,
                };
                let bind = |this: &mut Self, origin, name: jai_ir::Name, ty, binding| {
                    this.bind_local(
                        origin,
                        LocalInfo {
                            name: name.symbol,
                            ty,
                            mutable: binding != IterationBinding::Alias,
                            hidden_at: None,
                            parameter: None,
                            initializer: None,
                        },
                        LocalValue::Runtime(None),
                        name.backticks,
                        span,
                    )
                };
                let value_name = node.value.unwrap_or(jai_ir::Name {
                    symbol: SymId::IT,
                    backticks: 0,
                });
                // A range's value is itself the cursor. Only collections introduce
                // a second binding; a surrounding it_index stays in scope here.
                let (lexical, value_slot, kind) = if let ExprView::Binary {
                    op: Operator::Range,
                    lhs,
                    rhs,
                } = self.fragment.expr(iteration)
                {
                    if pointer {
                        return Err(invalid(
                            span,
                            "a range produces values, not elements to point to",
                        ));
                    }
                    if let Some(index) = node.index {
                        let header = TextRange {
                            start: span.start,
                            end: self.fragment.expr_span(iteration).start,
                        };
                        let at = self
                            .fragment
                            .name_spans(header, index.symbol, Some(index.backticks))
                            .next_back()
                            .unwrap_or(span);
                        return Err(invalid(
                            at,
                            "range loops bind only the value; remove the second name or use a separate counter",
                        ));
                    }
                    let lexical = self.draft.enter_scope(id);
                    let value = bind(
                        self,
                        SlotOrigin::ForValue(site),
                        value_name,
                        ty.default_literal_type(),
                        IterationBinding::Copy,
                    )?;
                    (lexical, value, CheckedForKind::Range { lhs, rhs })
                } else {
                    let (elem, source) = match self.pool().type_view(ty) {
                        TypeView::FixedArray { elem, len } => {
                            (elem, IndexedSource::FixedArray(len))
                        },
                        TypeView::DynArray { elem } | TypeView::Slice { elem } => {
                            (elem, IndexedSource::Slice)
                        },
                        TypeView::String => (TypeId::U8, IndexedSource::String),
                        _ => {
                            return self.for_expansion(
                                id,
                                node,
                                (iteration, iter),
                                (pointer, reverse),
                                span,
                            );
                        },
                    };
                    let (elem, binding) = if pointer {
                        (
                            self.pool().intern_type(TypeView::Pointer { pointee: elem }),
                            IterationBinding::Pointer,
                        )
                    } else {
                        (elem, IterationBinding::element(self.pool(), elem))
                    };
                    let lexical = self.draft.enter_scope(id);
                    let value = bind(self, SlotOrigin::ForValue(site), value_name, elem, binding)?;
                    let index_name = node.index.unwrap_or(jai_ir::Name {
                        symbol: SymId::IT_INDEX,
                        backticks: 0,
                    });
                    let index_slot = bind(
                        self,
                        SlotOrigin::ForIndex(site),
                        index_name,
                        TypeId::S64,
                        IterationBinding::Copy,
                    )?;
                    (lexical, value, CheckedForKind::Indexed {
                        iteration,
                        source,
                        index_slot,
                        binding,
                    })
                };
                self.draft.rows.controls.push((
                    id,
                    CheckedControl::For(CheckedFor {
                        value_slot,
                        kind,
                        reverse,
                    }),
                ));
                let result = self.loop_body(
                    ActiveLoop {
                        statement: id,
                        label: Some(value_name.symbol),
                        kind: match kind {
                            CheckedForKind::Range { .. } => LoopKind::Range,
                            CheckedForKind::Indexed {
                                source: IndexedSource::Slice,
                                ..
                            } => LoopKind::Slice,
                            CheckedForKind::Indexed { .. } => LoopKind::Collection,
                        },
                    },
                    node.body,
                );
                self.draft.leave_scope(lexical);
                result?;
            },
            StmtView::Return { values, backticks } => {
                let (depth, procedure) = self.return_target(backticks, span)?;
                self.require_live_target(depth, ControlTarget::Return, span)?;
                // Keep selected expansion-local returns too. Unlike a syntax
                // walk this omits unselected static arms and unused hooks.
                if depth != 0 || !self.frames.is_empty() {
                    self.draft
                        .rows
                        .controls
                        .push((id, CheckedControl::ExpandReturn(depth)));
                }
                let signature = procedure.map(|input| input.signature).or(self.signature);
                let returns = signature
                    .map(|id| self.pool().proc_sig(id).returns.as_slice())
                    .unwrap_or(&[]);
                let items = self.fragment.list(values);
                let modify = self.kind == BodyKind::Modify && depth == 0;
                // The VM appends the mutable binders after the authored hook results.
                let returns = if modify { &returns[..2] } else { returns };
                let mut checked_call = false;
                if returns.len() != 1
                    && signature.is_some()
                    && items.len() == 1
                    && let Some(expr) = self.fragment.list(values).next()
                {
                    match self.fragment.expr(expr) {
                        ExprView::Call { .. } => {
                            if self.forward_multi_return(id, expr, returns, span)? {
                                return Ok(());
                            }
                            checked_call = true;
                        },
                        ExprView::Ident { .. } if returns.is_empty() => {
                            // A generic fallback can name a local marker. Its
                            // initializer already ran; reading it has no effect.
                            let marker = self.expr(expr, ExpectedType::None)?;
                            if marker.ty == TypeId::VOID
                                && matches!(marker.category, ValueCategory::LocalPlace(_))
                            {
                                self.draft.rows.return_plans.push((id, CheckedReturnPlan {
                                    supplied: Box::new([]),
                                    defaults: Box::new([]),
                                }));
                                return Ok(());
                            }
                        },
                        _ => {},
                    }
                }
                let count = items.len();
                if count > if modify { 2 } else { returns.len() } {
                    let name = procedure
                        .and_then(|p| self.world.proc_name(p.proc))
                        .filter(|&n| n != SymId::EMPTY)
                        .map_or_else(|| "procedure".to_owned(), |name| format!("`{name}`"));
                    let declared = match returns.len() {
                        0 => "no values".to_owned(),
                        1 => "1 value".to_owned(),
                        n => format!("{n} values"),
                    };
                    return Err(invalid(
                        span,
                        format!("{name} returns {declared}, but `return` supplies {count}"),
                    ));
                }
                self.bind_return_operands(
                    id,
                    values,
                    procedure,
                    returns,
                    checked_call,
                    modify,
                    span,
                )?;
            },
            StmtView::Defer { body, backticks } => {
                if backticks == 0 {
                    return self.nested(body);
                }
                let depth = self
                    .escaped_depth(backticks)
                    .ok_or_else(|| invalid(span, "backticked defer has no enclosing scope"))?;
                self.require_live_target(depth, ControlTarget::Scope, span)?;
                let cycle = self.cleanup_cycle(depth);
                self.draft
                    .rows
                    .controls
                    .push((id, CheckedControl::ExpandDefer { depth, cycle }));
                let previous = self.control.cleanup.replace(CallerCleanup {
                    owner: depth,
                    loops: self.control.loops.len(),
                    switch: self.control.switch,
                });
                let result = self.nested(body);
                self.control.cleanup = previous;
                result?;
            },
            StmtView::Break { backticks, label } | StmtView::Continue { backticks, label } => {
                let op = if matches!(self.fragment.stmt(id), StmtView::Break { .. }) {
                    LoopOperation::Break
                } else {
                    LoopOperation::Continue
                };
                let control = self.loop_operation(backticks, label, op, span)?;
                self.draft.rows.loop_control(id, control);
            },
            StmtView::Remove { value, backticks } => {
                // A marked keyword selects a control frame as for break and
                // continue. A marked binding instead follows name hygiene.
                let (depth, label) = match value.map(|expr| self.fragment.expr(expr)) {
                    None => (backticks, None),
                    Some(ExprView::Ident {
                        symbol,
                        backticks: 0,
                    }) => (backticks, Some(symbol)),
                    Some(ExprView::Ident {
                        symbol,
                        backticks: ticks,
                    }) if backticks == 0 => {
                        let depth = self.escaped_depth(ticks).ok_or_else(|| {
                            invalid(span, "backticked remove has no enclosing frame")
                        })?;
                        (depth, Some(self.for_binding_name(symbol)))
                    },
                    _ => return Err(invalid(span, "remove expects a loop binding name")),
                };
                let control = self.loop_operation(depth, label, LoopOperation::Remove, span)?;
                self.draft.rows.loop_control(id, control);
            },
            StmtView::PushContext {
                value,
                body,
                backticks,
                defer_pop,
            } => {
                let depth = if body.is_none() || defer_pop {
                    self.escaped_depth(backticks).ok_or_else(|| {
                        invalid(span, "backticked push_context has no enclosing scope")
                    })?
                } else {
                    0
                };
                self.require_live_target(depth, ControlTarget::Scope, span)?;
                let context = self.world.context_type();
                // Evaluate the source before making the new binding visible.
                let source = if let Some(value) = value {
                    self.check_expected(value, ExpectedType::Concrete(context))?;
                    ContextSource::Explicit(value)
                } else if body.is_none() && !defer_pop {
                    return Err(invalid(span, "push_context requires a block or ,defer_pop"));
                } else if self.ambient_context {
                    ContextSource::Current
                } else {
                    // Even an otherwise context-free export needs the same
                    // typed defaults as an explicit `fresh: #Context;`.
                    if let TypeView::Nominal(nominal) = self.pool().type_view(context) {
                        self.draft.reads.record(FacetKey::AggregateShape(nominal));
                    }
                    ContextSource::Inherit
                };
                let cycle = self.cleanup_cycle(depth);
                self.draft
                    .rows
                    .controls
                    .push((id, CheckedControl::PushContext {
                        source,
                        depth,
                        cycle,
                    }));
                if let Some(body) = body {
                    let mark = self.draft.lexical.len();
                    let result = self.stmt(body);
                    self.draft.leave_scope(mark);
                    result?;
                }
            },
            StmtView::Directive { directive } => {
                match self.fragment.directive(directive).kind {
                    jai_ir::DirectiveKind::Import => self.open_bare_import(directive, span)?,
                    // A standalone arm not enclosed in a statement list.
                    jai_ir::DirectiveKind::Load => self.open_loads(vec![directive])?,
                    _ => {
                        self.directive(directive, Operand::Optional(ResultUse::Prefix(0)))?;
                    },
                }
            },
            StmtView::Using { using } => {
                let using = self.fragment.using(using);
                match using.operand {
                    jai_ir::UsingOperand::Expr(Some(expr)) => {
                        if self.open_module_expr(id, expr, using, span)? {
                            return Ok(());
                        }
                        let val = self.expr(expr, ExpectedType::None)?;
                        if val.ty == TypeId::TYPE
                            && let Some(jai_intern::ConstView::Type(ty)) =
                                val.known().map(|v| self.pool().const_view(v))
                        {
                            self.bind_using_type(ty, span, Some((id, using)))?;
                        } else if val.is_place()
                            && let ExprView::Ident {
                                symbol,
                                backticks: 0,
                            } = self.fragment.expr(expr)
                            && let Some(slot) = self.find_local(symbol)
                        {
                            self.bind_using_place(slot, Some(id), span, Some(using))?;
                        } else if val.category != ValueCategory::TypeField
                            && matches!(self.field_representation(val.ty).1, TypeView::Nominal(_))
                        {
                            self.anonymous_using(id, val, Some(expr), span, Some(using))?;
                        }
                    },
                    jai_ir::UsingOperand::Declaration(decl) => {
                        let slot =
                            if self.fragment.declaration(decl).kind == DeclarationKind::Constant {
                                self.constant_statement(id, decl, span)?
                            } else {
                                self.local_declaration(decl, span, None)?
                            };
                        self.promote_declaration(id, decl, using, span, slot)?;
                    },
                    _ => {},
                }
            },
            StmtView::Case { .. } => {
                return Err(invalid(
                    self.fragment.token_spans(span).next().unwrap_or(span),
                    "`case` outside an `if … == { … }` block",
                ));
            },
            _ => return Err(invalid(span, "unsupported statement")),
        }
        Ok(())
    }

    /// One backtick in a local expansion selects the frame enclosing its
    /// definition, even when called through another expansion. Retain the
    /// physical distance so lowering unwinds each intervening cleanup scope.
    fn return_target(
        &self,
        mut backticks: u8,
        span: TextRange,
    ) -> Checked<(u8, Option<BodyInput<'a>>)> {
        let mut depth = 0u8;
        let mut parent = self.control.parent;
        let mut procedure = self.procedure;
        loop {
            let distance = if backticks != 0 {
                backticks -= 1;
                match parent {
                    LoopParent::Definition { depth, .. } => depth,
                    _ => 1,
                }
            } else {
                // An inserted body has no results. Follow nested loop bodies
                // to the author; ordinary insertions return to the inserter.
                match parent {
                    LoopParent::ForBody { depth, .. } => depth,
                    LoopParent::Insertion => 1,
                    _ => return Ok((depth, procedure)),
                }
            };
            depth = depth
                .checked_add(distance)
                .ok_or_else(|| invalid(span, "return nesting too deep"))?;
            let frame = self
                .ancestor(depth)
                .ok_or_else(|| invalid(span, "backticked return has no enclosing procedure"))?;
            parent = frame.control.parent;
            procedure = frame.procedure;
        }
    }

    fn bind_return_operands(
        &mut self,
        stmt: LocalStmtId,
        values: jai_ir::List<LocalExprId>,
        procedure: Option<BodyInput<'a>>,
        returns: &[TypeId],
        checked_single_call: bool,
        modify: bool,
        span: TextRange,
    ) -> Checked<()> {
        let count = self.fragment.list(values).len();
        let mut supplied = SmallVec::<[(usize, LocalExprId); 4]>::new();
        let mut positions = None;
        let mut used = jai_core::RawBitSet::new();
        let fragment = self.fragment;
        let labeled = |expr| {
            let ExprView::Binary {
                op: Operator::Assign,
                lhs,
                rhs,
            } = fragment.expr(expr)
            else {
                return Ok(None);
            };
            let ExprView::Ident {
                symbol,
                backticks: 0,
            } = fragment.expr(lhs)
            else {
                return Err(invalid(fragment.expr_span(lhs), "expected a result label"));
            };
            Ok(Some((symbol, lhs, rhs)))
        };
        let mut failed = false;
        let mut operands = fragment.list(values).enumerate();
        while let Some((i, expr)) = operands.next() {
            let (position, value) = if let Some((symbol, lhs, rhs)) = labeled(expr)? {
                let names = positions.get_or_insert_with(|| {
                    for p in 0..i {
                        used.insert(p);
                    }
                    procedure
                        .into_iter()
                        .flat_map(|p| p.results.iter().take(returns.len()).enumerate())
                        .filter_map(|(i, r)| r.name.map(|n| (n, i)))
                        .collect::<FxHashMap<_, _>>()
                });
                let Some(&p) = names.get(&symbol) else {
                    let error = invalid(
                        fragment.expr_span(lhs),
                        format!("unknown result label {symbol}"),
                    );
                    // Once labels begin, every later operand must name a
                    // distinct result. Reserve them without checking the RHS.
                    if !modify
                        && operands.all(|(_, expr)| {
                            let Ok(Some((name, ..))) = labeled(expr) else {
                                return false;
                            };
                            names.get(&name).is_some_and(|&index| used.insert(index))
                        })
                        && let Some(note) = diagnostics::member_spelling(
                            symbol,
                            names.iter().filter_map(|(name, &index)| {
                                (!used.contains(index)).then_some(name.as_str())
                            }),
                        )
                    {
                        return Err(error.with_note(note));
                    }
                    return Err(error);
                };
                if modify || !used.insert(p) {
                    return Err(invalid(
                        fragment.expr_span(lhs),
                        format!("invalid or repeated result label {symbol}"),
                    ));
                }
                (p, rhs)
            } else {
                if positions.is_some() {
                    return Err(invalid(span, "positional result follows a labeled result"));
                }
                (i, expr)
            };
            if !checked_single_call {
                let check = |this: &mut Self| {
                    let ty = returns[position];
                    // An authored null returned directly to Code is the literal syntax,
                    // not an absent capture. Existing Code values still pass through.
                    let checked = if ty == TypeId::CODE
                        && matches!(this.fragment.expr(value), ExprView::Literal {
                            kind: jai_ir::LiteralKind::Null,
                            ..
                        }) {
                        this.code_actual(value)
                    } else {
                        // Only the conversion belongs to this result. A failure
                        // inside the expression belongs to its own declaration.
                        let expected = ExpectedType::Concrete(ty);
                        let operand = this.expr(value, expected)?;
                        this.coerce(value, operand, expected)
                    };
                    checked
                        .map_err(|error| {
                            if let Some(def) =
                                procedure.and_then(|p| this.world.procedure_declaration(p.proc))
                                && let Some((file, _)) = this.world.declaration_location(def)
                                && let Some(result) = this
                                    .world
                                    .procedure_source(def)
                                    .and_then(|(_, _, p)| p.returns.get(position))
                            {
                                error.with_note(jai_core::DiagNote::note(
                                    Some((file, result.span)),
                                    "result type declared here",
                                ))
                            } else {
                                error
                            }
                        })
                        .map(|_| ())
                };
                // Result slots have independent expected types. Discard a failed
                // operand before checking its siblings, then unwind the return
                // as a whole rather than publishing a partial plan.
                if count > 1 && self.recovery.is_some() {
                    if let Err(error) = self.transaction(check) {
                        self.recover_error(RecoverySite::ReturnValue(value), error)?;
                        failed = true;
                    }
                } else {
                    check(self)?;
                }
            }
            supplied.push((position, value));
        }
        if failed {
            return Err(CheckError::Poisoned);
        }
        if !modify && (positions.is_some() || count < returns.len()) {
            let mut defaults = Vec::new();
            for (i, &ty) in returns.iter().enumerate() {
                if (positions.is_none() && i < count) || used.contains(i) {
                    continue;
                }
                let result = procedure.and_then(|input| input.results.get(i));
                if let Some((owner, source)) = procedure.zip(result.and_then(|r| r.default)) {
                    defaults.push(self.check_result_default(owner, source, i, ty, span)?);
                } else if result.is_none_or(|r| r.name.is_none()) {
                    return Err(invalid(
                        span,
                        format!("return omits result {}, which has no default", i + 1),
                    ));
                }
            }
            self.draft.rows.return_plans.push((stmt, CheckedReturnPlan {
                supplied: supplied.into_vec().into_boxed_slice(),
                defaults: defaults.into_boxed_slice(),
            }));
        }
        Ok(())
    }

    fn check_result_default(
        &mut self,
        owner: BodyInput<'a>,
        source: NodeRef,
        position: usize,
        ty: TypeId,
        span: TextRange,
    ) -> Checked<CheckedResultDefault> {
        let fragment = self
            .world
            .signature_fragment(source.fragment)
            .ok_or_else(|| invalid(span, "return default signature source is unavailable"))?;
        let expr = LocalExprId::from_u32(source.index);
        let mut draft = BodyDraft::default();
        draft.seed_parameters(
            self.world,
            owner.scope,
            owner.signature,
            owner.params,
            self.world.variadic_param(owner.proc),
        );
        for (index, target) in draft.outer_targets.iter_mut().enumerate() {
            *target = Some(OuterLocal {
                depth: 1,
                slot: LocalSlotId::from_u32(index as u32),
            });
        }
        let mut checker = BodyChecker::new(
            self.world,
            fragment,
            source.fragment,
            owner.scope,
            self.consumer,
            &mut draft,
        );
        checker.ambient_context = self.ambient_context;
        checker.demand = self.demand;
        if self.evaluation.is_static() {
            checker.evaluation = self.evaluation;
        }
        checker.signature = Some(owner.signature);
        let result = checker
            .bind_procedure_names(owner.params)
            .and_then(|()| checker.check_expected(expr, ExpectedType::Concrete(ty)));
        self.draft.bypasses.extend(checker.take_bypasses());
        result?;
        self.draft
            .rows
            .warnings
            .append(&mut checker.draft.rows.warnings);
        let body = checker.draft.finish(
            BodyInput {
                fragment,
                fragment_id: source.fragment,
                ..owner
            },
            BodyResult::Ordinary,
        );
        self.draft.reads.extend(&body.demanded_deps);
        Ok(CheckedResultDefault {
            position,
            ty,
            expr,
            body: Box::new(body),
        })
    }

    fn bind_procedure_names(&mut self, params: &[ParameterHeader]) -> Checked<()> {
        if self.draft.procedure_names_bound {
            return Ok(());
        }
        self.transaction(|this| {
            let signature = this
                .pool()
                .proc_sig(this.signature.expect("procedure signature"));
            for (index, _) in params.iter().enumerate().filter(|(_, param)| param.using) {
                let slot = LocalSlotId::from_u32(signature.formal_index(index) as u32);
                this.bind_using_place(slot, None, this.fragment.span(), None)?;
            }
            // Deferred bodies own fresh expression IDs; binding the surrounding
            // insertion did not materialize these occurrences.
            this.bind_grafts()
        })?;
        self.draft.procedure_names_bound = true;
        Ok(())
    }

    fn local_import(
        &mut self,
        id: jai_ir::LocalDirectiveId,
        layer: Option<LocalImportLayer>,
        span: TextRange,
    ) -> Checked<LocalImportBinding> {
        let site = jai_ir::DirectiveRef {
            fragment: self.fragment_id,
            id,
        };
        let request = match layer {
            Some(layer) => LocalImport::Bare { site, layer },
            None => LocalImport::Named(site),
        };
        let fact = self.world.local_import(request);
        if matches!(fact, Err(WaitTarget::LocalImport(_)))
            && let jai_ir::DirectivePayload::Module(module) = &self.fragment.directive(id).payload
            && module
                .argument_groups
                .iter()
                .any(|group| !group.arguments.is_empty())
        {
            // Actuals are detached constant expressions. Snapshot the lexical
            // environment before opening the import's own view.
            self.capture_bindings(None, None, ReceiverPolicy::All);
        }
        self.fact(span, fact)?
            .ok_or_else(|| invalid(span, "local import site was not admitted"))
    }

    fn import_layer(&self) -> LocalImportLayer {
        let parent = self.lexical_scope();
        let names = self.draft.names();
        if names.own_imports().is_some() {
            LocalImportLayer::Extend(parent)
        } else {
            names.splice().unwrap_or(LocalImportLayer::Child(parent))
        }
    }

    fn enter_import(&mut self, scope: ScopeId) {
        self.draft.enter_import(scope);
    }

    fn open_bare_import(
        &mut self,
        directive: jai_ir::LocalDirectiveId,
        span: TextRange,
    ) -> Checked<()> {
        let scope = self
            .local_import(directive, Some(self.import_layer()), span)?
            .scope
            .ok_or_else(|| invalid(span, "bare local import has no admitted scope"))?;
        self.enter_import(scope);
        Ok(())
    }

    fn open_module_expr(
        &mut self,
        id: LocalStmtId,
        expr: LocalExprId,
        using: &jai_ir::Using,
        span: TextRange,
    ) -> Checked<bool> {
        if let ExprView::Ident { symbol, backticks } = self.fragment.expr(expr)
            && let Some(module) = self.module_using_target(expr, symbol, backticks, span)?
        {
            self.bind_using_module(id, symbol, module, using, span)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn module_using_target(
        &mut self,
        expr: LocalExprId,
        symbol: SymId,
        backticks: u8,
        span: TextRange,
    ) -> Checked<Option<ModuleInstanceId>> {
        match self.local_qualifier(symbol, backticks, Some(expr), span)? {
            inline::LocalQualifier::Module(module) => return Ok(Some(module)),
            inline::LocalQualifier::Missing => {},
            _ => return Ok(None),
        }
        if !self.draft.type_params.contains_key(&symbol)
            && symbol != SymId::CONTEXT
            && self.builtin_type(symbol).is_none()
            && let LookupAnswer::Single(hit) = self.lookup_symbol(
                symbol,
                backticks,
                self.fragment
                    .node_context(jai_ir::LocalNode::Expression(expr)),
                LookupKind::Single,
                span,
            )?
            && let Header::Module(module) = *self.header_for(hit.def, span)?
        {
            return Ok(Some(module));
        }
        Ok(None)
    }

    fn bind_using_module(
        &mut self,
        id: LocalStmtId,
        symbol: SymId,
        module: ModuleInstanceId,
        using: &jai_ir::Using,
        span: TextRange,
    ) -> Checked<()> {
        let (filter, filter_constant) = self.using_filter(using, |check, name, at| {
            if matches!(
                check.module_lookup::<true>(module, name, LookupKind::Exists, at)?,
                LookupAnswer::NotFound
            ) {
                return Err(invalid(at, format!("{symbol} does not export {name}")));
            }
            Ok(())
        })?;
        self.bind_using_namespace(
            Some(id),
            LocalNamespace::Module(module),
            filter,
            filter_constant,
            span,
        )
    }

    fn bind_using_namespace(
        &mut self,
        id: Option<LocalStmtId>,
        target: LocalNamespace,
        filter: UsingFilter,
        filter_constant: Option<ConstId>,
        span: TextRange,
    ) -> Checked<()> {
        // A bare inserted `using` resolves its operand against the donor but
        // extends the receiver's view, never the donor's captured imports.
        let layer = match self.fragment.root() {
            FragmentRoot::Statement(root) if Some(root) == id => {
                self.draft.splice.unwrap_or_else(|| self.import_layer())
            },
            _ => self.import_layer(),
        };
        let request = LocalNamespaceUsing {
            site: id.map(|id| StmtRef {
                fragment: self.fragment_id,
                id,
            }),
            target,
            filter_constant,
            layer,
        };
        let view = self.world.local_namespace_scope(request);
        if matches!(view, Err(WaitTarget::LocalNamespaceUsing(_))) {
            self.draft.local_admission = Some(LocalAdmission {
                view: Some(LocalView::Namespace(Box::new(filter))),
                ..LocalAdmission::default()
            });
        }
        let scope = self
            .fact(span, view)?
            .ok_or_else(|| invalid(span, "local namespace view was not admitted"))?;
        self.enter_import(scope);
        Ok(())
    }

    fn promote_declaration(
        &mut self,
        id: LocalStmtId,
        decl: jai_ir::LocalDeclId,
        using: &jai_ir::Using,
        span: TextRange,
        slot: Option<LocalSlotId>,
    ) -> Checked<()> {
        let [jai_ir::DeclTarget::Bind { name, .. }] =
            self.fragment.declaration(decl).targets.as_slice()
        else {
            return Err(invalid(span, "using needs a single binding"));
        };
        // An imported module always has a slot, even if `_` discards its name.
        // Forward constants already checked earlier have only their binding here.
        if let Some(slot) = slot.or_else(|| self.find_local(name.symbol)) {
            let info = self.draft.locals[slot.index()];
            let value = self.draft.local_values[slot.index()];
            if let LocalValue::Module(module) = value {
                return self.bind_using_module(id, name.symbol, module, using, span);
            } else if info.mutable {
                self.bind_using_place(slot, Some(id), span, Some(using))?;
            } else if let Some(jai_intern::ConstView::Type(ty)) =
                value.constant().map(|v| self.pool().const_view(v))
            {
                self.bind_using_type(ty, span, Some((id, using)))?;
            }
        } else if let Some(alias) = self.local(name.symbol, 0, None, span)?.ty() {
            self.bind_using_type(alias.ty, span, Some((id, using)))?;
        }
        Ok(())
    }

    // A computed target needs one identity, even when its fields are used
    // in a child frame. Keep the expression in the frame that evaluates it.
    fn anonymous_using(
        &mut self,
        id: LocalStmtId,
        receiver: Val,
        initializer: Option<LocalExprId>,
        span: TextRange,
        using: Option<&jai_ir::Using>,
    ) -> Checked<()> {
        let slot = self.draft.add_slot(LocalInfo {
            name: SymId::EMPTY,
            ty: receiver.ty,
            mutable: receiver.category != ValueCategory::IteratorPlace,
            hidden_at: None,
            parameter: None,
            initializer,
        });
        self.bind_using_place(slot, Some(id), span, using)?;
        self.draft.rows.anonymous_locals.push((id, slot));
        Ok(())
    }

    // Called after the shape is published. Builtin-only shapes have no
    // authored namespace. Bind declarations, not the values of their headers.
    fn bind_using_statics(
        &mut self,
        shape: &AggregateShape,
        permits: impl Fn(SymId) -> bool,
    ) -> Option<&'a Scope> {
        let scope = self
            .world
            .scope(self.world.aggregate_scope(shape.nominal).ok()?);
        for (name, def) in scope.direct_declarations() {
            if permits(name) && self.world.is_aggregate_static(def) {
                self.draft
                    .bind_promoted(name, LocalName::UsingStatic(def), &self.frames);
            }
        }
        Some(scope)
    }

    fn bind_using_place(
        &mut self,
        base: LocalSlotId,
        statement: Option<LocalStmtId>,
        span: TextRange,
        using: Option<&jai_ir::Using>,
    ) -> Checked<()> {
        // Both the body and a checked default prefix seed baked Type slots.
        // A runtime Type has no static namespace, even with a known initializer.
        if statement.is_none()
            && let Some(alias) = self.draft.baked_type(base, self.pool())
        {
            return self.bind_using_type(alias.ty, span, None);
        }
        let ty = self.draft.locals[base.index()].ty;
        self.bind_using_receiver(ty, Some((base, statement)), span, using)
    }

    // A projected receiver follows the same dereferences, promotion edges and
    // filters as a place, but only the source cursor can publish field paths.
    fn bind_using_receiver(
        &mut self,
        ty: TypeId,
        place: Option<(LocalSlotId, Option<LocalStmtId>)>,
        span: TextRange,
        using: Option<&jai_ir::Using>,
    ) -> Checked<()> {
        let filter = using
            .map(|u| self.field_filter(ty, u))
            .transpose()?
            .unwrap_or_default();
        let mut pending: SmallVec<[_; 4]> = smallvec::smallvec![(
            ty,
            place.and_then(|(base, _)| self.draft.local_values[base.index()].constant()),
            SmallVec::new(),
            SmallVec::<[(&AggregateShape, Option<&Scope>, &UsingFilter); 4]>::new()
        )];
        let mut fields =
            FxHashMap::<SymId, (SmallVec<[PlaceStep; 3]>, &Field, Option<ConstId>)>::default();
        while let Some((ty, mut receiver, mut path, ancestors)) = pending.pop() {
            let (_, repr, deref) = self.field_representation(ty);
            if deref {
                path.push(PlaceStep::Dereference);
                receiver = None;
            }
            if let TypeView::Nominal(nominal) = repr {
                if ancestors.iter().any(|(shape, ..)| shape.nominal == nominal) {
                    continue;
                }
                let shape = self.aggregate(nominal, span)?;
                let visible = |name| {
                    filter.permits(name)
                        && ancestors.iter().all(|(owner, scope, through)| {
                            through.permits(name)
                                && owner.fields.named(name).is_none()
                                && !scope.is_some_and(|s| s.binds_locally(name))
                        })
                };
                let scope = self.bind_using_statics(shape, visible);
                // Check for overlapping storage once per receiver, not once
                // for every field reached through this promotion prefix.
                let values =
                    expr::ConstantFields::new(shape, receiver.map(|v| self.pool().const_view(v)));
                for view in &shape.promotions {
                    let mut through = ancestors.clone();
                    through.push((shape, scope, &view.filter));
                    let mut child = path.clone();
                    child.extend(view.path.iter().copied().map(PlaceStep::Field));
                    let value = match receiver {
                        None => None,
                        Some(_) => values.project(self, &view.path, span)?,
                    };
                    pending.push((view.ty, value, child, through));
                }
                if place.is_none() {
                    continue;
                }
                for (ordinal, field) in shape.fields.iter().enumerate() {
                    // A direct field shadows descendants of its own promotion
                    // edge, not another edge sharing the same storage prefix.
                    if field.embedded().is_none()
                        && field.name != SymId::EMPTY
                        && visible(field.name)
                    {
                        let mut path = path.clone();
                        path.push(PlaceStep::Field(ordinal as u32));
                        use std::collections::hash_map::Entry;
                        match fields.entry(field.name) {
                            Entry::Vacant(entry) => {
                                let value =
                                    values.field(self, ordinal).map(|v| self.projected_value(v));
                                entry.insert((path, field, value));
                            },
                            Entry::Occupied(entry) => {
                                if path != entry.get().0 {
                                    return Err(invalid(
                                        span,
                                        format!("ambiguous promoted field `{}`", field.name),
                                    ));
                                }
                            },
                        }
                    }
                }
            }
        }
        let Some((base, statement)) = place else {
            return Ok(());
        };
        let site = statement.map(|id| StmtRef {
            fragment: self.fragment_id,
            id,
        });
        // A selected constant is not an alias for the incoming operand.
        // Keep the receiver and path for ambiguity checks: two distinct
        // receivers can promote the same field with equal values.
        for (name, (path, field, value)) in fields {
            self.draft.bind_promoted(
                name,
                LocalName::UsingPlace {
                    site,
                    base,
                    path,
                    ty: field.ty,
                    interface: field.interface(),
                    value,
                },
                &self.frames,
            );
        }
        Ok(())
    }

    fn bind_using_type(
        &mut self,
        ty: TypeId,
        span: TextRange,
        statement: Option<(LocalStmtId, &jai_ir::Using)>,
    ) -> Checked<()> {
        if let TypeView::Nominal(nominal) = self.pool().type_view(ty) {
            let shape = self.aggregate(nominal, span)?;
            // Open procedure families and module views through lookup. Keep
            // direct constants as bindings for projection into detached code.
            let mut imports = FxHashSet::default();
            if let Ok(scope) = self.world.aggregate_scope(nominal) {
                let scope = self.world.scope(scope);
                for (name, def) in scope.direct_declarations() {
                    if self.world.is_procedure(def) {
                        imports.insert(name);
                    }
                }
                for selected in scope.module_selections(self.world) {
                    imports.extend(self.fact(span, selected)?.iter().copied());
                }
            }
            let (filter, constant) = if let Some((_, using)) = statement {
                if matches!(shape.kind, AggregateKind::Struct | AggregateKind::Union)
                    && let Ok(scope) = self.world.aggregate_scope(nominal)
                {
                    self.using_filter(using, |check, name, at| {
                        if matches!(
                            check.namespace_lookup(
                                scope,
                                name,
                                LookupKind::Exists,
                                at,
                                crate::scope::Search::AggregateStatics
                            )?,
                            LookupAnswer::NotFound
                        ) {
                            return Err(invalid(
                                at,
                                format!("unknown static member in only filter: {name}"),
                            ));
                        }
                        Ok(())
                    })?
                } else {
                    self.member_filter(ty, using, |name| imports.contains(&name))?
                }
            } else {
                (UsingFilter::All, None)
            };
            imports.retain(|&name| filter.permits(name));
            if !imports.is_empty() {
                self.bind_using_namespace(
                    statement.map(|(id, _)| id),
                    LocalNamespace::Aggregate(nominal),
                    UsingFilter::Only(imports),
                    constant,
                    span,
                )?;
            }
            self.bind_using_statics(shape, |name| filter.permits(name));
            if matches!(shape.kind, AggregateKind::Enum | AggregateKind::EnumFlags) {
                for variant in &shape.variants {
                    if let Some(name) = variant.name
                        && filter.permits(name)
                    {
                        self.draft.bind_promoted(
                            name,
                            LocalName::Const(shape.ty, variant.value, None),
                            &self.frames,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Also collect lengths in nested callbacks and ordinary expressions
    /// producing types. Reflection observes the resolved signature, which
    /// need not resemble its syntax (e.g. projections and inferred defaults).
    pub(crate) fn template_signature<T>(
        &mut self,
        owner: SignatureOwner,
        check: impl FnOnce(&mut Self) -> Checked<T>,
    ) -> Checked<(T, SignatureExtents)> {
        let outer = self.signature_extents.replace(SignatureExtents::default());
        let result = self.in_signature(owner, check);
        let sources = std::mem::replace(&mut self.signature_extents, outer).expect("signature");
        Ok((result?, sources))
    }

    pub(crate) fn in_signature<T>(
        &mut self,
        owner: SignatureOwner,
        check: impl FnOnce(&mut Self) -> Checked<T>,
    ) -> Checked<T> {
        let mark = self.draft.lexical.len();
        let previous = self.signature_owner.replace(owner);
        let result = check(self);
        self.signature_owner = previous;
        self.draft.unwind_scope(mark, |_, _| {});
        result
    }

    /// Infer `b := f(a)` against the same preceding fixed parameters as the
    /// eventual default body. This probe contributes no executable rows or
    /// bindings to an enclosing body (notably for anonymous procedures).
    pub(crate) fn inferred_parameter_type(
        &mut self,
        expr: LocalExprId,
        prefix: impl Iterator<Item = (SymId, TypeId, bool, Option<ParameterInterface>)>,
    ) -> Checked<TypeId> {
        if matches!(self.fragment.expr(expr), ExprView::Literal { .. }) {
            return self.inferred_default_type(expr);
        }
        let mark = self.draft.checkpoint();
        let result = self
            .seed_default_prefix(expr, prefix.map(|p| (p, None)))
            .and_then(|()| self.inferred_default_type(expr));
        self.draft.rollback(mark);
        result
    }

    fn seed_default_prefix(
        &mut self,
        expr: LocalExprId,
        prefix: impl Iterator<
            Item = (
                (SymId, TypeId, bool, Option<ParameterInterface>),
                Option<ConstId>,
            ),
        >,
    ) -> Checked<()> {
        let mut promoted = SmallVec::<[_; 2]>::new();
        for ((name, ty, using, interface), constant) in prefix {
            let slot = self.draft.add_local(LocalInfo {
                name,
                ty,
                mutable: constant.is_none(),
                hidden_at: None,
                parameter: None,
                initializer: None,
            });
            let interface =
                interface.map(|source| source.bind(self.world, self.lexical_scope(), ty));
            let local = LocalValue::Runtime(interface);
            self.draft.local_values[slot.index()] =
                constant.map_or(local, |id| local.with_constant(id));
            if using {
                promoted.push(slot);
            }
        }
        let span = self.fragment.expr_span(expr);
        promoted
            .into_iter()
            .try_for_each(|slot| self.bind_using_place(slot, None, span, None))
    }

    pub(crate) fn seed_signature_parameters(&mut self, params: &[ParameterHeader], ty: TypeId) {
        let owner = self.signature_owner.expect("parameter list");
        let template = owner == SignatureOwner::Aggregate;
        let receiver = match self.pool().type_view(ty) {
            TypeView::Pointer { pointee } => pointee,
            _ => ty,
        };
        let namespace = matches!(
            self.pool().type_view(receiver),
            TypeView::PolyApplication { .. }
                | TypeView::TemplateBinder { .. }
                | TypeView::TemplateMember { .. }
                | TypeView::MemberType { .. }
                | TypeView::PolymorphicVar(_)
                | TypeView::Nominal(_)
        );
        for param in params {
            if param.name == SymId::EMPTY
                || (ty == TypeId::TYPE && (template || param.binder != ParameterBinder::Runtime))
            {
                continue;
            }
            let value = if !template && param.binder != ParameterBinder::TypeParameter {
                SignatureValue::Runtime(ty)
            } else if owner == SignatureOwner::Callback {
                SignatureValue::Callback
            } else {
                SignatureValue::Constant(ty)
            };
            let binding = LocalName::SignatureParameter {
                value,
                receiver: namespace.then_some(receiver),
            };
            self.draft.bind_name(param.name, binding);
        }
    }

    pub(crate) fn seed_signature_pack(&mut self, name: SymId, element: Option<TypeId>) {
        if !matches!(name, SymId::EMPTY | SymId::UNDERSCORE) {
            self.draft.bind_name(name, LocalName::SignatureParameter {
                value: SignatureValue::Pack(element),
                receiver: None,
            });
        }
    }

    pub(crate) fn seed_type_parameter(&mut self, symbol: SymId, ty: TypeId) {
        self.draft.type_params.insert(symbol, ty);
    }

    pub(crate) fn seed_field_type(&mut self, symbol: SymId, ty: TypeId) {
        self.draft.aggregate_field_types.insert(symbol, ty);
    }

    fn capture_local_admission(&mut self, name: Option<SymId>) -> &mut LocalAdmission {
        self.capture_bindings(name, None, ReceiverPolicy::None)
    }

    fn capture_bindings(
        &mut self,
        name: Option<SymId>,
        procedure: Option<LocalProcSite>,
        receivers: ReceiverPolicy,
    ) -> &mut LocalAdmission {
        // A call from inside an initializer sees a Restore in the transaction.
        // An indexed procedure is defined outside that transaction, even if it
        // has no import prefix and belongs to a transparent selection.
        let current = if let Some((depth, _)) = procedure.and_then(|site| site.forward) {
            self.draft.declaration_names(depth)
        } else {
            self.draft.names()
        };
        let mut parent = self.scope;
        let mut levels = Vec::new();
        let mut continuation = false;
        // Expansion scopes already continue through the definition projection.
        let borrow = self.lexical_parent.is_some()
            && !matches!(self.control.parent, LoopParent::Definition { .. });
        let parents = self
            .lexical_parents()
            .take_while(|_| borrow)
            .map(|(depth, draft)| {
                (
                    depth,
                    self.frames[self.frames.len() - usize::from(depth)].fragment,
                    draft,
                )
            });
        for (depth, fragment, names) in
            std::iter::once((0, self.fragment_id, current)).chain(parents)
        {
            let mut durable = names.draft.durable_blocks().peekable();
            let mut next = Some(names);
            let mut shared = depth == 0;
            let mut sources = names.draft.proc_indexes().rev().peekable();
            // Forward calls can start inside a deeper block than the definition.
            if depth == 0
                && let Some((at, _)) = procedure.and_then(|site| site.forward)
            {
                // The declaration also skips the caller’s deeper committed histories.
                while durable.peek().is_some_and(|(index, _)| *index > at) {
                    durable.next();
                }
                while sources.peek().is_some_and(|(index, _)| *index > at) {
                    sources.next();
                }
            }
            let mut previous_block = None;
            while let Some(scope) = next {
                next = scope.enclosing().map(|(_, enclosing)| enclosing);
                let block = scope.block();
                let imports = scope.own_imports();
                // A text splice may start at its caller's import snapshot.
                // Reproject the view only once, at its original level.
                if imports == Some(parent) {
                    parent = self.world.scope(parent).parent.expect("local view parent");
                }
                if continuation {
                    let receiver: &mut LocalLevel = levels.last_mut().expect("splice root");
                    receiver.imports = receiver.imports.or(imports);
                } else {
                    let table = shared && (block.is_none() || previous_block != block);
                    levels.push(LocalLevel {
                        siblings: (table
                            && (procedure.is_some()
                                || sources
                                    .peek()
                                    .is_some_and(|(_, source)| source.block == block)))
                        .then_some((fragment, self.scope, block)),
                        imports,
                        receivers,
                        ..LocalLevel::default()
                    });
                }
                let level = levels.last_mut().expect("capture level");
                // Each physical draft owns its own procedure index. A text splice
                // continues the receiver's level, not its declaration table.
                while let Some((_, source)) = sources.next_if(|(_, source)| source.block == block) {
                    level.sources.push(Arc::clone(source));
                }
                // The only draft returned to the coordinator is the outermost
                // one. Inline continuations must relinquish slots right here.
                let persistent = if usize::from(depth) == self.frames.len() {
                    durable.next_if(|(_, b)| b.start == scope.start)
                } else {
                    None
                };
                self.capture_level(level, scope, depth, fragment, persistent);
                continuation = scope.splice().is_some();
                // The first unnamed scope is the fragment root; enclosing
                // quoted levels do not share its procedure table.
                shared &= block.is_some();
                previous_block = block;
            }
        }
        self.draft.local_admission.insert(LocalAdmission {
            parent: Some(parent),
            levels,
            enclosing_loop: procedure
                .map_or_else(|| self.control.enclosing_loop(), |site| site.enclosing_loop),
            name,
            ..LocalAdmission::default()
        })
    }

    /// The binding owns nominal identity, not the underlying type expression.
    /// A plain alias must not reissue the variant it names.
    pub(crate) fn declared_type(
        &self,
        decl: jai_ir::LocalDeclId,
        name: SymId,
        syntax: jai_ir::LocalTypeId,
        underlying: TypeAnnotation,
        span: TextRange,
    ) -> Checked<TypeAnnotation> {
        let jai_ir::TypeExprView::TypeDirective { modifiers, .. } = self.fragment.ty(syntax) else {
            return Ok(underlying);
        };
        let mut flags = jai_intern::VariantFlags::empty();
        for modifier in self.fragment.list(modifiers) {
            flags |= match modifier.as_str() {
                "distinct" => jai_intern::VariantFlags::DISTINCT,
                "isa" => jai_intern::VariantFlags::ISA,
                _ => return Err(invalid(span, "unsupported #type modifier")),
            };
        }
        if flags.is_empty() {
            return Ok(underlying);
        }
        let request = crate::LocalVariant {
            site: LocalProcRef {
                fragment: self.fragment_id,
                decl,
                owner_scope: self.lexical_scope(),
            },
            name,
            underlying: underlying.ty,
            flags,
        };
        self.fact(span, self.world.local_variant(request))?
            .map(Into::into)
            .ok_or_else(|| invalid(span, "type variant was not admitted"))
    }

    /// Resolve a shared alias source once, before publishing any destination.
    fn local_input(
        &mut self,
        expr: LocalExprId,
        kind: DeclarationKind,
        targets: &[jai_ir::DeclTarget],
        span: TextRange,
    ) -> Checked<LocalInput> {
        match self.fragment.expr(expr) {
            ExprView::TypeValue { ty } if kind == DeclarationKind::Constant => {
                Ok(LocalInput::Type(ty, self.annotation(ty)?))
            },
            ExprView::Directive { directive }
                if self.fragment.directive(directive).kind == jai_ir::DirectiveKind::Import =>
            {
                if kind != DeclarationKind::Constant
                    || !targets
                        .iter()
                        .all(|target| matches!(target, jai_ir::DeclTarget::Bind { ty: None, .. }))
                {
                    return Err(invalid(
                        span,
                        "a module alias requires an unannotated constant declaration (`::`)",
                    ));
                }
                Ok(LocalInput::Module(
                    self.local_import(directive, None, span)?.module,
                ))
            },
            _ => Ok(LocalInput::Value(expr)),
        }
    }

    /// Return the slot of a single module alias for immediate `using`.
    /// Module slots are lexical only and stay out of runtime declaration rows.
    fn local_declaration(
        &mut self,
        id: jai_ir::LocalDeclId,
        span: TextRange,
        position: Option<ScopeId>,
    ) -> Checked<Option<LocalSlotId>> {
        use jai_ir::DeclTarget;
        let decl = self.fragment.declaration(id);
        if decl.kind == DeclarationKind::Constant
            && let Initializer::Aggregate(aggregate) = decl.initializer
            && let [DeclTarget::Bind { name, .. }] = decl.targets.as_ref()
        {
            if name.backticks != 0 {
                return Err(invalid(
                    span,
                    "local aggregate types cannot escape an expansion",
                ));
            }
            let ty = self.aggregate_type(aggregate, span, Some((id, name.symbol, position)))?;
            self.draft
                .bind_name(name.symbol, LocalName::Type(ty.into()));
            return Ok(None);
        }
        if decl.kind == DeclarationKind::Constant
            && matches!(decl.initializer, Initializer::Procedure(_))
            && let [DeclTarget::Bind { name, .. }] = decl.targets.as_ref()
        {
            let export = if name.backticks == 0 {
                None
            } else {
                if self.expansion_span(decl).is_none() {
                    return Err(invalid(
                        span,
                        "only `#expand` procedure declarations can escape an expansion; \
                         for a callback, declare the procedure locally and export its value",
                    ));
                }
                Some(self.export_depth(name.backticks, span)?)
            };
            let def = self.admit_procedure_at(
                LocalProcSite {
                    decl: id,
                    block: self.draft.names().block(),
                    forward: None,
                    enclosing_loop: self.control.enclosing_loop(),
                },
                span,
                position,
            )?;
            if let Some(depth) = export {
                // Forward admission alone must not publish the caller's name.
                let name = self.for_binding_name(name.symbol);
                self.draft.pending_exports.procedure(depth, name, def);
            }
            self.draft
                .bind_name(name.symbol, LocalName::Procedure(def, ProcOrigin::Indexed));
            return Ok(None);
        }
        let items: SmallVec<[_; 4]> = match decl.initializer {
            Initializer::Values(list) => self.fragment.list(list).collect(),
            Initializer::Absent => SmallVec::new(),
            _ => return Err(invalid(span, "unsupported local initializer")),
        };
        if items.len() > decl.targets.len() {
            return Err(invalid(span, "too many declaration values"));
        }
        if items.len() > 1 && items.len() < decl.targets.len() {
            return Err(invalid(
                span,
                "parallel declaration must have one value per target",
            ));
        }

        let shared = match items.as_slice() {
            [expr] => Some(self.local_input(*expr, decl.kind, &decl.targets, span)?),
            _ => None,
        };
        // Only ordinary values participate in broadcast and destructuring.
        // `---` applies to each destination without evaluating a scalar.
        if decl.targets.len() > 1
            && match shared {
                Some(LocalInput::Value(expr)) => {
                    !matches!(self.fragment.expr(expr), ExprView::Uninitialized)
                },
                Some(_) => false,
                None => decl
                    .targets
                    .iter()
                    .any(|target| matches!(target, DeclTarget::AssignPlace(_))),
            }
        {
            self.multi_declaration(id, decl, &items, span)?;
            return Ok(None);
        }

        enum Pending {
            Type(SymId, TypeAnnotation),
            Overloads(SymId, Arc<[LookupHit]>),
            Local(LocalInfo, LocalValue, u8),
        }
        let mut pending = SmallVec::<[Pending; 4]>::new();
        for (i, &target) in decl.targets.iter().enumerate() {
            let DeclTarget::Bind { name, ty } = target else {
                return Err(invalid(span, "invalid declaration target"));
            };
            let input = match shared {
                Some(init) => Some(init),
                None => items
                    .get(i)
                    .map(|&expr| self.local_input(expr, decl.kind, &[target], span))
                    .transpose()?,
            };
            let init = match input {
                Some(LocalInput::Type(syntax, underlying)) => {
                    if let Some(annotation) = ty
                        && self.annotation(annotation)?.ty != TypeId::TYPE
                    {
                        return Err(invalid(span, "a type alias requires a Type annotation"));
                    }
                    if name.backticks != 0 {
                        return Err(invalid(
                            span,
                            "local type aliases cannot escape an expansion",
                        ));
                    }
                    // As at file scope, #type,distinct and #type,isa are
                    // declarations keyed by name, not anonymous type literals.
                    let alias = self.declared_type(id, name.symbol, syntax, underlying, span)?;
                    pending.push(Pending::Type(name.symbol, alias));
                    continue;
                },
                Some(LocalInput::Module(module)) => {
                    let info = LocalInfo {
                        name: name.symbol,
                        ty: TypeId::ERROR,
                        mutable: false,
                        hidden_at: None,
                        parameter: None,
                        initializer: None,
                    };
                    pending.push(Pending::Local(
                        info,
                        LocalValue::Module(module),
                        name.backticks,
                    ));
                    continue;
                },
                Some(LocalInput::Value(expr)) => Some(expr),
                None => None,
            };
            let annotation = ty.map(|id| self.annotation(id)).transpose()?;
            let ty = annotation.map(|a| a.ty);
            // Bare untyped aliases retain the visible family. If lookup
            // selected a single procedure, finish that operand normally
            // without repeating the search in the identifier reader.
            let value = if decl.kind == DeclarationKind::Constant
                && decl.targets.len() == 1
                && name.backticks == 0
                && ty.is_none()
                && let Some(expr) = init
                && let ExprView::Ident {
                    symbol,
                    backticks: 0,
                } = self.fragment.expr(expr)
                && self.alias_name(symbol)
            {
                let at = self.fragment.expr_span(expr);
                let lookup =
                    self.procedure_candidates(symbol, 0, expr, LookupKind::OverloadSet, at)?;
                if let LookupAnswer::Single(hit) = lookup
                    && self.world.is_procedure(hit.def)
                {
                    let value = self.expression_def(expr, hit.def, ExpectedType::None, at)?;
                    Some(self.finish_operand(
                        expr,
                        Operand::Alias(ExpectedType::None),
                        value,
                        at,
                    )?)
                } else if let Some(Header::Overloads(hits)) = self.alias_header(lookup, at)? {
                    pending.push(Pending::Overloads(name.symbol, hits));
                    continue;
                } else {
                    Some(self.declaration_initializer(expr, decl.kind, ty)?)
                }
            } else {
                init.map(|id| self.declaration_initializer(id, decl.kind, ty))
                    .transpose()?
            };
            let mutable = decl.kind != DeclarationKind::Constant;
            let ty = ty
                .or_else(|| {
                    value.map(|v| {
                        if mutable {
                            v.ty.default_literal_type()
                        } else {
                            v.ty
                        }
                    })
                })
                .ok_or_else(|| invalid(span, "declaration needs a type or an initializer"))?;
            if init.is_none() {
                self.check_implicit_default(ty, span)?;
            }
            pending.push(Pending::Local(
                LocalInfo {
                    name: name.symbol,
                    ty,
                    mutable,
                    hidden_at: None,
                    parameter: None,
                    initializer: init,
                },
                if mutable {
                    LocalValue::Runtime(self.storage_interface(ty, annotation, value))
                } else {
                    LocalValue::from_initializer(
                        value,
                        annotation.and_then(|a| a.value_interface(self.pool())),
                        span,
                    )?
                },
                name.backticks,
            ));
        }
        let mut module_slot = None;
        let mut slots = Vec::new();
        for (index, binding) in pending.into_iter().enumerate() {
            match binding {
                Pending::Type(name, ty) => self.draft.bind_name(name, LocalName::Type(ty)),
                Pending::Overloads(name, hits) => {
                    self.draft.bind_name(name, LocalName::Overloads(hits));
                },
                Pending::Local(info, value, depth) => {
                    let source = SlotOrigin::declaration(self.fragment_id, id, index);
                    let slot = self.bind_local(source, info, value, depth, span)?;
                    if !matches!(value, LocalValue::Module(_)) {
                        slots.push(slot);
                    } else if decl.targets.len() == 1 {
                        module_slot = Some(slot);
                    }
                },
            }
        }
        self.draft
            .rows
            .declarations
            .push((id, slots.into_boxed_slice()));
        Ok(module_slot)
    }

    /// Only omitted storage needs a unique default. A literal can still choose
    /// a payload explicitly, including through a nested member path.
    pub(crate) fn check_implicit_default(&mut self, ty: TypeId, span: TextRange) -> Checked<()> {
        if let Some(id) = self.default_conflict(ty, span)? {
            Self::check_union_default(self.aggregate(id, span)?, span)?;
        }
        Ok(())
    }

    pub(crate) fn default_conflict(
        &mut self,
        mut ty: TypeId,
        span: TextRange,
    ) -> Checked<Option<jai_intern::NominalId>> {
        let pool = self.pool();
        loop {
            match pool.type_view(pool.representation(ty)) {
                TypeView::FixedArray { elem, len } if len != 0 => ty = elem,
                TypeView::Nominal(id)
                    if matches!(
                        pool.nominal(id).kind,
                        jai_intern::NominalKind::Struct | jai_intern::NominalKind::Union
                    ) =>
                {
                    return Ok(self.aggregate(id, span)?.default_conflict);
                },
                _ => return Ok(None),
            }
        }
    }

    fn bind_local(
        &mut self,
        source: SlotOrigin,
        info: LocalInfo,
        value: LocalValue,
        depth: u8,
        span: TextRange,
    ) -> Checked<LocalSlotId> {
        let outer = if depth == 0 {
            None
        } else {
            // Only the caller's entry gets the iteration name chosen at the
            // call site. The macro still looks up the same slot by its own name.
            let exported = LocalInfo {
                name: self.for_binding_name(info.name),
                ..info
            };
            Some(self.export_local(source, exported, value, depth, span)?)
        };
        let slot = self.draft.add_binding(info, Some(source));
        if let Some(outer) = outer {
            self.draft.outer_targets[slot.index()] = Some(outer);
            self.draft.rows.outer_declarations.push((slot, outer));
        }
        self.draft.local_values[slot.index()] = value;
        Ok(slot)
    }

    fn find_local(&self, name: SymId) -> Option<LocalSlotId> {
        match self.draft.binding(name) {
            Some(&LocalName::Storage(slot, _)) => Some(slot),
            _ => None,
        }
    }

    /// Source selection and declaration constants are fixed at checking time,
    /// even inside an ordinary procedure. The selected arm is not itself static.
    fn in_static_context<T>(&mut self, check: impl FnOnce(&mut Self) -> Checked<T>) -> Checked<T> {
        self.required_value(EvaluationContext::Static, check)
    }

    fn static_operand<T>(&mut self, check: impl FnOnce(&mut Self) -> Checked<T>) -> Checked<T> {
        let context = if self.materializes() {
            EvaluationContext::StaticOperand
        } else {
            EvaluationContext::Static
        };
        self.required_value(context, check)
    }

    /// Storage, guards and baked arguments need their own value even when
    /// the enclosing expression only needs a signature or short-circuits.
    fn required_value<T>(
        &mut self,
        evaluation: EvaluationContext,
        check: impl FnOnce(&mut Self) -> Checked<T>,
    ) -> Checked<T> {
        let outer = std::mem::replace(&mut self.evaluation, evaluation);
        let fold = std::mem::replace(&mut self.fold, true);
        let result = check(self);
        self.fold = fold;
        self.evaluation = outer;
        result
    }

    fn check_static(&mut self, id: LocalExprId, expected: ExpectedType) -> Checked<Val> {
        self.in_static_context(|this| this.check_expected(id, expected))
    }

    fn check_static_condition(&mut self, id: LocalExprId, span: TextRange) -> Checked<bool> {
        let val = self.check_static(id, ExpectedType::BooleanCondition)?;
        self.static_condition(span, val)
    }

    pub(crate) fn static_condition(&self, span: TextRange, val: Val) -> Checked<bool> {
        const_eval::condition(
            self.pool(),
            val.known()
                .ok_or_else(|| invalid(span, "expected a compile-time condition"))?,
        )
        .map_err(|_| invalid(span, "expected a Boolean compile-time condition"))
    }

    /// Interpret a radix word before publication so a successor sees the signed predecessor.
    pub(crate) fn enum_initializer(&mut self, id: LocalExprId, repr: TypeId) -> Checked<Val> {
        let expected = ExpectedType::EnumBacking(repr);
        let mut val = self.expr(id, expected)?;
        self.signed_mask(id, &mut val, repr)?;
        self.coerce(id, val, expected)
    }

    /// Interpret an untyped mask as bits only after *all* its operands fit.
    /// Ordinary numeric conversions must still check the mathematical value.
    fn signed_mask(&mut self, id: LocalExprId, val: &mut Val, repr: TypeId) -> Checked<bool> {
        if let Some(signed) = self.signed_mask_value(id, *val, repr)? {
            // Publish only when this is the expression's sole use. A shared
            // scalar can require a different literal interpretation per target.
            *val = self.remember_expr(id, Val::constant(repr, signed));
            return Ok(true);
        }
        Ok(false)
    }

    fn signed_mask_value(
        &self,
        id: LocalExprId,
        val: Val,
        repr: TypeId,
    ) -> Checked<Option<ConstId>> {
        if val.ty == TypeId::UNTYPED_INT
            && let (Some(required), Some(value)) = (val.mask_bits(), val.known())
            && let Some(target) = self.pool().type_view(repr).int_repr()
            && target.signed
            && u32::from(required) <= target.bits()
            && !self.pool().const_view(value).fits_integer(target)
        {
            let signed = const_eval::convert_unchecked_integer(self.pool(), value, repr)
                .map_err(|e| invalid(self.fragment.expr_span(id), format!("integer mask: {e}")))?;
            return Ok(Some(signed));
        }
        Ok(None)
    }

    pub(crate) fn check_expected(
        &mut self,
        id: LocalExprId,
        expected: ExpectedType,
    ) -> Checked<Val> {
        let val = self.expr(id, expected)?;
        self.coerce(id, val, expected)
    }

    // By-value strings and arrays are structural. Only a conversion exposing
    // their storage needs a site, shared by uses of the selected constant.
    fn select_literal_view(&self, id: LocalExprId, val: Val, plan: &mut ConversionPlan) {
        use jai_intern::consts::ViewOwner;

        let (owner, backing) = if let Some(source) = val.literal_source() {
            source
        } else if let Some(backing) = val.known() {
            (
                ViewOwner::Expression {
                    scope: self.scope.to_u32(),
                    fragment: self.fragment_id.to_u32(),
                    expression: id.to_u32(),
                },
                backing,
            )
        } else {
            return;
        };
        self.select_literal_storage(owner, backing, plan);
    }

    fn select_literal_storage(
        &self,
        owner: jai_intern::consts::ViewOwner,
        backing: ConstId,
        plan: &mut ConversionPlan,
    ) {
        use jai_intern::ConstView;
        use jai_intern::consts::{CStringLiteral, LiteralReference};

        use crate::rules::conversions::Conversion;
        let pool = self.pool();
        let value = match plan.kind {
            Conversion::StringToCString => {
                pool.intern_const(ConstView::CString(&CStringLiteral { backing, owner }))
            },
            Conversion::Slice => {
                if !matches!(pool.literal_array(pool.const_view(backing)), Some((_, 1..))) {
                    return;
                }
                pool.intern_const(ConstView::LiteralView(&LiteralReference {
                    ty: plan.to,
                    backing,
                    owner,
                }))
            },
            _ => return,
        };
        plan.kind = Conversion::StaticLiteral(value);
    }

    pub(crate) fn coerce(
        &mut self,
        id: LocalExprId,
        mut val: Val,
        expected: ExpectedType,
    ) -> Checked<Val> {
        if let Some(ty) = expected.ty() {
            let span = self.fragment.expr_span(id);
            let plan =
                if matches!(expected, ExpectedType::BooleanCondition) && val.ty != TypeId::BOOL {
                    self.condition_plan(val, span)?
                } else {
                    self.plan(val, ty, ConversionMode::Implicit, span)?
                };
            let mut plan = plan.ok_or_else(|| self.conversion_error(span, val, ty, None))?;
            if val.ty != ty {
                self.select_literal_view(id, val, &mut plan);
                val.constant = match val.constant {
                    ConstEvidence::Deferred(source) => {
                        self.deferred_conversion(id, val.ty, source, &plan)
                    },
                    _ => self.converted_constant(val, &plan, span)?.into(),
                };
                val.category = if plan.kind == crate::rules::conversions::Conversion::BoxAny {
                    ValueCategory::ContextuallyBoxedAny
                } else if matches!(val.ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
                    && ty.is_numeric()
                {
                    ValueCategory::LiteralRank(plan.rank)
                } else {
                    ValueCategory::Value
                };
                self.draft.rows.conversions.push((id, plan));
                val.ty = ty;
                val.interface = None;
            }
        }
        Ok(val)
    }

    fn known_truth(&self, val: Val) -> Option<ConstId> {
        let truth = const_eval::typed_truth(self.pool(), val.ty, val.known()?)?;
        Some(if truth { ConstId::TRUE } else { ConstId::FALSE })
    }

    // Argument matching already selected a plan under the call's conversion
    // policy. Fold it without recording a second conversion on the operand.
    fn converted_constant(
        &mut self,
        val: Val,
        plan: &ConversionPlan,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        use crate::rules::conversions::Conversion;
        let mut constant = val.known();
        let ty = plan.to;
        if let Conversion::StaticLiteral(view) = plan.kind {
            constant = val.known().map(|_| view);
        } else if let Conversion::ByteLiteral(byte) = plan.kind {
            constant = Some(self.pool().intern_byte(byte));
        } else if plan.kind == Conversion::ToBool {
            constant = self.known_truth(val);
        } else if matches!(plan.kind, Conversion::Pointer | Conversion::VariantRepr)
            && let Some(id) = constant
            && matches!(
                self.pool().const_view(id),
                jai_intern::ConstView::AbsolutePointer(..)
            )
        {
            constant = const_eval::pointer_cast(self.pool(), id, ty);
        } else if plan.kind == Conversion::Numeric {
            constant = constant
                .map(|v| const_eval::convert_numeric(self.pool(), v, ty))
                .transpose()
                .map_err(|e| invalid(span, format!("constant conversion: {e}")))?;
        } else if let Conversion::UsingAs { path, .. } = &plan.kind
            && let Some(value) = constant
        {
            constant = self.using_as_constant(value, val.ty, ty, path, span)?;
        } else if matches!(
            plan.kind,
            Conversion::PointeeValue { .. } | Conversion::BoxAny
        ) {
            constant = None;
        }
        Ok(constant)
    }
}
