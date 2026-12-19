//! Coordinator-owned namespace tables and demand-driven, reference-only lookup.

mod detached;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

pub use detached::{ReceiverPolicy, SnapshotBinding};
use jai_base::{FileId, TextRange};
use jai_core::{SymId, SymMultiMap};
use jai_intern::NominalId;
use jai_ir::{ExprView, Fragment, LocalExprId};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::{
    CheckWorld, DefId, FacetKey, HygieneFrame, InsertDestination, LookupSite, LookupView,
    ModuleInstanceId, MutatorId, MutatorState, PendingBypass, RuntimeReceiver, ScopeId,
    UsingEdgeId, WaitTarget,
};

pub type DefBucket = SmallVec<[DefId; 2]>;

pub type NameTable = SymMultiMap<DefId>;

/// Providers own their table. Importers keep edge IDs, not copied buckets.
pub type ModuleExportTable = NameTable;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScopeKind {
    ModuleExport,
    ModulePrivate(ModuleInstanceId),
    File,
    Aggregate,
    AggregateMembers(jai_intern::NominalId),
    /// A captured initializer keeps its declaration position, not a copy of
    /// the variants that happened to be available at the time of capture.
    EnumInitializer(NominalId, DefId),
    Block,
    /// An import-only layer sharing a lexical parent with its previous
    /// snapshot. Earlier views contribute edges, not extra lexical depth.
    LocalImports(ScopeId),
    /// A lexical layer that consults shared host imports, then continues
    /// through the particular invocation's parent (including file names).
    HostRun(ScopeId),
    /// One captured block. Only the level itself owns the continuation;
    /// the provider tables below never contribute their lexical parents.
    LocalLevel {
        siblings: Option<ScopeId>,
        imports: Option<ScopeId>,
    },
    /// An import-only provider, not an extra lexical level.
    PendingImports(crate::LocalPrefix),
    Parameters,
    /// A selected procedure or complete bake owns the inline interfaces
    /// bound in this scope, even when a caller invokes one after return.
    ProcedureParameters(jai_intern::ProcId),
    /// Runtime_Support is promoted here but is not authored in Preload.
    Preload {
        runtime: Option<UsingEdgeId>,
    },
}

#[derive(Default)]
struct BypassLog {
    records: Vec<PendingBypass>,
    by_name: FxHashMap<SymId, SmallVec<[usize; 2]>>,
}

#[derive(Default)]
struct Placeholders {
    names: FxHashMap<SymId, SmallVec<[(FileId, TextRange); 1]>>,
}

pub type BypassedLookup = PendingBypass;

// Shared block tables publish newly admitted definitions directly. A detached
// child of an insertion instead retains just the donor sites it captured;
// it must not gain the rest of the donor's block or change its own table.
#[derive(Default)]
struct Siblings {
    snapshot: detached::Snapshot,
    indexes: SmallVec<[Arc<crate::body::SiblingIndex>; 1]>,
    captured: FxHashMap<SymId, SmallVec<[(crate::LocalProcRef, crate::LocalDeclOwner); 1]>>,
}

impl ScopeKind {
    pub(crate) fn outside_builtin_scope(self) -> bool {
        matches!(
            self,
            Self::File | Self::ModulePrivate(_) | Self::ModuleExport | Self::Preload { .. }
        )
    }
}

pub struct Scope {
    pub id: ScopeId,
    pub parent: Option<ScopeId>,
    pub kind: ScopeKind,
    decls: NameTable,
    // Only module-private scopes can receive pokes. Allocate on the first accepted poke.
    poked_decls: Option<Box<NameTable>>,
    usings: SmallVec<[UsingEdgeId; 2]>,
    bare_imports: SmallVec<[(SymId, ModuleInstanceId); 2]>,
    pending_mutators: AtomicU32,
    active_mutators: SmallVec<[MutatorId; 2]>,
    bypassed_lookups: Option<Box<BypassLog>>,
    placeholders: Option<Box<Placeholders>>,
    siblings: Option<Box<Siblings>>,
}

impl Scope {
    pub fn new(id: ScopeId, parent: Option<ScopeId>, kind: ScopeKind) -> Self {
        Self {
            id,
            parent,
            kind,
            decls: NameTable::default(),
            poked_decls: None,
            usings: SmallVec::new(),
            bare_imports: SmallVec::new(),
            pending_mutators: AtomicU32::new(0),
            active_mutators: SmallVec::new(),
            bypassed_lookups: None,
            placeholders: None,
            siblings: None,
        }
    }

    /// Transparent selections can extend the same sibling table. A rollback
    /// can recreate the index, but not change its declaration identities.
    pub fn register_siblings(&mut self, source: Arc<crate::body::SiblingIndex>) {
        let indexes = &mut self.siblings.get_or_insert_with(Default::default).indexes;
        if !indexes.iter().any(|known| known.same_source(&source)) {
            indexes.push(source);
        }
    }

    /// Retain the exact source activation for a re-captured quoted procedure.
    pub fn capture_procedure(
        &mut self,
        name: SymId,
        site: crate::LocalProcRef,
        owner: crate::LocalDeclOwner,
    ) {
        self.siblings
            .get_or_insert_with(Default::default)
            .captured
            .entry(name)
            .or_default()
            .push((site, owner));
    }

    fn captured_procedures(&self, name: SymId) -> &[(crate::LocalProcRef, crate::LocalDeclOwner)] {
        self.siblings
            .as_ref()
            .and_then(|sources| sources.captured.get(&name))
            .map_or(&[], SmallVec::as_slice)
    }

    fn pending_sibling(&self, world: &dyn CheckWorld, name: SymId) -> Option<WaitTarget> {
        self.siblings
            .as_ref()?
            .indexes
            .iter()
            .find_map(|index| index.pending(world, name))
    }

    // Each extension retains the earlier views of this same lexical level.
    fn import_snapshots<'a>(&'a self, world: &'a dyn CheckWorld) -> impl Iterator<Item = &'a Self> {
        std::iter::successors(Some(self), move |scope| match scope.kind {
            ScopeKind::LocalImports(previous) => Some(world.scope(previous)),
            _ => None,
        })
    }

    fn using_edges<'a>(
        &'a self,
        world: &'a dyn CheckWorld,
    ) -> impl Iterator<Item = UsingEdgeId> + 'a {
        let runtime = match self.kind {
            ScopeKind::Preload { runtime } => runtime,
            _ => None,
        };
        runtime.into_iter().chain(
            self.import_snapshots(world)
                .flat_map(|scope| scope.usings.iter().copied()),
        )
    }

    /// Only finite module selections are published on aggregate member scopes.
    /// Allow a reader of a not-yet-resolved edge to wait, never infer absence.
    pub fn module_selections<'a>(
        &'a self,
        world: &'a dyn CheckWorld,
    ) -> impl Iterator<Item = crate::Fact<&'a FxHashSet<SymId>>> + 'a {
        debug_assert!(
            self.usings.is_empty() || matches!(self.kind, ScopeKind::AggregateMembers(_))
        );
        self.usings.iter().map(move |&edge| {
            let ResolvedUsing::Module {
                filter: UsingFilter::Only(names),
                ..
            } = world.resolve_using(edge)?
            else {
                unreachable!("aggregate member selection")
            };
            Ok(names)
        })
    }

    /// Retain the qualifier separately from ordinary declarations and imports.
    pub fn add_bare_import(&mut self, name: SymId, module: ModuleInstanceId) {
        if !self.bare_imports.contains(&(name, module)) {
            self.bare_imports.push((name, module));
        }
    }

    pub fn bare_imports_named(&self, name: SymId) -> impl Iterator<Item = ModuleInstanceId> + '_ {
        self.bare_imports
            .iter()
            .filter(move |&&(symbol, _)| symbol == name)
            .map(|&(_, module)| module)
    }

    fn bare_import(&self, world: &dyn CheckWorld, name: SymId) -> Option<BareImport> {
        let mut modules = self
            .import_snapshots(world)
            .flat_map(|snapshot| snapshot.bare_imports_named(name));
        modules.next().map(|module| {
            if modules.any(|other| other != module) {
                BareImport::Ambiguous
            } else {
                BareImport::Module(module)
            }
        })
    }

    pub fn pending_mutators(&self) -> u32 {
        self.pending_mutators.load(Ordering::Acquire)
    }
    pub fn active_mutators(&self) -> &[MutatorId] {
        &self.active_mutators
    }
    pub fn bypassed_lookups(&self) -> &[BypassedLookup] {
        self.bypassed_lookups
            .as_deref()
            .map_or(&[], |log| log.records.as_slice())
    }

    pub fn register_mutator(&mut self, id: MutatorId) {
        assert!(!self.active_mutators.contains(&id));
        self.active_mutators.push(id);
        self.publish_mutator_count();
    }

    /// Register nested mutators *before* finishing the current one. A true
    /// result means the coordinator must wake `ScopeMutators(self.id)`.
    pub fn finish_mutator(&mut self, id: MutatorId) -> bool {
        let index = self
            .active_mutators
            .iter()
            .position(|&i| i == id)
            .expect("registered mutator");
        self.active_mutators.remove(index);
        self.publish_mutator_count();
        if self.active_mutators.is_empty() {
            self.bypassed_lookups = None;
            true
        } else {
            false
        }
    }

    fn publish_mutator_count(&self) {
        let count =
            u32::try_from(self.active_mutators.len()).expect("scope mutator count overflow");
        self.pending_mutators.store(count, Ordering::Release);
    }

    pub fn record_bypass(&mut self, record: PendingBypass) {
        assert_eq!(record.scope, self.id);
        assert!(self.pending_mutators() > 0);
        let log = self.bypassed_lookups.get_or_insert_with(Default::default);
        let bucket = log.by_name.entry(record.symbol).or_default();
        if !bucket.iter().any(|&i| log.records[i] == record) {
            bucket.push(log.records.len());
            log.records.push(record);
        }
    }

    fn inference_input(&self, world: &dyn CheckWorld, name: SymId) -> bool {
        matches!(self.kind, ScopeKind::Parameters) && world.inference_input(self.id, name)
    }

    /// Direct declarations and accepted pokes bind a name here. Imports and
    /// `using` views of a different owner only make its bindings visible.
    pub(crate) fn binds_locally(&self, name: SymId) -> bool {
        !self.decls.get(name).is_empty()
            || !self.poked(name).is_empty()
            || !self.captured_procedures(name).is_empty()
    }

    /// Reserve an exact name before checking readers. Returns whether this
    /// scope needs to be visited at source close to report unfulfilled promises.
    pub fn reserve_placeholder(&mut self, name: SymId, origin: (FileId, TextRange)) -> bool {
        if self.binds_locally(name) {
            return false;
        }
        let first = self.placeholders.is_none();
        self.placeholders
            .get_or_insert_with(Default::default)
            .names
            .entry(name)
            .or_default()
            .push(origin);
        first
    }

    pub fn has_placeholder(&self, name: SymId) -> bool {
        self.placeholders
            .as_ref()
            .is_some_and(|pending| pending.names.contains_key(&name))
    }

    /// Consume every promise for a successfully published declaration.
    pub fn fulfill_placeholder(&mut self, name: SymId) -> Option<WaitTarget> {
        self.placeholders.as_mut()?.names.remove(&name)?;
        debug_assert!(self.binds_locally(name));
        Some(WaitTarget::Placeholder(self.id, name))
    }

    pub fn unfulfilled_placeholders(
        &mut self,
    ) -> impl Iterator<Item = (SymId, FileId, TextRange)> + use<> {
        self.placeholders
            .take()
            .into_iter()
            .flat_map(|pending| pending.names)
            .flat_map(|(name, origins)| {
                origins
                    .into_iter()
                    .map(move |(file, span)| (name, file, span))
            })
    }

    /// Authored declarations only; never traverse parent or promoted scopes.
    pub fn direct_declarations_named(&self, name: SymId) -> &[DefId] {
        self.decls.get(name)
    }

    /// Authored declarations only; never traverse parent or promoted scopes.
    pub fn direct_declarations(&self) -> impl Iterator<Item = (SymId, DefId)> {
        self.decls
            .names()
            .flat_map(|name| self.decls.get(name).iter().map(move |&def| (name, def)))
    }

    pub fn declare(&mut self, name: SymId, def: DefId) -> Result<(), &BypassedLookup> {
        if let Some(index) = self.invalidated_index(name, def, true) {
            return Err(&self.bypassed_lookups()[index]);
        }
        self.decls.insert(name, def);
        Ok(())
    }

    fn poked(&self, name: SymId) -> &[DefId] {
        self.poked_decls
            .as_deref()
            .map_or(&[], |table| table.get(name))
    }

    pub fn poke(&mut self, name: SymId, def: DefId) -> Result<(), &BypassedLookup> {
        assert!(matches!(self.kind, ScopeKind::ModulePrivate(_)));
        if let Some(index) = self.invalidated_index(name, def, false) {
            return Err(&self.bypassed_lookups()[index]);
        }
        self.poked_decls.get_or_insert_default().insert(name, def);
        Ok(())
    }

    /// `exposes` must supply the *resolved* contributions of this edge for the
    /// requested name. The coordinator resolves only names in the bypass log.
    pub fn add_using(
        &mut self,
        id: UsingEdgeId,
        mut exposes: impl FnMut(SymId) -> DefBucket,
    ) -> Result<(), &BypassedLookup> {
        let invalid = self.bypassed_lookups.as_deref().and_then(|log| {
            // Preserve a canonical rejection even when the name index's hash
            // iteration order differs. Resolve the new edge once per name.
            log.by_name
                .iter()
                .filter_map(|(&name, entries)| {
                    let candidates = exposes(name);
                    entries.iter().copied().find(|&index| {
                        let entry = &log.records[index];
                        entry.view == LookupView::All
                            && candidates.iter().any(|&def| invalidates(entry, def))
                    })
                })
                .min()
        });
        if let Some(index) = invalid {
            return Err(&self.bypassed_lookups()[index]);
        }
        if !self.usings.contains(&id) {
            self.usings.push(id);
        }
        Ok(())
    }

    fn invalidated_index(&self, name: SymId, def: DefId, authored: bool) -> Option<usize> {
        let log = self.bypassed_lookups.as_deref()?;
        log.by_name.get(&name)?.iter().copied().find(|&i| {
            let e = &log.records[i];
            if e.view == LookupView::Authored && !authored { return false; }
            invalidates(e, def) || !self.decls.get(name).contains(&def) && !self.poked(name).contains(&def)
                && !matches!(self.kind, ScopeKind::Block | ScopeKind::Aggregate | ScopeKind::AggregateMembers(_))
                && !e.kind.is_family()
                && matches!(&e.observed, ObservedAnswer::FoundAtThisScope(hits) if hits.len() > 1)
        })
    }

    fn direct_shadows_using(&self, kind: LookupKind, name: SymId) -> bool {
        !matches!(
            self.kind,
            ScopeKind::Block | ScopeKind::Aggregate | ScopeKind::AggregateMembers(_)
        ) && !kind.is_family()
            && (!self.decls.get(name).is_empty() || !self.poked(name).is_empty())
    }
}

fn invalidates(entry: &BypassedLookup, def: DefId) -> bool {
    match &entry.observed {
        ObservedAnswer::NotFound | ObservedAnswer::FoundInOuterScope(_) => true,
        ObservedAnswer::FoundAtThisScope(old) => !old.contains(&def),
        ObservedAnswer::FieldAbsent(_) => false,
    }
}

#[derive(Clone, Debug, Default)]
pub enum UsingFilter {
    #[default]
    All,
    Only(FxHashSet<SymId>),
    Except(FxHashSet<SymId>),
    Mapped(FxHashMap<SymId, SmallVec<[SymId; 1]>>),
}

impl UsingFilter {
    pub(crate) fn permits(&self, name: SymId) -> bool {
        match self {
            Self::Only(set) => set.contains(&name),
            Self::Except(set) => !set.contains(&name),
            Self::Mapped(names) => names.contains_key(&name),
            Self::All => true,
        }
    }

    pub fn origins(&self, name: SymId) -> SmallVec<[SymId; 1]> {
        match self {
            Self::Mapped(names) => names.get(&name).cloned().unwrap_or_default(),
            _ if self.permits(name) => smallvec::smallvec![name],
            _ => SmallVec::new(),
        }
    }
}

/// A conservative bound on *additional* bindings before a declaration.
/// Only negative answers are meaningful: selection and validation still
/// belong to the statement owner.
pub struct PrefixFootprint {
    /// A declaration reached through a temporary selection has no durable
    /// cursor of its own. Re-enter through the enclosing contribution.
    pub(crate) container: Option<crate::StmtRef>,
    pub previous: crate::LocalImportLayer,
    pub(crate) start: usize,
    // Partial results live only until the ordinary cursor publishes the
    // whole position. A selected view for x says nothing about y.
    pub resolved: FxHashMap<SymId, ScopeId>,
    pub(crate) direct: FxHashSet<SymId>,
    pub(crate) views: Vec<UsingFilter>,
}

impl PrefixFootprint {
    pub(crate) fn may_supply(&self, name: SymId) -> bool {
        self.direct.contains(&name) || self.views.iter().any(|view| view.permits(name))
    }
}

pub struct UsingEdge {
    pub id: UsingEdgeId,
    pub owner: ScopeId,
    pub span: TextRange,
    pub is_as: bool,
    /// A final static `only` set, in the consuming spelling. Do not populate
    /// this when a dynamic rename may alter the effective set.
    pub static_only: Option<FxHashSet<SymId>>,
}

pub enum ResolvedUsing {
    /// A physical provider's common declarations belong to every instance.
    /// Unlike promotions, a module-scope link also contributes direct names.
    Common(ScopeId),
    Module {
        target: ModuleInstanceId,
        filter: UsingFilter,
    },
    /// Static declarations of a nominal aggregate, not instance storage.
    Aggregate {
        target: NominalId,
        filter: UsingFilter,
    },
    Scope {
        target: ScopeId,
        filter: UsingFilter,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookupKind {
    Single,
    /// A named type in an annotation, possibly supplied by an outer alias.
    TypeName,
    OverloadSet,
    /// A direct call, unlike a declaration probing for an overload alias.
    Callee,
    /// A direct call’s lexical head is a single namespace, not a family.
    CallQualifier,
    Exists,
}

impl LookupKind {
    pub fn is_family(self) -> bool {
        matches!(self, Self::OverloadSet | Self::Callee)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObservedAnswer {
    NotFound,
    /// An unevaluated operand bypassed a cyclic field writer.
    /// Only storage introduced under this site can invalidate the answer.
    FieldAbsent(crate::StmtRef),
    FoundAtThisScope(DefBucket),
    FoundInOuterScope(DefBucket),
}

/// Visibility tie-break after matching a signature. A declaration is direct
/// or promoted at its level; re-exporting a promotion cannot make it worse.
/// Type-associated candidates follow every lexical route, even promoted ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LookupRank(Visibility);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Visibility {
    Lexical { depth: u32, promoted: bool },
    TypeAssociated,
}

impl Default for LookupRank {
    fn default() -> Self {
        Self(Visibility::Lexical {
            depth: 0,
            promoted: false,
        })
    }
}

impl LookupRank {
    fn through(self, member: Self) -> Self {
        use Visibility::{Lexical, TypeAssociated};
        Self(match (self.0, member.0) {
            (
                Lexical { depth, promoted },
                Lexical {
                    depth: inner,
                    promoted: via,
                },
            ) => Lexical {
                depth: depth + inner,
                promoted: promoted || via,
            },
            _ => TypeAssociated,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LookupHit {
    pub def: DefId,
    pub rank: LookupRank,
}

pub(crate) type Hits = SmallVec<[LookupHit; 2]>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LookupAnswer {
    Automatic(crate::AutomaticVariant),
    /// A Type with a declaration scope but no identity yet.
    InferenceInput(ScopeId),
    /// Only a live expansion can turn the optional declaration identity back into a place.
    Receiver(RuntimeReceiver, Option<crate::body::SlotOrigin>),
    NotFound,
    Single(LookupHit),
    Overloads(Hits),
    Ambiguous(Hits),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LookupError {
    Wait(WaitTarget),
    InvalidBacktick,
    CyclicHygiene,
    /// An outline-only lookup cannot request a dependent receiver type.
    UnclassifiedReceiver,
    Receiver(Box<crate::rules::generics::SpecializationError>),
}
impl From<WaitTarget> for LookupError {
    fn from(target: WaitTarget) -> Self {
        Self::Wait(target)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct LookupRequest {
    pub site: LookupSite,
    pub backticks: u16,
    pub symbol: SymId,
    pub kind: LookupKind,
    /// Allow type-only captures in unevaluated operands, independently of
    /// whether the spelling names a value, a callable family or a qualifier.
    pub type_query: bool,
    pub span: TextRange,
    pub consumer: FacetKey,
}

pub type LookupOutcome = Result<LookupAnswer, LookupError>;

pub fn lookup(
    world: &dyn CheckWorld,
    req: LookupRequest,
    bypasses: &mut Vec<PendingBypass>,
) -> LookupOutcome {
    lookup_with(world, req, bypasses, None, Search::Lexical)
}

/// A missing export may fall back to the lexical head only when the
/// module exports its namesake (e.g. Color.RED on the exported enum Color).
pub(crate) fn bare_member_fallback<E>(
    head: SymId,
    probe: impl FnOnce(SymId, LookupKind) -> Result<LookupAnswer, E>,
) -> Result<bool, E> {
    Ok(probe(head, LookupKind::Exists)? != LookupAnswer::NotFound)
}

/// Split a dotted expression without evaluating its qualifier. Keep the head
/// node for lexical lookup, including backticks and grafts.
pub(crate) fn member_path(
    fragment: &Fragment,
    expr: LocalExprId,
) -> (LocalExprId, SmallVec<[SymId; 2]>) {
    let mut members = SmallVec::<[SymId; 2]>::new();
    let mut head = expr;
    while let ExprView::Member {
        base: Some(base),
        name,
    } = fragment.expr(head)
    {
        members.push(name);
        head = base;
    }
    members.reverse();
    (head, members)
}

/// A name or dotted module path, retaining the lexical context of its head.
pub fn module_path(
    fragment: &Fragment,
    expr: LocalExprId,
    scope: ScopeId,
    consumer: FacetKey,
) -> Option<(LookupRequest, SmallVec<[SymId; 2]>)> {
    let (head, members) = member_path(fragment, expr);
    let ExprView::Ident { symbol, backticks } = fragment.expr(head) else {
        return None;
    };
    let request = LookupRequest {
        site: LookupSite {
            scope,
            syntax: fragment.node_context(jai_ir::LocalNode::Expression(head)),
        },
        backticks: u16::from(backticks),
        symbol,
        kind: LookupKind::Single,
        type_query: false,
        span: fragment.expr_span(expr),
        consumer,
    };
    Some((request, members))
}

/// Resolve a file-scope `using` or library operand. Return the spelling at which
/// selection stopped, including when an intermediate qualifier failed.
pub fn lookup_module_path(
    world: &dyn CheckWorld,
    req: LookupRequest,
    members: &[SymId],
    bypasses: &mut Vec<PendingBypass>,
) -> Result<(SymId, LookupAnswer), LookupError> {
    let member_request = |module, symbol| -> crate::Fact<LookupRequest> {
        Ok(LookupRequest {
            site: LookupSite {
                scope: world.module_export_scope(module)?,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            },
            backticks: 0,
            symbol,
            ..req
        })
    };
    let [first, rest @ ..] = members else {
        return Ok((req.symbol, lookup(world, req, bypasses)?));
    };
    let (mut symbol, mut answer, remaining) = match lookup_bare_import(world, req, bypasses, None)?
    {
        Some(BareImport::Module(module)) => {
            let mut member = member_request(module, *first)?;
            let export = lookup_namespace(world, member, bypasses)?;
            if export == LookupAnswer::NotFound
                && bare_member_fallback(req.symbol, |symbol, kind| {
                    member.symbol = symbol;
                    member.kind = kind;
                    lookup_namespace(world, member, bypasses)
                })?
            {
                (req.symbol, lookup(world, req, bypasses)?, members)
            } else {
                (*first, export, rest)
            }
        },
        Some(BareImport::Ambiguous) => return Ok((req.symbol, LookupAnswer::NotFound)),
        None | Some(BareImport::Shadowed) => (req.symbol, lookup(world, req, bypasses)?, members),
    };
    for &name in remaining {
        let LookupAnswer::Single(hit) = answer else {
            break;
        };
        let crate::Header::Module(module) = *world.header(crate::HeaderKey::Decl(hit.def))? else {
            return Ok((symbol, LookupAnswer::NotFound));
        };
        symbol = name;
        answer = lookup_with(
            world,
            member_request(module, name)?,
            bypasses,
            None,
            Search::NamedModule(module),
        )?;
    }
    Ok((symbol, answer))
}

#[derive(Debug)]
pub enum LibraryError {
    Wait(WaitTarget),
    Invalid(String),
}

impl From<WaitTarget> for LibraryError {
    fn from(wait: WaitTarget) -> Self {
        Self::Wait(wait)
    }
}

/// Select a unique declaration for a library operand or runtime import.
/// Only a missing unqualified name permits a runtime compatibility fallback.
pub fn unique_library_name(
    world: &dyn CheckWorld,
    request: LookupRequest,
    members: &[SymId],
    bypasses: &mut Vec<PendingBypass>,
) -> Result<Option<DefId>, LibraryError> {
    match lookup_module_path(world, request, members, bypasses) {
        Ok((_, LookupAnswer::Single(hit))) => Ok(Some(hit.def)),
        Ok((_, LookupAnswer::NotFound)) if members.is_empty() => Ok(None),
        Ok((symbol, LookupAnswer::NotFound)) => Err(LibraryError::Invalid(format!(
            "foreign library {symbol} is not defined"
        ))),
        Err(LookupError::Wait(wait)) => Err(LibraryError::Wait(wait)),
        Ok((symbol, _)) => Err(LibraryError::Invalid(format!(
            "foreign library {symbol} is not uniquely defined"
        ))),
        Err(_) => Err(LibraryError::Invalid("invalid library name context".into())),
    }
}

/// Look within the selected namespace and its `using` views, never in lexical
/// parents or hygiene fallbacks. A namespace lookup cannot use backticks.
pub fn lookup_namespace(
    world: &dyn CheckWorld,
    req: LookupRequest,
    bypasses: &mut Vec<PendingBypass>,
) -> LookupOutcome {
    lookup_with(world, req, bypasses, None, Search::Namespace)
}

/// Read-only member evidence for a repair. Even where an alias can reach a
/// private name, never suggest anything other than the public resolution.
/// No provisional bypass, callable alias demand or admission is permitted.
pub(crate) fn suggested_export(
    world: &dyn CheckWorld,
    module: ModuleInstanceId,
    symbol: SymId,
    kind: LookupKind,
    explicit: bool,
) -> Option<LookupAnswer> {
    let request = LookupRequest {
        site: LookupSite {
            scope: world.module_export_scope(module).ok()?,
            syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
        },
        kind,
        symbol,
        backticks: 0,
        type_query: false,
        span: TextRange::new(0, 0),
        consumer: FacetKey::ModuleInstance(module),
    };
    let mut bypasses = Vec::new();
    let public = lookup_namespace(world, request, &mut bypasses).ok()?;
    if !matches!(public, LookupAnswer::Single(_) | LookupAnswer::Overloads(_))
        || (explicit
            && lookup_with(
                world,
                request,
                &mut bypasses,
                None,
                Search::NamedModule(module),
            )
            .ok()?
                != public)
        || !bypasses.is_empty()
    {
        return None;
    }
    Some(public)
}

/// A named formal belongs to the provider, not the caller. Probe only an
/// unambiguous direct record declaration. An alias, a pending view or an
/// unknown spelling isn't evidence against the candidate.
pub(crate) fn declaration_fit(
    world: &dyn CheckWorld,
    def: DefId,
    (file, row): (&jai_ir::IrFile, &jai_ir::DeclOutline),
    usage: &jai_core::diag::ImportUse,
) -> jai_ir::hints::Fit {
    file.usage_fit(row, usage, |symbol| {
        let Some(scope) = world.signature_scope(def) else {
            return false;
        };
        let req = LookupRequest {
            site: LookupSite {
                scope,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            },
            symbol,
            kind: LookupKind::TypeName,
            backticks: 0,
            type_query: false,
            span: row.span,
            consumer: FacetKey::Header(crate::HeaderKey::Decl(def)),
        };
        let mut bypasses = Vec::new();
        let Ok(LookupAnswer::Single(hit)) = lookup(world, req, &mut bypasses) else {
            return false;
        };
        bypasses.is_empty()
            && world
                .declaration_outline(hit.def)
                .is_some_and(|(_, declaration)| declaration.kind == jai_ir::DeclKind::Struct)
    })
}

pub(crate) fn plausible_family(
    world: &dyn CheckWorld,
    hits: &[LookupHit],
    usage: &jai_core::diag::ImportUse,
) -> bool {
    let mut family = jai_ir::hints::Family::default();
    for hit in hits {
        if let Some(outline) = world.declaration_outline(hit.def) {
            family.consider(declaration_fit(world, hit.def, outline, usage), hit.rank);
        }
    }
    family.plausible(usage)
}

/// A module already selected by the program, not another source with a
/// similar path. This probe can run at report time, after mandatory imports.
pub fn exported_for_use(
    world: &dyn CheckWorld,
    module: ModuleInstanceId,
    symbol: SymId,
    usage: &jai_core::diag::ImportUse,
    explicit: bool,
) -> bool {
    use jai_core::diag::ImportUse;
    let kind = match usage {
        ImportUse::Type => LookupKind::TypeName,
        ImportUse::Value(_) => LookupKind::Single,
        ImportUse::Callee(_) | ImportUse::Procedure => LookupKind::OverloadSet,
    };
    match suggested_export(world, module, symbol, kind, explicit) {
        Some(LookupAnswer::Single(hit)) => world
            .declaration_outline(hit.def)
            .is_some_and(|outline| declaration_fit(world, hit.def, outline, usage).plausible()),
        Some(LookupAnswer::Overloads(hits)) => plausible_family(world, &hits, usage),
        _ => false,
    }
}

/// Check a selection against the same static member view that a using edge opens.
pub fn lookup_aggregate_statics(
    world: &dyn CheckWorld,
    req: LookupRequest,
    bypasses: &mut Vec<PendingBypass>,
) -> LookupOutcome {
    lookup_with(world, req, bypasses, None, Search::AggregateStatics)
}

/// Check a common-code link against qualified reads made while the owner was
/// still open. Only authored declarations can change those reads. Use the same
/// traversal as subsequent reads, recording any pending producers in the target.
pub fn common_declaration_conflict(
    world: &dyn CheckWorld,
    owner: ScopeId,
    target: ScopeId,
    consumer: FacetKey,
    span: TextRange,
    bypasses: &mut Vec<PendingBypass>,
) -> Result<Option<SymId>, LookupError> {
    for prior in world.scope(owner).bypassed_lookups() {
        if prior.view != LookupView::Authored {
            continue;
        }
        let req = LookupRequest {
            site: LookupSite {
                scope: target,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            },
            backticks: 0,
            symbol: prior.symbol,
            kind: prior.kind,
            type_query: prior.type_query,
            span,
            consumer,
        };
        let mut walk = Walker::new(world, req);
        let mut hits = Hits::new();
        walk.module_declarations(target, prior.symbol, &mut hits)?;
        if hits.iter().any(|hit| invalidates(prior, hit.def)) {
            return Ok(Some(prior.symbol));
        }
        walk.finish(hits, bypasses);
    }
    Ok(None)
}

/// A call can demand a constant's checked meaning. Name probes and namespace
/// publication use outlines alone; neither should force a constant's value.
pub(crate) enum CallableAlias {
    Procedure(DefId),
    Family(std::sync::Arc<[LookupHit]>),
}

/// Only an active check may request the meaning of an unresolved binding.
/// Outlines (including diagnostic suggestions) must not activate a hook.
pub(crate) trait LookupProbe {
    fn alias(&mut self, def: DefId) -> crate::Fact<Option<CallableAlias>>;
    fn nominal(&mut self, ty: crate::ReceiverType, span: TextRange) -> Result<bool, LookupError>;
}

pub(crate) enum Search<'a> {
    /// Continue a live callable family into the enclosing definition scope.
    AfterLocals {
        depth: u32,
        family: &'a mut Hits,
    },
    /// A single spelling in a live block. Storage stays with the body checker.
    LocalLevel {
        depth: u32,
        direct: &'a mut Hits,
        promoted: &'a [DefId],
        imports: Option<ScopeId>,
    },
    Lexical,
    /// A fallback boundary, not permission to bypass a name producer.
    BeforeBuiltin,
    Namespace,
    AggregateStatics,
    /// A named module combines its export table with its authored declarations.
    NamedModule(ModuleInstanceId),
}

pub(crate) fn lookup_with<'a>(
    world: &'a dyn CheckWorld,
    req: LookupRequest,
    bypasses: &mut Vec<PendingBypass>,
    probe: Option<&'a mut dyn LookupProbe>,
    search: Search<'_>,
) -> LookupOutcome {
    let mut walk = Walker::new(world, req);
    walk.probe = probe;
    let local = matches!(search, Search::LocalLevel { .. });
    let builtin = matches!(search, Search::BeforeBuiltin);
    let mut automatic = None;
    let mut input = None;
    let mut receiver = None;
    let hits = if let Search::LocalLevel {
        depth,
        direct,
        promoted,
        imports,
    } = search
    {
        walk.lexical_depth = depth;
        let mut hits = std::mem::take(direct);
        if hits.is_empty() || req.kind.is_family() {
            walk.promote(req.symbol, &mut hits, promoted, &[], imports)?;
        }
        hits
    } else if matches!(search, Search::AggregateStatics) {
        if req.backticks != 0 {
            return Err(LookupError::InvalidBacktick);
        }
        walk.aggregate_static_hits(world.scope(req.site.scope), req.symbol)?
    } else if matches!(search, Search::Namespace | Search::NamedModule(_)) {
        if req.backticks != 0 {
            return Err(LookupError::InvalidBacktick);
        }
        let mut direct = Hits::new();
        if let Search::NamedModule(module) = search
            && let Some(scope) = world.module_declaration_scope(module)
        {
            walk.module_declarations(scope, req.symbol, &mut direct)?;
        }
        walk.level_group(
            world.scope(req.site.scope),
            None,
            req.symbol,
            direct,
            &mut receiver,
        )?
    } else {
        let site = walk.escaped_site()?;
        let mut prefix = if let Search::AfterLocals { depth, family } = search {
            walk.lexical_depth = depth;
            (!family.is_empty()).then(|| std::mem::take(family))
        } else {
            None
        };
        let mut positions = FxHashMap::default();
        walk.hygienic(site, &mut |walk, scope, peer, found: &mut Option<Hits>| {
            if builtin && scope.kind.outside_builtin_scope() {
                return Ok(true);
            }
            // An empty insertion fragment must not strand the live family:
            // continue into its hygienic destination before claiming a hit.
            if prefix.is_some() && matches!(scope.kind, ScopeKind::Preload { .. }) {
                *found = prefix.take();
            }
            // Only a callable family continues to outer scopes. It can include
            // runtime exports, but Preload itself stays a name fallback.
            if let Some(family) = found
                && let ScopeKind::Preload { runtime } = scope.kind
            {
                walk.using_hits(runtime, req.symbol, family, true)?;
                return Ok(true);
            }
            if scope.inference_input(world, req.symbol) {
                // A nearer family stays selected. Otherwise claim this level
                // so insertion hygiene cannot continue into an outer scope.
                if found.is_none() {
                    if let Some(family) = prefix.take() {
                        *found = Some(family);
                    } else {
                        input = Some(scope.id);
                        *found = Some(Hits::new());
                    }
                }
                return Ok(true);
            }
            if let ScopeKind::EnumInitializer(owner, reader) = scope.kind
                && let Some(binding) = world.automatic_variant(owner, reader, req.symbol)?
            {
                // Stop even an overload search here. A nearer callable family
                // still wins, but an outer declaration cannot shadow a slot.
                if found.is_none() && prefix.is_none() {
                    automatic = Some(binding);
                    *found = Some(Hits::new());
                }
                return Ok(true);
            }
            let hits = walk.level_group(scope, peer, req.symbol, Hits::new(), &mut receiver)?;
            if receiver.is_some() {
                // A receiver blocks outer overloads but never displaces a
                // nearer family, including one from a live insertion frame.
                if found.is_some() || prefix.is_some() {
                    receiver = None;
                    if found.is_none() {
                        *found = prefix.take();
                    }
                } else {
                    *found = Some(Hits::new());
                }
                return Ok(true);
            }
            if hits.is_empty() {
                return Ok(false);
            }
            if prefix.is_some() {
                *found = prefix.take();
            }
            if !req.kind.is_family() || hits.iter().any(|hit| !walk.is_callable(hit.def)) {
                // A non-procedure is a barrier. It is the answer only when
                // there is no nearer family of procedures.
                if found.is_none() {
                    *found = Some(hits);
                }
                return Ok(true);
            }
            if let Some(nearer) = found {
                if positions.is_empty() {
                    positions.extend(nearer.iter().enumerate().map(|(i, hit)| (hit.def, i)));
                }
                for hit in hits {
                    // An alias in the live prefix may have added more lexical
                    // levels than a direct route through the continuation.
                    let i = *positions.entry(hit.def).or_insert(nearer.len());
                    if let Some(old) = nearer.get_mut(i) {
                        old.prefer(hit);
                    } else {
                        nearer.push(hit);
                    }
                }
            } else {
                *found = Some(hits);
            }
            Ok(false)
        })?
        .or(prefix)
        .unwrap_or_default()
    };
    if let Some((receiver, export)) = receiver {
        walk.finish(hits, bypasses);
        return Ok(LookupAnswer::Receiver(receiver, export));
    }
    if let Some(scope) = input {
        walk.finish(hits, bypasses);
        if req.kind == LookupKind::TypeName {
            return Err(WaitTarget::InferenceInput(scope, req.symbol).into());
        }
        return Ok(LookupAnswer::InferenceInput(scope));
    }
    if let Some(binding) = automatic {
        walk.finish(hits, bypasses);
        return Ok(LookupAnswer::Automatic(binding));
    }
    // A provisional reader can use a builtin like an outer declaration.
    // finish_answer still records the missing spelling at each bypassed level.
    if hits.is_empty()
        && !builtin
        && let Some(target) = walk.pending_miss
    {
        return Err(target.into());
    }
    Ok(walk.finish_answer(hits, bypasses, local))
}

/// After an ordinary lookup misses, recover a receiver hidden by a #run
/// capture for diagnostic or namespace use. Never admit a storage binding.
pub(crate) fn filtered_run_receiver(
    world: &dyn CheckWorld,
    req: LookupRequest,
) -> Option<crate::ReceiverType> {
    let mut walk = Walker::new(world, req);
    let site = walk.escaped_site().ok()?;
    walk.hygienic(site, &mut |_, scope, _, found| {
        if matches!(scope.kind, ScopeKind::LocalLevel { .. })
            && let Some(receiver) = scope.filtered_run_receiver(world, req.symbol)
        {
            *found = Some(receiver);
            return Ok(true);
        }
        Ok(false)
    })
    .ok()?
}

/// Over-approximate names from the admitted snapshot; callers validate the
/// shortlist using normal lookup, which applies shadowing and using filters.
pub(crate) fn suggestion_names(
    world: &dyn CheckWorld,
    req: LookupRequest,
    exact: bool,
) -> FxHashSet<SymId> {
    let mut walk = Walker::new(world, req);
    let mut roots = Vec::new();
    if exact {
        roots.push(world.scope(req.site.scope));
    } else if let Ok(site) = walk.escaped_site()
        && walk
            .hygienic::<()>(site, &mut |_, scope, peer, _| {
                roots.push(scope);
                roots.extend(peer);
                Ok(false)
            })
            .is_err()
    {
        return FxHashSet::default();
    }
    let mut visited = FxHashSet::default();
    let mut names = FxHashSet::default();
    while let Some(scope) = roots.pop() {
        if !visited.insert(scope.id) {
            continue;
        }
        if let ScopeKind::LocalLevel { siblings, imports } = scope.kind {
            roots.extend(
                [siblings, imports]
                    .into_iter()
                    .flatten()
                    .map(|id| world.scope(id)),
            );
        }
        scope.captured_names(world, &mut names);
        names.extend(scope.decls.names());
        if let Some(poked) = &scope.poked_decls {
            names.extend(poked.names());
        }
        for edge in scope.using_edges(world) {
            let Ok(resolved) = world.resolve_using(edge) else {
                continue;
            };
            let (provider, filter) = match resolved {
                ResolvedUsing::Common(target) => (Ok(*target), &UsingFilter::All),
                ResolvedUsing::Module { target, filter } => {
                    (world.module_export_scope(*target), filter)
                },
                ResolvedUsing::Scope { target, filter } => (Ok(*target), filter),
                ResolvedUsing::Aggregate { target, filter } => {
                    (world.aggregate_scope(*target), filter)
                },
            };
            match filter {
                UsingFilter::Only(only) => names.extend(only),
                UsingFilter::Mapped(entries) => names.extend(entries.keys().copied()),
                UsingFilter::All | UsingFilter::Except(_) => {
                    roots.extend(provider.ok().map(|id| world.scope(id)));
                },
            }
        }
    }
    names
}

#[derive(Clone, Copy)]
pub(crate) enum BareImport {
    Shadowed,
    Module(ModuleInstanceId),
    Ambiguous,
}

/// Enumerate authored qualifier candidates without walking imported modules.
/// The caller still has to resolve each spelling at the use site.
pub(crate) fn qualifier_candidates(
    world: &dyn CheckWorld,
    req: LookupRequest,
    live_imports: impl Iterator<Item = ScopeId>,
    qualified: bool,
) -> FxHashSet<SymId> {
    let mut walk = Walker::new(world, req);
    let mut scopes: Vec<_> = live_imports.map(|id| world.scope(id)).collect();
    if walk
        .hygienic::<()>(req.site, &mut |_, scope, peer, _| {
            scopes.push(scope);
            scopes.extend(peer);
            Ok(false)
        })
        .is_err()
    {
        return FxHashSet::default();
    }
    let mut visited = FxHashSet::default();
    let mut names = FxHashSet::default();
    while let Some(scope) = scopes.pop() {
        if !visited.insert(scope.id) {
            continue;
        }
        if let ScopeKind::LocalLevel {
            imports: Some(id), ..
        } = scope.kind
        {
            scopes.push(world.scope(id));
        }
        names.extend(scope.direct_declarations().filter_map(|(name, def)| {
            let alias = world.import_alias(def)?;
            (qualified || alias.module_name.is_some()).then_some(name)
        }));
        if qualified {
            names.extend(
                scope
                    .import_snapshots(world)
                    .flat_map(|view| view.bare_imports.iter().map(|&(name, _)| name)),
            );
        }
    }
    names
}

/// One live import layer, without walking its lexical parent. The implicit
/// qualifier wins over a namesake export, but not a direct declaration.
/// If neither is present, an ordinary imported name can still shadow a
/// qualifier from a more distant block.
pub(crate) fn lookup_bare_level(
    world: &dyn CheckWorld,
    req: LookupRequest,
    bypasses: &mut Vec<PendingBypass>,
) -> Result<Option<BareImport>, LookupError> {
    let mut walk = Walker::new(world, req);
    let scope = world.scope(req.site.scope);
    let mut result = walk.bare_level(scope)?;
    let mut hits = Hits::new();
    if result.is_none() {
        hits = walk.level_group(scope, None, req.symbol, hits, &mut None)?;
        if !hits.is_empty() {
            result = Some(BareImport::Shadowed);
        } else if let Some(target) = walk.pending_miss {
            return Err(target.into());
        }
    }
    walk.finish(hits, bypasses);
    Ok(result)
}

pub(crate) fn lookup_bare_import<'a>(
    world: &'a dyn CheckWorld,
    req: LookupRequest,
    bypasses: &mut Vec<PendingBypass>,
    probe: Option<&'a mut dyn LookupProbe>,
) -> Result<Option<BareImport>, LookupError> {
    let mut walk = Walker::new(world, req);
    walk.probe = probe;
    let site = walk.escaped_site()?;
    let result = walk.hygienic(site, &mut |walk, scope, peer, found| {
        // Module-private and exported names form one level. A declaration
        // in either table wins over the implicit qualifier in both.
        let start = walk.seen.len();
        *found = walk.bare_level(scope)?;
        if let Some(peer) = peer
            && !matches!(found, Some(BareImport::Shadowed))
        {
            *found = match (*found, walk.bare_level(peer)?) {
                (one, None) | (None, one) => one,
                (_, Some(BareImport::Shadowed)) => Some(BareImport::Shadowed),
                (Some(BareImport::Module(a)), Some(BareImport::Module(b))) if a == b => *found,
                _ => Some(BareImport::Ambiguous),
            };
        }
        if peer.is_some() && matches!(found, Some(BareImport::Shadowed)) {
            for level in &mut walk.seen[start..] {
                if level.view == LookupView::All {
                    level.view = LookupView::Direct;
                }
            }
        }
        Ok(found.is_some())
    })?;
    // Record the ordinary head declarations found (or absent) at cyclic
    // levels: a later direct declaration would shadow the qualifier.
    if result.is_none()
        && let Some(target) = walk.pending_miss
    {
        return Err(target.into());
    }
    walk.finish(Hits::new(), bypasses);
    Ok(result)
}

struct ObservedLevel {
    scope: ScopeId,
    name: SymId,
    depth: u32,
    definitions: Option<DefBucket>,
    view: LookupView,
}

struct Walker<'a> {
    world: &'a dyn CheckWorld,
    req: LookupRequest,
    probe: Option<&'a mut dyn LookupProbe>,
    aliases: FxHashMap<DefId, CallableAlias>,
    edges: SmallVec<[UsingEdgeId; 8]>,
    anchors: SmallVec<[LookupSite; 4]>,
    seen: SmallVec<[ObservedLevel; 2]>,
    lexical_depth: u32,
    pending_miss: Option<WaitTarget>,
}

impl<'a> Walker<'a> {
    fn new(world: &'a dyn CheckWorld, mut req: LookupRequest) -> Self {
        // Presence probes observe ordinary declarations, never type-only captures.
        req.type_query &= req.kind != LookupKind::Exists;
        Self {
            world,
            req,
            probe: None,
            aliases: FxHashMap::default(),
            edges: SmallVec::new(),
            anchors: SmallVec::new(),
            seen: SmallVec::new(),
            lexical_depth: 0,
            pending_miss: None,
        }
    }

    fn is_callable(&self, def: DefId) -> bool {
        self.world.is_procedure(def) || self.aliases.contains_key(&def)
    }

    fn finish(self, hits: Hits, bypasses: &mut Vec<PendingBypass>) -> LookupAnswer {
        self.finish_answer(hits, bypasses, false)
    }

    fn finish_answer(
        mut self,
        mut hits: Hits,
        bypasses: &mut Vec<PendingBypass>,
        local: bool,
    ) -> LookupAnswer {
        for level in self.seen.drain(..) {
            let observed = match level.definitions {
                Some(found) => ObservedAnswer::FoundAtThisScope(found),
                None => {
                    // Nearer overloads were already visible on entry to this
                    // cyclic level; they are not an outer fallback for it.
                    let outer: DefBucket = hits
                        .iter()
                        .filter(|hit| matches!(hit.rank.0, Visibility::Lexical { depth, .. } if depth >= level.depth))
                        .map(|hit| hit.def)
                        .collect();
                    if outer.is_empty() {
                        ObservedAnswer::NotFound
                    } else {
                        ObservedAnswer::FoundInOuterScope(outer)
                    }
                },
            };
            bypasses.push(PendingBypass {
                scope: level.scope,
                symbol: level.name,
                kind: self.req.kind,
                type_query: self.req.type_query,
                observed,
                view: level.view,
                span: self.req.span,
                consumer: self.req.consumer,
            });
        }
        match hits.len() {
            0 => LookupAnswer::NotFound,
            // A live level still has an outer continuation. Return even a
            // singleton callable as a family, not a nonprocedure barrier.
            1 if !local || !self.req.kind.is_family() || !self.is_callable(hits[0].def) => {
                LookupAnswer::Single(hits.pop().expect("one lookup result"))
            },
            _ if self.req.kind.is_family() && hits.iter().all(|hit| self.is_callable(hit.def)) => {
                // Bypasses observe the actual declarations at each scope. Only
                // after recording them do we collapse routes to one procedure.
                if self.aliases.is_empty() {
                    return LookupAnswer::Overloads(hits);
                }
                let mut family = Hits::new();
                for hit in hits {
                    match self.aliases.get(&hit.def) {
                        Some(alias) => alias.contribute(&mut family, hit),
                        None => merge(&mut family, hit),
                    }
                }
                LookupAnswer::Overloads(family)
            },
            _ => LookupAnswer::Ambiguous(hits),
        }
    }
    fn escaped_site(&mut self) -> Result<LookupSite, LookupError> {
        let mut site = self.req.site;
        let mut ticks = self.req.backticks;
        while ticks != 0 {
            match self.world.hygiene(site.syntax) {
                HygieneFrame::Expand { caller, .. } => {
                    site = caller;
                    ticks -= 1;
                },
                // As for local slots in escaped_depth, text belongs to the
                // surrounding expansion. Code retains its own provenance,
                // even when scope() redirects its ordinary names here.
                HygieneFrame::Insert {
                    text_splice: true,
                    insertion,
                    ..
                } => {
                    if self.anchors.contains(&site) {
                        return Err(LookupError::CyclicHygiene);
                    }
                    self.anchors.push(site);
                    site = insertion;
                },
                _ => return Err(LookupError::InvalidBacktick),
            }
        }
        self.anchors.clear();
        Ok(site)
    }

    fn hygienic<T>(
        &mut self,
        site: LookupSite,
        probe: &mut impl FnMut(
            &mut Self,
            &'a Scope,
            Option<&'a Scope>,
            &mut Option<T>,
        ) -> Result<bool, LookupError>,
    ) -> Result<Option<T>, LookupError> {
        if self.anchors.contains(&site) {
            return Err(LookupError::CyclicHygiene);
        }
        self.anchors.push(site);
        let result = match self.world.hygiene(site.syntax) {
            // The scope already chains through the definition, including any
            // local imports and specialization. Use its syntax to continue
            // across insertions; only backticks select the caller.
            HygieneFrame::Expand { definition, .. }
                if definition != jai_ir::ROOT_SYNTAX_CONTEXT =>
            {
                self.hygienic(
                    LookupSite {
                        syntax: definition,
                        ..site
                    },
                    probe,
                )?
            },
            HygieneFrame::Root | HygieneFrame::Expand { .. } => {
                self.lexical(site.scope, None, probe)?
            },
            HygieneFrame::Insert {
                fragment_scope,
                insertion,
                destination,
                ..
            } => {
                let result = self.lexical(site.scope, Some(fragment_scope), probe)?;
                if result.is_some() {
                    result
                } else {
                    match destination {
                        InsertDestination::Insertion => self.hygienic(insertion, probe)?,
                        InsertDestination::Target(site) => self.hygienic(site, probe)?,
                        InsertDestination::Anchored(site) => {
                            let anchored = self.hygienic(site, probe)?;
                            if anchored.is_none() {
                                self.hygienic(insertion, probe)?
                            } else {
                                anchored
                            }
                        },
                    }
                }
            },
        };
        self.anchors.pop();
        Ok(result)
    }

    fn lexical<T>(
        &mut self,
        start: ScopeId,
        stop: Option<ScopeId>,
        probe: &mut impl FnMut(
            &mut Self,
            &'a Scope,
            Option<&'a Scope>,
            &mut Option<T>,
        ) -> Result<bool, LookupError>,
    ) -> Result<Option<T>, LookupError> {
        let mut result = None;
        let mut scope = self.world.scope(start);
        loop {
            let peer =
                if Some(scope.id) != stop && matches!(scope.kind, ScopeKind::ModulePrivate(_)) {
                    // Preload is its own module's export table. Only other modules
                    // encounter it as a separate implicit fallback level.
                    scope
                        .parent
                        .map(|id| self.world.scope(id))
                        .filter(|parent| {
                            matches!(
                                parent.kind,
                                ScopeKind::ModuleExport | ScopeKind::Preload { .. }
                            )
                        })
                } else {
                    None
                };
            // Host bindings replace only the table, not the invocation's parent.
            let bindings = match scope.kind {
                ScopeKind::HostRun(id) => self.world.scope(id),
                _ => scope,
            };
            let settled = probe(self, bindings, peer, &mut result)?;
            self.lexical_depth += 1;
            let last = peer.unwrap_or(scope);
            if settled || Some(last.id) == stop {
                return Ok(result);
            }
            match last.parent {
                Some(parent) => scope = self.world.scope(parent),
                None => return Ok(result),
            }
        }
    }

    fn cyclic_level(&mut self, scope: &Scope, name: SymId) -> Result<bool, LookupError> {
        let id = scope.id;
        if let Some(wait) = scope.pending_sibling(self.world, name) {
            return Err(wait.into());
        }
        if scope.has_placeholder(name) {
            return Err(WaitTarget::Placeholder(id, name).into());
        }
        let state = if matches!(scope.kind, ScopeKind::AggregateMembers(_)) {
            self.world.classify_member_lookup(id, name, self.req)
        } else if scope.pending_mutators() > 0 {
            self.world
                .classify_lookup_mutators(self.req.consumer, id, name)
        } else {
            MutatorState::Settled
        };
        if let MutatorState::Wait(target) = state {
            return Err(target.into());
        }
        let mut cyclic = state == MutatorState::Cyclic;
        if let MutatorState::Provisional(target) = state {
            self.pending_miss.get_or_insert(target);
            cyclic = true;
        }
        if let ScopeKind::ModulePrivate(module) = scope.kind {
            match self.world.classify_pokes(self.req.consumer, module) {
                MutatorState::Wait(target) | MutatorState::Provisional(target) => {
                    return Err(target.into());
                },
                // A poke-only cycle is tracked by the coordinator's poke barrier.
                MutatorState::Cyclic => cyclic |= scope.pending_mutators() > 0,
                MutatorState::Settled => {},
            }
        }
        Ok(cyclic)
    }

    /// A pending provider may still affect other names. For an excluded
    /// spelling keep the committed same-level snapshots, not an empty level.
    fn import_provider(
        &self,
        scope: &'a Scope,
        name: SymId,
    ) -> Result<Option<&'a Scope>, LookupError> {
        match scope.kind {
            ScopeKind::PendingImports(key) => self.pending_provider(key, name),
            _ => Ok(Some(scope)),
        }
    }

    fn pending_provider(
        &self,
        mut key: crate::LocalPrefix,
        name: SymId,
    ) -> Result<Option<&'a Scope>, LookupError> {
        loop {
            let bound = self.world.prefix_footprint(key).expect("pending position");
            if let Some(&view) = bound.resolved.get(&name) {
                return Ok(Some(self.world.scope(view)));
            }
            if bound.may_supply(name) {
                return Err(WaitTarget::ReadLocalPrefix(key, name).into());
            }
            let crate::LocalImportLayer::Extend(previous) = bound.previous else {
                return Ok(None);
            };
            let scope = self.world.scope(previous);
            match scope.kind {
                ScopeKind::PendingImports(previous) => key = previous,
                _ => return Ok(Some(scope)),
            }
        }
    }

    fn captured(
        &mut self,
        scope: &'a Scope,
        name: SymId,
    ) -> Result<impl Iterator<Item = (bool, SnapshotBinding)> + 'a + use<'a>, LookupError> {
        scope.captured(self.world, name, self.req.type_query, &mut |ty| {
            self.probe
                .as_mut()
                .ok_or(LookupError::UnclassifiedReceiver)?
                .nominal(ty, self.req.span)
        })
    }

    fn bare_level(&mut self, scope: &'a Scope) -> Result<Option<BareImport>, LookupError> {
        let name = self.req.symbol;
        let cyclic = self.cyclic_level(scope, name)?;
        let shadowed = scope.inference_input(self.world, name)
            || scope.binds_locally(name)
            || matches!(scope.kind, ScopeKind::LocalLevel { .. })
                && self.captured(scope, name)?.next().is_some();
        if cyclic {
            let direct = scope.decls.get(name);
            let poked = scope.poked(name);
            self.seen.push(ObservedLevel {
                scope: scope.id,
                name,
                depth: self.lexical_depth,
                view: if shadowed {
                    LookupView::Direct
                } else {
                    LookupView::All
                },
                definitions: shadowed.then(|| direct.iter().chain(poked).copied().collect()),
            });
        }
        if shadowed {
            return Ok(Some(BareImport::Shadowed));
        }
        // Common declarations are authored at this visibility level. An
        // ordinary promotion, even from a common scope, is not a shadow.
        if matches!(
            scope.kind,
            ScopeKind::File | ScopeKind::ModulePrivate(_) | ScopeKind::ModuleExport
        ) {
            let mut common = Hits::new();
            self.common_declarations(scope, name, &mut common)?;
            if !common.is_empty() {
                return Ok(Some(BareImport::Shadowed));
            }
        }
        if let ScopeKind::EnumInitializer(owner, reader) = scope.kind
            && self.world.automatic_variant(owner, reader, name)?.is_some()
        {
            return Ok(Some(BareImport::Shadowed));
        }
        let provider = if let ScopeKind::LocalLevel { siblings, imports } = scope.kind {
            if let Some(table) = siblings {
                let other = self.world.scope(table);
                if other.pending_sibling(self.world, name).is_some()
                    || !other.decls.get(name).is_empty()
                    || !other.poked(name).is_empty()
                {
                    return Ok(Some(BareImport::Shadowed));
                }
            }
            let Some(view) = imports else { return Ok(None) };
            self.world.scope(view)
        } else {
            scope
        };
        let Some(provider) = self.import_provider(provider, name)? else {
            return Ok(None);
        };
        if provider.binds_locally(name) {
            return Ok(Some(BareImport::Shadowed));
        }
        Ok(provider.bare_import(self.world, name))
    }

    // Only the module's declarations augment the public view. Never walk its
    // lexical parent, its imported dependencies, private `using`s or pokes.
    fn module_declarations(
        &mut self,
        id: ScopeId,
        name: SymId,
        hits: &mut Hits,
    ) -> Result<(), LookupError> {
        let scope = self.world.scope(id);
        let direct = scope.direct_declarations_named(name);
        if self.cyclic_level(scope, name)? {
            self.seen.push(ObservedLevel {
                scope: id,
                name,
                depth: self.lexical_depth,
                view: LookupView::Authored,
                definitions: (!direct.is_empty()).then(|| DefBucket::from_slice(direct)),
            });
        }
        for &def in direct {
            merge(hits, LookupHit::direct(def, self.lexical_depth));
        }
        self.common_declarations(scope, name, hits)
    }

    // #module_parameters common code keeps its own declaration table.
    // Its same-visibility scope link is not an import or a promotion.
    fn common_declarations(
        &mut self,
        scope: &'a Scope,
        name: SymId,
        hits: &mut Hits,
    ) -> Result<(), LookupError> {
        for edge in scope.using_edges(self.world) {
            if !self.edges.contains(&edge)
                && let ResolvedUsing::Common(target) = *self.world.resolve_using(edge)?
            {
                self.edges.push(edge);
                self.module_declarations(target, name, hits)?;
                self.edges.pop();
            }
        }
        Ok(())
    }

    fn level_group(
        &mut self,
        scope: &'a Scope,
        peer: Option<&'a Scope>,
        name: SymId,
        mut hits: Hits,
        receiver: &mut Option<(RuntimeReceiver, Option<crate::body::SlotOrigin>)>,
    ) -> Result<Hits, LookupError> {
        let Some(scope) = self.import_provider(scope, name)? else {
            return Ok(hits);
        };
        let mut promoted = DefBucket::new();
        let mut promoted_receiver = None;
        let (siblings, imports) = match scope.kind {
            ScopeKind::LocalLevel { siblings, imports } => {
                for (promotion, binding) in self.captured(scope, name)? {
                    use SnapshotBinding as B;
                    let mut include_definition = |def| {
                        if promotion {
                            promoted.push(def);
                        } else {
                            merge(&mut hits, LookupHit::direct(def, self.lexical_depth));
                        }
                    };
                    let value = match binding {
                        B::Definition(def) | B::Procedure(def) => {
                            include_definition(def);
                            continue;
                        },
                        B::Ambiguous(defs) => {
                            promoted.extend_from_slice(&defs);
                            continue;
                        },
                        B::PendingProcedure(site, owner) => {
                            let Ok(Some(def)) = self
                                .world
                                .local_procedure(crate::LocalCallable::Named(site))
                            else {
                                return Err(WaitTarget::ReadLocalProcedure(site, owner).into());
                            };
                            include_definition(def);
                            continue;
                        },
                        B::Projected(receiver) => (receiver, None),
                        B::Runtime { ty, export, .. } => (RuntimeReceiver::Typed(ty), export),
                        B::Restore(_) => unreachable!("resolved by history"),
                    };
                    if !promotion {
                        *receiver = Some(value);
                        return Ok(hits);
                    }
                    promoted_receiver = Some(value);
                }
                (siblings, imports)
            },
            _ => (None, None),
        };
        // Only a private module has an export peer; only a captured block
        // has a sibling table. Neither table adds a lexical level.
        let level: &[_] = match peer.or_else(|| siblings.map(|id| self.world.scope(id))) {
            Some(other) => &[scope, other],
            None => &[scope],
        };
        let mut has_edges = false;
        let mut cyclic_levels = SmallVec::<[ScopeId; 2]>::new();
        let mut shadow = !hits.is_empty() && !self.req.kind.is_family();
        for &scope in level {
            // Snapshots and Preload can contribute edges even with no local usings.
            has_edges |= !scope.usings.is_empty()
                || matches!(
                    scope.kind,
                    ScopeKind::LocalImports(_)
                        | ScopeKind::PendingImports(_)
                        | ScopeKind::Preload { .. }
                );
            if self.cyclic_level(scope, name)? {
                cyclic_levels.push(scope.id);
            }
            shadow |= scope.direct_shadows_using(self.req.kind, name);
            for &(site, owner) in scope.captured_procedures(name) {
                let Ok(Some(def)) = self
                    .world
                    .local_procedure(crate::LocalCallable::Named(site))
                else {
                    return Err(WaitTarget::ReadLocalProcedure(site, owner).into());
                };
                shadow |= !self.req.kind.is_family();
                merge(&mut hits, LookupHit::direct(def, self.lexical_depth));
            }
            for &def in scope.decls.get(name).iter().chain(scope.poked(name)) {
                merge(
                    &mut hits,
                    LookupHit::lexical(def, self.lexical_depth, !self.edges.is_empty()),
                );
            }
        }
        shadow |= siblings.is_some() && !hits.is_empty() && !self.req.kind.is_family();
        // Even without edges, direct callable aliases must join the family.
        if !shadow && (has_edges || !promoted.is_empty() || imports.is_some() || !hits.is_empty()) {
            let providers = if has_edges { level } else { &[] };
            if !hits.is_empty() {
                promoted_receiver = None;
            }
            self.promote(name, &mut hits, &promoted, providers, imports)?;
        }
        if !shadow && let Some(value) = promoted_receiver {
            *receiver = Some(if hits.is_empty() {
                value
            } else {
                (RuntimeReceiver::Ambiguous(name), None)
            });
        }
        for id in cyclic_levels {
            self.seen.push(ObservedLevel {
                scope: id,
                name,
                depth: self.lexical_depth,
                // Retain the whole level's shadow decision: neither module
                // table can reconstruct it from its declarations alone.
                view: if shadow {
                    LookupView::Direct
                } else {
                    LookupView::All
                },
                definitions: (!hits.is_empty()).then(|| hits.iter().map(|hit| hit.def).collect()),
            });
        }
        Ok(hits)
    }

    fn resolve_callable(&mut self, def: DefId) -> Result<bool, LookupError> {
        if self.is_callable(def) {
            return Ok(true);
        }
        if let Some(probe) = &mut self.probe
            && let Some(alias) = probe.alias(def)?
        {
            self.aliases.insert(def, alias);
            return Ok(true);
        }
        Ok(false)
    }

    /// Same-level promotion is independent of whether the direct declarations
    /// came from a body, a detached projection, or a published namespace.
    fn promote(
        &mut self,
        name: SymId,
        hits: &mut Hits,
        promoted: &[DefId],
        providers: &[&'a Scope],
        imports: Option<ScopeId>,
    ) -> Result<(), LookupError> {
        // A constant alias extends the family just like an authored procedure.
        // Classify direct bindings *before* deciding whether to follow imports.
        if self.req.kind.is_family() {
            for hit in hits.iter() {
                if !self.resolve_callable(hit.def)? {
                    return Ok(());
                }
            }
        }
        // A forward reader's prefix can add direct overloads to an existing
        // sibling family. A non-callable shadow must not demand that prefix.
        let imports = match imports {
            Some(id) => self.import_provider(self.world.scope(id), name)?,
            None => None,
        };
        let mut shadow = false;
        if (hits.is_empty() || self.req.kind.is_family())
            && let Some(view) = imports
        {
            for &def in view.direct_declarations_named(name) {
                merge(hits, LookupHit::direct(def, self.lexical_depth));
                shadow |= !self.req.kind.is_family() || !self.resolve_callable(def)?;
            }
        }
        if shadow {
            return Ok(());
        }
        let direct_family = self.req.kind.is_family() && !hits.is_empty();
        for &def in promoted {
            let callable = self.req.kind.is_family() && self.resolve_callable(def)?;
            if !direct_family || callable {
                merge(hits, LookupHit::lexical(def, self.lexical_depth, true));
            }
        }
        for &scope in providers {
            // A spelling-specific view may itself reuse a pending predecessor.
            if let Some(view) = self.import_provider(scope, name)? {
                self.using_hits(view.using_edges(self.world), name, hits, direct_family)?;
            }
        }
        if let Some(view) = imports {
            self.using_hits(view.using_edges(self.world), name, hits, direct_family)?;
        }
        Ok(())
    }

    fn aggregate_static_hits(
        &mut self,
        scope: &'a Scope,
        name: SymId,
    ) -> Result<Hits, LookupError> {
        let cyclic = self.cyclic_level(scope, name)?;
        let mut hits: Hits = scope
            .direct_declarations_named(name)
            .iter()
            .copied()
            .filter(|&def| self.world.is_procedure(def) || self.world.is_aggregate_static(def))
            .map(|def| LookupHit::lexical(def, self.lexical_depth, !self.edges.is_empty()))
            .collect();
        let mut family = self.req.kind.is_family();
        if family {
            for hit in &hits {
                family &= self.resolve_callable(hit.def)?;
            }
        }
        if hits.is_empty() || family {
            let direct_family = !hits.is_empty();
            self.using_hits(
                scope.using_edges(self.world),
                name,
                &mut hits,
                direct_family,
            )?;
        }
        if cyclic {
            self.seen.push(ObservedLevel {
                scope: scope.id,
                name,
                depth: self.lexical_depth,
                view: LookupView::All,
                definitions: (!hits.is_empty()).then(|| hits.iter().map(|hit| hit.def).collect()),
            });
        }
        Ok(hits)
    }

    fn using_hits(
        &mut self,
        edges: impl IntoIterator<Item = UsingEdgeId>,
        name: SymId,
        hits: &mut Hits,
        direct_family: bool,
    ) -> Result<(), LookupError> {
        for id in edges {
            if self.edges.contains(&id) {
                continue;
            }
            if self
                .world
                .using_edge(id)
                .static_only
                .as_ref()
                .is_some_and(|set| !set.contains(&name))
            {
                continue;
            }
            let resolved = self.world.resolve_using(id)?;
            let filter = match resolved {
                ResolvedUsing::Common(_) => &UsingFilter::All,
                ResolvedUsing::Module { filter, .. }
                | ResolvedUsing::Aggregate { filter, .. }
                | ResolvedUsing::Scope { filter, .. } => filter,
            };
            let sources = filter.origins(name);
            if sources.is_empty() {
                continue;
            }
            let provider = match *resolved {
                ResolvedUsing::Module { target, .. } => self.world.module_export_scope(target)?,
                ResolvedUsing::Common(target) | ResolvedUsing::Scope { target, .. } => target,
                ResolvedUsing::Aggregate { target, .. } => self.world.aggregate_scope(target)?,
            };
            let provider = self.world.scope(provider);
            self.edges.push(id);
            for source in sources {
                let candidates = if matches!(resolved, ResolvedUsing::Aggregate { .. }) {
                    self.aggregate_static_hits(provider, source)?
                } else {
                    self.level_group(provider, None, source, Hits::new(), &mut None)?
                };
                for hit in candidates {
                    if !direct_family || self.is_callable(hit.def) {
                        merge(hits, hit);
                    }
                }
            }
            self.edges.pop();
        }
        Ok(())
    }
}

impl CallableAlias {
    pub(crate) fn contribute(&self, family: &mut Hits, hit: LookupHit) {
        match *self {
            Self::Procedure(def) => merge(family, LookupHit { def, ..hit }),
            Self::Family(ref members) => {
                for member in members.iter() {
                    merge(family, hit.through(*member));
                }
            },
        }
    }
}

impl LookupHit {
    pub(crate) fn through(self, member: Self) -> Self {
        Self {
            def: member.def,
            rank: self.rank.through(member.rank),
        }
    }

    pub(crate) fn direct(def: DefId, depth: u32) -> Self {
        Self::lexical(def, depth, false)
    }

    fn lexical(def: DefId, depth: u32, promoted: bool) -> Self {
        Self {
            def,
            rank: LookupRank(Visibility::Lexical { depth, promoted }),
        }
    }

    pub(crate) fn type_associated(def: DefId) -> Self {
        Self {
            def,
            rank: LookupRank(Visibility::TypeAssociated),
        }
    }

    fn prefer(&mut self, hit: Self) {
        if hit.rank < self.rank {
            *self = hit;
        }
    }
}

pub(crate) fn merge(hits: &mut Hits, hit: LookupHit) {
    if let Some(old) = hits.iter_mut().find(|old| old.def == hit.def) {
        old.prefer(hit);
    } else {
        hits.push(hit);
    }
}
