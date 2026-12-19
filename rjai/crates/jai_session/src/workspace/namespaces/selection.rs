//! Active aggregate selectors publish namespaces independently of storage.
//! Lookup can demand a later insertion without entering an unsettled arm.

use jai_check::{LookupKind, LookupRequest, MutatorState, StmtRef};
use jai_ir::StmtView;

use super::*;

// A child occupies its parent's position, even for text from another file.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Position {
    // As with immediate declarations, literal text is available before lookup.
    computed: bool,
    path: SourcePath,
}

#[expect(
    clippy::disallowed_types,
    reason = "effect order is semantic; queue keys are authored positions, never semantic IDs"
)]
type SourceQueue<T = StmtRef> = std::collections::BTreeMap<Position, T>;

#[derive(Default)]
pub(super) struct Selections {
    sites: Map<StmtRef, Producer>,
    pending: Map<ScopeId, Frontier>,
    deferred: Vec<ScopeId>,
    fields: Map<NominalId, FieldSources>,
}

impl Selections {
    pub(super) fn protects(&self, scope: ScopeId, name: SymId) -> bool {
        self.pending
            .get(&scope)
            .is_some_and(|f| f.protected.contains(&name))
    }

    pub(super) fn has_pending(&self, scope: ScopeId) -> bool {
        self.pending.contains_key(&scope)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Write {
    Static(SymId),
    // A filtered projection only supplies static names if its operand resolves to a module.
    Selected(SymId),
    Field(SymId),
    Automatic(SymId),
}

pub(super) type SourcePath = SmallVec<[u32; 3]>;

#[derive(Clone)]
enum FieldScope {
    Before(SourcePath),
    // Named constants and procedures are shared by all readers and can
    // refer to fields declared below their definitions.
    Instance,
}

struct FieldSite {
    scope: ScopeId,
    site: StmtRef,
    target: usize,
    path: SourcePath,
}

// Concrete selectors contribute active sites as they publish. Without
// selectors, build this index only on the first instance-wide query that
// cannot use the layout cursor's prefix. Both the cursor and independently
// demanded selectors must finish before the index can be retired.
struct FieldSources {
    root: StmtRef,
    sites: std::sync::OnceLock<Map<SymId, FieldSite>>,
    readers: Map<FacetKey, FieldScope>,
}

fn visit_fields(
    ir: &Fragment,
    region: StmtRef,
    scope: ScopeId,
    prefix: &[u32],
    mut visit: impl FnMut(SymId, FieldSite),
) {
    let (single, statements) = match ir.stmt(region.id) {
        StmtView::Block { statements } => (None, statements),
        _ => (Some(region.id), jai_ir::List::EMPTY),
    };
    for (ordinal, id) in single.into_iter().chain(ir.list(statements)).enumerate() {
        let Some((decl, _)) = jai_check::member_declaration(ir, ir.stmt(id)) else {
            continue;
        };
        let decl = ir.declaration(decl);
        if decl.kind == DeclarationKind::Constant
            || matches!(
                decl.initializer,
                Initializer::Procedure(_) | Initializer::Aggregate(_)
            )
        {
            continue;
        }
        for (target, binding) in decl.targets.iter().enumerate() {
            let DeclTarget::Bind { name, .. } = binding else {
                continue;
            };
            if name.symbol == SymId::UNDERSCORE {
                continue;
            }
            let mut path = SourcePath::from_slice(prefix);
            path.push(u32::try_from(ordinal).expect("member statement index"));
            // The target selects a binding, not a new lexical position.
            visit(name.symbol, FieldSite {
                scope,
                site: StmtRef {
                    fragment: region.fragment,
                    id,
                },
                target,
                path,
            });
        }
    }
}

impl Selections {
    pub(super) fn begin_fields(&mut self, owner: NominalId, root: StmtRef) {
        self.fields.insert(owner, FieldSources {
            root,
            sites: Default::default(),
            readers: Default::default(),
        });
    }

    pub(super) fn has_field_index(&self, owner: NominalId) -> bool {
        self.fields
            .get(&owner)
            .is_some_and(|fields| fields.sites.get().is_some())
    }
}

// A guard may mention the same name in both arms. Most names have just
// one writer; only competing sites need a queue ordered by source position.
enum Guards {
    One(StmtRef),
    Many(SourceQueue),
}

impl Guards {
    fn add(&mut self, site: StmtRef, at: &Position, sites: &Map<StmtRef, Producer>) -> bool {
        if let Self::One(first) = *self {
            if first == site {
                return false;
            }
            *self = Self::Many(SourceQueue::from([(sites[&first].position.clone(), first)]));
        }
        let Self::Many(queue) = self else {
            unreachable!()
        };
        queue.insert(at.clone(), site).is_none()
    }

    fn remove_last(&mut self, at: &Position) -> bool {
        match self {
            Self::One(_) => true,
            Self::Many(queue) => {
                queue.remove(at).expect("active guard");
                queue.is_empty()
            },
        }
    }

    fn first_matching(&self, mut eligible: impl FnMut(StmtRef) -> bool) -> Option<StmtRef> {
        match self {
            Self::One(site) => eligible(*site).then_some(*site),
            Self::Many(queue) => queue.values().copied().find(|&site| eligible(site)),
        }
    }
}

// A generator can use its own bootstrap input once all candidates have
// been tried. Otherwise each sibling must independently permit fallback:
// an exhausted writer cannot speak for another that's still blocked.
#[derive(Default)]
struct CyclicWriters {
    own: Option<StmtRef>,
    sibling: Option<StmtRef>,
    fallback: Option<StmtRef>,
}

impl CyclicWriters {
    fn record(&mut self, site: StmtRef, permission: SelectorRead) {
        match permission {
            SelectorRead::Own => self.own = Some(site),
            SelectorRead::Sibling => self.sibling = Some(site),
            SelectorRead::Fallback => self.fallback = Some(site),
        }
    }

    fn pending(&self) -> Option<StmtRef> {
        self.sibling.filter(|_| self.own.is_none())
    }
}

struct Producer {
    owner: NominalId,
    scope: ScopeId,
    module_alias: Option<SymId>,
    position: Position,
    names: Option<Vec<Write>>,
    causal: SmallVec<[(FacetKey, TextRange, SelectorRead); 1]>,
}

impl Producer {
    fn static_names(&self) -> impl Iterator<Item = SymId> + '_ {
        self.names
            .iter()
            .flatten()
            .filter_map(|&write| match write {
                Write::Selected(name) => Some(name),
                _ => None,
            })
    }

    fn dependency(&self, consumer: FacetKey, span: Option<TextRange>) -> Option<SelectorRead> {
        self.causal.iter().find_map(|&(key, at, dependency)| {
            (key == consumer && span.is_none_or(|span| span == at)).then_some(dependency)
        })
    }
}

#[derive(Default)]
struct Frontier {
    // Partition active sites. The next eligible position can hold either a
    // fresh check or a suspended check's now-runnable detached evaluation.
    eligible: SourceQueue<(StmtRef, SelectorActivation)>,
    started: SourceQueue,
    // Furthest demanded site, only while this instance is on `deferred`.
    through: Option<StmtRef>,
    guarded: Map<Write, Guards>,
    protected: rustc_hash::FxHashSet<SymId>,
    fallbacks: Map<SymId, SmallVec<[SourcePath; 1]>>,
    opaque: SourceQueue,
}

impl Frontier {
    fn first(&self) -> Option<StmtRef> {
        self.eligible
            .first_key_value()
            .map(|(at, (site, _))| (at, site))
            .into_iter()
            .chain(self.started.first_key_value())
            .min_by_key(|&(at, _)| at)
            .map(|(_, &site)| site)
    }

    fn activate(&mut self) -> (StmtRef, SelectorActivation) {
        let (position, work) = self.eligible.pop_first().expect("requested selector");
        self.started.insert(position, work.0);
        work
    }
}

impl AggregateNamespaces {
    pub(in crate::workspace) fn has_deferred_members(&self) -> bool {
        !self.selections.deferred.is_empty()
    }
}

// Within an aggregate, declaration_alias can forward a module only
// through an untyped constant initialized by a name or member path.
fn possible_alias(ir: &Fragment, decl: &jai_ir::Declaration, target: usize) -> bool {
    let Initializer::Values(values) = decl.initializer else {
        return false;
    };
    matches!(decl.targets[target], DeclTarget::Bind { ty: None, .. })
        && ir.list(values).nth(target).is_some_and(|id| {
            matches!(
                ir.expr(id),
                jai_ir::ExprView::Ident { .. } | jai_ir::ExprView::Member { .. }
            )
        })
}

/// The exact names of both arms are potential writes, not declarations.
/// A potential insertion makes the *guard* opaque. The insertion itself is
/// neither registered nor runnable until its enclosing arm is chosen.
fn guarded_names(ir: &Fragment, node: jai_ir::IfStmt, enumeration: bool) -> (Vec<Write>, bool) {
    let mut opaque = false;
    let mut pending = SmallVec::<[_; 4]>::new();
    let mut names = Vec::new();
    pending.extend(node.yes);
    pending.extend(node.no);
    while let Some(stmt) = pending.pop() {
        match ir.stmt(stmt) {
            StmtView::Block { statements } => pending.extend(ir.list(statements)),
            StmtView::If(node) => {
                pending.extend(node.yes);
                pending.extend(node.no);
            },
            StmtView::Case { body, .. } => pending.extend(body),
            StmtView::Directive { .. } if jai_check::is_member_selection(ir, stmt) => opaque = true,
            StmtView::Expr { values } if enumeration => {
                for expr in ir.list(values) {
                    if let jai_ir::ExprView::Ident { symbol, .. } = ir.expr(expr) {
                        names.push(Write::Automatic(symbol));
                    }
                }
            },
            StmtView::Decl { .. } | StmtView::Using { .. } => {
                if !enumeration
                    && let StmtView::Using { using } = ir.stmt(stmt)
                    && let Some((_, selected)) =
                        Workspace::aggregate_module_selection(ir, ir.using(using))
                {
                    names.extend(selected.into_iter().map(Write::Selected));
                }
                for (_, decl) in jai_check::member_region_declarations(ir, stmt) {
                    let decl = ir.declaration(decl);
                    for target in &decl.targets {
                        if let DeclTarget::Bind { name, .. } = target {
                            if decl.kind == DeclarationKind::Constant {
                                names.push(Write::Static(name.symbol));
                            } else {
                                names.push(Write::Field(name.symbol));
                            }
                        }
                    }
                }
            },
            _ => {},
        }
    }
    (names, opaque)
}

#[derive(Clone, Copy)]
enum Reader {
    Lexical(LookupRequest),
    Qualified(Option<FacetKey>),
}

impl Workspace {
    /// Normally selectors finish first. A failed or abandoned layout (for
    /// example, an invalid #align) can still have a qualified reader waiting
    /// on a selector, including on child sites yet to be admitted.
    pub(in crate::workspace) fn finish_field_sources(&mut self, owner: NominalId) {
        let names = &mut self.aggregate_names;
        if names
            .scopes
            .get(&owner)
            .is_some_and(|scope| names.selections.pending.contains_key(scope))
        {
            return;
        }
        names.selections.fields.remove(&owner);
        if let Some(index) = names.enums.remove(&owner) {
            index.record_padding_ordinals(&self.defs, &mut names.padding_ordinals);
        }
    }

    pub(super) fn index_selectors(
        &mut self,
        owner: NominalId,
        region: StmtRef,
        scope: ScopeId,
        prefix: &[u32],
    ) {
        let ir = self
            .fragments
            .get(region.fragment.to_u32())
            .expect("member region");
        let (single, statements) = match ir.stmt(region.id) {
            StmtView::Block { statements } => (None, statements),
            _ => (Some(region.id), jai_ir::List::EMPTY),
        };
        let namespace = self.aggregate_names.scopes[&owner];
        let enumeration = self.pool.nominal(owner).kind == NominalKind::Enum;
        // A switch arm can publish multiple roots. Advertise the explicit
        // filter now, and resolve its operand only when the site runs, after
        // all sibling roots have been indexed. Storage publishes no edge.
        let sites: Vec<_> = single
            .into_iter()
            .chain(ir.list(statements))
            .enumerate()
            .filter_map(|(ordinal, id)| {
                let (module_alias, names, opaque) = match ir.stmt(id) {
                    StmtView::Using { using } if !enumeration => {
                        let (alias, names) = Self::aggregate_module_selection(ir, ir.using(using))?;
                        (
                            Some(alias),
                            Some(names.into_iter().map(Write::Selected).collect()),
                            false,
                        )
                    },
                    StmtView::If(node) if jai_check::is_member_selection(ir, id) => {
                        let (names, opaque) = guarded_names(ir, node, enumeration);
                        (None, Some(names), opaque)
                    },
                    _ if jai_check::is_member_selection(ir, id) => (None, None, true),
                    _ => return None,
                };
                let mut path = SmallVec::from_slice(prefix);
                path.push(u32::try_from(ordinal).expect("member statement index"));
                let position = Position {
                    computed: !jai_check::literal_member_insertion(ir, id),
                    path,
                };
                let site = StmtRef {
                    fragment: region.fragment,
                    id,
                };
                let producer = Producer {
                    owner,
                    scope,
                    position,
                    module_alias,
                    names,
                    causal: SmallVec::new(),
                };
                Some((site, ir.stmt_span(id), producer, opaque))
            })
            .collect();
        if sites.is_empty() && prefix.is_empty() {
            return;
        }
        // A selected region can introduce fields even when it contains no
        // selectors of its own. Use source order, not literal-admission order.
        let selections = &mut self.aggregate_names.selections;
        if prefix.is_empty() && !selections.fields.contains_key(&owner) {
            selections.begin_fields(owner, region);
        }
        let sources = selections
            .fields
            .get_mut(&owner)
            .expect("active field sources");
        if prefix.is_empty() {
            sources.sites = Map::default().into();
        }
        let fields = sources.sites.get_mut().expect("active selector index");
        let frontier = selections.pending.entry(namespace).or_default();
        visit_fields(ir, region, scope, prefix, |name, field| {
            if frontier
                .fallbacks
                .get(&name)
                .is_some_and(|roots| roots.iter().any(|root| field.path.starts_with(root)))
            {
                self.diags.push(diagnostic(
                    ir.file(),
                    ir.stmt_span(field.site.id),
                    "SCOPE_MUTATION",
                    format!("admitting field {name} would change an earlier lookup"),
                ));
            }
            fields.entry(name).or_insert(field);
        });
        for (site, span, mut producer, opaque) in sites {
            let position = &producer.position;
            let frontier = self
                .aggregate_names
                .selections
                .pending
                .entry(namespace)
                .or_default();
            frontier
                .eligible
                .insert(position.clone(), (site, SelectorActivation::Start));
            if let Some(names) = &mut producer.names {
                use hashbrown::hash_map::Entry;
                names.retain(|&name| match frontier.guarded.entry(name) {
                    Entry::Vacant(slot) => {
                        slot.insert(Guards::One(site));
                        true
                    },
                    Entry::Occupied(mut entry) => {
                        entry
                            .get_mut()
                            .add(site, position, &self.aggregate_names.selections.sites)
                    },
                });
            }
            if opaque {
                frontier.opaque.insert(position.clone(), site);
            }
            self.aggregate_names.selections.sites.insert(site, producer);
            self.register(
                self.owner(site.fragment),
                span,
                FacetKey::MemberSelection(site),
                Lane::Pure,
                2,
                owner.to_u32(),
            );
        }
    }

    /// Only same-instance dependencies share a selector's lexical cutoff.
    /// A sibling selector or field header has its own authored position.
    pub(super) fn forward_selection(&mut self, caller: FacetKey, dependency: FacetKey) -> bool {
        if self.aggregate_names.selections.fields.is_empty()
            || matches!(
                dependency,
                FacetKey::MemberSelection(_) | FacetKey::FieldType(..)
            )
        {
            return false;
        }
        let Some(owner) = self.field_owner(dependency) else {
            return false;
        };
        let selectors = &mut self.aggregate_names.selections;
        let Some(fields) = selectors.fields.get_mut(&owner) else {
            return false;
        };
        if fields.readers.contains_key(&dependency) {
            return false;
        }
        let inherited = match caller {
            FacetKey::MemberSelection(site) => selectors
                .sites
                .get(&site)
                .filter(|p| p.owner == owner)
                .map(|p| FieldScope::Before(p.position.path.clone())),
            FacetKey::FieldType(id, name) if id == owner => Some(FieldScope::Before(
                fields.sites.get().expect("field source")[&name]
                    .path
                    .clone(),
            )),
            _ => fields.readers.get(&caller).cloned(),
        };
        let named = matches!(dependency, FacetKey::Header(_) | FacetKey::Value(_))
            || dependency
                .enclosing_procedure()
                .is_some_and(|proc| !matches!(self.procs[proc].origin, ProcOrigin::Run(_)));
        let cutoff = if named {
            if inherited.is_none()
                && caller != FacetKey::AggregateShape(owner)
                && !self
                    .aggregate_names
                    .pending_fields
                    .get(&owner)
                    .is_some_and(|prefix| prefix.readers.contains(&caller))
            {
                return false;
            }
            FieldScope::Instance
        } else if let Some(inherited) = inherited {
            inherited
        } else {
            // An inline field #run borrows the layout cursor as before.
            return false;
        };
        fields.readers.insert(dependency, cutoff);
        true
    }

    pub(super) fn selection_field_type(
        &self,
        owner: NominalId,
        consumer: FacetKey,
        name: SymId,
        span: TextRange,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Option<Fact<Option<TypeId>>> {
        let selectors = &self.aggregate_names.selections;
        let scope = *self.aggregate_names.scopes.get(&owner)?;
        let fields = selectors.fields.get(&owner)?;
        let sites = || {
            fields.sites.get_or_init(|| {
                let ir = self
                    .fragments
                    .get(fields.root.fragment.to_u32())
                    .expect("member source");
                let mut sites = Map::default();
                visit_fields(ir, fields.root, scope, &[], |name, field| {
                    sites.entry(name).or_insert(field);
                });
                sites
            })
        };
        let cutoff = match consumer {
            FacetKey::MemberSelection(site) => Some(
                &selectors
                    .sites
                    .get(&site)
                    .filter(|p| p.owner == owner)?
                    .position
                    .path,
            ),
            FacetKey::FieldType(id, name) if id == owner => Some(&sites().get(&name)?.path),
            _ => match fields.readers.get(&consumer)? {
                FieldScope::Before(path) => Some(path),
                FieldScope::Instance => None,
            },
        };
        let visible = |path: &SourcePath| cutoff.is_none_or(|end| path < end);
        // A parked layout can be farther along than an independent reader.
        // The discriminator has no source site and precedes every declaration.
        if let Some(&ty) = self
            .aggregate_names
            .pending_fields
            .get(&owner)
            .and_then(|prefix| prefix.types.get(&name))
            && (cutoff.is_none() || sites().get(&name).is_none_or(|field| visible(&field.path)))
        {
            return Some(Ok(Some(ty)));
        }
        if let Some(field) = sites().get(&name)
            && visible(&field.path)
        {
            return Some(
                self.ready(FacetKey::FieldType(owner, name), |value| match value {
                    Value::FieldType(header) => Some(Some(header.ty)),
                    _ => None,
                }),
            );
        }
        let Some(frontier) = selectors.pending.get(&scope) else {
            return Some(Ok(None));
        };
        // A later generator can be needed to decide an earlier guard. Only
        // an earlier possible field writer can prevent a lexical fallback.
        if let Some(site) = frontier
            .guarded
            .get(&Write::Field(name))
            .and_then(|guards| guards.first_matching(|_| true))
            && visible(&selectors.sites[&site].position.path)
        {
            return Some(Err(FacetKey::MemberSelection(site).into()));
        }
        // A selected static declaration already binds this name. A second
        // storage declaration of the same name would be a duplicate.
        if !self.scopes[scope]
            .direct_declarations_named(name)
            .is_empty()
        {
            return Some(Ok(None));
        }
        // This is the storage probe of an unevaluated query. Protect
        // absence under each cyclic writer, then let lexical lookup try
        // a visible binding. A true miss there still waits for a writer.
        let mut skipped = SmallVec::<[_; 1]>::new();
        let mut writers = CyclicWriters::default();
        // Literal insertions and computed sites each form an ordered run.
        for (position, &site) in &frontier.opaque {
            if !visible(&position.path) {
                if position.computed {
                    break;
                }
                continue;
            }
            let producer = &selectors.sites[&site];
            let Some(permission) = producer.dependency(consumer, Some(span)) else {
                return Some(Err(FacetKey::MemberSelection(site).into()));
            };
            writers.record(site, permission);
            skipped.push(site);
        }
        if let Some(site) = writers.pending() {
            return Some(Err(FacetKey::MemberSelection(site).into()));
        }
        for site in skipped {
            bypasses.push(PendingBypass {
                scope,
                symbol: name,
                kind: LookupKind::Single,
                type_query: false,
                view: jai_check::LookupView::All,
                observed: jai_check::ObservedAnswer::FieldAbsent(site),
                span,
                consumer,
            });
        }
        Some(Ok(None))
    }

    // Every admitted member receives a fresh definition. No earlier answer
    // for a protected name could already contain it, so retain one name,
    // not every caller's candidate list and span, until selection closes.
    pub(in crate::workspace) fn protect_member(&mut self, scope: ScopeId, name: SymId) {
        self.aggregate_names
            .selections
            .pending
            .get_mut(&scope)
            .expect("active selector")
            .protected
            .insert(name);
    }

    pub(in crate::workspace) fn record_field_fallback(
        &mut self,
        scope: ScopeId,
        site: StmtRef,
        name: SymId,
    ) {
        let selectors = &mut self.aggregate_names.selections;
        let root = &selectors.sites[&site].position.path;
        let frontier = selectors.pending.get_mut(&scope).expect("active selector");
        let roots = frontier.fallbacks.entry(name).or_default();
        if !roots.contains(root) {
            roots.push(root.clone());
        }
    }

    pub(in crate::workspace) fn field_input(
        &self,
        owner: NominalId,
        name: SymId,
    ) -> jai_check::FieldInput<'_> {
        let field = &self.aggregate_names.selections.fields[&owner]
            .sites
            .get()
            .expect("field source")[&name];
        jai_check::FieldInput {
            owner,
            scope: field.scope,
            site: field.site,
            target: field.target,
            fragment: self
                .fragments
                .get(field.site.fragment.to_u32())
                .expect("field source"),
        }
    }

    pub(in crate::workspace) fn active_owner(&self, site: StmtRef) -> Option<NominalId> {
        self.aggregate_names
            .selections
            .sites
            .get(&site)
            .map(|p| p.owner)
    }

    // Keep at most one outstanding demand per instance. On a shared wakeup,
    // use source positions, not creation order: a newly selected child can
    // precede an evaluation that already ran as far as its input dependency.
    pub(in crate::workspace) fn defer_member(
        &mut self,
        site: StmtRef,
        activation: SelectorActivation,
    ) -> bool {
        let selectors = &mut self.aggregate_names.selections;
        let producer = &selectors.sites[&site];
        let scope = self.aggregate_names.scopes[&producer.owner];
        let frontier = selectors.pending.get_mut(&scope).expect("active selector");
        if frontier.first() == Some(site) {
            if matches!(activation, SelectorActivation::Start) {
                frontier.activate();
            }
            return false;
        }
        if let SelectorActivation::Resume(_) = activation {
            let (at, site) = frontier
                .started
                .remove_entry(&producer.position)
                .expect("active selector operand");
            frontier.eligible.insert(at, (site, activation));
        }
        match frontier.through {
            None => selectors.deferred.push(scope),
            Some(bound) if selectors.sites[&bound].position >= producer.position => return true,
            _ => {},
        }
        frontier.through = Some(site);
        true
    }

    pub(in crate::workspace) fn next_member_work(&mut self) -> Option<FacetKey> {
        let selectors = &mut self.aggregate_names.selections;
        let scope = selectors.deferred.last()?;
        let frontier = selectors
            .pending
            .get_mut(scope)
            .expect("requested selector");
        let (site, activation) = frontier.activate();
        if frontier.through == Some(site) {
            frontier.through = None;
            selectors.deferred.pop();
        }
        Some(match activation {
            SelectorActivation::Start => FacetKey::MemberSelection(site),
            SelectorActivation::Resume(eval) => FacetKey::ComptimeEval(EvalKey::Site(eval)),
        })
    }

    fn alias_writer(&self, owner: NominalId, namespace: ScopeId, name: SymId) -> Option<StmtRef> {
        let selectors = &self.aggregate_names.selections;
        // An admitted direct field already occupies the name. An alias
        // introduced later would be a duplicate, not a module operand.
        if selectors
            .fields
            .get(&owner)
            .and_then(|fields| fields.sites.get())
            .is_some_and(|fields| fields.contains_key(&name))
        {
            return None;
        }
        // A selected export is not a direct alias. A still active guard
        // or insertion, however, can declare the operand in this aggregate.
        let frontier = selectors.pending.get(&namespace)?;
        frontier
            .guarded
            .get(&Write::Static(name))
            .and_then(|guards| guards.first_matching(|_| true))
            .or_else(|| frontier.opaque.values().next().copied())
    }

    fn aggregate_alias(&self, namespace: ScopeId, name: SymId) -> Option<DefId> {
        let &[alias] = self.scopes[namespace].direct_declarations_named(name) else {
            return None;
        };
        if self.defs[alias].kind != DeclKind::Const {
            return None;
        }
        let binding = self.declaration_sources.get(&alias)?;
        let DeclarationSource::Fragment(id, decl) = binding.source else {
            return None;
        };
        let ir = self.fragments.get(id.to_u32())?;
        possible_alias(ir, ir.declaration(decl), binding.target as usize).then_some(alias)
    }

    pub(in crate::workspace) fn selector_module(
        &self,
        task: Task,
        site: StmtRef,
    ) -> Option<Report> {
        let producer = &self.aggregate_names.selections.sites[&site];
        let name = producer.module_alias?;
        let namespace = self.aggregate_names.scopes[&producer.owner];
        Some(if let Some(alias) = self.aggregate_alias(namespace, name) {
            self.aggregate_using(task, namespace, alias, producer.static_names().collect())
        } else if let Some(writer) = self.alias_writer(producer.owner, namespace, name) {
            self.wait(FacetKey::MemberSelection(writer).into(), task.span)
        } else {
            Outcome::Ready(Value::MemberSelection(SelectedMembers::Storage)).into()
        })
    }

    pub(in crate::workspace) fn selector_scope(&self, site: StmtRef) -> ScopeId {
        self.aggregate_names.selections.sites[&site].scope
    }

    pub(in crate::workspace) fn publish_selection(
        &mut self,
        task: Task,
        site: StmtRef,
        selection: &mut SelectedMembers,
        recheck: &mut Vec<Recheck>,
    ) -> Result<(), Diag> {
        if matches!(selection, SelectedMembers::Module(_)) {
            // Validate against the live frontier, including other readers
            // committed in this wave, before closing the selector.
            let selectors = &self.aggregate_names.selections;
            let producer = &selectors.sites[&site];
            let namespace = self.aggregate_names.scopes[&producer.owner];
            if let Some(name) = producer
                .static_names()
                .find(|&name| selectors.protects(namespace, name))
            {
                return Err(diagnostic(
                    task.file,
                    task.span,
                    "SCOPE_MUTATION",
                    format!("using would change an earlier lookup of {name}"),
                ));
            }
            // Once installed the scope owns this edge. Shape readers only
            // need to know that this site contributes no storage.
            if let SelectedMembers::Module(view) =
                std::mem::replace(selection, SelectedMembers::Roots(Box::new([])))
            {
                self.publish_using_edge(task, namespace, *view, &Map::default())
                    .map_err(|error| diagnostic(task.file, task.span, "SCOPE_MUTATION", error))?;
            }
        }
        let producer = self
            .aggregate_names
            .selections
            .sites
            .remove(&site)
            .expect("active selector");
        // A miss parks on only one unresolved site. Any sibling it had to
        // skip can now have supplied that name, even in a three-way cycle.
        for (reader, span, dependency) in &producer.causal {
            if *dependency != SelectorRead::Own {
                recheck.push(Recheck::Selection(*reader, *span));
            }
        }
        let owner = producer.owner;
        if let Some(index) = self.aggregate_names.enums.get_mut(&owner) {
            index.resolve(&producer.position.path);
        }
        let namespace = self.aggregate_names.scopes[&owner];
        let pending = &mut self.aggregate_names.selections.pending;
        let frontier = pending.get_mut(&namespace).expect("active selector");
        if let Some(names) = producer.names {
            for name in names {
                let guards = frontier.guarded.get_mut(&name).expect("active guard");
                if guards.remove_last(&producer.position) {
                    frontier.guarded.remove(&name);
                }
            }
        }
        frontier.opaque.remove(&producer.position);
        frontier
            .started
            .remove(&producer.position)
            .expect("started selector");
        let mut prefix = producer.position.path.clone();
        for (index, &root) in selection.roots().iter().enumerate() {
            let scope = self.declare_region(owner, root)?;
            prefix.push(u32::try_from(index).expect("member root index"));
            self.index_selectors(owner, root, scope, &prefix);
            self.extend_enum_index(owner, root, &prefix);
            prefix.pop();
        }
        let pending = &mut self.aggregate_names.selections.pending;
        let frontier = pending.get(&namespace).expect("active selector");
        if frontier.eligible.is_empty() && frontier.started.is_empty() {
            pending.remove(&namespace);
            if self.facets.get(FacetKey::AggregateShape(owner)).is_some() {
                self.finish_field_sources(owner);
            }
        }
        Ok(())
    }

    pub(super) fn automatic_writer(
        &self,
        owner: NominalId,
        name: SymId,
        before: &SourcePath,
    ) -> Option<StmtRef> {
        let selectors = &self.aggregate_names.selections;
        let scope = self.aggregate_names.scopes[&owner];
        let guards = selectors
            .pending
            .get(&scope)?
            .guarded
            .get(&Write::Automatic(name))?;
        guards.first_matching(|site| selectors.sites[&site].position.path < *before)
    }

    pub(super) fn may_change_enum_order(&self, site: StmtRef) -> bool {
        let Some(producer) = self.aggregate_names.selections.sites.get(&site) else {
            return true;
        };
        let frontier =
            &self.aggregate_names.selections.pending[&self.aggregate_names.scopes[&producer.owner]];
        frontier.opaque.contains_key(&producer.position)
            || producer
                .names
                .as_ref()
                .is_none_or(|names| !names.is_empty())
    }

    /// A nested member can be called independently while the shape is still
    /// selecting its declarations. Don't capture an incomplete environment:
    /// only readers on a selector's own demand chain may run ahead of it.
    pub(in crate::workspace) fn enum_reader_order(&self, owner: NominalId, def: DefId) -> Fact<()> {
        let selectors = &self.aggregate_names.selections;
        let scope = self.aggregate_names.scopes[&owner];
        let Some(frontier) = selectors.pending.get(&scope) else {
            return Ok(());
        };
        let key = FacetKey::Value(def);
        if !selectors.fields[&owner].readers.contains_key(&key) {
            let first = frontier.first().expect("pending selector");
            // A transitive edge through an external procedure can be
            // discovered by the scheduler's cycle recovery instead.
            if selectors.sites[&first].dependency(key, None).is_none() {
                return Err(FacetKey::MemberSelection(first).into());
            }
        }
        Ok(())
    }

    pub(in crate::workspace) fn await_member_order(&self, scope: ScopeId) -> Fact<()> {
        if let Some(site) = self
            .aggregate_names
            .selections
            .pending
            .get(&scope)
            .and_then(Frontier::first)
        {
            return Err(FacetKey::MemberSelection(site).into());
        }
        Ok(())
    }

    // A qualified observer must not run a later generator ahead of an active
    // earlier effect. Only the producer's own dependencies may advance another
    // site out of order. An arm cannot supply an input to its own guard.
    fn pending_member(&self, scope: ScopeId, name: SymId, reader: Reader) -> MutatorState {
        let selectors = &self.aggregate_names.selections;
        let Some(frontier) = selectors.pending.get(&scope) else {
            return MutatorState::Settled;
        };
        let exact = frontier.guarded.get(&Write::Static(name));
        let selected = frontier.guarded.get(&Write::Selected(name));
        if exact.is_none() && selected.is_none() && frontier.opaque.is_empty() {
            return MutatorState::Settled;
        }
        let ScopeKind::AggregateMembers(owner) = self.scopes[scope].kind else {
            unreachable!("member frontier")
        };
        let consumer = match reader {
            Reader::Lexical(request) => Some(request.consumer),
            Reader::Qualified(consumer) => consumer,
        };
        let wait = |site| MutatorState::Wait(FacetKey::MemberSelection(site).into());
        let input = consumer.is_some_and(|key| match key {
            FacetKey::MemberSelection(site) => self.active_owner(site) == Some(owner),
            FacetKey::FieldType(id, _) => id == owner,
            _ => selectors
                .fields
                .get(&owner)
                .is_some_and(|fields| fields.readers.contains_key(&key)),
        });
        if !input {
            return wait(frontier.first().expect("active member frontier"));
        }
        let dependency = |site| {
            let span = match reader {
                Reader::Lexical(req) => Some(req.span),
                // A qualified miss can try another writer, never an outer name.
                Reader::Qualified(_) => None,
            };
            selectors.sites[&site].dependency(consumer?, span)
        };
        let own_guard = |site| {
            consumer == Some(FacetKey::MemberSelection(site))
                || dependency(site) == Some(SelectorRead::Own)
        };
        // A presence test can supply a fallback in its own arm. Do not skip
        // sibling writers of that name, even if the deciding guard was first.
        if let Some(site) = exact.and_then(|guards| {
            guards.first_matching(|site| {
                !matches!(reader, Reader::Lexical(req) if req.kind == LookupKind::Exists)
                    || !own_guard(site)
            })
        }) {
            return wait(site);
        }
        // A filtered projection and the guard declaring its operand may
        // need each other. Try independent writers first. Only the scheduler
        // can permit a cyclic outer read; publishing a real module edge then
        // checks the recorded bypass, while storage cannot change the answer.
        let mut writers = CyclicWriters::default();
        let mut selected_presence = false;
        if let Some(site) = selected.and_then(|guards| {
            guards.first_matching(|site| {
                if matches!(reader, Reader::Lexical(_)) && own_guard(site) {
                    return false;
                }
                if let Some(permission) = dependency(site) {
                    if permission == SelectorRead::Fallback
                        && matches!(reader, Reader::Lexical(req) if req.kind == LookupKind::Exists)
                    {
                        // This explicit selection cannot decide the presence
                        // test on which it depends. Protect even an absence.
                        selected_presence = true;
                    } else {
                        writers.record(site, permission);
                    }
                    return false;
                }
                true
            })
        }) {
            return wait(site);
        }
        // The enclosing aggregate type is a bootstrap input too: S.ON
        // must be able to query the same active namespace as #this.ON.
        // A visible callee's signature must not run a later generator just
        // to resolve `-> bool` or `-> Flag`. Exact writers still win above;
        // provisional reads record the bypass and real misses still wait.
        let bootstrap = matches!(reader, Reader::Lexical(req) if match req.kind {
            LookupKind::Callee | LookupKind::CallQualifier => true,
            LookupKind::TypeName if matches!(req.consumer, FacetKey::Header(_)) => true,
            LookupKind::Single | LookupKind::TypeName => self.pool.nominal(owner).name == name,
            _ => false,
        });
        for &site in frontier.opaque.values() {
            let guard = selectors.sites[&site].names.is_some();
            if guard
                && consumer == Some(FacetKey::MemberSelection(site))
                && matches!(reader, Reader::Lexical(_))
            {
                continue;
            }
            match dependency(site) {
                Some(SelectorRead::Own) if guard && matches!(reader, Reader::Lexical(_)) => {
                    continue;
                },
                Some(permission) => writers.record(site, permission),
                // A visible callee can bootstrap; a miss still needs a writer.
                None if bootstrap => {
                    return MutatorState::Provisional(FacetKey::MemberSelection(site).into());
                },
                None => return wait(site),
            }
        }
        if !bootstrap && let Some(site) = writers.pending() {
            return wait(site);
        }
        if let Some(site) = writers.own.or(writers.sibling).or(writers.fallback) {
            // No outer binding can answer a qualified miss. A presence
            // test still cannot assume absence across a sibling cycle.
            if matches!(reader, Reader::Qualified(_))
                || (writers.own.is_none()
                    && matches!(reader, Reader::Lexical(req) if req.kind == LookupKind::Exists))
            {
                return wait(site);
            }
            return MutatorState::Provisional(FacetKey::MemberSelection(site).into());
        }
        // A dormant arm cannot decide its own existence. Preserve a value
        // used by its guard against later shadowing, but allow a presence
        // check to select a fallback declaration in that very arm.
        match reader {
            Reader::Lexical(req) if selected_presence || req.kind != LookupKind::Exists => {
                MutatorState::Cyclic
            },
            _ => MutatorState::Settled,
        }
    }

    pub(super) fn await_qualified(
        &self,
        scope: ScopeId,
        name: SymId,
        reader: Option<FacetKey>,
    ) -> Fact<()> {
        match self.pending_member(scope, name, Reader::Qualified(reader)) {
            MutatorState::Wait(target) => Err(target),
            MutatorState::Settled => Ok(()),
            _ => unreachable!("qualified lookup has no outer fallback"),
        }
    }

    pub(in crate::workspace) fn member_lookup(
        &self,
        scope: ScopeId,
        name: SymId,
        request: LookupRequest,
    ) -> MutatorState {
        if !request.kind.is_family() {
            let direct = self.scopes[scope].direct_declarations_named(name);
            if !direct.is_empty()
                && (request.kind == LookupKind::Exists
                    || !direct.iter().any(|&def| self.is_procedure(def)))
            {
                return MutatorState::Settled;
            }
        }
        self.pending_member(scope, name, Reader::Lexical(request))
    }

    pub(in crate::workspace) fn permit_member_input(
        &mut self,
        site: StmtRef,
        consumer: FacetKey,
        span: TextRange,
        dependency: SelectorRead,
    ) -> bool {
        let producer = self
            .aggregate_names
            .selections
            .sites
            .get_mut(&site)
            .expect("active selector");
        if let Some((_, _, prior)) = producer
            .causal
            .iter_mut()
            .find(|(key, at, _)| *key == consumer && *at == span)
        {
            if *prior >= dependency {
                return false;
            }
            *prior = dependency;
        } else {
            producer.causal.push((consumer, span, dependency));
        }
        true
    }
}
