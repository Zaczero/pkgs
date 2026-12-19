//! Quotation retains lexical facts without checking or executing the syntax.
//! An insertion borrows live places. A `.type` query checks an isolated draft.

use std::sync::Arc;

use jai_intern::ConstView;

use super::*;

/// The declaration of a bare name was resolved to distinguish Code forwarding
/// from quotation. For a call, defer all lookup until a node view is requested.
#[derive(Clone, Copy)]
pub enum CodeArgumentFact {
    /// Type of the identifier in its author's checked body. The argument
    /// itself remains inert Code when inspected independently.
    Identifier(TypeId),
    Declaration(DefId),
    Call {
        local: Option<DefId>,
    },
}

#[derive(Default)]
pub struct CodeLocals {
    pub for_owner: Option<FragmentId>,
    pub argument: Option<CodeArgumentFact>,
    scope: QuotedScope,
    signature: Option<ProcSigId>,
}

/// A scope target can be `#code 0` or `#caller_code`: its token window
/// cannot predict which names another operand will use. Retain the lexical
/// changes between quotes, sharing unchanged prefixes in the owning draft.
#[derive(Default, Clone)]
pub(super) struct QuotedScope(Option<Arc<ScopeLayer>>);

// Arc boundaries are publication checkpoints, not lexical levels. A later
// quote in the same block can extend both the import view and its peers.
struct ScopeLayer {
    depth: u8,
    start: usize,
    end: usize,
    imports: Option<ScopeId>,
    siblings: SmallVec<[Arc<SiblingIndex>; 1]>,
    bindings: FxHashMap<SymId, Option<CodeBinding>>,
    parent: QuotedScope,
}

enum QuotedEntry<'a> {
    Binding(&'a CodeBinding),
    Family,
    Expired,
}

impl ScopeLayer {
    fn revisions(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |&layer| layer.parent.0.as_deref())
            .take_while(|layer| (layer.depth, layer.start) == (self.depth, self.start))
    }

    fn entry(&self, name: SymId) -> Option<QuotedEntry<'_>> {
        let mut promotion = None;
        for layer in self.revisions() {
            match layer.bindings.get(&name) {
                // The initializer temporarily removes its forward entry.
                Some(Some(CodeBinding::Restore)) => break,
                Some(None) => return Some(QuotedEntry::Expired),
                Some(Some(CodeBinding::Procedures(_))) => return Some(QuotedEntry::Family),
                Some(Some(binding)) if binding.is_promoted() => {
                    promotion.get_or_insert(QuotedEntry::Binding(binding));
                },
                Some(Some(binding)) => return Some(QuotedEntry::Binding(binding)),
                None => {},
            }
            if layer
                .siblings
                .iter()
                .any(|source| source.procs.contains_key(&name))
            {
                return Some(QuotedEntry::Family);
            }
        }
        promotion
    }
}

impl QuotedScope {
    pub(super) fn rollback(&mut self, mark: usize) {
        while let Some(layer) = &self.0
            && layer.end > mark
        {
            *self = layer.parent.clone();
        }
    }

    fn entry(&self, name: SymId) -> Option<QuotedEntry<'_>> {
        self.levels().find_map(|level| level.entry(name))
    }

    fn levels(&self) -> impl Iterator<Item = &ScopeLayer> {
        std::iter::successors(self.0.as_deref(), |&head| {
            head.revisions().last()?.parent.0.as_deref()
        })
    }
}

// A flat body can have arbitrarily many quoted declarations.
impl Drop for QuotedScope {
    fn drop(&mut self) {
        while let Some(mut layer) = self.0.take().and_then(Arc::into_inner) {
            self.0 = layer.parent.0.take();
        }
    }
}

#[derive(Clone, Copy)]
enum QuotedProcedure {
    Ready(DefId),
    Site(LocalProcRef, LocalDeclOwner),
}

impl QuotedProcedure {
    fn binding(self, world: &dyn CheckWorld) -> LocalName {
        let def = match self {
            Self::Ready(def) => def,
            Self::Site(site, owner) => match world.local_procedure(LocalCallable::Named(site)) {
                Ok(Some(def)) => def,
                _ => return LocalName::PendingProcedure(site, owner),
            },
        };
        LocalName::Procedure(def, ProcOrigin::Captured)
    }
}

enum CodeBinding {
    Restore,
    Procedures(SmallVec<[QuotedProcedure; 2]>),
    Pending(StmtRef, Option<StmtRef>),
    Local {
        ty: TypeId,
        mutable: bool,
        value: LocalValue,
        place: Option<PlaceOrigin>,
    },
    Name(LocalName),
}

/// A forward initializer can move ahead of an already admitted quote on
/// replay. A declaration's physical slot can then belong to another binding,
/// even one of the same name. Keep the issuing fragment and source position
/// through splices and exports, just as we keep them through a retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SlotOrigin {
    Declaration {
        fragment: FragmentId,
        id: jai_ir::LocalDeclId,
        target: u32,
    },
    ForValue(StmtRef),
    ForIndex(StmtRef),
}

impl SlotOrigin {
    pub(super) fn live(self, name: SymId, frames: &[FrameView<'_, '_>]) -> Option<(u8, usize)> {
        let LocalName::Captured { depth, index } = PlaceOrigin::Storage(self).live(name, frames)?
        else {
            unreachable!("live places reference their owning draft")
        };
        Some((depth, index))
    }

    pub(super) fn declaration(
        fragment: FragmentId,
        id: jai_ir::LocalDeclId,
        target: usize,
    ) -> Self {
        Self::Declaration {
            fragment,
            id,
            target: u32::try_from(target).expect("declaration target overflow"),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PlaceOrigin {
    Storage(SlotOrigin),
    Promotion(StmtRef),
    // Parameters and named results are seeded in a fixed prefix, before
    // checking any statement. Only these can use their physical slot.
    Signature(FragmentId, LocalSlotId),
    ParameterField(FragmentId, LocalSlotId),
}

impl LocalName {
    fn place_origin(&self, owner: FragmentId) -> Option<PlaceOrigin> {
        Some(match *self {
            Self::Storage(_, Some(source)) => PlaceOrigin::Storage(source),
            Self::Storage(slot, None) => PlaceOrigin::Signature(owner, slot),
            Self::UsingPlace {
                site: Some(site), ..
            } => PlaceOrigin::Promotion(site),
            Self::UsingPlace {
                base, site: None, ..
            } => PlaceOrigin::ParameterField(owner, base),
            _ => return None,
        })
    }
}

impl PlaceOrigin {
    fn live(self, name: SymId, frames: &[FrameView<'_, '_>]) -> Option<LocalName> {
        // Slots survive scope exit. Walk just this name's still-active shadow
        // chain, not every local or every statement in the inserted fragment.
        for (distance, frame) in frames.iter().rev().enumerate() {
            let draft = frame.draft;
            let mut cursor = draft.visible.get(&name).copied();
            while let Some(index) = cursor {
                let LexicalChange::Name(_, previous, ref binding) = draft.lexical[index] else {
                    unreachable!("lexical name entry")
                };
                if binding.place_origin(frame.fragment) == Some(self) {
                    return Some(LocalName::Captured {
                        depth: u8::try_from(distance + 1).ok()?,
                        index,
                    });
                }
                cursor = previous;
            }
        }
        None
    }
}

impl CodeBinding {
    fn is_promoted(&self) -> bool {
        match self {
            Self::Name(local) => local.is_promoted(),
            Self::Local {
                place: Some(PlaceOrigin::Promotion(_) | PlaceOrigin::ParameterField(..)),
                ..
            } => true,
            _ => false,
        }
    }

    /// A stale place is an error only if read: an internal declaration may
    /// hide it and a discarded branch may never need it.
    fn materialize(
        &self,
        name: SymId,
        world: &dyn CheckWorld,
        draft: &mut BodyDraft,
        frames: Option<&[FrameView<'_, '_>]>,
    ) -> LocalName {
        match *self {
            Self::Restore | Self::Procedures(_) => unreachable!("not a single binding"),
            Self::Pending(site, _) => LocalName::Pending(
                world
                    .captured_constant(site)
                    .expect("admitted forward constant"),
            ),
            Self::Name(ref binding) => binding.clone(),
            Self::Local {
                ty,
                mutable,
                value,
                place,
            } => {
                if let (Some(place), Some(frames)) = (place, frames) {
                    return place.live(name, frames).unwrap_or(LocalName::Expired);
                }
                let slot = draft.add_slot(LocalInfo {
                    name,
                    ty,
                    mutable,
                    hidden_at: None,
                    parameter: None,
                    initializer: None,
                });
                draft.local_values[slot.index()] = value;
                // A type query has no live receiver. Its synthetic slot
                // represents the field itself, but still ranks as promoted.
                match place {
                    Some(PlaceOrigin::Promotion(_) | PlaceOrigin::ParameterField(..)) => {
                        LocalName::UsingPlace {
                            base: slot,
                            path: SmallVec::new(),
                            ty,
                            interface: value.interface(),
                            site: None,
                            value: None,
                        }
                    },
                    _ => LocalName::Storage(slot, None),
                }
            },
        }
    }
}

impl CodeLocals {
    /// Only facts retained by the quotation itself. A forward initializer,
    /// module lookup or an inserted expression must not run for inspection.
    pub(super) fn actual(&self, name: SymId) -> Option<Val> {
        let QuotedEntry::Binding(binding) = self.scope.entry(name)? else {
            return None;
        };
        match *binding {
            CodeBinding::Local {
                value: LocalValue::Module(_),
                ..
            } => None,
            CodeBinding::Local { ty, value, .. } => Some(Val {
                constant: value.constant().into(),
                interface: value.interface(),
                ..Val::new(ty)
            }),
            CodeBinding::Name(LocalName::ConstantProjection(ref field)) => Some(Val {
                interface: field.interface,
                ..Val::new(field.ty)
            }),
            CodeBinding::Name(LocalName::Const(ty, value, interface)) => Some(Val {
                interface,
                ..Val::constant(ty, value)
            }),
            _ => None,
        }
    }

    /// Metadata inspection uses only namespace lookup, never live bindings.
    fn lookup_scope(&self, scope: ScopeId) -> ScopeId {
        self.scope
            .levels()
            .find_map(|level| level.imports)
            .unwrap_or(scope)
    }
}

/// Overrides belong to occurrences, not spellings. Only a returned graph
/// containing grafted names needs this side table. A missing binding means
/// the graft is free; never substitute the root quote's binding for it.
#[derive(Default)]
pub(super) struct GraftLocals {
    pub capture_end: usize,
    pub names: FxHashMap<LocalExprId, Vec<GraftLevel>>,
    pub escaped: FxHashMap<(u8, SymId), Vec<GraftLevel>>,
}

/// Nearest level and most recent declaration first, as in the live log.
pub(super) struct GraftLevel {
    pub imports: Option<ScopeId>,
    pub bindings: Vec<LocalName>,
}

impl BodyChecker<'_, '_> {
    /// The bake planner checks constants with the ordinary contextual rules.
    /// A hidden or unresolved local must not fall through to a global name.
    pub(super) fn bind_bake_name(&mut self, locals: &CodeLocals, name: SymId) -> bool {
        let binding = match locals.scope.entry(name) {
            None => return true,
            Some(QuotedEntry::Binding(
                binding @ (CodeBinding::Local {
                    value:
                        LocalValue::Constant(..)
                        | LocalValue::ProcedureAlias(..)
                        | LocalValue::Callback(..),
                    ..
                }
                | CodeBinding::Name(LocalName::Const(..) | LocalName::Type(_))),
            )) => binding,
            _ => return false,
        };
        let local = binding.materialize(name, self.world, self.draft, None);
        self.draft.bind_name(name, local);
        true
    }

    // Test only for collisions. Do not request a header, value or body.
    fn namespace_binding(&mut self, name: SymId, anchor: LookupSite) -> Checked<Option<LocalName>> {
        if let Some((_, Some(_))) = self.local_target(name, 0, None)
            && self.lookup_at(name, 0, anchor, LookupKind::Exists, self.fragment.span())?
                != LookupAnswer::NotFound
        {
            return Ok(Some(LocalName::Namespace));
        }
        Ok(None)
    }

    fn materialize_level(
        &mut self,
        level: &ScopeLayer,
        name: SymId,
        origin: Option<u8>,
        mut emit: impl FnMut(&mut BodyDraft, LocalName),
    ) {
        match level.entry(name) {
            None => return,
            Some(QuotedEntry::Expired) => return emit(self.draft, LocalName::Expired),
            Some(QuotedEntry::Binding(binding)) => {
                let frames =
                    origin.map(|depth| &self.frames[..self.frames.len() - usize::from(depth)]);
                let mut local = binding.materialize(name, self.world, self.draft, frames);
                if let LocalName::Captured { depth, .. } = &mut local {
                    let Some(owner) = depth.checked_add(origin.expect("live capture")) else {
                        return emit(self.draft, LocalName::Expired);
                    };
                    *depth = owner;
                }
                return emit(self.draft, local);
            },
            Some(QuotedEntry::Family) => {},
        }
        // Replay the requested family, not every sibling at each checkpoint.
        // An unavailable site remains a shadow until a reader actually reaches
        // it. Seeing its spelling (e.g. behind a guard) isn't a demand.
        let mut family = SmallVec::<[QuotedProcedure; 2]>::new();
        for revision in level.revisions() {
            for index in &revision.siblings {
                if let Some(sites) = index.procs.get(&name) {
                    for site in sites.iter().rev() {
                        let (key, owner) = index.request(site.decl);
                        family.push(QuotedProcedure::Site(key, owner));
                    }
                }
            }
            if let Some(Some(CodeBinding::Procedures(defs))) = revision.bindings.get(&name) {
                family.extend(defs.iter().rev().copied());
            }
        }
        for proc in family.into_iter().rev() {
            emit(self.draft, proc.binding(self.world));
        }
    }

    /// Replay only spellings used by the operand. Import views are copied as
    /// identities, never expanded. The ordinary reader owns all ranking.
    fn bind_code_names(
        &mut self,
        locals: &CodeLocals,
        anchor: Option<LookupSite>,
        type_query: bool,
    ) -> Checked<()> {
        let mut seen = FxHashSet::default();
        let names: SmallVec<[_; 8]> = self
            .fragment
            .identifiers(self.fragment.span())
            .filter(|name| seen.insert(*name))
            .collect();
        if let Some(anchor) = anchor {
            for &name in &names {
                if locals.scope.entry(name).is_none()
                    && let Some(local) = self.namespace_binding(name, anchor)?
                {
                    self.draft.bind_name(name, local);
                }
            }
            if !self.draft.lexical.is_empty() {
                self.draft.enter_capture_level(None);
            }
        }
        let levels: SmallVec<[_; 4]> = locals.scope.levels().collect();
        for level in levels.into_iter().rev() {
            for &name in &names {
                self.materialize_level(level, name, (!type_query).then_some(0), |draft, local| {
                    draft.bind_name(name, local)
                });
            }
            self.draft.enter_capture_level(level.imports);
        }
        Ok(())
    }

    pub(super) fn bind_capture(&mut self, source: &InsertionSource<'_>) -> Checked<()> {
        if !matches!(source.destination, InsertDestination::Target(_)) {
            self.bind_grafts()?;
        }
        if let Some((_, locals)) = source.locals {
            let anchor = match source.destination {
                InsertDestination::Anchored(anchor) => Some(anchor),
                _ => None,
            };
            self.bind_code_names(locals, anchor, false)?;
            self.draft.donor_end = self.draft.scope_start;
            // Lexical aliases do not change who owns control transfers.
            if let Some(owner) = locals.for_owner
                && let Some(index) = self
                    .frames
                    .iter()
                    .rposition(|frame| frame.fragment == owner)
            {
                let depth = u8::try_from(self.frames.len() - index)
                    .map_err(|_| invalid(self.fragment.span(), "insertion nesting too deep"))?;
                self.bind_iteration(depth);
            }
        }
        // Captures are enclosing names, not declarations made by the splice.
        if self.draft.scope_start != self.draft.lexical.len() {
            self.draft.enter_capture_level(None);
        }
        if let Some(grafts) = &mut self.draft.grafts {
            grafts.capture_end = self.draft.scope_start;
        }
        Ok(())
    }

    fn donor_levels(&mut self, locals: &CodeLocals, symbol: SymId, depth: u8) -> Vec<GraftLevel> {
        locals
            .scope
            .levels()
            .map(|level| {
                let mut bindings = Vec::new();
                self.materialize_level(level, symbol, Some(depth), |_, local| bindings.push(local));
                bindings.reverse();
                GraftLevel {
                    imports: level.imports,
                    bindings,
                }
            })
            .collect()
    }

    /// A quote's tokens cannot predict names requested by text or by an
    /// expansion inside it. Replay those names at the borrowed donor, before
    /// speculative expression checks can roll back its constant slots.
    pub(super) fn bind_caller_names(&mut self) {
        if !self.frames.last().is_some_and(|frame| frame.has_donor) {
            return;
        }
        let mut requests = FxHashSet::default();
        for id in self.fragment.expr_ids() {
            let ExprView::Ident { symbol, backticks } = self.fragment.expr(id) else {
                continue;
            };
            let (depth, name) = if backticks == 0 {
                (0, symbol)
            } else {
                let Some(depth) = self.lookup_escape_depth(backticks, Some(id)) else {
                    continue;
                };
                (depth, self.for_binding_name(symbol))
            };
            for (frame, names) in self.lookup_names(depth) {
                if frame != 0 && names.draft.donor_end != 0 && names.binding(name).is_none() {
                    requests.insert((frame, name));
                }
            }
        }
        for (depth, name) in requests {
            let frame = self.ancestor(depth).expect("borrowed donor");
            let Some((_, locals)) = self
                .world
                .insert_fragment(frame.fragment)
                .and_then(|source| source.locals)
            else {
                continue;
            };
            if locals.scope.entry(name).is_none() {
                continue;
            }
            let levels = self.donor_levels(locals, name, depth);
            self.draft
                .grafts
                .get_or_insert_with(Box::default)
                .escaped
                .insert((depth, name), levels);
        }
    }

    pub(super) fn bind_grafts(&mut self) -> Checked<()> {
        let mut names = FxHashMap::default();
        for (node, _, syntax) in self.fragment.context_overrides() {
            let jai_ir::LocalNode::Expression(id) = node else {
                continue;
            };
            let ExprView::Ident {
                symbol,
                backticks: 0,
            } = self.fragment.expr(id)
            else {
                continue;
            };
            // Procedure parameters and named results outrank free names. In
            // particular, don't demand a donor namespace behind a parameter.
            if self.draft.visible.contains_key(&symbol) {
                continue;
            }
            let mut levels = Vec::new();
            if let Some((anchor, locals)) = self.world.graft_locals(syntax) {
                levels = self.donor_levels(locals, symbol, 0);
                if locals.scope.entry(symbol).is_none()
                    && let Some(local) = self.namespace_binding(symbol, anchor)?
                {
                    levels.push(GraftLevel {
                        imports: None,
                        bindings: vec![local],
                    });
                }
            }
            names.insert(id, levels);
        }
        // A namespace probe can suspend. Publish only once no outstanding
        // failure can roll the corresponding local slots back.
        if !names.is_empty() {
            self.draft.grafts.get_or_insert_with(Box::default).names = names;
        }
        Ok(())
    }

    fn code_binding(&self, depth: u8, binding: &LocalName) -> Option<CodeBinding> {
        let (depth, binding) = if let LocalName::Captured {
            depth: distance,
            index,
        } = *binding
        {
            let depth = depth.checked_add(distance)?;
            (depth, self.ancestor(depth)?.draft.binding_at(index))
        } else {
            (depth, binding)
        };
        let (owner, draft) = if depth == 0 {
            (self.fragment_id, &*self.draft)
        } else {
            let frame = self.ancestor(depth)?;
            (frame.fragment, frame.draft)
        };
        if let Some((ty, value, interface)) = binding.promoted_constant() {
            return Some(CodeBinding::Name(LocalName::Const(ty, value, interface)));
        }
        Some(match *binding {
            LocalName::Storage(slot, _) => {
                let info = draft.locals[slot.index()];
                let value = draft.local_values[slot.index()];
                let place = if matches!(value, LocalValue::Runtime(_)) {
                    binding.place_origin(owner)
                } else {
                    None
                };
                CodeBinding::Local {
                    ty: info.ty,
                    mutable: info.mutable,
                    value,
                    place,
                }
            },
            LocalName::UsingPlace {
                base,
                ref path,
                ty,
                interface,
                ..
            } => {
                if let Some(field) = draft.constant_projection(binding) {
                    CodeBinding::Name(LocalName::ConstantProjection(field))
                } else {
                    CodeBinding::Local {
                        ty,
                        mutable: draft.promoted_mutable(base, path),
                        value: LocalValue::Runtime(interface),
                        place: binding.place_origin(owner),
                    }
                }
            },
            LocalName::Forward {
                stmt, container, ..
            } => CodeBinding::Pending(
                StmtRef {
                    fragment: owner,
                    id: stmt,
                },
                container,
            ),
            LocalName::Procedure(def, _) => {
                CodeBinding::Procedures(smallvec::smallvec![QuotedProcedure::Ready(def)])
            },
            LocalName::Register(_) => return None,
            _ => CodeBinding::Name(binding.clone()),
        })
    }

    fn quote_scope(&mut self, pending: &mut Vec<(SymId, LocalCapture)>) -> QuotedScope {
        let mut scope = self.draft.quoted.clone();
        let start = scope.0.as_ref().map_or(0, |layer| layer.end);
        let mut levels = SmallVec::<[_; 4]>::new();
        // Ancestors cannot change while this draft borrows them. Keep their
        // layers even when a nested block or initializer is rolled back.
        let parents = scope
            .0
            .is_none()
            .then(|| self.lexical_parents())
            .into_iter()
            .flatten();
        // The list and the receiving block are revisions of one quoted
        // level. Keep the physical depth for slot identity and rollback.
        let mut continuation = None;
        for (depth, mut names) in std::iter::once((0, self.draft.names())).chain(parents) {
            while depth != 0 || names.end > start {
                let parent = names.enclosing().map(|(_, names)| names);
                let key = continuation.take().unwrap_or((depth, names.start));
                if names.splice().is_some() {
                    continuation = Some(key);
                }
                levels.push((depth, names, key));
                let Some(outer) = parent else { break };
                names = outer;
            }
        }
        for (depth, names, key) in levels.into_iter().rev() {
            let imports = names.level_imports();
            let changes = &names.draft.lexical;
            let first = if depth == 0 {
                start.max(names.start)
            } else {
                names.start
            };
            let mut bindings = FxHashMap::<SymId, Option<CodeBinding>>::default();
            let mut siblings = SmallVec::new();
            let mut publish =
                |end,
                 bindings: &mut FxHashMap<SymId, Option<CodeBinding>>,
                 siblings: &mut SmallVec<[Arc<SiblingIndex>; 1]>| {
                    if bindings.is_empty() && imports.is_none() && siblings.is_empty() {
                        return;
                    }
                    for (&name, binding) in bindings.iter() {
                        if let Some(CodeBinding::Pending(site, container)) = binding {
                            pending.push((name, LocalCapture::Pending {
                                site: *site,
                                owner: LocalDeclOwner {
                                    task: self.consumer,
                                    container: *container,
                                },
                            }));
                        }
                    }
                    scope = QuotedScope(Some(Arc::new(ScopeLayer {
                        depth: key.0,
                        start: key.1,
                        end: if depth == 0 { end } else { 0 },
                        imports,
                        siblings: std::mem::take(siblings),
                        bindings: std::mem::take(bindings),
                        parent: std::mem::take(&mut scope),
                    })));
                };
            for index in first..names.end {
                match changes[index] {
                    LexicalChange::Siblings(ref source) => siblings.push(Arc::clone(source)),
                    // These sites already belong to a retained syntax index.
                    LexicalChange::Name(_, _, LocalName::Procedure(_, ProcOrigin::Indexed)) => {},
                    LexicalChange::Name(
                        name,
                        _,
                        ref binding @ (LocalName::Procedure(..) | LocalName::PendingProcedure(..)),
                    ) => {
                        let proc = match *binding {
                            LocalName::Procedure(def, _) => QuotedProcedure::Ready(def),
                            LocalName::PendingProcedure(site, owner) => {
                                QuotedProcedure::Site(site, owner)
                            },
                            _ => unreachable!(),
                        };
                        if let Some(Some(CodeBinding::Procedures(defs))) = bindings.get_mut(&name) {
                            defs.push(proc);
                        } else {
                            bindings.insert(
                                name,
                                Some(CodeBinding::Procedures(smallvec::smallvec![proc])),
                            );
                        }
                    },
                    LexicalChange::Name(name, _, ref binding) => {
                        bindings.insert(name, self.code_binding(depth, binding));
                    },
                    LexicalChange::Restore(name, forward) => {
                        // A quote can park in the initializer. Preserve the prefix
                        // before its temporary shadow change, but coalesce changes
                        // from already-completed initializers in the same layer.
                        if index + 1 == changes.len() {
                            publish(index, &mut bindings, &mut siblings);
                        }
                        let LexicalChange::Name(_, previous, _) = changes[forward] else {
                            unreachable!("initializer forward binding")
                        };
                        let binding = match previous {
                            Some(index) if index >= names.start => {
                                self.code_binding(depth, names.draft.binding_at(index))
                            },
                            _ => Some(CodeBinding::Restore),
                        };
                        bindings.insert(name, binding);
                    },
                    LexicalChange::Scope { .. } => unreachable!("one lexical level"),
                    LexicalChange::Import(_) => {},
                }
            }
            publish(names.end, &mut bindings, &mut siblings);
        }
        self.draft.quoted = scope.clone();
        scope
    }

    pub(super) fn captured_code(
        &mut self,
        site: CodeSite,
        span: TextRange,
        argument: Option<CodeArgumentFact>,
    ) -> Checked<Val> {
        // A definition already owns its lexical environment. Neither the query's
        // locals nor its signature/default activation may shadow that environment.
        let definition = matches!(site, CodeSite::Definition(_));
        let capture = self.world.capture_code(CodeCapture {
            site,
            default_activation: self
                .default_inference
                .filter(|_| !definition)
                .map(|_| self.scope),
            context: if definition {
                None
            } else {
                self.argument_context()
            },
        });
        if !definition && matches!(capture, Err(WaitTarget::CaptureCode(_))) {
            let mut constants = Vec::new();
            let scope = self.quote_scope(&mut constants);
            self.draft.local_admission = Some(LocalAdmission {
                constants,
                code: CodeLocals {
                    argument,
                    for_owner: match site {
                        CodeSite::ForBody(stmt) => Some(stmt.fragment),
                        _ => None,
                    },
                    scope,
                    signature: self.signature,
                },
                ..LocalAdmission::default()
            });
        }
        let id = self.fact(span, capture)?;
        let value = self.pool().intern_const(ConstView::Code(id));
        Ok(Val::constant(TypeId::CODE, value))
    }

    pub(super) fn project_code_type(
        &mut self,
        value: Option<ConstId>,
        span: TextRange,
    ) -> Checked<TypeId> {
        let Some(ConstView::Code(code)) = value.map(|value| self.pool().const_view(value)) else {
            return Err(invalid(span, "`.type` requires compile-time Code"));
        };
        self.dependency(FacetKey::CodeType(code), span, self.world.code_type(code))
    }
}

/// Determine whether the checked header alone proves a callback result.
/// A failed match means absent metadata, not an error in the quoted program.
pub fn check_quoted_call(
    world: &dyn CheckWorld,
    code: CodeId,
    fragment: &Fragment,
    source: FragmentId,
    scope: ScopeId,
    locals: &CodeLocals,
    bypasses: &mut Vec<PendingBypass>,
) -> Fact<Option<TypeId>> {
    let mut draft = BodyDraft::default();
    let mut checker = BodyChecker::new(
        world,
        fragment,
        source,
        locals.lookup_scope(scope),
        FacetKey::QuotedCall(code),
        &mut draft,
    );
    let result = checker.quoted_call_result(locals);
    bypasses.extend(checker.take_bypasses());
    result
}

/// Check a captured expression like the operand of `type_of`, not an insertion.
/// The caller owns an empty draft and drains any nested admission on suspension.
pub fn check_code_type(
    world: &dyn CheckWorld,
    code: CodeId,
    fragment: &Fragment,
    fragment_id: FragmentId,
    scope: ScopeId,
    locals: &CodeLocals,
    draft: &mut BodyDraft,
    diagnostics: &mut DiagSink,
) -> CheckOutcome<TypeId> {
    jai_base::run_on_compiler_stack(|| {
        let mut checker = BodyChecker::new(
            world,
            fragment,
            fragment_id,
            scope,
            FacetKey::CodeType(code),
            draft,
        );
        checker.signature = locals.signature;
        let result =
            checker
                .bind_code_names(locals, None, true)
                .and_then(|()| match fragment.root() {
                    FragmentRoot::Expression(id) => checker
                        .type_query_operand(id)
                        .map(|v| v.ty.default_literal_type()),
                    _ => Err(invalid(
                        fragment.span(),
                        "`.type` requires a Code expression",
                    )),
                });
        outcome(
            world,
            diagnostics,
            fragment.file(),
            &mut checker.draft.bypasses,
            result,
        )
    })
}
