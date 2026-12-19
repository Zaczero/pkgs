//! Freeze a detached declaration's lexical position without copying a block per reader.
//! Only the durable root's committed log survives a wait. Lower all other entries
//! (including splices borrowing slots) before their owning transaction unwinds.

use super::*;
use crate::rules::generics::{PolyBindings, specialize_type, type_binders};

impl ReceiverType {
    // Only insertion generators need this distinction. `*Record` and
    // `Record` both expose the template arguments, `**Record` does not.
    pub(super) fn nominal(self, pool: &InternPool) -> Option<bool> {
        let pattern = match self {
            Self::Incoming { pattern, .. } | Self::Concrete(pattern) => pattern,
        };
        let view = match pool.type_view(pattern) {
            TypeView::Pointer { pointee } => pool.type_view(pointee),
            other => other,
        };
        match view {
            TypeView::Nominal(_) => Some(true),
            _ if matches!(self, Self::Concrete(_)) => Some(false),
            TypeView::PolyApplication { .. } => Some(true),
            TypeView::MemberType { .. }
            | TypeView::TemplateMember { .. }
            | TypeView::PolymorphicVar(_)
            | TypeView::TemplateBinder { .. } => None,
            _ => Some(false),
        }
    }

    fn project(
        self,
        check: &mut BodyChecker<'_, '_>,
        span: TextRange,
    ) -> Result<TypeId, LookupError> {
        let (pattern, arguments) = match self {
            Self::Concrete(ty) => return Ok(ty),
            Self::Incoming { pattern, arguments } => (pattern, arguments),
        };
        let pool = check.pool();
        let mut bindings = PolyBindings::default();
        for (name, &value) in type_binders(pool, pattern)
            .into_iter()
            .zip(pool.poly_args(arguments))
        {
            bindings.bind(name, value);
        }
        specialize_type(
            check.world,
            pattern,
            &bindings,
            &mut check.projection_reader(span),
        )?
        .map_err(|why| LookupError::Receiver(Box::new(why)))
    }

    pub(super) fn resolve(
        self,
        check: &mut BodyChecker<'_, '_>,
        span: TextRange,
    ) -> Checked<TypeId> {
        let result = self.project(check, span);
        check.lookup_result(span, result)
    }
}

impl scope::LookupProbe for BodyChecker<'_, '_> {
    fn alias(&mut self, def: DefId) -> Fact<Option<CallableAlias>> {
        self.callable_alias(def)
    }

    fn nominal(&mut self, ty: ReceiverType, span: TextRange) -> Result<bool, LookupError> {
        let actual = ty.project(self, span)?;
        Ok(ReceiverType::Concrete(actual)
            .nominal(self.pool())
            .expect("concrete receiver"))
    }
}

#[derive(Default)]
pub struct LocalLevel {
    pub siblings: Option<(FragmentId, ScopeId, Option<LocalStmtId>)>,
    pub sources: SmallVec<[Arc<SiblingIndex>; 1]>,
    pub imports: Option<ScopeId>,
    pub receivers: ReceiverPolicy,
    pub base: Option<(ScopeId, usize)>,
    pub overlay: Vec<LocalChange>,
    pub(super) pending: Option<RootCut>,
    // A published prefix is an import provider, not a detached view.
    pub direct: Vec<(SymId, LocalCapture)>,
    pub promoted: Vec<(SymId, LocalCapture)>,
}

pub(super) struct RootCut {
    depth: usize,
    start: usize,
    end: usize,
    fragment: FragmentId,
    task: FacetKey,
    prior: Option<(ScopeId, usize)>,
}

pub struct LocalChange {
    pub at: usize,
    pub name: SymId,
    pub promoted: bool,
    pub value: LocalEntry,
}

pub enum LocalEntry {
    Known(SnapshotBinding),
    Issue(LocalCapture),
}

impl BodyDraft {
    pub(super) fn declaration_names(&self, depth: usize) -> ScopedNames<'_> {
        let block = if depth == 0 {
            self.root_block.as_ref().expect("root")
        } else {
            &self.local_blocks[depth - 1]
        };
        ScopedNames {
            draft: self,
            start: block.start,
            end: block.committed,
            imports: block.imports,
        }
    }

    pub(super) fn durable_blocks(&self) -> impl Iterator<Item = (usize, &LocalBlock)> {
        (0..=self.progress.len()).rev().filter_map(|depth| {
            self.identity?;
            Some((
                depth,
                if depth == 0 {
                    self.root_block.as_ref()?
                } else {
                    &self.local_blocks[depth - 1]
                },
            ))
        })
    }

    /// Called once on the very draft that returned the admission. The scheduler
    /// never services another ancestor while this request is outstanding.
    /// A new delta belongs to its issuing fragment, including its module
    /// instance, not to the scheduler's physical source file.
    pub fn resolve_level<W: CheckWorld>(
        &mut self,
        world: &mut W,
        level: &mut LocalLevel,
        provider: impl FnOnce(&mut W) -> ScopeId,
    ) -> Option<(FragmentId, ScopeId, Vec<LocalChange>)> {
        let cut = level.pending.take()?;
        assert_eq!(self.identity.map(|(_, _, f)| f), Some(cut.fragment));
        assert!(cut.depth <= self.progress.len());
        let block = if cut.depth == 0 {
            self.root_block.as_mut().expect("active root")
        } else {
            &mut self.local_blocks[cut.depth - 1]
        };
        assert_eq!(block.start, cut.start);
        assert_eq!(block.published, cut.prior);
        assert!(cut.end <= block.committed);
        let (table, start) = cut.prior.unwrap_or_else(|| (provider(world), cut.start));
        level.base = Some((table, cut.end));
        if start >= cut.end {
            return None;
        }
        block.published = level.base;
        let changes = self.detach(world, cut.task, cut.fragment, start..cut.end, &[]);
        Some((cut.fragment, table, changes))
    }

    fn detach(
        &self,
        world: &dyn CheckWorld,
        task: FacetKey,
        fragment: FragmentId,
        range: std::ops::Range<usize>,
        parents: &[FrameView<'_, '_>],
    ) -> Vec<LocalChange> {
        use LocalEntry::{Issue, Known};
        use SnapshotBinding as B;
        let mut changes = Vec::new();
        // Forward and completion can both precede the very first detached
        // reader. Don't issue a pending identity after its producer has run.
        let mut restored = FxHashSet::default();
        let mut completed = FxHashMap::default();
        for change in &self.lexical[range.clone()] {
            if let LexicalChange::Restore(_, index) = *change {
                restored.insert(index);
            }
        }
        let start = range.start;
        for at in range {
            let (name, binding) = match &self.lexical[at] {
                LexicalChange::Name(name, _, binding) => (*name, binding),
                &LexicalChange::Restore(name, index) => {
                    let LocalName::Forward { stmt, .. } = *self.binding_at(index) else {
                        unreachable!("restore forward")
                    };
                    if let Some(def) = world.captured_constant(StmtRef { fragment, id: stmt }) {
                        completed.insert(name, def);
                    }
                    if index < start {
                        // This reader is inside the initializer until a
                        // replacement arrives. Peel only that one forward.
                        changes.push(LocalChange {
                            at,
                            name,
                            promoted: false,
                            value: Known(B::Restore(index)),
                        });
                    }
                    continue;
                },
                _ => continue,
            };
            let (owner, binding) = if let &LocalName::Captured { depth, index } = binding {
                let outer = parents[parents.len() - usize::from(depth)].draft;
                (outer, outer.binding_at(index))
            } else {
                (self, binding)
            };
            let value = match *binding {
                LocalName::Forward {
                    stmt, container, ..
                } => {
                    if restored.contains(&at) {
                        continue;
                    }
                    Issue(LocalCapture::Pending {
                        site: StmtRef { fragment, id: stmt },
                        owner: LocalDeclOwner { task, container },
                    })
                },
                LocalName::Pending(def) | LocalName::UsingStatic(def) => Known(B::Definition(def)),
                LocalName::AmbiguousStatics(a, b) => Known(B::Ambiguous([a, b])),
                LocalName::PendingProcedure(site, owner) => Known(B::PendingProcedure(site, owner)),
                LocalName::Procedure(def, _) => Known(B::Procedure(def)),
                LocalName::Projected(receiver) => Known(B::Projected(receiver)),
                // A signature has no values to export yet. A default
                // probe may already have installed a real prefix over it;
                // don't put these markers behind that prefix's runtime slots.
                LocalName::SignatureParameter { .. } if self.visible.get(&name) == Some(&at) => {
                    Known(B::Projected(RuntimeReceiver::Unavailable(name)))
                },
                LocalName::AmbiguousUsing(_) => {
                    Known(B::Projected(RuntimeReceiver::Ambiguous(name)))
                },
                _ => {
                    if let Some(capture) = owner.captured_constant(world.pool(), binding) {
                        // Already-issued identities are completed by commit_local_captures.
                        if let Some(def) = completed.remove(&name) {
                            Known(B::Definition(def))
                        } else {
                            Issue(capture)
                        }
                    } else if let Some(ty) = owner.receiver_type(binding) {
                        // Keep the source identity only for declarations with an
                        // explicit outer home. No address or slot survives a retry.
                        let export = match *binding {
                            LocalName::Storage(slot, source)
                                if owner.outer_targets[slot.index()].is_some() =>
                            {
                                source
                            },
                            _ => None,
                        };
                        Known(B::Runtime {
                            ty,
                            export,
                            nominal: ty.nominal(world.pool()),
                        })
                    } else {
                        continue;
                    }
                },
            };
            changes.push(LocalChange {
                at,
                name,
                promoted: binding.is_promoted(),
                value,
            });
        }
        changes
    }

    fn receiver_type(&self, binding: &LocalName) -> Option<ReceiverType> {
        match *binding {
            LocalName::Incoming { ty, .. } => Some(ty),
            LocalName::UsingPlace { ty, .. } => Some(ReceiverType::Concrete(ty)),
            LocalName::Storage(slot, _)
                if matches!(self.local_values[slot.index()], LocalValue::Runtime(_)) =>
            {
                Some(ReceiverType::Concrete(self.locals[slot.index()].ty))
            },
            _ => None,
        }
    }
}

impl BodyChecker<'_, '_> {
    pub(super) fn capture_level(
        &self,
        level: &mut LocalLevel,
        scope: ScopedNames<'_>,
        depth: u8,
        fragment: FragmentId,
        persistent: Option<(usize, &LocalBlock)>,
    ) {
        let mut start = scope.start;
        if let Some((depth, block)) = persistent {
            let end = scope.end.min(block.committed);
            if end > start {
                level.pending = Some(RootCut {
                    depth,
                    start,
                    end,
                    fragment,
                    task: self.consumer,
                    prior: block.published,
                });
                start = end;
            }
        }
        if start < scope.end {
            // Physical drafts are visited inside out, changes in source order.
            let mut older = scope.draft.detach(
                self.world,
                self.consumer,
                fragment,
                start..scope.end,
                &self.frames[..self.frames.len() - usize::from(depth)],
            );
            older.append(&mut level.overlay);
            level.overlay = older;
        }
    }
    /// Publish only the demanded prefix delta after its original reservation.
    pub(super) fn capture_prefix_chain(
        &self,
        (depth, fragment, draft): (u8, FragmentId, &BodyDraft),
        symbol: SymId,
        mut index: usize,
        start: usize,
        level: &mut LocalLevel,
    ) {
        while index >= start {
            let LexicalChange::Name(_, previous, ref binding) = draft.lexical[index] else {
                unreachable!("binding index")
            };
            let (origin, binding) = if let &LocalName::Captured {
                depth: distance,
                index,
            } = binding
            {
                let frame = self.frames.len() - usize::from(depth) - usize::from(distance);
                let outer = self.frames[frame].draft;
                (outer, outer.binding_at(index))
            } else {
                (draft, binding)
            };
            let bindings = if binding.is_promoted() {
                &mut level.promoted
            } else {
                &mut level.direct
            };
            let capture = match *binding {
                LocalName::Projected(receiver) => LocalCapture::Receiver(receiver),
                LocalName::SignatureParameter { .. } => {
                    LocalCapture::Receiver(RuntimeReceiver::Unavailable(symbol))
                },
                LocalName::Pending(def) | LocalName::UsingStatic(def) => {
                    LocalCapture::Declaration(def)
                },
                LocalName::AmbiguousStatics(a, b) => {
                    bindings.push((symbol, LocalCapture::Declaration(a)));
                    LocalCapture::Declaration(b)
                },
                LocalName::AmbiguousUsing(_) => {
                    LocalCapture::Receiver(RuntimeReceiver::Ambiguous(symbol))
                },
                LocalName::Forward {
                    stmt, container, ..
                } => LocalCapture::Pending {
                    site: StmtRef { fragment, id: stmt },
                    owner: LocalDeclOwner {
                        task: self.consumer,
                        container,
                    },
                },
                LocalName::PendingProcedure(site, owner) => {
                    bindings.push((symbol, LocalCapture::PendingProcedure(site, owner)));
                    let Some(outer) = previous else { break };
                    index = outer;
                    continue;
                },
                LocalName::Procedure(def, source) => {
                    if matches!(source, ProcOrigin::Captured) {
                        bindings.push((symbol, LocalCapture::Declaration(def)));
                    }
                    let Some(outer) = previous else { break };
                    index = outer;
                    continue;
                },
                _ => {
                    if let Some(capture) = origin.captured_constant(self.pool(), binding) {
                        capture
                    } else if let Some(ty) = origin.receiver_type(binding) {
                        LocalCapture::Receiver(RuntimeReceiver::Typed(ty))
                    } else {
                        break;
                    }
                },
            };
            bindings.push((symbol, capture));
            break;
        }
    }
}
