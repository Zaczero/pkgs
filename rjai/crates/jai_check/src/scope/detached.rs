//! A local level borrows one committed history and owns a private overlay.
//! Each read probes at most two vectors for its spelling. We retain separate
//! predecessor heads so a type-only shadow never hides a static value.

use std::num::NonZeroUsize;

use super::*;

#[derive(Clone, Copy, Default)]
pub enum ReceiverPolicy {
    #[default]
    None,
    QueryOnly,
    NominalOrQuery,
    All,
}

#[derive(Clone, Copy)]
pub enum SnapshotBinding {
    Definition(DefId),
    Procedure(DefId),
    PendingProcedure(crate::LocalProcRef, crate::LocalDeclOwner),
    Ambiguous([DefId; 2]),
    Projected(RuntimeReceiver),
    Runtime {
        ty: crate::ReceiverType,
        export: Option<crate::body::SlotOrigin>,
        // `T.Member` need not be classified until an insertion generator
        // actually looks up this name. A type query accepts either kind.
        nominal: Option<bool>,
    },
    /// A declaration is invisible in its own initializer. Continue at the
    /// cut just before its forward entry, not at the next lexical level.
    Restore(usize),
}

struct Revision {
    at: usize,
    binding: SnapshotBinding,
    promoted: bool,
    static_end: Option<NonZeroUsize>,
    nominal_end: Option<NonZeroUsize>,
}

#[derive(Default)]
pub(super) struct Snapshot {
    revisions: FxHashMap<SymId, SmallVec<[Revision; 1]>>,
    provider: Option<(ScopeId, usize)>,
    policy: ReceiverPolicy,
    excluded: Option<SymId>,
}

impl Scope {
    pub fn attach_snapshot(
        &mut self,
        provider: Option<(ScopeId, usize)>,
        policy: ReceiverPolicy,
        excluded: Option<SymId>,
    ) {
        let snapshot = &mut self.siblings.get_or_insert_with(Default::default).snapshot;
        snapshot.provider = provider;
        snapshot.policy = policy;
        snapshot.excluded = excluded;
    }

    pub fn append_local(
        &mut self,
        at: usize,
        name: SymId,
        promoted: bool,
        binding: SnapshotBinding,
    ) {
        let history = self
            .siblings
            .get_or_insert_with(Default::default)
            .snapshot
            .revisions
            .entry(name)
            .or_default();
        let end = NonZeroUsize::new(history.len() + 1);
        let static_end = if matches!(binding, SnapshotBinding::Runtime { .. }) {
            history.last().and_then(|r| r.static_end)
        } else {
            end
        };
        let nominal_end = if matches!(binding, SnapshotBinding::Runtime {
            nominal: Some(false),
            ..
        }) {
            history.last().and_then(|r| r.nominal_end)
        } else {
            end
        };
        history.push(Revision {
            at,
            binding,
            promoted,
            static_end,
            nominal_end,
        });
    }

    pub(super) fn captured_names(&self, world: &dyn CheckWorld, names: &mut FxHashSet<SymId>) {
        let Some(s) = self.siblings.as_deref() else {
            return;
        };
        for snapshot in
            std::iter::once(&s.snapshot).chain(s.snapshot.base(world).map(|(snapshot, _)| snapshot))
        {
            names.extend(snapshot.revisions.keys().copied().filter(|&name| {
                self.captured(world, name, false, &mut |_| {
                    Err(LookupError::UnclassifiedReceiver)
                })
                .is_ok_and(|mut bindings| bindings.next().is_some())
            }));
        }
    }

    // Read the same captured revision and lexical cut as a query, without
    // admitting a value binding or resolving its type. Insertion generators
    // (NominalOrQuery) retain their separate template-parameter policy.
    pub(super) fn filtered_run_receiver(
        &self,
        world: &dyn CheckWorld,
        name: SymId,
    ) -> Option<crate::ReceiverType> {
        let siblings = self.siblings.as_ref()?;
        if !matches!(siblings.snapshot.policy, ReceiverPolicy::QueryOnly) {
            return None;
        }
        match self
            .captured(world, name, true, &mut |_| {
                Err(LookupError::UnclassifiedReceiver)
            })
            .ok()?
            .next()
        {
            Some((_, SnapshotBinding::Runtime { ty, .. })) => Some(ty),
            _ => None,
        }
    }

    pub(super) fn captured<'a>(
        &'a self,
        world: &'a dyn CheckWorld,
        name: SymId,
        query: bool,
        classify: &mut dyn FnMut(crate::ReceiverType) -> Result<bool, LookupError>,
    ) -> Result<impl Iterator<Item = (bool, SnapshotBinding)> + 'a + use<'a>, LookupError> {
        let mut private = &[][..];
        let mut overlay = &[][..];
        let mut committed = &[][..];
        if let Some(siblings) = &self.siblings
            && siblings.snapshot.excluded != Some(name)
        {
            let snapshot = &siblings.snapshot;
            private = &siblings.indexes[..];
            let policy = if query && !matches!(snapshot.policy, ReceiverPolicy::None) {
                ReceiverPolicy::All
            } else {
                snapshot.policy
            };
            // Overlay segments can come from different physical drafts. Only
            // committed entries share an offset space and need a cut search.
            let mut eligible = |history: &'a [Revision]| -> Result<_, LookupError> {
                let mut selected = eligible(history, policy);
                if matches!(policy, ReceiverPolicy::NominalOrQuery) {
                    while let Some((head, rest)) = selected.split_last()
                        && let SnapshotBinding::Runtime {
                            ty, nominal: None, ..
                        } = head.binding
                        && !classify(ty)?
                    {
                        selected = eligible(rest, policy);
                    }
                }
                Ok(selected)
            };
            overlay = eligible(snapshot.history(name))?;
            if let Some((base, mut end)) = snapshot.base(world) {
                if let Some(Revision {
                    binding: SnapshotBinding::Restore(index),
                    ..
                }) = overlay.last()
                {
                    end = *index;
                    overlay = &[];
                }
                let history = base.history(name);
                committed = eligible(&history[..history.partition_point(|r| r.at < end)])?;
            }
        }
        let mut first = true;
        let mut family = false;
        Ok(overlay
            .iter()
            .rev()
            .chain(committed.iter().rev())
            .take_while(move |r| {
                let proc = matches!(
                    r.binding,
                    SnapshotBinding::Procedure(_) | SnapshotBinding::PendingProcedure(..)
                );
                let visible = first || (family && proc);
                first = false;
                family = proc;
                visible && !matches!(r.binding, SnapshotBinding::Restore(_))
            })
            .map(|r| (r.promoted, r.binding))
            // Private indexes admit into their source activation, not this
            // table. Read the resulting identities from that activation.
            .chain(
                private
                    .iter()
                    .flat_map(move |index| index.procedures(name))
                    .map(|(site, owner)| (false, SnapshotBinding::PendingProcedure(site, owner))),
            ))
    }
}

fn eligible(history: &[Revision], policy: ReceiverPolicy) -> &[Revision] {
    let Some(last) = history.last() else {
        return history;
    };
    let end = match policy {
        ReceiverPolicy::All => return history,
        ReceiverPolicy::NominalOrQuery => last.nominal_end,
        ReceiverPolicy::None | ReceiverPolicy::QueryOnly => last.static_end,
    };
    &history[..end.map_or(0, NonZeroUsize::get)]
}

impl Snapshot {
    fn history(&self, name: SymId) -> &[Revision] {
        self.revisions.get(&name).map_or(&[], SmallVec::as_slice)
    }
    fn base<'a>(&self, world: &'a dyn CheckWorld) -> Option<(&'a Snapshot, usize)> {
        let (id, cut) = self.provider?;
        Some((&world.scope(id).siblings.as_ref()?.snapshot, cut))
    }
}
