//! Pending name producers. A conditional writes the bindings present in either
//! outline arm; an opaque import/load/insertion has a wildcard footprint.

use jai_base::HashSet;
use jai_check::MutatorState;
use jai_ir::MandatoryKind;

use super::*;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Watch {
    scope: ScopeId,
    name: Option<SymId>,
}

#[derive(Default)]
pub(super) struct Impacts {
    buckets: Map<Watch, SmallVec<[MutatorId; 2]>>,
    positions: Map<(Watch, MutatorId), usize>,
    // Edges proved cyclic at quiescence. Wildcard reads can try a visible
    // answer; a bound import can only decline a speculative export probe.
    cyclic_readers: Map<MutatorId, HashSet<FacetKey>>,
    // Per (reader, origin), index of the last granted wildcard in a prefix
    // containing only grants and possibly the reader's own origin. Revisit
    // that grant on lookup: it supplies the provisional target on a miss.
    wildcard_resume: Map<ScopeId, Map<(FacetKey, FacetKey), usize>>,
    by_mutator: Map<MutatorId, Vec<Watch>>,
    // Until its module expression resolves, a poke can contribute this name
    // to any module-private namespace, including modules still being admitted.
    pokes: Map<MutatorId, SymId>,
}

impl Impacts {
    fn add(&mut self, id: MutatorId, watches: Vec<Watch>) {
        if watches.is_empty() {
            return;
        }
        for &watch in &watches {
            let bucket = self.buckets.entry(watch).or_default();
            self.positions.insert((watch, id), bucket.len());
            bucket.push(id);
        }
        assert!(self.by_mutator.insert(id, watches).is_none());
    }

    fn take(&mut self, id: MutatorId) -> Option<Vec<Watch>> {
        self.cyclic_readers.remove(&id);
        let watches = self.by_mutator.remove(&id)?;
        for &watch in &watches {
            // Appends preserve prefixes; swap removal can move a blocker
            // anywhere in the prefix, even when the scope stays nonempty.
            if watch.name.is_none() {
                self.wildcard_resume.remove(&watch.scope);
            }
            let index = self
                .positions
                .remove(&(watch, id))
                .expect("registered impact");
            let bucket = self.buckets.get_mut(&watch).expect("registered bucket");
            assert_eq!(bucket.swap_remove(index), id);
            if let Some(&moved) = bucket.get(index) {
                self.positions.insert((watch, moved), index);
            }
            if bucket.is_empty() {
                self.buckets.remove(&watch);
            }
        }
        Some(watches)
    }

    pub(super) fn cyclic_reader(&self, producer: MutatorId, consumer: FacetKey) -> bool {
        self.cyclic_readers
            .get(&producer)
            .is_some_and(|readers| readers.contains(&consumer))
    }

    fn grant(&mut self, producer: MutatorId, consumer: FacetKey, origin: FacetKey) -> bool {
        if !self
            .cyclic_readers
            .entry(producer)
            .or_default()
            .insert(consumer)
        {
            return false;
        }
        // Pokes carry an exact watch for every admitted module.
        if self.pokes.contains_key(&producer) {
            return true;
        }
        let Some(watches) = self.by_mutator.get(&producer) else {
            return true;
        };
        for watch in watches.iter().filter(|w| w.name.is_none()) {
            let bucket = &self.buckets[watch];
            let readers = self.wildcard_resume.entry(watch.scope).or_default();
            let key = (consumer, origin);
            let start = readers.get(&key).map_or(0, |i| i + 1);
            // Grants from another scope may already cover later producers.
            // Never infer permission for an intervening producer.
            let mut last = None;
            for (index, &id) in bucket.iter().enumerate().skip(start) {
                if id == producer
                    || self
                        .cyclic_readers
                        .get(&id)
                        .is_some_and(|set| set.contains(&consumer))
                {
                    last = Some(index);
                } else if FacetKey::ScopeMutator(id) != origin {
                    break;
                }
            }
            if let Some(index) = last {
                readers.insert(key, index);
            }
        }
        true
    }

    fn classify(
        &self,
        consumer: FacetKey,
        origin: FacetKey,
        scope: ScopeId,
        name: SymId,
    ) -> MutatorState {
        let mut own = false;
        let mut provisional = None;
        for name in [Some(name), None] {
            let Some(bucket) = self.buckets.get(&Watch { scope, name }) else {
                continue;
            };
            let start = if name.is_none() {
                self.wildcard_resume
                    .get(&scope)
                    .and_then(|readers| readers.get(&(consumer, origin)))
                    .copied()
                    .unwrap_or(0)
            } else {
                0
            };
            for &id in &bucket[start..] {
                let producer = FacetKey::ScopeMutator(id);
                if (name.is_none() || self.pokes.contains_key(&id))
                    && self.cyclic_reader(id, consumer)
                {
                    provisional = Some(producer.into());
                    continue;
                }
                if producer != origin {
                    return MutatorState::Wait(producer.into());
                }
                own = true;
            }
        }
        if let Some(target) = provisional {
            MutatorState::Provisional(target)
        } else if own {
            MutatorState::Cyclic
        } else {
            MutatorState::Settled
        }
    }
}

impl Workspace {
    pub(super) fn permit_cyclic_lookup(&mut self, consumer: FacetKey, producer: MutatorId) -> bool {
        let root = self.mutations[producer].root;
        let bound_import =
            root.kind == MandatoryKind::Import && root.binding != jai_ir::RootBinding::Standalone;
        if !bound_import
            && !self.impacts.pokes.contains_key(&producer)
            && !self
                .impacts
                .by_mutator
                .get(&producer)
                .is_some_and(|watches| watches.iter().any(|w| w.name.is_none()))
        {
            return false;
        }
        let origin = self.argument_import(consumer).unwrap_or(consumer);
        self.impacts.grant(producer, consumer, origin)
    }

    pub(super) fn classify_lookup(
        &self,
        consumer: FacetKey,
        scope: ScopeId,
        name: SymId,
    ) -> MutatorState {
        // The obligation has its own wait edges, but a bare import cannot
        // contribute names to its own actuals.
        let origin = self.argument_import(consumer).unwrap_or(consumer);
        self.impacts.classify(consumer, origin, scope, name)
    }

    pub(super) fn register_impact(
        &mut self,
        id: MutatorId,
        unit: ScopeFileId,
        root: MandatoryRoot,
    ) {
        let mut watches = Vec::new();
        let mut seen = HashSet::default();
        let mut mark = |scope, name| {
            let watch = Watch { scope, name };
            if seen.insert(watch) {
                watches.push(watch);
            }
        };
        if root.kind == MandatoryKind::Load {
            let module = &self.modules[self.load_destination(self.mutations[id])];
            mark(module.private, None);
            mark(module.exports, None);
        } else if root.kind == MandatoryKind::Poke
            && let Some((_, name)) = self.poke_operands(self.mutations[id])
        {
            self.impacts.pokes.insert(id, name);
            for module in self.modules.iter() {
                mark(module.private, Some(name));
            }
        } else if root.kind == MandatoryKind::CompileConditional {
            let mut guards_parameters = false;
            let mut pending = SmallVec::<[_; 4]>::new();
            self.push_branch_arms(unit, root.syntax, &mut pending);
            let outline = self.source(unit).outline_ir().outline();
            while let Some(branch) = pending.pop() {
                for decl in outline.branch_declarations(branch).into_iter().flatten() {
                    if let Some(name) = decl.published_name() {
                        mark(self.visibility_scope(unit, decl.visibility), Some(name));
                    }
                }
                let Some(group) = self.groups.get(&(unit, Some(branch))) else {
                    continue;
                };
                for &root in &group.roots {
                    if root.kind == MandatoryKind::CompileConditional {
                        self.push_branch_arms(unit, root.syntax, &mut pending);
                    } else {
                        guards_parameters |= root.kind == MandatoryKind::ModuleParameters;
                        self.mark_effect(unit, root, &mut mark);
                    }
                }
            }
            if guards_parameters {
                self.parameter_guards
                    .entry(unit)
                    .or_default()
                    .pending
                    .insert(root.syntax);
            }
        } else if root.kind == MandatoryKind::Using
            && let Some(names) = self.using_only_footprint(self.mutations[id])
        {
            let scope = self.visibility_scope(unit, root.visibility);
            for name in names {
                mark(scope, Some(name));
            }
        } else {
            self.mark_effect(unit, root, &mut mark);
        }
        let mut registered = HashSet::default();
        for watch in &watches {
            if registered.insert(watch.scope) {
                self.scopes[watch.scope].register_mutator(id);
            }
        }
        self.impacts.add(id, watches);
    }

    /// A guard's unpublished imports may precede a different guard's input.
    /// Inspect only existing syntax and resolved providers. Neither acquire a
    /// file nor typecheck a request here: every arm may still be rejected.
    pub(super) fn collect_program_offers(
        &self,
        id: MutatorId,
        offers: &mut crate::scheduler::PossibleOffers,
    ) -> bool {
        let mut wildcard = false;
        let mutation = self.mutations[id];
        let unit = mutation.file;
        let mut pending = SmallVec::<[_; 4]>::new();
        let mut visit = |root: MandatoryRoot, pending: &mut SmallVec<[BranchId; 4]>| match root.kind
        {
            MandatoryKind::CompileConditional => self.push_branch_arms(unit, root.syntax, pending),
            MandatoryKind::Load | MandatoryKind::Insert => {
                offers.opaque = true;
                wildcard = true;
            },
            MandatoryKind::ModuleParameters => {
                // The import has handed its conditional actuals to this
                // instance. Only matching branches can still activate them.
                if let Some(guards) = self.parameter_guards.get(&unit)
                    && let Some(site) = self
                        .source(unit)
                        .outline_ir()
                        .module_parameters()
                        .find(|site| site.directive_token == root.token)
                {
                    for group in &site.groups {
                        if group.kind == jai_ir::ModuleParameterGroup::Program {
                            for param in &group.parameters {
                                if guards.may_activate(param.name) {
                                    offers.settings.push((self.files[unit].file, param.name));
                                }
                            }
                        }
                    }
                }
            },
            MandatoryKind::Import | MandatoryKind::HostImport => {
                if mutation.local_import.is_some() || !self.known_program_offers(unit, root, offers)
                {
                    offers.opaque = true;
                    wildcard |= root.binding == jai_ir::RootBinding::Standalone;
                }
            },
            _ => {},
        };
        visit(mutation.root, &mut pending);
        while let Some(branch) = pending.pop() {
            if let Some(group) = self.groups.get(&(unit, Some(branch))) {
                for &root in &group.roots {
                    visit(root, &mut pending);
                }
            }
        }
        wildcard
    }

    fn push_branch_arms(
        &self,
        file: ScopeFileId,
        syntax: jai_ir::SyntaxAnchor,
        pending: &mut SmallVec<[BranchId; 4]>,
    ) {
        if let Some(arms) = self.branches.get(&(file, syntax)) {
            pending.extend(arms.iter().rev().map(|&(_, branch)| branch));
        }
    }

    fn mark_effect(
        &self,
        file: ScopeFileId,
        root: MandatoryRoot,
        mark: &mut impl FnMut(ScopeId, Option<SymId>),
    ) {
        let module = &self.modules[self.files[file].module];
        match root.kind {
            MandatoryKind::Placeholder => {
                if let Some(name) = self.source(file).outline_ir().placeholder_name(root) {
                    mark(self.visibility_scope(file, root.visibility), Some(name));
                }
            },
            MandatoryKind::ModuleParameters => {
                let source = self.source(file).outline_ir();
                let site = source
                    .module_parameters()
                    .find(|site| site.directive_token == root.token);
                for parameter in site
                    .into_iter()
                    .flat_map(|site| &site.groups)
                    .flat_map(|group| &group.parameters)
                {
                    mark(
                        self.visibility_scope(file, root.visibility),
                        Some(parameter.name),
                    );
                }
            },
            MandatoryKind::Load => {
                // A loaded file has its own file-private scope, but it can
                // publish into both namespaces of the loading module.
                mark(module.private, None);
                mark(module.exports, None);
            },
            MandatoryKind::HostImport => mark(module.host_imports.expect("host namespace"), None),
            MandatoryKind::Import if root.binding == jai_ir::RootBinding::Standalone => {
                mark(self.visibility_scope(file, root.visibility), None)
            },
            MandatoryKind::Using => mark(self.visibility_scope(file, root.visibility), None),
            // Inserted source inherits visibility but can change it with #scope_*.
            MandatoryKind::Insert => {
                mark(self.files[file].scope, None);
                mark(module.private, None);
                mark(module.exports, None);
            },
            MandatoryKind::Poke => mark(module.private, None),
            _ => {},
        }
    }

    pub(super) fn watch_new_module_pokes(&mut self, scope: ScopeId) {
        for (&id, &name) in &self.impacts.pokes {
            let watch = Watch {
                scope,
                name: Some(name),
            };
            let bucket = self.impacts.buckets.entry(watch).or_default();
            self.impacts.positions.insert((watch, id), bucket.len());
            bucket.push(id);
            self.impacts
                .by_mutator
                .get_mut(&id)
                .expect("registered poke")
                .push(watch);
            self.scopes[scope].register_mutator(id);
        }
    }

    pub(super) fn finish_impact(&mut self, id: MutatorId) -> Opened {
        self.impacts.pokes.remove(&id);
        let mut opened = SmallVec::new();
        let Some(watches) = self.impacts.take(id) else {
            return opened;
        };
        let mut finished = HashSet::default();
        for watch in watches {
            if finished.insert(watch.scope) && self.scopes[watch.scope].finish_mutator(id) {
                opened.push(WaitTarget::ScopeMutators(watch.scope));
            }
        }
        opened
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_resume_preserves_first_blocker_and_last_grant() {
        let mut impacts = Impacts::default();
        let scope = ScopeId::from_u32(1);
        let wildcard = Watch { scope, name: None };
        let [a, import, b, c, reader] = [1, 2, 3, 4, 5].map(MutatorId::from_u32);
        let consumer = FacetKey::ScopeMutator(reader);
        let origin = FacetKey::ScopeMutator(import);
        let lookup = |impacts: &Impacts| impacts.classify(consumer, origin, scope, SymId::MAIN);
        let target = |id| WaitTarget::Facet(FacetKey::ScopeMutator(id));
        impacts.add(a, vec![wildcard]);
        impacts.add(import, vec![wildcard]);
        impacts.add(b, vec![wildcard, Watch {
            scope,
            name: Some(SymId::EMPTY),
        }]);
        assert!(impacts.grant(b, consumer, origin));
        assert_eq!(lookup(&impacts), MutatorState::Wait(target(a)));
        assert!(impacts.grant(a, consumer, origin));
        assert_eq!(impacts.wildcard_resume[&scope][&(consumer, origin)], 2);
        assert_eq!(lookup(&impacts), MutatorState::Provisional(target(b)));
        assert_eq!(
            impacts.classify(consumer, consumer, scope, SymId::MAIN),
            MutatorState::Wait(target(import))
        );
        impacts.add(c, vec![wildcard]);
        assert_eq!(lookup(&impacts), MutatorState::Wait(target(c)));
        assert_eq!(
            impacts.classify(consumer, origin, scope, SymId::EMPTY),
            MutatorState::Wait(target(b))
        );
        // c swaps into a's old position, before the saved grant.
        assert!(impacts.take(a).is_some());
        assert_eq!(lookup(&impacts), MutatorState::Wait(target(c)));
    }
}
