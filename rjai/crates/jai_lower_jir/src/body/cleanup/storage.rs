//! The evaluator, expansion and caller cleanups can all borrow the same
//! implicit pack cells. A drain can likewise lend its captured bindings to
//! a farther caller. Only the current owner moves storage, once, at its exit.
use super::*;

jai_core::define_index!(
    /// Compiler-created storage with a single current owner: pack cells, a
    /// drain's captured bindings or a Once caller's marker.
    pub(in super::super) struct ResourceId,
    unordered
);

impl ResourceId {
    /// Resource scopes count down from `u32::MAX` because they must exist
    /// before the number of registration groups, which count up from zero,
    /// is known. `finish_storage` rejects any overlap.
    fn scope(self) -> StorageScopeId {
        StorageScopeId(!self.to_u32())
    }

    /// The owner's tag in a source's selector, where zero means release.
    fn selector(self) -> u32 {
        self.0.get()
    }
}

pub(super) struct Resource {
    kind: Kind,
    exits: Vec<(BlockId, BlockId)>,
    targets: Vec<ResourceId>,
    // A caller action registered during argument evaluation can finish
    // before the evaluator, e.g. when a subsequent argument breaks out.
    pending: Vec<ResourceId>,
}

pub(super) struct Publication {
    block: BlockId,
    target: ResourceId,
    older: Vec<ResourceId>,
    sources: Vec<ResourceId>,
}

#[derive(Clone, Copy)]
enum Kind {
    Temporary(ValueId),
    Unallocated,
    Export {
        first_inner: StorageScopeId,
        receiver: Option<StorageScopeId>,
    },
    Homes,
    Caller {
        child: FrameId,
    },
}

/// The same lifetime controls allocation and the identity of reusable cells.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum BindingOwner {
    Drain(StorageScopeId),
    // Distinct drains can share an exit but invalidate reuse independently.
    Export(ResourceId, StorageScopeId),
}

impl Repeated {
    pub(super) fn binding_owner(
        &self,
        owner: StorageScopeId,
        export: Option<ResourceId>,
    ) -> BindingOwner {
        if let Some(id) = export
            && let Kind::Export { first_inner, receiver } = self.resources[id].kind
            // Both belong to the same active chain. with_cycle appends
            // nested groups after their enclosing groups.
            && owner.0 >= first_inner.0
        {
            if let Some(scope) = receiver
                && self.group(scope).tags != 0
            {
                return BindingOwner::Drain(scope);
            }
            return BindingOwner::Export(id, owner);
        }
        BindingOwner::Drain(owner)
    }

    pub(super) fn drain_exits(&self, group: &Group) -> impl Iterator<Item = BlockId> {
        group
            .resource
            .into_iter()
            .flat_map(|id| self.resources[id].exits.iter().map(|&(from, _)| from))
    }

    fn resource(&mut self, kind: Kind) -> ResourceId {
        self.resources.push(Resource {
            kind,
            targets: vec![],
            pending: vec![],
            exits: vec![],
        })
    }

    pub(super) fn drain_resource(&mut self, scope: StorageScopeId) -> ResourceId {
        if let Some(id) = self.group(scope).resource {
            return id;
        }
        let id = self.resource(Kind::Unallocated);
        self.group_mut(scope).resource = Some(id);
        id
    }
}

impl Body<'_, '_, '_> {
    pub(in super::super) fn enter_scope(&mut self) -> usize {
        let depth = self.frame.cleanups.len();
        if self.inline.exports_bindings && !self.inline.cycles.0.is_empty() {
            self.frame.cleanups.push(Cleanup::Lexical {
                first_group: self.repeated.groups.len(),
                exports: None,
            });
        }
        depth
    }

    // A pointer into an exported declaration can be read by an earlier
    // action, even one that never mentions the declaration by name. Put
    // the exits at the lexical boundary, below even the first drain.
    pub(in super::super) fn lexical_export(&mut self) -> Result<Option<(usize, ResourceId)>> {
        if !self.inline.exports_bindings || self.inline.cycles.0.is_empty() {
            return Ok(None);
        }
        if let Some(Cleanup::Lexical {
            first_group,
            exports,
        }) = self
            .frame
            .cleanups
            .iter_mut()
            .rev()
            .find(|c| matches!(c, Cleanup::Lexical { .. }))
        {
            // All such cells leave together, even across several tests or
            // duplicated exit paths. Reuse tokens remain per drain.
            let id = exports.get_or_insert_with(|| self.repeated.resource(Kind::Unallocated));
            return Ok(Some((*first_group, *id)));
        }
        // A statement splice shares its enclosing lexical scope.
        if self.frame.ir.statement_splice().is_some()
            && let Some(parent) = self.frame.parent
        {
            return self.with_capture(parent, |this, _| this.lexical_export());
        }
        Err(invalid("missing lexical scope for an exported binding"))
    }

    // A caller can skip the expansion but still reach its drain. Initialize
    // at function entry. An export without a receiver drain may span many
    // inner invocations: only its own exits end the cache lifetime.
    pub(super) fn reuse_slot(&mut self, owner: BindingOwner, ty: TypeId) -> Result<PlaceId> {
        let slot = self.pointer_slot(BlockId(0), ty)?;
        match owner {
            BindingOwner::Drain(scope) => {
                let entry = self.repeated.group(scope).entry;
                if entry != BlockId(0) {
                    self.clear_pointer(entry, slot)?;
                }
            },
            BindingOwner::Export(id, _) => {
                for i in 0..self.repeated.resources[id].exits.len() {
                    let (from, _) = self.repeated.resources[id].exits[i];
                    self.clear_pointer(from, slot)?;
                }
            },
        }
        Ok(slot)
    }

    // Only the forwarded cells can be published by nested fixed actuals.
    // Keep an inner registration from retaining a later, unpublished array.
    pub(in super::super) fn begin_pack_homes(&mut self) -> PackHomes {
        let homes = PackHomes {
            pack: self.repeated.resource(Kind::Unallocated),
            forwarded: self.repeated.resource(Kind::Unallocated),
        };
        self.frame.cleanups.push(Cleanup::EvaluatingPack(homes));
        homes
    }

    // A caller action outside the loop need not have a repeated scope.
    // Use the physical publication routes for both kinds of destination.
    fn capture_scope(&mut self, owner: StorageScopeId) -> StorageScopeId {
        let id = self
            .repeated
            .group(owner)
            .resource
            .expect("local storage group");
        if self.repeated.resources[id].targets.is_empty() {
            return owner;
        }
        self.home_scope(id)
    }

    // Give only the exported cell the receiver's lifetime. Publishing the
    // entire inner drain here would retain unrelated packs even if no
    // registration to the receiver executes. An unused marker stays inert.
    pub(super) fn export_marker(
        &mut self,
        first_inner: StorageScopeId,
        receiver: Option<StorageScopeId>,
    ) -> ResourceId {
        let id = self.repeated.resource(Kind::Export {
            first_inner,
            receiver,
        });
        self.frame.cleanups.push(Cleanup::FinishStorage(id));
        id
    }

    pub(super) fn binding_scope(&mut self, owner: BindingOwner) -> StorageScopeId {
        match owner {
            BindingOwner::Drain(scope) => self.capture_scope(scope),
            BindingOwner::Export(id, _) => self.home_scope(id),
        }
    }

    fn home_scope(&mut self, id: ResourceId) -> StorageScopeId {
        self.repeated.resources[id].kind = Kind::Homes;
        id.scope()
    }

    pub(in super::super) fn pack_home(&mut self, id: ResourceId, ty: TypeId) -> Result<PlaceId> {
        let scope = self.home_scope(id);
        // AcquireScoped requires a typed pointer, even for marker storage.
        if ty == TypeId::VOID {
            let cell = self.scoped_place(scope, TypeId::U8)?;
            let address = self.address(cell, TypeId::U8)?;
            let raw = self.work.bridge.ty(TypeId::PTR_VOID)?;
            let pointer =
                self.builder
                    .append_cast(self.here()?, raw, address, CastKind::Pointer, None)?;
            return self.storage_at(pointer, ty, self.alignment(ty)?);
        }
        self.scoped_place(scope, ty)
    }

    pub(in super::super) fn watch_pack_homes(&mut self, id: ResourceId) {
        // A lone borrowed spread has no cells to move or release.
        if let Kind::Homes = self.repeated.resources[id].kind {
            self.frame.cleanups.push(Cleanup::FinishStorage(id));
        }
    }

    pub(in super::super) fn watch_pack(&mut self, data: ValueId) -> Result<()> {
        // Arguments have completed. Transfers out of their evaluation and
        // earlier spread snapshots still use plain temporary release.
        let Some(last) = self.frame.cleanups.last_mut() else {
            return Err(invalid("missing expansion pack cleanup"));
        };
        if !matches!(*last, Cleanup::ReleaseTemporary(pointer) if pointer == data) {
            return Err(invalid("expansion pack is not the innermost reservation"));
        }
        *last = Cleanup::FinishStorage(self.repeated.resource(Kind::Temporary(data)));
        Ok(())
    }

    // Physical unwind order, newest first. A deferred site's lexical
    // parent is not its continuation. A running drain has already popped
    // its marker; put it back at its saved depth, below its action's work.
    fn storage_stack(
        &self,
        mut frame: FrameId,
        stop: Option<FrameId>,
        stack: &mut Vec<(FrameId, Cleanup)>,
    ) -> Result<()> {
        while Some(frame) != stop {
            let current = self.frame_at(frame);
            let mut drains = self.repeated.drains_in(frame).peekable();
            for depth in (0..=current.cleanups.len()).rev() {
                while let Some((_, _, drain)) =
                    drains.next_if(|(_, boundary, _)| *boundary == depth)
                {
                    stack.push((frame, Cleanup::Drain(drain.scope)));
                }
                if depth == 0 {
                    break;
                }
                match current.cleanups[depth - 1] {
                    action @ (Cleanup::FinishStorage(_)
                    | Cleanup::Drain(_)
                    | Cleanup::EvaluatingPack(_)) => stack.push((frame, action)),
                    Cleanup::Lexical {
                        exports: Some(id), ..
                    } => {
                        stack.push((frame, Cleanup::FinishStorage(id)));
                    },
                    Cleanup::Insertion(inserted) => {
                        self.storage_stack(inserted, Some(frame), stack)?
                    },
                    _ => {},
                }
            }
            let Some(parent) = current.continuation.or(current.parent) else {
                if stop.is_some() {
                    return Err(invalid("missing storage cleanup owner"));
                }
                break;
            };
            frame = parent;
        }
        Ok(())
    }

    pub(in super::super) fn export_storage(
        &mut self,
        destination: &CleanupDestination,
    ) -> Result<()> {
        if self.repeated.resources.is_empty() {
            return Ok(());
        }
        let mut stack = Vec::new();
        self.storage_stack(self.frame_id, None, &mut stack)?;
        if stack.is_empty() {
            return Ok(());
        }
        let owner = destination.owner;
        let target = if let Some(scope) = destination.scope {
            self.repeated.drain_resource(scope)
        } else {
            // All Once actions from this invocation share the marker below
            // its first guard. A transfer inside a guard still unwinds it.
            let child = destination.child;
            let existing = self.frame_at(owner).cleanups.iter().find_map(|action| {
                let Cleanup::FinishStorage(id) = *action else {
                    return None;
                };
                matches!(self.repeated.resources[id].kind,
                    Kind::Caller { child: source } if source == child)
                .then_some(id)
            });
            if let Some(id) = existing {
                id
            } else {
                let id = self.repeated.resource(Kind::Caller { child });
                self.with_capture(owner, |this, _| {
                    this.frame.cleanups.push(Cleanup::FinishStorage(id));
                    Ok(())
                })?;
                stack.clear();
                self.storage_stack(self.frame_id, None, &mut stack)?;
                id
            }
        };
        let mut sources = Vec::new();
        let mut older = Vec::new();
        let mut target_frame = None;
        for (frame, action) in stack {
            let id = match action {
                Cleanup::FinishStorage(id) => id,
                Cleanup::Drain(group) => self.repeated.drain_resource(group),
                Cleanup::EvaluatingPack(homes) => homes.forwarded,
                _ => continue,
            };
            if id == target {
                target_frame = Some(frame);
            } else if target_frame.is_some() {
                older.push(id);
            } else {
                // Include intervening owners. A previous direct publication
                // may already have moved the same backing beyond the borrower.
                sources.push(id);
            }
        }
        let Some(target_frame) = target_frame else {
            return Err(invalid("inactive storage destination"));
        };
        // On normal completion these markers move to the child, inside the
        // destination. On transfer they can instead outlive its actions.
        for action in &self.frame_at(target_frame).cleanups {
            if let Cleanup::EvaluatingPack(homes) = *action
                && !sources.contains(&homes.forwarded)
            {
                sources.push(homes.forwarded);
            }
        }
        for &source in &sources {
            let resources = &mut self.repeated.resources;
            if older.contains(&source) && !resources[target].pending.contains(&source) {
                resources[target].pending.push(source);
            }
            let targets = &mut resources[source].targets;
            if !targets.contains(&target) {
                targets.push(target);
            }
        }
        if sources.is_empty() {
            return Ok(());
        }
        self.repeated.publications.push(Publication {
            block: self.here()?,
            target,
            older,
            sources,
        });
        Ok(())
    }

    pub(in super::super) fn storage_exit(&mut self, id: ResourceId) -> Result<()> {
        let from = self.here()?;
        let next = self.builder.create_block();
        self.repeated.resources[id].exits.push((from, next));
        self.block = Some(next);
        Ok(())
    }

    fn owner_tag(&mut self, id: ResourceId) -> Result<ValueId> {
        self.raw_constant(TypeId::S64, ConstantValue::Integer(id.selector().into()))
    }

    fn select_owner(
        &mut self,
        old: ValueId,
        id: ResourceId,
        yes: ValueId,
        no: ValueId,
    ) -> Result<ValueId> {
        let block = self.here()?;
        let tag = self.owner_tag(id)?;
        let matches = self.builder.append_compare(
            block,
            self.work.bridge.ty(TypeId::BOOL)?,
            old,
            tag,
            CompareOp::Equal,
            None,
        )?;
        Ok(self.builder.append_select(
            block,
            self.work.bridge.ty(TypeId::S64)?,
            matches,
            yes,
            no,
            None,
        )?)
    }

    pub(in super::super) fn finish_storage(&mut self) -> Result<()> {
        if self.repeated.resources.is_empty() {
            return Ok(());
        }
        let saved = self.block;
        let resources = std::mem::take(&mut self.repeated.resources);
        // Both ends of the scope ID space are now known. See ResourceId::scope.
        if self.repeated.groups.len().saturating_add(resources.len()) > u32::MAX as usize {
            return Err(invalid("too many storage scopes"));
        }
        // A backedge may cross an exit or registration lowered before the
        // first home. Only emit storage operations reachable from real cells.
        let mut live = IndexVec::<ResourceId, _>::from_storage(vec![false; resources.len()]);
        let mut work: Vec<_> = resources
            .iter_enumerated()
            .filter_map(|(id, r)| matches!(r.kind, Kind::Temporary(_) | Kind::Homes).then_some(id))
            .collect();
        while let Some(id) = work.pop() {
            if !std::mem::replace(&mut live[id], true) {
                work.extend(resources[id].targets.iter().copied());
            }
        }
        let mut selectors = IndexVec::<ResourceId, _>::from_storage(vec![None; resources.len()]);
        self.block = Some(BlockId(0));
        for (id, resource) in resources.iter_enumerated() {
            if live[id] && !resource.targets.is_empty() {
                let slot = self.stack(TypeId::S64)?;
                let zero = self.constant(ConstId::ZERO_I64, TypeId::S64)?;
                self.builder.append_store(BlockId(0), slot, zero, None)?;
                selectors[id] = Some(slot);
            }
        }
        // At registration keep the oldest pending owner, not the lowest
        // frame number: sibling Once guards and a while-test stack may
        // share a frame. Lower in emission order.
        // Avoid searching the whole cleanup stack for every possible target.
        let mut is_older = IndexVec::<ResourceId, _>::from_storage(vec![false; resources.len()]);
        for publication in std::mem::take(&mut self.repeated.publications) {
            let Publication {
                block,
                target,
                older,
                sources,
            } = publication;
            self.block = Some(block);
            for &id in &older {
                is_older[id] = true;
            }
            for source in sources {
                let Some(slot) = selectors[source] else {
                    continue;
                };
                let mut selected = self.owner_tag(target)?;
                let mut previous = None;
                for &id in &resources[source].targets {
                    if !is_older[id] {
                        continue;
                    }
                    let old = match previous {
                        Some(value) => value,
                        None => *previous.insert(self.builder.append_load(block, slot, None)?),
                    };
                    selected = self.select_owner(old, id, old, selected)?;
                }
                self.builder.append_store(block, slot, selected, None)?;
            }
            for id in older {
                is_older[id] = false;
            }
        }
        for (id, resource) in resources.iter_enumerated() {
            for &(from, next) in &resource.exits {
                self.block = Some(from);
                if !live[id] {
                    self.branch(next, vec![])?;
                    continue;
                }
                // The evaluator may still own the cells. Discharge only
                // this borrower, never a farther repost made by its action.
                // Any younger claims it displaced have already finished.
                for &source in &resource.pending {
                    let Some(slot) = selectors[source] else {
                        continue;
                    };
                    let old = self.builder.append_load(from, slot, None)?;
                    let zero = self.constant(ConstId::ZERO_I64, TypeId::S64)?;
                    let value = self.select_owner(old, id, zero, old)?;
                    self.builder.append_store(from, slot, value, None)?;
                }
                if let Some(slot) = selectors[id] {
                    let selected = self.builder.append_load(from, slot, None)?;
                    let zero = self.constant(ConstId::ZERO_I64, TypeId::S64)?;
                    self.builder.append_store(from, slot, zero, None)?;
                    let mut cases = Vec::new();
                    for &target in &resource.targets {
                        let yes = self.builder.create_block();
                        cases.push(jai_jir::SwitchCase {
                            value: target.selector().into(),
                            target: yes,
                            arguments: vec![],
                        });
                        self.block = Some(yes);
                        match resource.kind {
                            Kind::Temporary(pointer) => self.builder.append_retain_temporary(
                                yes,
                                pointer,
                                target.scope(),
                                None,
                            )?,
                            _ => self.builder.append_promote_scope(
                                yes,
                                id.scope(),
                                target.scope(),
                                None,
                            )?,
                        }
                        self.branch(next, vec![])?;
                    }
                    let release = self.builder.create_block();
                    self.block = Some(from);
                    self.terminate(Terminator::Switch {
                        value: selected,
                        cases,
                        default: release,
                        default_arguments: vec![],
                    })?;
                    self.block = Some(release);
                }
                let here = self.here()?;
                match resource.kind {
                    Kind::Temporary(pointer) => {
                        self.builder.append_release_temporary(here, pointer, None)?
                    },
                    _ => self.builder.append_release_scope(here, id.scope(), None)?,
                }
                self.branch(next, vec![])?;
            }
        }
        self.block = saved;
        Ok(())
    }
}
