//! A registration borrows a binding, not its value. Discover those borrows
//! while lowering the action; emit their addresses at the registration point.
use smallvec::SmallVec;

use super::storage::BindingOwner;
use super::*;

pub(super) struct Capture {
    place: PlaceId,
    ty: TypeId,
    slot: Option<PlaceId>,
}

#[derive(Default)]
pub(super) struct Homes {
    by_root: FxHashMap<PlaceId, usize>,
    declarations: Vec<Home>,
}

struct Home {
    ty: TypeId,
    start: BlockId,
    ready: BlockId,
    scopes: SmallVec<[StorageScopeId; 1]>,
    export: Option<ResourceId>,
    lexical: Option<(usize, ResourceId)>,
    retained: SmallVec<[BlockId; 1]>,
    borrowed: bool,
    // Only direct captures confined to an inner drain can be copied out.
    batch: Option<StorageScopeId>,
    latest: Option<PlaceId>,
}

impl Home {
    // A binding can be declared inside a drain and only referenced by a
    // conditional repost. Even then, start at the nearest live drain and
    // publish its address only if the farther registration executes.
    fn owner(&self, repeated: &Repeated) -> Option<BindingOwner> {
        if !self.borrowed && self.retained.is_empty() {
            return None;
        }
        self.scopes
            .iter()
            .rev()
            .copied()
            .find(|&scope| repeated.group(scope).tags != 0)
            .map(|scope| {
                // Only a group created inside this scope can finish before
                // its lexical defers. Never shorten an enclosing capture.
                if self.borrowed
                    && let Some((first, id)) = self.lexical
                    && scope.0 as usize >= first
                {
                    return BindingOwner::Export(id, scope);
                }
                repeated.binding_owner(scope, self.export)
            })
    }
}

impl Body<'_, '_, '_> {
    pub(in super::super) fn local_storage(&mut self, ty: TypeId) -> Result<PlaceId> {
        self.binding_storage(ty, self.frame_id, self.frame_id)
    }

    pub(in super::super) fn binding_storage(
        &mut self,
        ty: TypeId,
        activation: FrameId,
        lifetime: FrameId,
    ) -> Result<PlaceId> {
        if self.repeated.active.is_empty() {
            return self.stack(ty);
        }
        let mut scopes = self
            .repeated
            .active
            .iter()
            .copied()
            .filter(|&g| self.repeated.group(g).locals)
            .collect::<SmallVec<[_; 1]>>();
        // A child drain finishing before the declaration can recur cannot
        // invalidate its reusable cell. A crossed while test, however, can.
        let encloses = |outer, inner| {
            std::iter::successors(Some(inner), |&f| self.frame_at(f).parent).any(|f| f == outer)
        };
        let Some(last) = scopes
            .iter()
            .rposition(|&id| encloses(self.repeated.group(id).frame, activation))
        else {
            return self.stack(ty);
        };
        scopes.truncate(last + 1);
        let mut batch = None;
        let export = if activation != lifetime
            && let Some(first_inner) = scopes
                .iter()
                .position(|&id| !encloses(self.repeated.group(id).owner, lifetime))
        {
            for &scope in &scopes[first_inner..] {
                self.repeated.group_mut(scope).exports_cells = true;
            }
            batch = Some(scopes[first_inner]);
            let receiver = scopes[..first_inner]
                .iter()
                .rev()
                .copied()
                .find(|&id| self.repeated.group(id).owner == lifetime);
            Some(self.with_capture(lifetime, |this, _| {
                Ok(this.export_marker(scopes[first_inner], receiver))
            })?)
        } else {
            None
        };
        let lexical = if self.frame_at(lifetime).in_while_test {
            self.frame_at(lifetime).test_exports
        } else if activation != lifetime {
            self.with_capture(lifetime, |this, _| this.lexical_export())?
        } else {
            None
        };
        // A pointer taken before reaching the site must already denote the
        // final storage. Select that storage here, once liveness is known.
        let start = self.here()?;
        let ready = self.builder.create_block();
        let ptr = self.work.bridge.pointer(ty)?;
        let address = self
            .builder
            .add_block_parameter(ready, ptr, ValueClass::Runtime)?;
        self.block = Some(ready);
        let place = self.storage_at(address, ty, self.alignment(ty)?)?;
        let homes = &mut self.repeated.homes;
        homes.by_root.insert(place, homes.declarations.len());
        homes.declarations.push(Home {
            ty,
            start,
            ready,
            scopes,
            export,
            lexical,
            retained: SmallVec::new(),
            borrowed: false,
            batch,
            latest: None,
        });
        Ok(place)
    }

    /// Loading a saved address creates a new JIR dereference, not a new
    /// activation. Cursor writes and escapes through it belong to the same
    /// source binding as accesses before registration.
    pub(in super::super) fn captured_root(&self, place: PlaceId) -> PlaceId {
        let root = self.builder.draft().places[place.0 as usize].storage_root;
        self.repeated.origins.get(&root).copied().unwrap_or(root)
    }

    // A drain can finish between declaration and a later read. Keep
    // registration addresses fixed; only direct reads follow the last cell.
    fn current_place(&mut self, place: PlaceId, ty: TypeId) -> Result<PlaceId> {
        if !self.inline.exports_bindings || self.repeated.homes.declarations.is_empty() {
            return Ok(place);
        }
        let Some(&i) = self.repeated.homes.by_root.get(&place) else {
            return Ok(place);
        };
        let home = &self.repeated.homes.declarations[i];
        if home.export.is_none()
            || ty == TypeId::VOID
            || home
                .scopes
                .last()
                .is_some_and(|scope| self.repeated.active.contains(scope))
        {
            return Ok(place);
        }
        let slot = if let Some(slot) = home.latest {
            slot
        } else {
            let ptr = self
                .work
                .bridge
                .inputs
                .pool
                .intern_type(TypeView::Pointer { pointee: ty });
            let slot = self.pointer_slot(BlockId(0), ptr)?;
            self.repeated.homes.declarations[i].latest = Some(slot);
            slot
        };
        let address = self.builder.append_load(self.here()?, slot, None)?;
        let current = self.storage_at(address, ty, self.alignment(ty)?)?;
        self.repeated.origins.insert(current, place);
        Ok(current)
    }

    pub(in super::super) fn captured_place(
        &mut self,
        place: PlaceId,
        ty: TypeId,
    ) -> Result<PlaceId> {
        let Some(env) = self.repeated.reading else {
            return self.current_place(place, ty);
        };
        let site = &self.repeated.sites[env.site.index()];
        let home = &self.builder.draft().places[place.0 as usize];
        // A caller's own stack local is already live at every exit.
        if place.0 as usize >= site.places
            || (site.owner == self.frame_id
                && matches!(home.root, jai_jir::PlaceRoot::Stack)
                && home.projections.is_empty())
        {
            return self.current_place(place, ty);
        }
        let ptr = self
            .work
            .bridge
            .inputs
            .pool
            .intern_type(TypeView::Pointer { pointee: ty });
        let index = if let Some(index) = site.captures.iter().position(|c| c.place == place) {
            index
        } else {
            let slot = if env.record.is_none() {
                Some(self.pointer_slot(BlockId(0), ptr)?)
            } else {
                None
            };
            let captures = &mut self.repeated.sites[env.site.index()].captures;
            captures.push(Capture { place, ty, slot });
            captures.len() - 1
        };
        let address = match env.record {
            Some(record) => self.read_slot(record, FIELDS + index, ptr)?,
            None => {
                let slot = self.repeated.sites[env.site.index()].captures[index]
                    .slot
                    .expect("guarded address");
                self.builder.append_load(self.here()?, slot, None)?
            },
        };
        let alignment = self.builder.draft().places[place.0 as usize].alignment;
        let root = self.captured_root(place);
        let projected = self.storage_at(address, ty, alignment)?;
        self.repeated.origins.insert(projected, root);
        Ok(projected)
    }

    // A using alias holds a place across statements without emitting
    // AddressOf. Keep its storage stable just like an explicit pointer.
    pub(in super::super) fn borrow_alias(&mut self, place: PlaceId) {
        let root = self.captured_root(place);
        let homes = &mut self.repeated.homes;
        if let Some(&i) = homes.by_root.get(&root) {
            homes.declarations[i].borrowed = true;
        }
    }

    pub(in super::super) fn finish_registrations(&mut self) -> Result<()> {
        if self.repeated.sites.is_empty() && self.repeated.homes.declarations.is_empty() {
            return Ok(());
        }
        let saved = self.block;
        // From here on registrations capture the original activation, not
        // the receiver's view of the last cell after an inner drain.
        let mut homes = std::mem::take(&mut self.repeated.homes);
        // An alias in a captured binding may outlive the declaration too.
        // Scan before adding our own private address transports.
        if !homes.declarations.is_empty() {
            use jai_jir::InstructionKind::*;
            let draft = self.builder.draft();
            for inst in &draft.instructions {
                let place = match inst.kind {
                    AddressOf { place, .. }
                    | ArrayData { place }
                    | ArrayViewFromPlace { place, .. }
                    | ArrayViewFromArray { place, .. } => place,
                    _ => continue,
                };
                let root = self.captured_root(place);
                if let Some(&i) = homes.by_root.get(&root) {
                    homes.declarations[i].borrowed = true;
                }
            }
        }
        // A borrowed cell can be retained indirectly by any overlapping
        // destination. Invalidate once per enclosing lifetime, not once per
        // local at every registration. Ordinary direct captures are sparse.
        let mut tokens = FxHashMap::default();
        let mut invalidate = FxHashMap::<_, SmallVec<[PlaceId; 1]>>::default();
        for home in homes.declarations.iter().filter(|h| h.borrowed) {
            let Some(owner) = home.owner(&self.repeated) else {
                continue;
            };
            let token = match tokens.entry(owner) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    *e.insert(self.reuse_slot(owner, TypeId::PTR_VOID)?)
                },
            };
            for &scope in &home.scopes {
                let domains = invalidate.entry(scope).or_default();
                if !domains.contains(&token) {
                    domains.push(token);
                }
            }
        }
        // A registration inside an action can discover a new borrow from
        // that action. Children are always registered after their parent.
        while let Some(site) = self.repeated.sites.pop() {
            self.block = Some(site.register);
            self.repeated.reading = site.parent;
            let record = match site.destination {
                Destination::Once => None,
                Destination::Repeated { scope, tag } => {
                    let group = self.repeated.group(scope);
                    let head = group.head;
                    let tagged = group.tags > 1;
                    let record = match site.action {
                        Action::Restore(record) => record,
                        Action::Defer(_) => {
                            self.record(Some(scope), FIELDS + site.captures.len())?
                        },
                    };
                    let prev = self.builder.append_load(site.register, head, None)?;
                    self.write_slot(record, PREVIOUS, TypeId::PTR_VOID, prev)?;
                    if tagged {
                        let tag =
                            self.raw_constant(TypeId::S64, ConstantValue::Integer(tag.into()))?;
                        self.write_slot(record, TAG, TypeId::S64, tag)?;
                    }
                    self.builder
                        .append_store(site.register, head, record, None)?;
                    if let Some(tokens) = invalidate.get(&scope) {
                        let null = self.constant(ConstId::NULL, TypeId::PTR_VOID)?;
                        for &token in tokens {
                            self.builder
                                .append_store(site.register, token, null, None)?;
                        }
                    }
                    Some(record)
                },
            };
            for (field, capture) in site.captures.into_iter().enumerate() {
                let Capture { place, ty, slot } = capture;
                let root = self.captured_root(place);
                if let Some(&i) = homes.by_root.get(&root) {
                    let home = &mut homes.declarations[i];
                    if let Destination::Repeated { scope, .. } = site.destination
                        && home.scopes.contains(&scope)
                        && !home.borrowed
                    {
                        // Before the first capture, batch is the outermost
                        // permissible drain. Subsequent captures must agree.
                        home.batch = home.batch.and_then(|inner| {
                            (scope == inner || (home.retained.is_empty() && scope.0 > inner.0))
                                .then_some(scope)
                        });
                        home.retained.push(site.register);
                    } else {
                        home.batch = None;
                    }
                }
                let source = self.captured_place(place, ty)?;
                let address = self.address(source, ty)?;
                if let Some(slot) = slot {
                    self.builder
                        .append_store(site.register, slot, address, None)?;
                } else {
                    let ptr = self
                        .work
                        .bridge
                        .inputs
                        .pool
                        .intern_type(TypeView::Pointer { pointee: ty });
                    self.write_slot(
                        record.expect("recurring capture"),
                        FIELDS + field,
                        ptr,
                        address,
                    )?;
                }
            }
        }
        self.repeated.reading = None;
        for home in homes.declarations {
            self.emit_home(home, &tokens)?;
        }
        self.block = saved;
        Ok(())
    }

    fn copy_latest(&mut self, scope: StorageScopeId, ty: TypeId, latest: PlaceId) -> Result<()> {
        let saved = self.block;
        self.block = Some(BlockId(0));
        let slot = self.stack(ty)?;
        // The snapshot starts like `---`: only the byte move below supplies
        // its contents, including any unspecified fields of the last cell.
        // Mark the storage once, never the later dereferences of `latest`.
        self.builder.mark_explicitly_uninitialized(slot)?;
        let stable = self.address(slot, ty)?;
        self.builder
            .append_store(BlockId(0), latest, stable, None)?;
        let raw = self.work.bridge.ty(TypeId::PTR_VOID)?;
        let dest = self
            .builder
            .append_cast(BlockId(0), raw, stable, CastKind::Pointer, None)?;
        let size = self.work.bridge.layout(ty)?.size;
        let bytes = self.raw_constant(TypeId::S64, ConstantValue::Integer(size.into()))?;
        let zero = self.constant(ConstId::ZERO_I64, TypeId::S64)?;
        let boolean = self.work.bridge.ty(TypeId::BOOL)?;
        let int = self.work.bridge.ty(TypeId::S64)?;
        for block in self.repeated.drain_exits(self.repeated.group(scope)) {
            let current = self.builder.append_load(block, latest, None)?;
            let src = self
                .builder
                .append_cast(block, raw, current, CastKind::Pointer, None)?;
            // A skipped declaration leaves latest pointing to stable. Byte
            // transfer preserves partially initialized aggregates too.
            let changed = self.builder.append_compare(
                block,
                boolean,
                current,
                stable,
                CompareOp::NotEqual,
                None,
            )?;
            let count = self
                .builder
                .append_select(block, int, changed, bytes, zero, None)?;
            self.builder.append_byte_transfer(
                block,
                dest,
                jai_jir::ByteSource::Move(src),
                count,
            )?;
            self.builder.append_store(block, latest, stable, None)?;
        }
        self.block = saved;
        Ok(())
    }

    fn emit_home(&mut self, home: Home, tokens: &FxHashMap<BindingOwner, PlaceId>) -> Result<()> {
        self.block = Some(home.start);
        let Some(owner) = home.owner(&self.repeated) else {
            let place = self.stack(home.ty)?;
            let address = self.address(place, home.ty)?;
            if let Some(latest) = home.latest {
                self.builder
                    .append_store(home.start, latest, address, None)?;
            }
            return self.branch(home.ready, vec![address]);
        };
        // Only now are live drains known. A group with no emitted sites
        // has no release point; reuse follows the actual storage owner.
        let (owner, scope) = if let Some(scope) = home.batch
            && !home.borrowed
            && home.ty != TypeId::VOID
        {
            if let Some(latest) = home.latest {
                self.copy_latest(scope, home.ty, latest)?;
            }
            (BindingOwner::Drain(scope), scope)
        } else {
            (owner, self.binding_scope(owner))
        };
        let Home {
            ty,
            start,
            ready,
            retained,
            borrowed,
            ..
        } = home;
        // A skipped registration must not consume space on every iteration.
        // Clear only the reusable pointer; existing borrows keep their cell.
        let ptr = self
            .work
            .bridge
            .inputs
            .pool
            .intern_type(TypeView::Pointer { pointee: ty });
        let slot = self.reuse_slot(owner, ptr)?;
        let old = self.builder.append_load(start, slot, None)?;
        let mut marker = None;
        let present = if borrowed {
            let token = tokens[&owner];
            let seen = self.reuse_slot(owner, TypeId::PTR_VOID)?;
            let expected = self.builder.append_load(start, seen, None)?;
            let current = self.builder.append_load(start, token, None)?;
            let valid = self.is_present(current, TypeId::PTR_VOID)?;
            let boolean = self.work.bridge.ty(TypeId::BOOL)?;
            let same = self.builder.append_compare(
                start,
                boolean,
                expected,
                current,
                CompareOp::Equal,
                None,
            )?;
            marker = Some((token, seen, current, valid));
            self.builder
                .append_select(start, boolean, valid, same, valid, None)?
        } else {
            self.is_present(old, ptr)?
        };
        let allocate = self.builder.create_block();
        self.terminate(Terminator::ConditionalBranch {
            condition: present,
            then_target: ready,
            then_arguments: vec![old],
            else_target: allocate,
            else_arguments: vec![],
        })?;
        self.block = Some(allocate);
        let address = if ty == TypeId::VOID {
            let cell = self.scoped_place(scope, TypeId::U8)?;
            let address = self.address(cell, TypeId::U8)?;
            let raw = self.work.bridge.ty(TypeId::PTR_VOID)?;
            self.builder
                .append_cast(allocate, raw, address, CastKind::Pointer, None)?
        } else {
            let ptr = self.work.bridge.pointer(ty)?;
            self.builder
                .append_acquire_scoped(allocate, ptr, scope, None)?
        };
        if let Some((token, seen, current, valid)) = marker {
            // Every scoped allocation is unique until release. Use the first
            // cell after invalidation as identity, not a wrapping counter or
            // the list head (which can repeat as a drain pops records).
            let raw = self.work.bridge.ty(TypeId::PTR_VOID)?;
            let fresh =
                self.builder
                    .append_cast(allocate, raw, address, CastKind::Pointer, None)?;
            let stamp = self
                .builder
                .append_select(allocate, raw, valid, current, fresh, None)?;
            self.builder.append_store(allocate, token, stamp, None)?;
            self.builder.append_store(allocate, seen, stamp, None)?;
        }
        if let Some(latest) = home.latest {
            self.builder.append_store(allocate, latest, address, None)?;
        }
        self.builder.append_store(allocate, slot, address, None)?;
        self.branch(ready, vec![address])?;
        for block in retained {
            self.clear_pointer(block, slot)?;
        }
        Ok(())
    }
}
