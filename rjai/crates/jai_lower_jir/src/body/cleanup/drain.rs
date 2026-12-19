//! Pop before executing an action. Its body can push another action or
//! replace the pending exit, but neither operation skips older registrations.
use expansion::Transfer;

use super::*;

#[derive(Clone, Copy)]
struct CleanupPosition {
    frame: FrameId,
    depth: usize,
}

pub(super) struct Drain {
    pub(super) scope: StorageScopeId,
    pub(super) pending: Vec<SiteId>,
    start: BlockId,
    test: BlockId,
    position: CleanupPosition,
    selector: Option<PlaceId>,
    exits: Vec<Transfer<Vec<(PlaceId, TypeId)>>>,
}

impl Repeated {
    pub(super) fn drains_in(&self, frame: FrameId) -> impl Iterator<Item = (usize, usize, &Drain)> {
        self.drains
            .iter()
            .enumerate()
            .rev()
            .filter_map(move |(index, drain)| {
                let position = drain.position;
                (position.frame == frame).then_some((index, position.depth, drain))
            })
    }
}

impl Body<'_, '_, '_> {
    pub(in super::super) fn drain(&mut self, scope: StorageScopeId) -> Result<()> {
        let start = self.here()?;
        if let Some(exits) = &mut self.repeated.group_mut(scope).collecting {
            let next = self.builder.create_block();
            exits.push((start, next));
            self.block = Some(next);
            return Ok(());
        }
        let group = self.repeated.group(scope);
        if group.sites.is_empty() {
            return Ok(());
        }
        let head = group.head;
        let pending = group.sites.clone();
        let mut lineage = group.enclosing.clone();
        lineage.push(scope);
        let old_scopes = std::mem::replace(&mut self.repeated.active, lineage);
        let test = self.builder.create_block();
        self.branch(test, vec![])?;
        self.block = Some(test);
        let record = self.builder.append_load(test, head, None)?;
        let present = self.is_present(record, TypeId::PTR_VOID)?;
        let done = self.start_if(present)?;
        let prev = self.read_slot(record, PREVIOUS, TypeId::PTR_VOID)?;
        self.builder.append_store(self.here()?, head, prev, None)?;
        let dispatch = self.here()?;
        let index = self.repeated.drains.len();
        self.repeated.drains.push(Drain {
            scope,
            pending,
            start,
            test,
            // A statement splice may have moved the marker out of the
            // original lexical owner. Record where it was actually popped.
            position: CleanupPosition {
                frame: self.frame_id,
                depth: self.frame.cleanups.len(),
            },
            selector: None,
            exits: vec![],
        });
        // Seal the switch after lowering the arms: a deferred action may
        // itself defer more work to this same owner.
        let mut arms = Vec::new();
        while let Some(&site) = self.repeated.drains[index].pending.get(arms.len()) {
            let Destination::Repeated { tag, .. } = self.repeated.sites[site.index()].destination
            else {
                unreachable!()
            };
            let target = self.builder.create_block();
            arms.push(jai_jir::SwitchCase {
                value: tag as i128,
                target,
                arguments: vec![],
            });
            self.block = Some(target);
            self.run_site(site, Some(record))?;
            if self.block.is_some() {
                self.branch(test, vec![])?;
            }
        }
        self.repeated.active = old_scopes;
        let drain = self.repeated.drains.pop().expect("current drain");
        self.block = Some(dispatch);
        let default = arms.pop().expect("nonempty drain").target;
        if arms.is_empty() {
            self.branch(default, vec![])?;
        } else {
            let value = self.read_slot(record, TAG, TypeId::S64)?;
            self.terminate(Terminator::Switch {
                value,
                cases: arms,
                default,
                default_arguments: vec![],
            })?;
        }
        let drained = done;
        self.block = Some(drained);
        // A batch's last cell may need copying before the raw storage
        // is released. Leave the exit block open for that copy only when
        // an export crosses this drain; keep the release at the exit site.
        let group = self.repeated.group(scope);
        let exports = group.exports_cells;
        if let Some(id) = group.resource {
            self.storage_exit(id)?;
        }
        let done = self.here()?;
        self.builder
            .append_release_scope(if exports { done } else { drained }, scope, None)?;
        let Some(selector) = drain.selector else {
            return Ok(());
        };
        let value = self.builder.append_load(done, selector, None)?;
        let resume = self.builder.create_block();
        let mut cases = Vec::new();
        for (i, exit) in drain.exits.into_iter().enumerate() {
            let target = self.builder.create_block();
            cases.push(jai_jir::SwitchCase {
                value: (i + 1) as i128,
                target,
                arguments: vec![],
            });
            self.block = Some(target);
            match exit {
                Transfer::Branch {
                    owner,
                    depth,
                    target,
                } => self.transfer(Transfer::Branch {
                    owner,
                    depth,
                    target,
                })?,
                Transfer::Return {
                    owner,
                    values: operands,
                } => {
                    let mut values = Vec::with_capacity(operands.len());
                    for (slot, ty) in operands {
                        let address = self.builder.append_load(self.here()?, slot, None)?;
                        let place = self.storage_at(address, ty, self.alignment(ty)?)?;
                        values.push(self.builder.append_load(self.here()?, place, None)?);
                    }
                    self.transfer(Transfer::Return { owner, values })?;
                },
            }
        }
        self.block = Some(done);
        self.terminate(Terminator::Switch {
            value,
            cases,
            default: resume,
            default_arguments: vec![],
        })?;
        self.block = Some(resume);
        Ok(())
    }

    pub(in super::super) fn exit_scope(&mut self, depth: usize, transfer: &Transfer) -> Result<()> {
        let boundary = self
            .repeated
            .drains_in(self.frame_id)
            .find_map(|(index, boundary, _)| (depth <= boundary).then_some((index, boundary)));
        let Some((index, boundary)) = boundary else {
            return self.emit_cleanups(depth, Some(transfer));
        };
        self.emit_cleanups(boundary, Some(transfer))?;
        if self.block.is_none() {
            return Ok(());
        }
        let exit = match *transfer {
            Transfer::Branch {
                owner,
                depth,
                target,
            } => Transfer::Branch {
                owner,
                depth,
                target,
            },
            Transfer::Return { owner, ref values } => {
                let signature = match self.frame_at(owner).kind {
                    expansion::FrameKind::Expansion { signature, .. }
                    | expansion::FrameKind::Procedure(signature) => signature,
                    expansion::FrameKind::Insertion => {
                        return Err(invalid("return from insertion"));
                    },
                };
                let types = &self.work.bridge.inputs.pool.proc_sig(signature).returns;
                let mut operands = Vec::with_capacity(values.len());
                // The already evaluated operand survives group retirement.
                // Only this exit reads its slot after the drain.
                for (i, &value) in values.iter().enumerate() {
                    let ty = *types
                        .get(i)
                        .ok_or(invalid("missing deferred return type"))?;
                    let place = self.stack(ty)?;
                    self.builder
                        .append_store(self.here()?, place, value, None)?;
                    let address = self.address(place, ty)?;
                    let ptr = self
                        .work
                        .bridge
                        .inputs
                        .pool
                        .intern_type(TypeView::Pointer { pointee: ty });
                    let slot = self.pointer_slot(BlockId(0), ptr)?;
                    self.builder
                        .append_store(self.here()?, slot, address, None)?;
                    operands.push((slot, ty));
                }
                Transfer::Return {
                    owner,
                    values: operands,
                }
            },
        };
        let drain = &self.repeated.drains[index];
        let test = drain.test;
        let selector = if let Some(slot) = drain.selector {
            slot
        } else {
            let start = drain.start;
            let slot = self.stack_at(start, TypeId::S64)?;
            let ty = self.work.bridge.ty(TypeId::S64)?;
            let zero = self.work.bridge.constant(ConstId::ZERO_I64)?;
            let value = self.builder.append_constant(start, ty, zero, None)?;
            self.builder.append_store(start, slot, value, None)?;
            self.repeated.drains[index].selector = Some(slot);
            slot
        };
        let exits = &mut self.repeated.drains[index].exits;
        exits.push(exit);
        let tag = exits.len();
        let value = self.raw_constant(TypeId::S64, ConstantValue::Integer(tag.into()))?;
        self.builder
            .append_store(self.here()?, selector, value, None)?;
        self.branch(test, vec![])
    }
}
