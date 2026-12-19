//! Materialize mixed variadic packs in evaluation order. The checked slots stay
//! intact for defaults; a spread's elements, not just its view, are captured
//! before the next operand can change them.

use super::*;

pub(super) struct Arguments {
    pub(super) slots: Vec<Option<ValueId>>,
    pub(super) mixed: Option<Box<MixedPack>>,
    // Resolved slot, not formal index: named parameters can follow the pack.
    pub(super) retained_from: Option<(usize, PackHomes)>,
}

impl Arguments {
    pub(super) fn new(call: &ResolvedCall) -> Self {
        Self {
            slots: vec![None; call.args.len()],
            mixed: None,
            retained_from: None,
        }
    }
}

#[derive(Clone, Copy)]
struct Spread {
    count: ValueId,
    // The last spread goes directly into the final buffer.
    snapshot: Option<ValueId>,
}

pub(super) struct MixedPack {
    start: usize,
    elem: TypeId,
    stride: u64,
    limit: ValueId,
    total: ValueId,
    remaining: usize,
    spreads: Vec<Option<Spread>>,
    pub(super) data: Option<ValueId>,
}

impl Body<'_, '_, '_> {
    // An operand can install captured defers or pushes in this same frame.
    // Take only this call's allocations, leaving those lexical actions alone.
    pub(super) fn take_pack_cleanups(&mut self, depth: usize) -> Vec<Cleanup> {
        self.frame
            .cleanups
            .extract_if(depth.., |action| {
                matches!(action, Cleanup::ReleaseTemporary(_))
            })
            .collect()
    }

    pub(super) fn with_pack_scope<T>(
        &mut self,
        lower: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let depth = self.frame.cleanups.len();
        let result = lower(self);
        if self.frame.cleanups.len() > depth {
            let actions = self.take_pack_cleanups(depth);
            // A transfer already emitted the runtime cleanups along its exit.
            if result.is_ok() && self.block.is_some() && !actions.is_empty() {
                let base = self.frame.cleanups.len();
                self.frame.cleanups.extend(actions);
                self.leave_scope(base)?;
            }
        }
        result
    }

    fn pack_int(&mut self, n: u64) -> Result<ValueId> {
        self.raw_constant(TypeId::S64, ConstantValue::Integer(n.into()))
    }

    fn pack_binary(&mut self, lhs: ValueId, op: BinaryOp, rhs: ValueId) -> Result<ValueId> {
        let ty = self.work.bridge.ty(TypeId::S64)?;
        Ok(self.builder.append_binary(
            self.here()?,
            ty,
            lhs,
            rhs,
            op,
            OverflowMode::Wrapping,
            None,
        )?)
    }

    pub(super) fn capture_spread(
        &mut self,
        call: &ResolvedCall,
        args: &mut Arguments,
        index: usize,
        value: ValueId,
    ) -> Result<()> {
        let start = match call.pack {
            PackPlan::Typed { start, .. }
            | PackPlan::TypedAt { start, .. }
            | PackPlan::Any { start }
            | PackPlan::AnyAt { start, .. } => start as usize,
            PackPlan::None | PackPlan::C { .. } => return Ok(()),
        };
        if index < start || call.args.len() == start + 1 {
            return Ok(());
        }
        let view = call.args[index].conversion.to;
        if args.mixed.is_none() {
            let TypeView::Slice { elem } = self.work.bridge.inputs.pool.type_view(view) else {
                return Err(invalid("spread must be a converted array view"));
            };
            let items = &call.args[start..];
            let remaining = items.iter().filter(|arg| arg.spread).count();
            let layout = jai_intern::StructLayout::array(self.work.bridge.layout(elem)?, 1)
                .map_err(LowerError::Layout)?;
            // Counts and byte offsets are signed int. Leave room for rounding
            // to both the element alignment and the target stack alignment.
            let max = i64::MAX as u64;
            let limit = (max - (layout.align.max(16) - 1))
                .checked_div(layout.size)
                .unwrap_or(max);
            args.mixed = Some(Box::new(MixedPack {
                start,
                elem,
                stride: layout.size,
                limit: self.pack_int(limit)?,
                total: self.pack_int((items.len() - remaining) as u64)?,
                remaining,
                spreads: vec![None; items.len()],
                data: None,
            }));
        }
        let pack = args.mixed.as_mut().expect("initialized mixed pack");
        let slot = index - pack.start;
        let place = self.stack(view)?;
        self.builder
            .append_store(self.here()?, place, value, None)?;
        let int = self.work.bridge.ty(TypeId::S64)?;
        let count = self
            .builder
            .append_array_count(self.here()?, int, place, None)?;
        let zero = self.pack_int(0)?;
        let room = self.pack_binary(pack.limit, BinaryOp::Sub, pack.total)?;
        let boolean = self.work.bridge.ty(TypeId::BOOL)?;
        let nonnegative = self.builder.append_compare(
            self.here()?,
            boolean,
            count,
            zero,
            CompareOp::GreaterEqual,
            None,
        )?;
        let fits = self.builder.append_compare(
            self.here()?,
            boolean,
            count,
            room,
            CompareOp::LessEqual,
            None,
        )?;
        let valid = self.builder.append_binary(
            self.here()?,
            boolean,
            nonnegative,
            fits,
            BinaryOp::And,
            OverflowMode::Wrapping,
            None,
        )?;
        let next = self.builder.create_block();
        let trap = self.builder.create_block();
        // The size check belongs to this operand, not to the consuming call
        // or a previous operand. Even stripped builds need its trap site.
        let ArgSource::Actual(expr) = call.args[index].source else {
            return Err(invalid("spread requires a written operand"));
        };
        let span = self.frame.ir.expr_span(expr);
        let source = self
            .retained_position(span)?
            .ok_or_else(|| self.unsupported(expr, "variadic spread without source"))?;
        self.with_source_location(span, |this| {
            this.conditional(valid, next, trap)?;
            this.builder.set_terminator(
                trap,
                Terminator::Trap {
                    kind: CheckKind::Overflow,
                },
                Some(source),
            )?;
            Ok(())
        })?;
        self.block = Some(next);
        pack.total = self.pack_binary(pack.total, BinaryOp::Add, count)?;
        pack.remaining -= 1;
        let last = pack.remaining == 0;
        let length = if last { pack.total } else { count };
        let pointer = self.work.bridge.pointer(pack.elem)?;
        let data = self
            .builder
            .append_acquire_temporary(next, pointer, length, None)?;
        self.frame.cleanups.push(Cleanup::ReleaseTemporary(data));
        let offset = if last {
            pack.data = Some(data);
            // Evaluation order need not match slot order. All earlier slots'
            // lengths are known now, including scalars not yet evaluated.
            let prefix = &pack.spreads[..slot];
            let mut offset = self.pack_int(prefix.iter().filter(|s| s.is_none()).count() as u64)?;
            for spread in prefix.iter().flatten() {
                offset = self.pack_binary(offset, BinaryOp::Add, spread.count)?;
            }
            offset
        } else {
            zero
        };
        pack.spreads[slot] = Some(Spread {
            count,
            snapshot: (!last).then_some(data),
        });
        self.copy_spread(pack, data, offset, count, |this| {
            Ok(this
                .builder
                .append_array_data(this.here()?, pointer, place, None)?)
        })
    }

    fn copy_spread(
        &mut self,
        pack: &MixedPack,
        data: ValueId,
        offset: ValueId,
        count: ValueId,
        source: impl FnOnce(&mut Self) -> Result<ValueId>,
    ) -> Result<()> {
        if pack.stride == 0 {
            return Ok(());
        }
        let zero = self.pack_int(0)?;
        let boolean = self.work.bridge.ty(TypeId::BOOL)?;
        let empty = self.builder.append_compare(
            self.here()?,
            boolean,
            count,
            zero,
            CompareOp::Equal,
            None,
        )?;
        let copy = self.builder.create_block();
        let done = self.builder.create_block();
        self.conditional(empty, done, copy)?;
        self.block = Some(copy);
        let source = source(self)?;
        let pointer = self.work.bridge.pointer(pack.elem)?;
        let dest = self
            .builder
            .append_pointer_offset(copy, pointer, data, offset, false, None)?;
        let erased = self.work.bridge.ty(TypeId::PTR_VOID)?;
        let dest = self
            .builder
            .append_cast(copy, erased, dest, CastKind::Pointer, None)?;
        let source = self
            .builder
            .append_cast(copy, erased, source, CastKind::Pointer, None)?;
        let stride = self.pack_int(pack.stride)?;
        let bytes = self.pack_binary(count, BinaryOp::Mul, stride)?;
        self.builder
            .append_byte_transfer(copy, dest, jai_jir::ByteSource::Copy(source), bytes)?;
        self.branch(done, Vec::new())?;
        self.block = Some(done);
        Ok(())
    }

    pub(super) fn mixed_view(
        &mut self,
        pack: &MixedPack,
        items: &[Option<ValueId>],
    ) -> Result<ValueId> {
        let data = pack.data.ok_or(invalid("missing final spread"))?;
        if pack.stride != 0 {
            let pointer = self.work.bridge.pointer(pack.elem)?;
            let mut offset = self.pack_int(0)?;
            let one = self.pack_int(1)?;
            for (&spread, &item) in pack.spreads.iter().zip(items) {
                let length = if let Some(spread) = spread {
                    if let Some(snapshot) = spread.snapshot {
                        self.copy_spread(pack, data, offset, spread.count, |_| Ok(snapshot))?;
                    }
                    spread.count
                } else {
                    let value = item.ok_or(invalid("missing variadic argument"))?;
                    let address = self.builder.append_pointer_offset(
                        self.here()?,
                        pointer,
                        data,
                        offset,
                        false,
                        None,
                    )?;
                    let ty = self.work.bridge.ty(pack.elem)?;
                    let alignment = self.alignment(pack.elem)?;
                    let place = self.builder.append_project_dereference(
                        self.here()?,
                        address,
                        ty,
                        alignment,
                        None,
                    )?;
                    self.builder
                        .append_store(self.here()?, place, value, None)?;
                    one
                };
                offset = self.pack_binary(offset, BinaryOp::Add, length)?;
            }
        }
        // A mixed Any pack has unknown tags, even when every scalar is fresh.
        let view = self
            .work
            .bridge
            .inputs
            .pool
            .intern_type(TypeView::Slice { elem: pack.elem });
        let view = self.work.bridge.ty(view)?;
        Ok(self
            .builder
            .append_array_view_from_data(self.here()?, view, data, pack.total, None)?)
    }
}
