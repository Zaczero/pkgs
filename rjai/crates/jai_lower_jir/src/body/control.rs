//! Checked loops and case dispatch. Each loop owns exactly one step edge;
//! case fallthrough is explicit and is independent of loop continuation.

use jai_check::{CheckedFor, CheckedForKind, CheckedSwitch, IndexedSource, IterationBinding};

use super::*;

#[derive(Clone, Copy)]
pub(super) struct Removal {
    expr: LocalExprId,
    source: PlaceId,
    element: TypeId,
    index: ValueId,
    forward_stride: Option<PlaceId>,
}

impl Body<'_, '_, '_> {
    pub(super) fn while_loop(
        &mut self,
        id: LocalStmtId,
        condition: Option<LocalExprId>,
        body: Option<LocalStmtId>,
    ) -> Result<()> {
        // The condition can export a binding even when its registrations
        // go to an enclosing invocation, with no drain on the test itself.
        // An early exit in the next test can still owe storage from the
        // previous one, even if it precedes the declaration in source order.
        let exports = self.lexical_export()?;
        let previous = std::mem::replace(&mut self.frame.test_exports, exports);
        let outer = std::mem::replace(&mut self.frame.in_while_test, true);
        let result = self.with_cycle(CleanupCycle::WhileTest(id), |this| {
            let test = this.builder.create_block();
            this.branch(test, Vec::new())?;
            this.block = Some(test);
            let condition = match condition {
                // Keep both checked loop edges (including the normal exit)
                // for cleanup and loop transfer planning. Stage-dependent
                // guards still specialize during this lowering.
                Some(id) if this.frame.checked.values.last_for(id).is_some() => {
                    Condition::Dynamic(Predicate {
                        value: this.expr_as(id, Some(TypeId::BOOL))?,
                        expr: id,
                    })
                },
                Some(id) => this.condition(id)?,
                None => Condition::Known(true),
            };
            Ok((test, condition))
        });
        self.frame.in_while_test = outer;
        self.frame.test_exports = previous;
        let (test, condition) = result?;
        if matches!(condition, Condition::Known(false)) {
            return Ok(());
        }
        let enter = self.builder.create_block();
        let after = self.builder.create_block();
        match condition {
            Condition::Dynamic(value) => self.branch_on(value, enter, after)?,
            Condition::Known(_) => self.branch(enter, Vec::new())?,
        }
        self.frame.loops.push(LoopExit {
            statement: id,
            break_to: after,
            continue_to: Some(test),
            cleanup_depth: self.frame.cleanups.len(),
            removal: None,
        });
        self.block = Some(enter);
        self.scoped(body)?;
        if self.block.is_some() {
            self.branch(test, Vec::new())?;
        }
        self.frame.loops.pop();
        self.block = Some(after);
        if !self.incoming.contains(after.0 as usize) {
            self.terminate(Terminator::Unreachable)?;
        }
        Ok(())
    }

    fn loop_local(&mut self, slot: LocalSlotId, value: ValueId) -> Result<PlaceId> {
        let place = self.declare_local(slot)?;
        self.builder
            .append_store(self.here()?, place, value, None)?;
        Ok(place)
    }

    pub(super) fn for_loop(
        &mut self,
        id: LocalStmtId,
        loop_body: Option<LocalStmtId>,
        plan: CheckedFor,
    ) -> Result<()> {
        let element = self.frame.checked.locals[plan.value_slot].ty;
        let bool_ty = self.work.bridge.ty(TypeId::BOOL)?;

        enum Iteration {
            Range {
                last: ValueId,
            },
            Indexed {
                expr: LocalExprId,
                source: PlaceId,
                index_slot: LocalSlotId,
                binding: IterationBinding,
                pointee: TypeId,
                zero: ValueId,
                one: ValueId,
                removable: bool,
                initial: ValueId,
                live: bool,
            },
        }
        let (counter_ty, first, iteration, enters) = match plan.kind {
            CheckedForKind::Range { lhs, rhs } => {
                let a = self.expr_as(lhs, Some(element))?;
                let b = self.expr_as(rhs, Some(element))?;
                // Reversal changes traversal, not the interval or the order
                // in which its endpoints are evaluated.
                let enters = self.builder.append_compare(
                    self.here()?,
                    bool_ty,
                    a,
                    b,
                    CompareOp::LessEqual,
                    None,
                )?;
                let (first, last) = if plan.reverse { (b, a) } else { (a, b) };
                (element, first, Iteration::Range { last }, enters)
            },
            CheckedForKind::Indexed {
                iteration: expr,
                source: kind,
                index_slot,
                binding,
            } => {
                let pool = self.work.bridge.inputs.pool;
                let pointee = if matches!(binding, IterationBinding::Pointer) {
                    let TypeView::Pointer { pointee } = pool.type_view(element) else {
                        return Err(invalid("checked pointer loop has non-pointer binding"));
                    };
                    pointee
                } else {
                    element
                };
                let removable = matches!(kind, IndexedSource::Slice)
                    && self
                        .inline
                        .removals
                        .contains(&(Instance(self.frame.checked), id));
                let index_ty = TypeId::S64;
                let index_jir = self.work.bridge.ty(index_ty)?;
                let zero = self.constant(ConstId::ZERO_I64, index_ty)?;
                let one = self.constant(ConstId::ONE_I64, index_ty)?;
                // Evaluate the source once. Growth can change both count and data:
                // keep the descriptor place, not a shallow copy of its old buffer.
                let live = removable
                    || (matches!(kind, IndexedSource::Slice)
                        && self.frame.checked.addressable(expr)
                        && matches!(
                            pool.type_view(self.checked_type(expr)?),
                            TypeView::DynArray { .. }
                        ));
                let place = if live || matches!(kind, IndexedSource::FixedArray(_)) {
                    let usage = if !matches!(binding, IterationBinding::Copy)
                        && matches!(kind, IndexedSource::FixedArray(_))
                    {
                        PlaceUse::Borrow
                    } else {
                        PlaceUse::Access
                    };
                    self.materialize(expr, usage)?
                } else {
                    // Views and strings retain their initial descriptor.
                    let ty = self.checked_type(expr)?;
                    let value = self.expr_as(expr, Some(ty))?;
                    let snapshot = self.stack(ty)?;
                    self.builder
                        .append_store(self.here()?, snapshot, value, None)?;
                    snapshot
                };
                let count = if let IndexedSource::FixedArray(len) = kind {
                    self.raw_constant(index_ty, ConstantValue::Integer(len.into()))?
                } else {
                    self.builder
                        .append_array_count(self.here()?, index_jir, place, None)?
                };
                let first = if plan.reverse {
                    self.last_index(count, one)?
                } else {
                    zero
                };
                let enters = self.builder.append_compare(
                    self.here()?,
                    bool_ty,
                    count,
                    zero,
                    CompareOp::Greater,
                    None,
                )?;
                (
                    index_ty,
                    first,
                    Iteration::Indexed {
                        expr,
                        source: place,
                        index_slot,
                        binding,
                        pointee,
                        zero,
                        one,
                        removable,
                        initial: count,
                        live,
                    },
                    enters,
                )
            },
        };
        let body = self.builder.create_block();
        let done = self.builder.create_block();
        let counter_jir = self.work.bridge.ty(counter_ty)?;
        let counter = self
            .builder
            .add_block_parameter(body, counter_jir, ValueClass::Runtime)?;
        self.terminate(Terminator::ConditionalBranch {
            condition: enters,
            then_target: body,
            then_arguments: vec![first],
            else_target: done,
            else_arguments: Vec::new(),
        })?;
        self.block = Some(body);
        // Loop bindings belong to the body, even for an unbraced statement.
        let outer = self.builder.debug_scope();
        let span = self.frame.ir.stmt_span(id);
        self.enter_debug_scope(span)?;
        let local = if let Iteration::Indexed {
            source,
            binding,
            pointee,
            ..
        } = iteration
        {
            // Project once per iteration. A new descriptor affects the next
            // iteration, not the element already named by this binding.
            let place = self.index(source, counter, pointee, false)?;
            match binding {
                IterationBinding::Alias => {
                    self.borrow_alias(place);
                    self.bind_alias(plan.value_slot, place)?;
                    place
                },
                IterationBinding::Copy => {
                    let value = self.builder.append_load(self.here()?, place, None)?;
                    self.loop_local(plan.value_slot, value)?
                },
                IterationBinding::Pointer => {
                    let element = self.work.bridge.ty(element)?;
                    let address =
                        self.builder
                            .append_address_of(self.here()?, element, place, None)?;
                    self.loop_local(plan.value_slot, address)?
                },
            }
        } else {
            self.loop_local(plan.value_slot, counter)?
        };
        let step = self.builder.create_block();
        self.debug_local(plan.value_slot, local, span)?;
        let cursor_place = if let Iteration::Indexed { index_slot, .. } = iteration {
            let index = self.loop_local(index_slot, counter)?;
            self.debug_local(index_slot, index, span)?;
            index
        } else {
            local
        };
        let removal = if let Iteration::Indexed {
            expr,
            source,
            pointee,
            removable: true,
            one,
            ..
        } = iteration
        {
            let forward_stride = if plan.reverse {
                None
            } else {
                let stride = self.stack(TypeId::S64)?;
                self.builder.append_store(self.here()?, stride, one, None)?;
                Some(stride)
            };
            Some(Removal {
                expr,
                source,
                element: pointee,
                index: counter,
                forward_stride,
            })
        } else {
            None
        };
        self.frame.loops.push(LoopExit {
            statement: id,
            break_to: done,
            continue_to: Some(step),
            cleanup_depth: self.frame.cleanups.len(),
            removal,
        });
        let body_start = self.builder.instruction_count();
        let lowered = self.scoped(loop_body);
        self.builder.set_debug_scope(outer);
        lowered?;
        if self.block.is_some() {
            self.branch(step, Vec::new())?;
        }
        self.frame.loops.pop();
        self.block = Some(step);
        if !self.incoming.contains(step.0 as usize) {
            self.terminate(Terminator::Unreachable)?;
            self.block = Some(done);
            return Ok(());
        }
        // Both continue and fallthrough step from the cursor after body cleanups.
        // An address or asm writeback also counts as a possible mutation.
        let steered = !matches!(plan.kind, CheckedForKind::Indexed {
            source: IndexedSource::String,
            ..
        }) && self.builder.draft().instructions[body_start..]
            .iter()
            .any(|inst| {
                if matches!(inst.kind, jai_jir::InstructionKind::Load { .. }) {
                    return false;
                }
                let mut used = false;
                inst.kind
                    .visit_places(|place| used |= self.captured_root(place) == cursor_place);
                used
            });
        let cursor = if steered {
            self.builder.append_load(step, cursor_place, None)?
        } else {
            counter
        };
        match iteration {
            Iteration::Indexed {
                source,
                initial,
                live,
                zero,
                one,
                ..
            } => {
                let stride = if let Some(place) = removal.and_then(|r| r.forward_stride) {
                    self.builder.append_load(step, place, None)?
                } else {
                    one
                };
                // Stepping beyond either signed extreme wraps to an index that
                // cannot pass both bounds, even with runtime checks disabled.
                let next = self.builder.append_binary(
                    step,
                    counter_jir,
                    cursor,
                    stride,
                    if plan.reverse {
                        BinaryOp::Sub
                    } else {
                        BinaryOp::Add
                    },
                    OverflowMode::Wrapping,
                    None,
                )?;
                let count = if live {
                    let current =
                        self.builder
                            .append_array_count(step, counter_jir, source, None)?;
                    // Reverse traversal starts at the initial tail. A cursor write
                    // can jump above it; ordinary decrements cannot.
                    if plan.reverse && steered {
                        let shrank = self.builder.append_compare(
                            step,
                            bool_ty,
                            current,
                            initial,
                            CompareOp::Less,
                            None,
                        )?;
                        self.builder.append_select(
                            step,
                            counter_jir,
                            shrank,
                            current,
                            initial,
                            None,
                        )?
                    } else {
                        current
                    }
                } else {
                    initial
                };
                let in_bounds = self.builder.append_compare(
                    step,
                    bool_ty,
                    next,
                    count,
                    CompareOp::Less,
                    None,
                )?;
                let nonnegative = self.builder.append_compare(
                    step,
                    bool_ty,
                    next,
                    zero,
                    CompareOp::GreaterEqual,
                    None,
                )?;
                let enters = self.builder.append_binary(
                    step,
                    bool_ty,
                    in_bounds,
                    nonnegative,
                    BinaryOp::And,
                    OverflowMode::Wrapping,
                    None,
                )?;
                self.terminate(Terminator::ConditionalBranch {
                    condition: enters,
                    then_target: body,
                    then_arguments: vec![next],
                    else_target: done,
                    else_arguments: Vec::new(),
                })?;
            },
            Iteration::Range { last } => {
                // Body writes can skip the endpoint entirely.
                let reached_end = self.builder.append_compare(
                    step,
                    bool_ty,
                    cursor,
                    last,
                    if !steered {
                        CompareOp::Equal
                    } else if plan.reverse {
                        CompareOp::LessEqual
                    } else {
                        CompareOp::GreaterEqual
                    },
                    None,
                )?;
                let next = self.builder.create_block();
                self.conditional(reached_end, done, next)?;
                self.block = Some(next);
                let counter_one = self.constant(ConstId::ONE_I64, counter_ty)?;
                // The directional test above proves this unit step fits.
                let counter = self.builder.append_binary(
                    next,
                    counter_jir,
                    cursor,
                    counter_one,
                    if plan.reverse {
                        BinaryOp::Sub
                    } else {
                        BinaryOp::Add
                    },
                    OverflowMode::Wrapping,
                    None,
                )?;
                self.branch(body, vec![counter])?;
            },
        }
        self.block = Some(done);
        Ok(())
    }

    fn last_index(&mut self, count: ValueId, one: ValueId) -> Result<ValueId> {
        let ty = self.work.bridge.ty(TypeId::S64)?;
        Ok(self.builder.append_binary(
            self.here()?,
            ty,
            count,
            one,
            BinaryOp::Sub,
            OverflowMode::Checked,
            None,
        )?)
    }

    pub(super) fn remove_at(&mut self, removal: Removal, bounds: bool) -> Result<()> {
        let one = self.constant(ConstId::ONE_I64, TypeId::S64)?;
        let ty = self.work.bridge.ty(TypeId::S64)?;
        let count = self
            .builder
            .append_array_count(self.here()?, ty, removal.source, None)?;
        // The body may already have shrunk the array. Checking the original
        // slot also proves a tail exists before we compute or read it.
        let hole = self.index(removal.source, removal.index, removal.element, bounds)?;
        let last = self.last_index(count, one)?;
        let tail = self.index(removal.source, last, removal.element, false)?;
        let value = self.builder.append_load(self.here()?, tail, None)?;
        self.builder.append_store(self.here()?, hole, value, None)?;
        let descriptor = self.checked_type(removal.expr)?;
        let (count, _) = self.descriptor_field(
            removal.expr,
            removal.source,
            descriptor,
            PlaceStep::Count,
            PlaceUse::Access,
        )?;
        self.builder.append_store(self.here()?, count, last, None)?;
        // Forward iteration must visit the newly moved element; reverse
        // iteration already visited it, so its normal step is unchanged.
        if let Some(stride) = removal.forward_stride {
            let zero = self.constant(ConstId::ZERO_I64, TypeId::S64)?;
            self.builder
                .append_store(self.here()?, stride, zero, None)?;
        }
        Ok(())
    }

    pub(super) fn switch(&mut self, plan: CheckedSwitch) -> Result<()> {
        let selector_type = self.operand_type(plan.selector)?;
        let selector = self.expr_as(plan.selector, Some(selector_type))?;
        let bool_ty = self.work.bridge.ty(TypeId::BOOL)?;
        let done = self.builder.create_block();
        let ir = self.frame.ir;
        let mut arms: Vec<_> = plan.arms(ir).map(|arm| (arm, done)).collect();
        let mut default = done;
        let mut unmatched = true;
        if plan.builtin_equality
            && let Some(tags) = self.work.flow.body.selector(self.builder, selector)
        {
            // Only pure enum literals can be omitted. Keep all tests for
            // dynamic or user-defined equality, including their effects.
            let masks: Option<Vec<_>> = arms
                .iter()
                .map(|(arm, _)| {
                    ir.list(arm.labels).try_fold(0u32, |mask, label| {
                        let Binding::EnumVariant { value, .. } =
                            self.frame.checked.binding(label)?
                        else {
                            return None;
                        };
                        let (_, tag) = self
                            .work
                            .bridge
                            .inputs
                            .pool
                            .const_view(value)
                            .integer_word()?;
                        Some(mask | 1u32.checked_shl(tag.try_into().ok()?)?)
                    })
                })
                .collect();
            if let Some(masks) = masks {
                // Proving the unmatched edge dead can also remove all code
                // after a default-less switch. Replay on widening even when
                // every explicit arm survived.
                unmatched = tags & !masks.iter().fold(0, |all, mask| all | mask) != 0;
                self.work.flow.body.pruned |= !unmatched;
                let mut through = false;
                let mut masks = masks.into_iter();
                arms.retain(|(arm, _)| {
                    let mask = masks.next().unwrap();
                    let live = through || tags & mask != 0 || (arm.labels.is_empty() && unmatched);
                    through = live && arm.through;
                    self.work.flow.body.pruned |= !live;
                    live
                });
            }
        }
        for (arm, target) in &mut arms {
            *target = self.builder.create_block();
            if arm.labels.is_empty() {
                default = *target;
            }
        }
        for (arm, target) in &arms {
            for label in ir.list(arm.labels) {
                let equal = if plan.builtin_equality {
                    let value = self.expr_as(label, Some(selector_type))?;
                    self.builder.append_compare(
                        self.here()?,
                        bool_ty,
                        selector,
                        value,
                        CompareOp::Equal,
                        None,
                    )?
                } else {
                    let call = self
                        .frame
                        .checked
                        .call(label)
                        .expect("checked case equality");
                    self.ordinary_call(label, call, Some((plan.selector, selector)))?
                        .0[0]
                };
                let next_test = self.builder.create_block();
                self.conditional(equal, *target, next_test)?;
                self.block = Some(next_test);
            }
        }
        if unmatched {
            self.branch(default, Vec::new())?;
        } else {
            self.terminate(Terminator::Unreachable)?;
        }
        let depth = self.frame.cleanups.len();
        self.frame.loops.push(LoopExit {
            statement: plan.body,
            break_to: done,
            continue_to: None,
            cleanup_depth: depth,
            removal: None,
        });
        for (index, (arm, target)) in arms.iter().enumerate() {
            self.enter_scope();
            self.block = Some(*target);
            for &node in &arm.statements {
                self.statement(node)?;
            }
            self.leave_scope(depth)?;
            if self.block.is_some() {
                let target = if arm.through {
                    arms.get(index + 1).map_or(done, |&(_, target)| target)
                } else {
                    done
                };
                self.branch(target, Vec::new())?;
            }
        }
        self.frame.loops.pop();
        self.block = Some(done);
        if !self.incoming.contains(done.0 as usize) {
            self.terminate(Terminator::Unreachable)?;
        }
        Ok(())
    }
}
