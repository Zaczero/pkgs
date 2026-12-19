//! Lower choices and shared operands. A shared source runs once, even when
//! its consumers need different roundings of an untyped numeric literal.

use super::*;

/// The ordinary case is a single SSA snapshot. Keep an untyped literal until
/// use; a dynamic selection between literals can need both direct roundings.
#[derive(Clone, Copy)]
pub(super) enum OperandValue {
    Value(TypeId, ValueId),
    Literal {
        source: TypeId,
        storage: TypeId,
        value: ConstId,
    },
    FloatPair {
        single: ValueId,
        double: ValueId,
    },
}

impl OperandValue {
    fn ty(self) -> TypeId {
        match self {
            Self::Value(ty, _) => ty,
            Self::Literal { storage, .. } => storage,
            Self::FloatPair { .. } => TypeId::F32,
        }
    }
}

/// A surrounding f64 choice can consume a nested integer join directly.
/// Find its numeric plan, not an earlier truth conversion on the same row.
pub(super) fn conversion_to<'a>(
    plans: impl DoubleEndedIterator<Item = &'a ConversionPlan> + Clone,
    from: TypeId,
    to: TypeId,
) -> Option<&'a ConversionPlan> {
    plans
        .clone()
        .rev()
        .find(|p| p.to.default_literal_type() == to)
        .or_else(|| {
            if from.is_integer() && to == TypeId::F64 {
                plans
                    .rev()
                    .find(|p| p.to == TypeId::F32 && p.kind == Conversion::Numeric)
            } else {
                None
            }
        })
}

impl Body<'_, '_, '_> {
    pub(super) fn literal_truth(&mut self, id: LocalExprId, value: ConstId) -> Result<ValueId> {
        let truth =
            jai_check::rules::const_eval::truthy(self.work.bridge.inputs.pool.const_view(value))
                .ok_or_else(|| self.unsupported(id, "literal truth conversion"))?;
        self.raw_constant(TypeId::BOOL, ConstantValue::Bool(truth))
    }

    /// A temporary f32 join is not an authored rounding boundary. A typed
    /// f32 value (including the result of a cast) must still round first.
    pub(super) fn temporary_single(&self, id: LocalExprId, source: TypeId) -> bool {
        source == TypeId::F32
            && self
                .frame
                .checked
                .numeric_materialization
                .last_for(id)
                .is_some_and(|row| row.tail.is_none())
    }

    pub(super) fn shared_operand(
        &mut self,
        id: LocalExprId,
        uses: impl IntoIterator<Item = TypeId>,
    ) -> Result<OperandValue> {
        let source = self.checked_type(id)?;
        let mut storage = self.operand_type(id)?;
        if matches!(
            source,
            TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT | TypeId::NULL
        ) && let Some(value) = self.expression_constant(id)
        {
            return Ok(OperandValue::Literal {
                source,
                storage,
                value,
            });
        }
        if self.temporary_single(id, source) {
            let mut narrow = false;
            let mut wide = false;
            for ty in uses {
                if matches!(ty, TypeId::F64 | TypeId::BOOL) {
                    wide = true;
                } else {
                    narrow = true;
                }
            }
            if wide && narrow {
                let [single, double] =
                    self.with_expression_location(id, |this| this.float_pair(id))?;
                return Ok(OperandValue::FloatPair { single, double });
            }
            if wide {
                storage = TypeId::F64;
            }
        }
        let value = self.expr_as(id, Some(storage))?;
        // A prefixed literal only becomes available on normal completion.
        if matches!(source, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
            && let Some(value) = self
                .frame
                .checked
                .numeric_materialization
                .last_for(id)
                .and_then(|row| row.tail)
        {
            return Ok(OperandValue::Literal {
                source,
                storage,
                value,
            });
        }
        Ok(OperandValue::Value(storage, value))
    }

    pub(super) fn project_operand(
        &mut self,
        expr: LocalExprId,
        input: OperandValue,
        to: TypeId,
        plan: Option<&ConversionPlan>,
    ) -> Result<ValueId> {
        let (from, value) = match input {
            OperandValue::Literal {
                source,
                storage,
                value,
            } => {
                // The identity of an untyped shift count is its own fitting type.
                if to == source {
                    return self.constant(value, storage);
                }
                if contextual_literal(source, to, plan) {
                    return self.constant(value, to);
                }
                (storage, self.constant(value, storage)?)
            },
            OperandValue::Value(from, value) => (from, value),
            OperandValue::FloatPair { single, double } => {
                if to == TypeId::F64 {
                    return Ok(double);
                }
                (TypeId::F32, single)
            },
        };
        self.convert(expr, value, from, to, plan)
    }

    fn projected_arm<const N: usize>(
        &mut self,
        id: LocalExprId,
        input: OperandValue,
        types: [TypeId; N],
    ) -> Result<[ValueId; N]> {
        types.try_map(|to| {
            let plan = conversion_to(self.frame.checked.conversions_for(id), input.ty(), to);
            self.project_operand(id, input, to, plan)
        })
    }

    fn arm<const N: usize>(&mut self, id: LocalExprId, types: [TypeId; N]) -> Result<[ValueId; N]> {
        if N == 1 {
            return types.try_map(|ty| self.expr_as(id, Some(ty)));
        }
        let input = self.shared_operand(id, types)?;
        self.projected_arm(id, input, types)
    }

    // Only transparent constructs can carry literal-join evidence. Pass both
    // destinations down to their selected leaf, never re-evaluate the test.
    fn float_pair(&mut self, id: LocalExprId) -> Result<[ValueId; 2]> {
        let types = [TypeId::F32, TypeId::F64];
        match self.frame.ir.expr(id) {
            ExprView::If(node) => self.choice(id, node, types),
            ExprView::Block { body } => {
                self.with_block_tail(id, body, |this, last| this.arm(last, types))
            },
            ExprView::Directive { directive } => {
                self.insertion_expression(directive, |this, root| this.arm(root, types))
            },
            _ => Err(self.unsupported(id, "literal choice without a selected expression")),
        }
    }

    pub(super) fn choice<const N: usize>(
        &mut self,
        id: LocalExprId,
        node: jai_ir::IfExpr,
        types: [TypeId; N],
    ) -> Result<[ValueId; N]> {
        if node.phase == EvalPhase::CompileTime {
            let branch = self
                .frame
                .checked
                .expr_branches
                .last_for(id)
                .copied()
                .flatten()
                .ok_or_else(|| self.unsupported(id, "unselected compile-time ifx"))?;
            return self.arm(branch, types);
        }
        let (condition, retained) = if node.yes.is_some() {
            (self.expr_as(node.condition, Some(TypeId::BOOL))?, None)
        } else {
            let (test, value) = self.implicit_ifx_arm(id, node.condition, &types)?;
            (test, Some(value))
        };
        self.choose_values(
            Predicate {
                value: condition,
                expr: node.condition,
            },
            types,
            |this| match retained {
                Some(input) => this.projected_arm(node.condition, input, types),
                None => this.arm(node.yes.expect("explicit arm"), types),
            },
            |this| match node.no {
                Some(no) => this.arm(no, types),
                None => types.try_map(|ty| this.default_value(ty)),
            },
        )
    }

    // Retain an SSA value, not a place: even the predicate or the right
    // operand of a comparison may mutate the original storage.
    fn implicit_ifx_arm(
        &mut self,
        id: LocalExprId,
        condition: LocalExprId,
        outputs: &[TypeId],
    ) -> Result<(ValueId, OperandValue)> {
        use jai_check::CheckedOperation;
        let uses = |test| std::iter::once(test).chain(outputs.iter().copied());
        match self.frame.checked.operations.last_for(id) {
            Some(CheckedOperation::IfxComparison) => {
                let ExprView::Binary { op, lhs, rhs } = self.frame.ir.expr(condition) else {
                    return Err(self.unsupported(condition, "invalid ifx comparison"));
                };
                let from = self.operand_type(lhs)?;
                let plan = self
                    .frame
                    .checked
                    .conversions_for(lhs)
                    .find(|plan| plan.to != from);
                let target = plan.map_or(from, |p| p.to.default_literal_type());
                let input = self.shared_operand(lhs, uses(target))?;
                let left = self.project_operand(lhs, input, target, plan)?;
                let right = self.expr_as(rhs, None)?;
                let ty = self.work.bridge.ty(TypeId::BOOL)?;
                let test = self.builder.append_compare(
                    self.here()?,
                    ty,
                    left,
                    right,
                    comparison(op).expect("checked comparison"),
                    None,
                )?;
                Ok((test, input))
            },
            Some(&CheckedOperation::IfxPredicate(predicate)) => {
                let call = self
                    .frame
                    .checked
                    .call(predicate)
                    .expect("checked predicate");
                let (results, first) = self.with_pack_scope(|this| {
                    this.emit_ordinary_call(predicate, call, Some(CallOperand::RetainFirst))
                })?;
                let mut test = results[0];
                if predicate != condition {
                    let no = self.constant(ConstId::FALSE, TypeId::BOOL)?;
                    let ty = self.work.bridge.ty(TypeId::BOOL)?;
                    test = self.builder.append_compare(
                        self.here()?,
                        ty,
                        test,
                        no,
                        CompareOp::Equal,
                        None,
                    )?;
                }
                Ok((
                    test,
                    OperandValue::Value(
                        call.args[0].conversion.to,
                        first.expect("predicate argument"),
                    ),
                ))
            },
            _ => {
                let input = self.shared_operand(condition, uses(TypeId::BOOL))?;
                let test = match input {
                    OperandValue::Value(ty, value) => self.truth(condition, value, ty)?,
                    OperandValue::FloatPair { double, .. } => {
                        self.truth(condition, double, TypeId::F64)?
                    },
                    OperandValue::Literal { value, .. } => self.literal_truth(condition, value)?,
                };
                Ok((test, input))
            },
        }
    }

    #[inline(never)]
    pub(super) fn with_block_tail<T>(
        &mut self,
        expr: LocalExprId,
        body: LocalStmtId,
        tail: impl FnOnce(&mut Self, LocalExprId) -> Result<T>,
    ) -> Result<T> {
        let ir = self.frame.ir;
        let StmtView::Block { statements } = ir.stmt(body) else {
            return Err(self.unsupported(expr, "value block has no statement list"));
        };
        let mut statements = ir.list(statements);
        let Some(StmtView::Expr { values }) = statements.next_back().map(|stmt| ir.stmt(stmt))
        else {
            return Err(self.unsupported(expr, "value block has no final expression"));
        };
        let mut values = ir.list(values);
        let Some(last) = values.next().filter(|_| values.len() == 0) else {
            return Err(self.unsupported(expr, "value block must end with one expression"));
        };
        let depth = self.enter_scope();
        for stmt in statements {
            self.statement(stmt)?;
        }
        let value = if self.block.is_some() {
            fallthrough(tail(self, last))?
        } else {
            None
        };
        self.leave_scope(depth)?;
        value.ok_or(Stop::Transferred)
    }

    pub(super) fn choose(
        &mut self,
        condition: Predicate,
        ty: TypeId,
        yes: impl FnOnce(&mut Self) -> Result<ValueId>,
        no: impl FnOnce(&mut Self) -> Result<ValueId>,
    ) -> Result<ValueId> {
        self.choose_values(
            condition,
            [ty],
            |this| yes(this).map(|v| [v]),
            |this| no(this).map(|v| [v]),
        )
        .map(|[result]| result)
    }

    fn choose_values<const N: usize>(
        &mut self,
        condition: Predicate,
        types: [TypeId; N],
        yes: impl FnOnce(&mut Self) -> Result<[ValueId; N]>,
        no: impl FnOnce(&mut Self) -> Result<[ValueId; N]>,
    ) -> Result<[ValueId; N]> {
        if let Some(taken) = self.bool_constant(condition.value) {
            return if taken { yes(self) } else { no(self) };
        }
        let yes_block = self.builder.create_block();
        let no_block = self.builder.create_block();
        let merge = self.builder.create_block();
        let mut result = types.try_map(|ty| -> Result<_> {
            let ty = self.work.bridge.ty(ty)?;
            Ok(self
                .builder
                .add_block_parameter(merge, ty, ValueClass::Runtime)?)
        })?;
        self.branch_on(condition, yes_block, no_block)?;
        self.block = Some(yes_block);
        let yes = fallthrough(yes(self))?;
        if let Some(values) = yes {
            self.branch(merge, values.into())?;
        }
        self.block = Some(no_block);
        let no = fallthrough(no(self))?;
        if let Some(values) = no {
            self.branch(merge, values.into())?;
        }
        self.resume_value(merge)?;
        // In `f() && #compile_time` the call still runs, but in native
        // code both paths yield false. Keep effects and fold only the result.
        if let [value] = &mut result[..]
            && let Some(taken) = yes.and_then(|v| self.bool_constant(v[0]))
            && no.and_then(|v| self.bool_constant(v[0])) == Some(taken)
        {
            *value = self.raw_constant(TypeId::BOOL, ConstantValue::Bool(taken))?;
        }
        Ok(result)
    }
}
