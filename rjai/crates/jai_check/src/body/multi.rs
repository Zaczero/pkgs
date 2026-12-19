//! Match grouped declarations, assignments, and forwarded returns to their ordinal destinations.

use jai_ir::{DeclTarget, Declaration, List, LocalDeclId, Name};

use super::*;

/// One initializer use. Only the multi-result form needs a projection;
/// keep its arity and ordinal tied to the declaration that selected it.
#[derive(Clone, Copy)]
pub(crate) struct BindingInput {
    expr: LocalExprId,
    projection: Option<RunProjection>,
}

#[derive(Clone, Copy)]
struct RunProjection {
    directive: jai_ir::LocalDirectiveId,
    target: usize,
    count: usize,
}

fn run_directive(fragment: &Fragment, expr: LocalExprId) -> Option<jai_ir::LocalDirectiveId> {
    let ExprView::Directive { directive } = fragment.expr(expr) else {
        return None;
    };
    (fragment.directive(directive).kind == jai_ir::DirectiveKind::Run).then_some(directive)
}

impl BindingInput {
    pub(crate) fn select(
        fragment: &Fragment,
        decl: &Declaration,
        target: usize,
        span: TextRange,
    ) -> Checked<Option<Self>> {
        let Initializer::Values(list) = decl.initializer else {
            return Ok(None);
        };
        Self::operand(fragment, list, target, decl.targets.len())
            .map(Some)
            .ok_or_else(|| invalid(span, "parallel declaration must have one value per target"))
    }

    /// Dependency discovery needs the same operand as semantic checking,
    /// but must not diagnose an undemanded declaration or evaluate a run.
    pub(super) fn operand(
        fragment: &Fragment,
        list: List<LocalExprId>,
        target: usize,
        count: usize,
    ) -> Option<Self> {
        let mut values = fragment.list(list);
        debug_assert!(target < count);
        if values.len() == count {
            return Some(Self {
                expr: values.nth(target)?,
                projection: None,
            });
        }
        if values.len() != 1 {
            return None;
        }
        let expr = values.next()?;
        let projection = run_directive(fragment, expr).map(|directive| RunProjection {
            directive,
            target,
            count,
        });
        Some(Self { expr, projection })
    }

    pub(crate) fn expr(self) -> LocalExprId {
        self.expr
    }

    pub(crate) fn check(
        self,
        check: &mut BodyChecker<'_, '_>,
        kind: DeclarationKind,
        ty: Option<TypeId>,
        progress: Option<&mut FieldInitializer>,
    ) -> Checked<Val> {
        if self.projection.is_some() {
            self.value(check, ty.map_or(ExpectedType::None, ExpectedType::Concrete))
        } else if let Some(progress) = progress {
            check.field_initializer(self.expr, kind, ty, progress)
        } else {
            check.declaration_initializer(self.expr, kind, ty)
        }
    }

    pub(crate) fn enum_value(self, check: &mut BodyChecker<'_, '_>, repr: TypeId) -> Checked<Val> {
        if self.projection.is_some() {
            self.value(check, ExpectedType::EnumBacking(repr))
        } else {
            check.enum_initializer(self.expr, repr)
        }
    }

    pub(crate) fn value(
        self,
        check: &mut BodyChecker<'_, '_>,
        expected: ExpectedType,
    ) -> Checked<Val> {
        let Some(run) = self.projection else {
            return check.check_expected(self.expr, expected);
        };
        let span = check.fragment.expr_span(self.expr);
        let site = check.run_site(run.directive, span, ResultUse::group(run.count))?;
        let result = check.run_prefix(site, run.count, span)?[run.target];
        let value = check.projected_result(site, &mut None, self.expr, run.target, result)?;
        let value = check.finish_operand(self.expr, Operand::Value(expected), value, span)?;
        check.coerce(self.expr, value, expected)
    }

    /// Reflect closed result types without executing the initializer.
    pub(super) fn template_type(
        self,
        check: &mut BodyChecker<'_, '_>,
        span: TextRange,
    ) -> Checked<TypeId> {
        let Some(run) = self.projection else {
            return check.inferred_default_type(self.expr);
        };
        check.require_closed(self.expr)?;
        let site = check.run_site(run.directive, span, ResultUse::group(run.count))?;
        let signature = check.probe_run(site, span)?.signature;
        let types = &check.pool().proc_sig(signature).returns;
        Ok(BodyChecker::result_prefix(types, run.count, span)?[run.target])
    }
}

fn missing_result(
    pool: &InternPool,
    signature: ProcSigId,
    usage: ResultUse,
) -> Option<(String, jai_core::DiagNote)> {
    let ResultUse::Prefix(count) = usage else {
        return None;
    };
    let producer = pool.proc_sig(signature);
    if count == 0 && producer.flags.contains(jai_intern::ProcFlags::MUST) {
        return Some((
            "call result is marked #must".into(),
            jai_core::DiagNote::help("use its result or explicitly #discard the call"),
        ));
    }
    let required = producer.required_results;
    (required > count as usize).then(|| {
        (
            format!("result {required} is marked `#must`"),
            jai_core::DiagNote::help(format!(
                "bind at least {required} results, using `_` for unwanted values"
            )),
        )
    })
}

impl CheckedRun {
    /// Apply this at the authored consumer, not signature admission. An
    /// immediate inspection does not bind or discard any results.
    pub fn unused_result(
        self,
        pool: &InternPool,
        usage: ResultUse,
    ) -> Option<(String, jai_core::DiagNote)> {
        let RunSource::Call(signature, _) = self.source else {
            return None;
        };
        missing_result(pool, signature, usage)
    }
}

/// The authored operand and the destination it supplies. A scalar broadcast
/// has an assignment target ordinal, but does not have a result ordinal.
#[derive(Clone, Copy)]
struct MultiOperand {
    expr: LocalExprId,
    use_kind: MultiOperandUse,
}

#[derive(Clone, Copy)]
enum MultiOperandUse {
    Assignment(usize),
    AssignmentResult(usize),
    ForwardedResult(usize),
}

impl MultiOperand {
    fn assignment(expr: LocalExprId, index: usize) -> Self {
        Self {
            expr,
            use_kind: MultiOperandUse::Assignment(index + 1),
        }
    }

    fn grouped(expr: LocalExprId, index: usize, source: Option<&MultiSource>) -> Self {
        // Type-only #run projects result types without retaining a lowering source.
        if matches!(source, Some(MultiSource::Broadcast(_))) {
            return Self::assignment(expr, index);
        }
        Self {
            expr,
            use_kind: MultiOperandUse::AssignmentResult(index + 1),
        }
    }
}

// A binding is not in scope until every destination has been checked.
enum PendingOutput {
    Ready(MultiOutput),
    Bind {
        info: LocalInfo,
        depth: u8,
        conversion: ConversionPlan,
        local: LocalValue,
    },
}

impl<'a> BodyChecker<'a, '_> {
    pub(super) fn forward_multi_return(
        &mut self,
        id: LocalStmtId,
        call: LocalExprId,
        expected: &[TypeId],
        span: TextRange,
    ) -> Checked<bool> {
        // A zero-result call is an effect, not a call with a first
        // result of type void. Keep #must checks on all value results.
        if expected.is_empty() {
            let value = self.operand(call, Operand::Optional(ResultUse::Prefix(0)))?;
            if value.category != ValueCategory::Effect {
                return Ok(false);
            }
            self.draft.rows.multi_returns.push((id, CheckedMultiReturn {
                call,
                conversions: Box::new([]),
            }));
            return Ok(true);
        }
        let (value, results) = self.grouped_input(call, ExpectedType::None, span)?;
        let Some(returns) = results else {
            self.coerce(call, value, ExpectedType::Concrete(expected[0]))?;
            return Ok(false);
        };
        if returns.len() != expected.len() {
            return Err(invalid(
                self.fragment.expr_span(call),
                format!(
                    "forwarded call returns {} results, but this procedure declares {}",
                    returns.len(),
                    expected.len(),
                ),
            ));
        }
        let conversions = returns
            .iter()
            .zip(expected)
            .enumerate()
            .map(|(index, (&from, &to))| {
                self.value_conversion(
                    Val::new(from),
                    to,
                    MultiOperand {
                        expr: call,
                        use_kind: MultiOperandUse::ForwardedResult(index + 1),
                    },
                    span,
                )
            })
            .collect::<Checked<_>>()?;
        self.draft
            .rows
            .multi_returns
            .push((id, CheckedMultiReturn { call, conversions }));
        Ok(true)
    }

    fn projected_result(
        &self,
        site: RunRead,
        checked: &mut Option<CheckedRun>,
        expr: LocalExprId,
        index: usize,
        result: crate::RunResult,
    ) -> Checked<Val> {
        let mut value = Val::constant(result.ty, result.value);
        match self.pool().type_view(result.ty) {
            TypeView::Procedure(_) => {
                let span = self.fragment.expr_span(expr);
                let run = match *checked {
                    Some(run) => run,
                    None => *checked.insert(self.checked_run(site, span)?),
                };
                return self.project_run(run, index, value, span);
            },
            TypeView::String | TypeView::FixedArray { .. } => {
                value.category =
                    ValueCategory::BorrowedConstant(jai_intern::consts::ViewOwner::Projection {
                        scope: self.scope.to_u32(),
                        fragment: self.fragment_id.to_u32(),
                        expression: expr.to_u32(),
                        result: u32::try_from(index).expect("result index overflow"),
                    });
            },
            _ => {},
        }
        Ok(value)
    }

    fn run_prefix(
        &mut self,
        site: RunRead,
        count: usize,
        span: TextRange,
    ) -> Checked<&'a [crate::RunResult]> {
        let results = self.run_results(site, span)?;
        Self::result_prefix(results, count, span)
    }

    pub(super) fn result_prefix<T>(results: &[T], count: usize, span: TextRange) -> Checked<&[T]> {
        results.get(..count).ok_or_else(|| {
            invalid(
                span,
                format!(
                    "more assignment targets than #run results: {count} targets, {} results",
                    results.len(),
                ),
            )
        })
    }

    pub(super) fn multi_declaration(
        &mut self,
        id: LocalDeclId,
        decl: &Declaration,
        items: &[LocalExprId],
        span: TextRange,
    ) -> Checked<()> {
        // Resolve annotations before checking the shared scalar, without
        // publishing any bindings. A discard contributes no context; an
        // inferred binding or existing place prevents a common annotation.
        let mut annotations = SmallVec::<[Option<TypeAnnotation>; 4]>::new();
        for &target in &decl.targets {
            annotations.push(match target {
                DeclTarget::Bind { name, ty: Some(ty) } if !discard(name) => {
                    Some(self.annotation(ty)?)
                },
                _ => None,
            });
        }
        let grouped = if let [expr] = *items {
            let mut types = decl
                .targets
                .iter()
                .zip(&annotations)
                .filter_map(|(&target, a)| {
                    if matches!(target, DeclTarget::Bind { name, .. } if discard(name)) {
                        return None;
                    }
                    Some(a.map(|a| a.ty))
                });
            let expected = match types.next() {
                Some(Some(ty)) if types.all(|other| other == Some(ty)) => {
                    ExpectedType::Concrete(ty)
                },
                _ => ExpectedType::None,
            };
            let (source, mut values) =
                self.multi_input(expr, decl.targets.len(), expected, span)?;
            // Only a broadcast to exclusively inferred bindings shares a
            // signed word interpretation. An existing place has its own type.
            if decl.kind == DeclarationKind::Inferred
                && matches!(source, Some(MultiSource::Broadcast(_)))
                && decl
                    .targets
                    .iter()
                    .all(|t| matches!(t, DeclTarget::Bind { ty: None, .. }))
                && self.signed_mask(expr, &mut values[0], TypeId::S64)?
            {
                let word = values[0];
                values.fill(word);
            }
            Some((source, values))
        } else if items.len() == decl.targets.len() {
            None
        } else {
            return Err(parallel_arity_error(span, decl.targets.len(), items.len()));
        };
        let mutable = decl.kind != DeclarationKind::Constant;
        let mut pending = SmallVec::<[PendingOutput; 4]>::new();
        for (index, &target) in decl.targets.iter().enumerate() {
            pending.push(match target {
                DeclTarget::Bind { name, .. } if discard(name) => {
                    if grouped.is_none() {
                        self.expr(items[index], ExpectedType::None)?;
                    }
                    PendingOutput::Ready(MultiOutput::Discard)
                },
                DeclTarget::Bind { name, .. } => {
                    let annotation = annotations[index];
                    let expected = annotation.map(|a| a.ty);
                    let value = match &grouped {
                        Some((source, values)) => {
                            let mut value = values[index];
                            if let Some(MultiSource::Broadcast(expr)) = source {
                                if mutable && expected.is_none() {
                                    self.check_inferred_storage(*expr, value)?;
                                } else if !mutable
                                    && let Some(to) = expected
                                    && let Some(word) = self.signed_mask_value(*expr, value, to)?
                                {
                                    // A sibling constant may give the same mask a different width.
                                    value = Val::constant(to, word);
                                }
                            }
                            value
                        },
                        None if decl.kind == DeclarationKind::Inferred => {
                            self.declaration_initializer(items[index], decl.kind, expected)?
                        },
                        None => self.expr(
                            items[index],
                            expected.map_or(ExpectedType::None, ExpectedType::Concrete),
                        )?,
                    };
                    let from = value.ty;
                    let ty = expected.unwrap_or_else(|| from.default_literal_type());
                    let input = match &grouped {
                        Some((source, _)) => {
                            MultiOperand::grouped(items[0], index, source.as_ref())
                        },
                        None => MultiOperand::assignment(items[index], index),
                    };
                    let mut conversion = self.value_conversion(value, ty, input, span)?;
                    self.select_literal_view(input.expr, value, &mut conversion);
                    if grouped.is_none() && ty != from {
                        self.draft
                            .rows
                            .conversions
                            .push((items[index], conversion.clone()));
                    }
                    PendingOutput::Bind {
                        info: LocalInfo {
                            name: name.symbol,
                            ty,
                            mutable,
                            hidden_at: None,
                            parameter: None,
                            initializer: match &grouped {
                                Some((Some(MultiSource::Broadcast(expr)), _)) if !mutable => {
                                    Some(*expr)
                                },
                                _ => None,
                            },
                        },
                        depth: name.backticks,
                        local: if mutable {
                            LocalValue::Runtime(self.storage_interface(ty, annotation, Some(value)))
                        } else if let crate::rules::conversions::Conversion::StaticLiteral(id) =
                            conversion.kind
                            && value.known().is_some()
                        {
                            LocalValue::Constant(id, None)
                        } else if from == ty {
                            LocalValue::from_initializer(
                                Some(value),
                                annotation.and_then(|a| a.value_interface(self.pool())),
                                span,
                            )?
                        } else {
                            let mask_bits = value.mask_bits();
                            let value = value.known().ok_or_else(|| {
                                invalid(span, "local constant needs a constant initializer")
                            })?;
                            LocalValue::Constant(
                                const_eval::convert_numeric(self.pool(), value, ty).map_err(
                                    |error| invalid(span, format!("constant conversion: {error}")),
                                )?,
                                mask_bits,
                            )
                        },
                        conversion,
                    }
                },
                DeclTarget::AssignPlace(expr) if mutable => PendingOutput::Ready(match &grouped {
                    Some((source, values)) => {
                        let input = MultiOperand::grouped(items[0], index, source.as_ref());
                        self.multi_place(expr, input, values[index], span)?
                    },
                    None => self.parallel_place(expr, items[index], index, None, span)?,
                }),
                _ => return Err(invalid(span, "invalid multi-result declaration target")),
            });
        }
        let mut outputs = Vec::with_capacity(pending.len());
        for (index, target) in pending.into_iter().enumerate() {
            outputs.push(match target {
                PendingOutput::Ready(output) => output,
                PendingOutput::Bind {
                    info,
                    depth,
                    conversion,
                    local,
                } => {
                    let origin = SlotOrigin::declaration(self.fragment_id, id, index);
                    let slot = self.bind_local(origin, info, local, depth, span)?;
                    if mutable {
                        MultiOutput::Store {
                            target: MultiTarget::Local(slot),
                            conversion,
                        }
                    } else {
                        MultiOutput::Discard
                    }
                },
            });
        }
        if mutable {
            let source = match grouped {
                Some((Some(source), _)) => source,
                Some((None, _)) => return Ok(()), // Type-only; the locals, not a store, are needed.
                None => MultiSource::Values(items.into()),
            };
            self.draft
                .rows
                .multi_declarations
                .push((id, CheckedMultiAssignment {
                    source,
                    outputs: outputs.into_boxed_slice(),
                }));
        } else {
            self.draft.rows.declarations.push((id, Box::new([])));
        }
        Ok(())
    }

    pub(super) fn multi_assignment(
        &mut self,
        id: LocalExprId,
        places: List<LocalExprId>,
        call: LocalExprId,
        compound: Option<Operator>,
        span: TextRange,
    ) -> Checked<Val> {
        let places = self.fragment.list(places);
        let (source, outputs) = if let ExprView::Tuple { values } = self.fragment.expr(call) {
            let values: Vec<_> = self.fragment.list(values).collect();
            if places.len() != values.len() {
                return Err(parallel_arity_error(span, places.len(), values.len()));
            }
            let outputs = places
                .zip(values.iter().copied())
                .enumerate()
                .map(|(index, (place, value))| {
                    self.parallel_place(place, value, index, compound, span)
                })
                .collect::<Checked<Vec<_>>>()?;
            (
                Some(MultiSource::Values(values.into_boxed_slice())),
                outputs,
            )
        } else {
            let (source, values) =
                self.multi_input(call, places.len(), ExpectedType::None, span)?;
            let outputs = places
                .zip(values)
                .enumerate()
                .map(|(index, (place, value))| {
                    let input = MultiOperand::grouped(call, index, source.as_ref());
                    match compound {
                        Some(op) => match self.multi_place_type(place)? {
                            Some(ty) => self.compound_place(place, ty, input, value, op, span),
                            None => Ok(MultiOutput::Discard),
                        },
                        None => self.multi_place(place, input, value, span),
                    }
                })
                .collect::<Checked<Vec<_>>>()?;
            (source, outputs)
        };
        if let Some(source) = source {
            self.draft
                .rows
                .multi_assignments
                .push((id, CheckedMultiAssignment {
                    source,
                    outputs: outputs.into_boxed_slice(),
                }));
        }
        Ok(Val::effect())
    }

    /// A skipped value still has an authored consumer, but no execution.
    pub(super) fn check_run_use(
        &self,
        run: CheckedRun,
        usage: ResultUse,
        span: TextRange,
    ) -> Checked<()> {
        // An explicit #run is an independent producer even inside a query.
        // `type_of(#run f())` inspects it, but in `type_of((#run f()) + 1)`
        // the addition takes one result. Skipping execution cannot change that.
        if matches!(
            self.demand,
            ExpressionDemand::Value | ExpressionDemand::TypeQuery
        ) && let Some((message, help)) = run.unused_result(self.pool(), usage)
        {
            return Err(invalid(span, message).with_note(help));
        }
        Ok(())
    }

    pub(super) fn check_result_use(
        &self,
        signature: ProcSigId,
        usage: ResultUse,
        span: TextRange,
    ) -> Checked<()> {
        if self.demand == ExpressionDemand::Value
            && let Some((message, help)) = missing_result(self.pool(), signature, usage)
        {
            return Err(invalid(span, message).with_note(help));
        }
        Ok(())
    }

    fn multi_input(
        &mut self,
        expr: LocalExprId,
        count: usize,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<(Option<MultiSource>, SmallVec<[Val; 4]>)> {
        if let Some(directive) = run_directive(self.fragment, expr) {
            let usage = ResultUse::group(count);
            let site = self.run_site(directive, span, usage)?;
            if self.run_type_only() {
                let run = self.probe_run(site, span)?;
                self.check_run_use(run, usage, span)?;
                let types = &self.pool().proc_sig(run.signature).returns;
                let values = Self::result_prefix(types, count, span)?
                    .iter()
                    .enumerate()
                    .map(|(index, &ty)| {
                        let value = self.run_value(site, index, ty);
                        self.project_run(run, index, value, span)
                    })
                    .collect::<Checked<_>>()?;
                return Ok((None, values));
            }
            let results = self.run_prefix(site, count, span)?;
            let mut checked = None;
            return Ok((
                Some(MultiSource::Comptime {
                    expr,
                    results: results.into(),
                }),
                results
                    .iter()
                    .enumerate()
                    .map(|(index, &result)| {
                        self.projected_result(site, &mut checked, expr, index, result)
                    })
                    .collect::<Checked<_>>()?,
            ));
        }
        let (value, results) = self.grouped_input(expr, expected, span)?;
        if let Some(returns) = results {
            let ValueCategory::CallResults(signature, source) = value.category else {
                unreachable!("only a call supplies multiple results")
            };
            self.check_result_use(
                signature,
                ResultUse::group(count),
                self.fragment.expr_span(expr),
            )?;
            if returns.len() < count {
                return Err(invalid(
                    self.fragment.expr_span(expr),
                    format!(
                        "more assignment targets than call results: {count} targets, {} results",
                        returns.len(),
                    ),
                ));
            }
            return Ok((
                Some(MultiSource::Call(expr)),
                returns
                    .iter()
                    .take(count)
                    .enumerate()
                    .map(|(index, &ty)| self.call_result(source, index, ty, span))
                    .collect::<Checked<_>>()?,
            ));
        }
        Ok((
            Some(MultiSource::Broadcast(expr)),
            smallvec::smallvec![value; count],
        ))
    }

    fn grouped_input(
        &mut self,
        expr: LocalExprId,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<(Val, Option<&'a [TypeId]>)> {
        let value = self.operand(expr, Operand::MultiInput(expected))?;
        let ValueCategory::CallResults(signature, source) = value.category else {
            if matches!(self.fragment.expr(expr), ExprView::Call { .. }) {
                return Err(invalid(span, "multiple targets require a procedure call"));
            }
            return Ok((value, None));
        };
        let returns = self.pool().proc_sig(signature).returns.as_slice();
        if returns.len() > 1 {
            Ok((value, Some(returns)))
        } else {
            Ok((self.call_result(source, 0, value.ty, span)?, None))
        }
    }

    fn multi_place_type(&mut self, expr: LocalExprId) -> Checked<Option<TypeId>> {
        if let ExprView::Ident { symbol, backticks } = self.fragment.expr(expr)
            && discard(Name { symbol, backticks })
        {
            return Ok(None);
        }
        let val = self.operand(expr, Operand::Place)?;
        if !val.is_writable() {
            return Err(self.assignment_error(expr, val.category));
        }
        Ok(Some(val.ty))
    }

    fn parallel_place(
        &mut self,
        expr: LocalExprId,
        rhs: LocalExprId,
        index: usize,
        compound: Option<Operator>,
        span: TextRange,
    ) -> Checked<MultiOutput> {
        let Some(ty) = self.multi_place_type(expr)? else {
            self.expr(rhs, ExpectedType::None)?;
            return Ok(MultiOutput::Discard);
        };
        if let Some(op) = compound {
            let hint = if super::expr::has_independent_count(op) {
                ExpectedType::OperandHint(ty)
            } else {
                ExpectedType::Concrete(ty)
            };
            let value = self.expr(rhs, hint)?;
            let input = MultiOperand::assignment(rhs, index);
            return self.compound_place(expr, ty, input, value, op, span);
        }
        self.check_expected(rhs, ExpectedType::Concrete(ty))?;
        Ok(MultiOutput::Store {
            target: MultiTarget::Place(expr),
            conversion: ConversionPlan::identity(ty),
        })
    }

    fn multi_place(
        &mut self,
        expr: LocalExprId,
        input: MultiOperand,
        value: Val,
        span: TextRange,
    ) -> Checked<MultiOutput> {
        let Some(ty) = self.multi_place_type(expr)? else {
            return Ok(MultiOutput::Discard);
        };
        let mut conversion = self.value_conversion(value, ty, input, span)?;
        self.select_literal_view(input.expr, value, &mut conversion);
        Ok(MultiOutput::Store {
            target: MultiTarget::Place(expr),
            conversion,
        })
    }

    fn compound_place(
        &mut self,
        place: LocalExprId,
        ty: TypeId,
        input: MultiOperand,
        value: Val,
        op: Operator,
        span: TextRange,
    ) -> Checked<MultiOutput> {
        if matches!(op, Operator::LogicalAnd | Operator::LogicalOr) {
            return Err(invalid(
                span,
                "logical compound operators are not supported in grouped assignments",
            ));
        }
        if !(ty.is_integer()
            || ty.is_float() && super::expr::arithmetic(op)
            || ty == TypeId::BOOL && op.is_mask())
        {
            return Err(invalid(
                span,
                "compound group assignment requires numeric destinations or a bitwise boolean update",
            ));
        }
        let selected = self.compound_operand(op, ty, input.expr, value)?;
        let rhs = match selected {
            Some(operand) => operand,
            None => {
                let conversion = self.value_conversion(value, ty, input, span)?;
                let value = match conversion.kind {
                    crate::rules::conversions::Conversion::ByteLiteral(byte) => {
                        Val::constant(ty, self.pool().intern_byte(byte))
                    },
                    _ => value,
                };
                self.compound_divisor(op, ty, input.expr, value)?;
                CompoundOperand::Convert(conversion)
            },
        };
        Ok(MultiOutput::Compound { place, ty, op, rhs })
    }

    fn value_conversion(
        &mut self,
        value: Val,
        to: TypeId,
        input: MultiOperand,
        span: TextRange,
    ) -> Checked<ConversionPlan> {
        self.plan(value, to, ConversionMode::Implicit, span)?
            .ok_or_else(|| {
                let at = self.fragment.expr_span(input.expr);
                let dest = self.pool().display_type(to);
                let context = match input.use_kind {
                    MultiOperandUse::Assignment(position) => {
                        format!("assignment target {position}")
                    },
                    MultiOperandUse::AssignmentResult(position) => {
                        format!("result {position} for assignment")
                    },
                    MultiOperandUse::ForwardedResult(position) => {
                        format!("forwarded result {position}")
                    },
                };
                let cause = if value.choice_storage().is_some() {
                    format!("not all ifx arms convert to `{dest}`")
                } else {
                    self.range_failure(value, to).unwrap_or_else(|| {
                        format!(
                            "cannot convert {} to `{dest}`",
                            self.describe_operand(value)
                        )
                    })
                };
                invalid(at, format!("{context}: {cause}"))
            })
    }
}

fn parallel_arity_error(span: TextRange, targets: usize, values: usize) -> CheckError {
    invalid(
        span,
        format!(
            "parallel assignment must have one value per target: {targets} targets, {values} values"
        ),
    )
}

fn discard(name: Name) -> bool {
    name.backticks == 0 && name.symbol.as_str() == "_"
}
