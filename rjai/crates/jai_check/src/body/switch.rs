//! Runtime and compile-time switch validation. Only a runtime switch owned by
//! a durable block cursor may commit a prefix; all other uses are atomic.

use super::*;

pub(super) struct ParkedSwitch {
    entry: DraftMark,
    progress: SwitchProgress,
}

struct SwitchProgress {
    plan: CheckedSwitch,
    val: Val,
    ty: TypeId,
    statements: jai_ir::List<LocalStmtId>,
    mode: SwitchMode,
    cursor: usize,
    cases: FxHashMap<ConstId, TextRange>,
    default: Option<TextRange>,
}

#[derive(Clone, Copy)]
enum SwitchMode {
    Static(ConstId),
    Runtime { lexical: usize },
    // Runtime arms completed and the shared scope has been popped. Only the
    // enum shape for #complete can still block this switch.
    Exhaustiveness,
}

impl BodyChecker<'_, '_> {
    pub(crate) fn static_cases(
        &mut self,
        node: jai_ir::IfStmt,
        span: TextRange,
    ) -> Checked<StaticCases> {
        debug_assert_eq!(node.phase, EvalPhase::CompileTime);
        let mut progress = self.start_switch(node, span)?;
        self.switch_arms::<false>(&mut progress, node, span)
    }

    pub(super) fn switch(
        &mut self,
        id: LocalStmtId,
        node: jai_ir::IfStmt,
        span: TextRange,
    ) -> Checked<()> {
        let entry = self.draft.rows.checkpoint();
        let mut progress = self.start_switch(node, span)?;
        let selected = self.switch_arms::<false>(&mut progress, node, span)?;
        let control = if node.phase == EvalPhase::CompileTime {
            let ir = self.fragment;
            self.transparent_block(|| selected.statements(ir, progress.plan.body))?;
            CheckedControl::StaticCases(selected)
        } else {
            self.checked_switch(progress.plan, &entry)
        };
        self.draft.rows.controls.push((id, control));
        Ok(())
    }

    // A break can bypass a return even inside its operand. Check only
    // committed transfer rows, including a parked switch's earlier arms,
    // not every statement in every nested expansion or losing trial.
    fn checked_switch(&self, mut plan: CheckedSwitch, entry: &RowMark) -> CheckedControl {
        let target = PendingTransfer::SwitchExit {
            frame: self.frames.len(),
            body: plan.body,
        };
        plan.may_break = self.draft.rows.any_since(entry, |rows, mark| {
            rows.pending_transfers[mark.pending_transfers..].contains(&((), target))
        });
        CheckedControl::Switch(plan)
    }

    /// A wait keeps only completed arms. A forward read must instead put the
    /// enclosing block back at switch entry before it checks the initializer.
    pub(super) fn block_switch(&mut self, id: LocalStmtId, node: jai_ir::IfStmt) -> Checked<()> {
        let span = self.statement_span(id)?;
        // Keep a ready switch on the stack. A wait allocates its continuation
        // once; subsequent attempts borrow the same storage.
        let mut saved = self.draft.parked_switch.take();
        let mut fresh = None;
        let state = match saved.as_deref_mut() {
            Some(parked) => parked,
            None => {
                let entry = self.draft.checkpoint();
                match self.start_switch(node, span) {
                    Ok(progress) => fresh.insert(ParkedSwitch { entry, progress }),
                    Err(error) => {
                        self.draft.rollback(entry);
                        return Err(error);
                    },
                }
            },
        };
        match self.switch_arms::<true>(&mut state.progress, node, span) {
            Ok(_) => {
                let control = self.checked_switch(state.progress.plan, &state.entry.rows);
                self.draft.rows.controls.push((id, control));
                Ok(())
            },
            // A detached child may be asking the enclosing block for a local
            // constant. Its resolver must not see an extra lexical scope.
            Err(error @ CheckError::Wait(..))
                if self.draft.local_admission.is_some()
                    || self.requested_constants().next().is_none() =>
            {
                self.draft.parked_switch = saved.or_else(|| fresh.map(Box::new));
                Err(error)
            },
            Err(error) => {
                let entry = match saved {
                    Some(parked) => parked.entry,
                    None => fresh.expect("new switch").entry,
                };
                self.draft.rollback(entry);
                Err(error)
            },
        }
    }

    fn start_switch(&mut self, node: jai_ir::IfStmt, span: TextRange) -> Checked<SwitchProgress> {
        let selector = node
            .condition
            .ok_or_else(|| invalid(span, "missing switch selector"))?;
        let runtime = node.phase == EvalPhase::Runtime;
        let val = if runtime {
            self.expr(selector, ExpectedType::None)?
        } else {
            self.check_static(selector, ExpectedType::None)?
        };
        let selected_value = if runtime {
            None
        } else {
            Some(val.known().ok_or_else(|| {
                invalid(
                    self.fragment.expr_span(selector),
                    "expected a compile-time switch selector",
                )
            })?)
        };
        let ty = val.operand_type(self.pool());
        let builtin_equality = self.builtin_case_equality(ty, self.fragment.expr_span(selector))?;
        let body = node
            .yes
            .ok_or_else(|| invalid(span, "missing switch body"))?;
        let StmtView::Block { statements } = self.fragment.stmt(body) else {
            return Err(invalid(span, "switch requires a block"));
        };

        Ok(SwitchProgress {
            plan: CheckedSwitch {
                selector,
                body,
                builtin_equality,
                may_break: false,
            },
            val,
            ty,
            statements,
            mode: match selected_value {
                Some(value) => SwitchMode::Static(value),
                None => SwitchMode::Runtime {
                    lexical: self.draft.enter_scope(body),
                },
            },
            cursor: 0,
            cases: FxHashMap::default(),
            default: None,
        })
    }

    fn switch_arms<const PARK: bool>(
        &mut self,
        progress: &mut SwitchProgress,
        node: jai_ir::IfStmt,
        span: TextRange,
    ) -> Checked<StaticCases> {
        let CheckedSwitch {
            selector,
            builtin_equality,
            ..
        } = progress.plan;
        let (ty, val) = (progress.ty, progress.val);
        let cases = &mut progress.cases;
        let default = &mut progress.default;
        let runtime = matches!(progress.mode, SwitchMode::Runtime { .. });
        let mut matched: Option<StaticCases> = None;
        let mut fallback: Option<StaticCases> = None;
        let mut ordinal = 0;
        let mut through = false;
        let mut arm = false;
        let enclosing = self.control.switch;
        if runtime {
            self.control.switch = Some(progress.plan.body);
        }
        // Case labels and the colon form's inline body belong to the same
        // transaction as the statements up to the next case. Never look ahead
        // for dependencies: later effects must wait for the current arm.
        let mut undo = SmallVec::<[ConstId; 2]>::new();
        let mut checkpoint = None;
        let statements = self
            .fragment
            .list(progress.statements)
            .enumerate()
            .skip(progress.cursor);
        let result = (|| {
            for (offset, stmt) in statements {
                match self.fragment.stmt(stmt) {
                    StmtView::Case { values, body } => {
                        if let SwitchMode::Runtime { lexical } = progress.mode {
                            self.draft.leave_scope(lexical + 1);
                            if PARK {
                                undo.clear();
                                checkpoint = Some((self.draft.checkpoint(), *default));
                                progress.cursor = offset;
                            }
                        }
                        let current = StaticCases {
                            first: ordinal,
                            end: ordinal + 1,
                        };
                        if through {
                            for path in [&mut matched, &mut fallback].into_iter().flatten() {
                                if path.end == ordinal {
                                    path.end += 1;
                                }
                            }
                            through = false;
                        }
                        ordinal += 1;
                        arm = true;
                        let values = self.fragment.list(values);
                        if values.len() == 0 {
                            let label = self.fragment.stmt_span(stmt);
                            fallback = Some(current);
                            if let Some(previous) = default.replace(label) {
                                return Err(self.duplicate_case(
                                    label,
                                    previous,
                                    "duplicate default case",
                                ));
                            }
                        }
                        for value in values {
                            let expected = if ty == TypeId::U8 {
                                ExpectedType::ByteCase
                            } else {
                                ExpectedType::Concrete(ty)
                            };
                            let tag = if runtime {
                                self.static_operand(|this| this.check_expected(value, expected))?
                            } else {
                                self.check_static(value, expected)?
                            };
                            let label = self.fragment.expr_span(value);
                            let constant = tag
                                .known()
                                .ok_or_else(|| invalid(label, "case value is not constant"))?;
                            if let SwitchMode::Static(selected) = progress.mode {
                                if !builtin_equality {
                                    return Err(invalid(
                                        label,
                                        "compile-time case requires constant equality",
                                    ));
                                }
                                let equals = const_eval::binary(
                                    self.pool(),
                                    Operator::Equal,
                                    selected,
                                    constant,
                                    ty,
                                )
                                .map_err(|_| invalid(label, "case comparison is not constant"))?;
                                if equals == ConstId::TRUE {
                                    matched.get_or_insert(current);
                                }
                            } else if !builtin_equality {
                                let operands = [(selector, val), (value, tag)];
                                if !self.has_aggregate_operators(ty)
                                    || self
                                        .overloaded_operator(
                                            value,
                                            operands,
                                            Operator::Equal,
                                            label,
                                            None,
                                        )?
                                        .is_none()
                                {
                                    return Err(invalid(
                                        label,
                                        "case comparison requires a matching `operator ==`",
                                    ));
                                }
                            }
                            if let Some(key) = switch_case_key(self.pool(), constant) {
                                if let Some(previous) = cases.insert(key, label) {
                                    return Err(self.duplicate_case(
                                        label,
                                        previous,
                                        "duplicate switch case value",
                                    ));
                                }
                                if PARK {
                                    undo.push(key);
                                }
                            }
                        }
                        if runtime && let Some(body) = body {
                            self.nested_statement(body)?;
                        }
                    },
                    StmtView::Directive { directive }
                        if arm
                            && self.fragment.directive(directive).kind
                                == jai_ir::DirectiveKind::Through =>
                    {
                        through = true;
                    },
                    _ if arm => {
                        if runtime {
                            self.nested_statement(stmt)?;
                        }
                    },
                    StmtView::Empty => {},
                    _ => {
                        return Err(invalid(
                            self.fragment.stmt_span(stmt),
                            "expected case before switch statements",
                        ));
                    },
                }
            }
            Ok(())
        })();

        if let SwitchMode::Runtime { lexical } = progress.mode {
            self.control.switch = enclosing;
            if matches!(result, Err(CheckError::Wait(..)))
                && let Some((mark, previous)) = checkpoint
            {
                self.draft.rollback(mark);
                *default = previous;
                for key in undo {
                    cases.remove(&key);
                }
                // Keep the switch scope marker. Popping it between cases would
                // prematurely hide pending exports from the shared scope.
            } else {
                // Exhaustiveness may itself wait for an enum shape.
                self.draft.leave_scope(lexical);
                progress.mode = SwitchMode::Exhaustiveness;
                progress.cursor = self.fragment.list(progress.statements).len();
            }
        }
        result?;
        if node.exhaustive
            && default.is_none()
            && let TypeView::Nominal(nominal) = self.pool().type_view(ty)
            && self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum
        {
            let shape = self.aggregate(nominal, span)?;
            if shape.kind == AggregateKind::Enum {
                let missing = shape
                    .variants
                    .iter()
                    .filter(|variant| {
                        switch_case_key(self.pool(), variant.value)
                            .is_some_and(|key| !cases.contains_key(&key))
                    })
                    .map(|variant| format!(".{}", variant.spelling()))
                    .collect::<Vec<_>>();
                if !missing.is_empty() {
                    return Err(invalid(
                        self.fragment.expr_span(selector),
                        format!(
                            "non-exhaustive `#complete` switch; missing cases: {}",
                            missing.join(", ")
                        ),
                    ));
                }
            }
        }

        Ok(matched.or(fallback).unwrap_or_default())
    }

    fn duplicate_case(
        &self,
        current: TextRange,
        previous: TextRange,
        message: &'static str,
    ) -> CheckError {
        invalid(current, message).with_note(jai_core::DiagNote::note(
            Some((self.fragment.file(), previous)),
            "previous case is here",
        ))
    }
}

// These scalar cases support equality. Normalize equivalent representations
// before looking for duplicates; a NaN never matches a case.
fn switch_case_key(pool: &InternPool, value: ConstId) -> Option<ConstId> {
    use jai_intern::ConstView;
    Some(match pool.const_view(value) {
        ConstView::U64(n) => i64::try_from(n)
            .ok()
            .map_or(value, |n| pool.intern_const(ConstView::I64(n))),
        ConstView::F32(n) if n.is_nan() => return None,
        ConstView::F32(0.0) => pool.intern_const(ConstView::F32(0.0)),
        ConstView::F64(n) if n.is_nan() => return None,
        ConstView::F64(0.0) => pool.intern_const(ConstView::F64(0.0)),
        ConstView::String(symbol) => {
            pool.intern_const(ConstView::Bytes(symbol.as_str().as_bytes()))
        },
        ConstView::I64(_)
        | ConstView::Wide(_)
        | ConstView::F32(_)
        | ConstView::F64(_)
        | ConstView::Decimal { .. }
        | ConstView::Bytes(_)
        | ConstView::Bool(_)
        | ConstView::Null
        | ConstView::Type(_) => value,
        _ => return None,
    })
}
