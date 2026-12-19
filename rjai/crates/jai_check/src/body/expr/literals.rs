//! Select and check aggregate literal entries. Runtime expressions retain
//! their ordered storage paths; array field defaults retain a constant prefix.

use super::*;

pub(super) enum LiteralType {
    Aggregate(Option<TypeId>),
    Array(ArrayElement),
}

/// A field has no runtime expression rows to publish. Keep only the coerced
/// prefix across a wait, scoped to this declaration target (never a trial).
#[derive(Default)]
pub(crate) enum FieldInitializer {
    #[default]
    Start,
    Array(ArrayProgress),
    Complete {
        ty: TypeId,
        value: ConstId,
    },
}

pub(crate) struct ArrayProgress {
    elem: TypeId,
    values: Vec<Option<ConstId>>,
}

pub(super) enum ArrayElement {
    Explicit(TypeId),
    Contextual(Option<TypeId>),
}

enum ArrayUse<'a> {
    Expression {
        selected: &'a mut InitializerOrder,
        folds: ArrayFolds,
        sources: Option<&'a mut [(TextRange, Option<Val>); 2]>,
    },
    Default(&'a mut FieldInitializer),
}

/// Only projected elements need extra state. A default's resumable prefix
/// stores constants only; it never retains checker-local fold IDs.
#[derive(Default)]
struct ArrayFolds(Vec<deferred::Input>);

impl ArrayFolds {
    fn record(&mut self, value: Val) -> Option<ConstId> {
        let known = value.known();
        if known.is_none()
            && let Some(input @ deferred::Input::Fold(_)) = value.fold_input()
        {
            self.0.push(input);
        }
        known
    }

    fn into_inputs(self, values: &[Option<ConstId>]) -> Option<Box<[deferred::Input]>> {
        if self.0.is_empty()
            || values.iter().filter(|value| value.is_none()).count() != self.0.len()
        {
            return None;
        }
        // No holes are runtime. Merge the compact constant path and the
        // projected elements, each of which was recorded in written order.
        let mut pending = self.0.into_iter();
        Some(
            values
                .iter()
                .map(|&value| match value {
                    Some(value) => deferred::Input::Known(value),
                    None => pending.next().expect("each hole is a projected element"),
                })
                .collect(),
        )
    }
}

impl BodyChecker<'_, '_> {
    pub(crate) fn field_initializer(
        &mut self,
        id: LocalExprId,
        kind: DeclarationKind,
        ty: Option<TypeId>,
        progress: &mut FieldInitializer,
    ) -> Checked<Val> {
        if let FieldInitializer::Complete { ty, value } = *progress {
            return Ok(Val::constant(ty, value));
        }
        let ExprView::Aggregate {
            ty: prefix,
            fields,
            is_array: true,
        } = self.fragment.expr(id)
        else {
            return self.declaration_initializer(id, kind, ty);
        };
        let expected = ty.map_or(ExpectedType::None, ExpectedType::Concrete);
        let span = self.fragment.expr_span(id);
        let target = self.array_target(prefix, expected)?;
        let val = self.array_literal(
            fields,
            target,
            span,
            ArrayUse::Default(progress),
            &mut EntryPass::Required,
        )?;
        let val = self.finish_operand(id, Operand::Value(expected), val, span)?;
        let val = self.coerce(id, val, expected)?;
        if let Some(value) = val.known() {
            // Layout or a using filter can still wait after the last element.
            *progress = FieldInitializer::Complete { ty: val.ty, value };
        }
        Ok(val)
    }

    pub(super) fn array_target(
        &mut self,
        prefix: Option<LocalTypeId>,
        expected: ExpectedType,
    ) -> Checked<ArrayElement> {
        Ok(match prefix {
            Some(ty) => ArrayElement::Explicit(self.ty(ty)?),
            None => ArrayElement::Contextual(expected.ty()),
        })
    }

    fn descriptor_literal(
        &mut self,
        id: LocalExprId,
        ty: TypeId,
        elem: TypeId,
        args: List<CallArg>,
        span: TextRange,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let entries = &mut entries.nested();
        let dynamic = matches!(self.pool().type_view(ty), TypeView::DynArray { .. });
        let count = descriptor::slot_count(dynamic);
        let mut initialized = [false; descriptor::DYNAMIC_SLOTS];
        let mut selected = InitializerOrder::new();
        for (i, arg) in self.fragment.list(args).enumerate() {
            if arg.spread || arg.after_context_separator {
                return Err(invalid(span, "invalid descriptor initializer entry"));
            }
            let ordinal = match arg.name {
                None => i,
                Some(name) => Self::descriptor_ordinal(name, dynamic, span)?,
            };
            if ordinal >= count {
                return Err(invalid(span, "too many descriptor initializer entries"));
            }
            if std::mem::replace(&mut initialized[ordinal], true) {
                return Err(invalid(span, "field initialized twice"));
            }
            let field = self.descriptor_initializer_type(elem, ordinal, span)?;
            self.literal_entry(arg.value, field, None, entries)?;
            selected.push((smallvec::smallvec![ordinal as u32], arg.value));
        }
        self.draft.rows.initializers.push((id, selected));
        Ok(Val::new(ty))
    }

    pub(super) fn bare_brace_target(&self, ty: TypeId) -> Option<LiteralType> {
        let pool = self.pool();
        let repr = pool.representation(ty);
        match pool.type_view(repr) {
            TypeView::Nominal(nominal)
                if matches!(
                    pool.nominal(nominal).kind,
                    NominalKind::Struct | NominalKind::Union
                ) =>
            {
                Some(LiteralType::Aggregate(Some(ty)))
            },
            TypeView::String | TypeView::DynArray { .. } if ty == repr => {
                Some(LiteralType::Aggregate(Some(ty)))
            },
            TypeView::FixedArray { .. } | TypeView::Slice { .. } if ty == repr => {
                Some(LiteralType::Array(ArrayElement::Contextual(Some(ty))))
            },
            _ => None,
        }
    }

    pub(super) fn bare_brace_literal(
        &mut self,
        id: LocalExprId,
        target: LiteralType,
        operand: Operand,
        args: List<CallArg>,
        span: TextRange,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        if let LiteralType::Array(ArrayElement::Contextual(Some(ty))) = target
            && let TypeView::Slice { elem } = self.pool().type_view(ty)
        {
            if self.fragment.list(args).len() == 0
                || self.fragment.list(args).any(|arg| arg.name.is_some())
            {
                return self.descriptor_literal(id, ty, elem, args, span, entries);
            }
            // Preserve positional element lists ({7, 11}). Only a pair may
            // also mean {count, data}; retry under the field types so an
            // auto-cast of the count cannot inherit a narrow element type.
            if self.fragment.list(args).len() == 2
                && self.fragment.list(args).all(|arg| {
                    !arg.spread
                        && !arg.after_context_separator
                        && !matches!(
                            self.fragment.expr(arg.value),
                            ExprView::BareBrace { .. }
                                | ExprView::Aggregate { ty: None, .. }
                                | ExprView::Procedure { .. }
                                | ExprView::Lambda { .. }
                        )
                })
            {
                // A retry rolls back draft rows, not the caller's fit list.
                let mark = self.draft.checkpoint();
                let elements = self.slice_elements(id, ty, elem, args, span, entries);
                // A failed subexpression, admission wait or lexical error is
                // not evidence for a different initializer shape.
                if let Err(error @ CheckError::Invalid(range, _, details)) = &elements
                    && details.as_ref().is_none_or(|d| d.inline_file.is_none())
                    && self
                        .fragment
                        .list(args)
                        .any(|arg| self.fragment.expr_span(arg.value) == *range)
                {
                    // This is a second interpretation of the same candidate.
                    // Drop the attempted backing, not the inputs that ruled it out.
                    self.discard_evidence(mark);
                    let descriptor = entries.descriptor(self.fragment.file(), error, |mut pass| {
                        self.descriptor_literal(id, ty, elem, args, span, &mut pass)
                    });
                    return match descriptor {
                        Err(CheckError::Invalid(..)) => elements,
                        result => result,
                    };
                }
                if elements.is_err() {
                    self.draft.rollback(mark);
                }
                return elements;
            }
        }
        self.aggregate_literal(id, target, operand, args, span, entries)
    }

    fn slice_elements(
        &mut self,
        id: LocalExprId,
        ty: TypeId,
        elem: TypeId,
        args: List<CallArg>,
        span: TextRange,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let mut pair = None;
        let mut pass = match entries {
            EntryPass::Required if !self.projects_type() => EntryPass::Required,
            _ => EntryPass::Trial(&mut pair, None),
        };
        let mut selected = InitializerOrder::new();
        let mut sources = [(span, None); 2];
        let value = self.array_literal(
            args,
            ArrayElement::Contextual(Some(ty)),
            span,
            ArrayUse::Expression {
                selected: &mut selected,
                folds: ArrayFolds::default(),
                sources: (!matches!(pass, EntryPass::Required)).then_some(&mut sources),
            },
            &mut pass,
        )?;
        self.draft.rows.initializers.push((id, selected));
        if let Some(elements) = pair {
            self.finish_pair_fits(entries, elements, sources, elem, value.constant)?;
        }
        Ok(value)
    }

    fn literal_entry(
        &mut self,
        id: LocalExprId,
        ty: TypeId,
        checked: Option<Val>,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let value = match checked {
            Some(value) => value,
            None => {
                self.operand_with_entries(id, Operand::Value(ExpectedType::Concrete(ty)), entries)?
            },
        };
        self.coerce_entry(id, value, ty, entries)
    }

    // Only baked struct arguments admit implicit syntax here. In particular,
    // do not try a value check and fall back to capture: that can execute a
    // generator twice or diagnose a name meant for a later insertion site.
    fn literal_field(
        &mut self,
        id: LocalExprId,
        ty: TypeId,
        operand: Operand,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let expected = ExpectedType::Concrete(ty);
        if !matches!(operand, Operand::BakedArgument(_) | Operand::BakedField(_)) {
            return self.literal_entry(id, ty, None, entries);
        }
        let val = if ty == TypeId::CODE && self.implicit_field_quote(id) {
            self.code_actual(id)?
        } else {
            self.operand(id, Operand::BakedField(expected))?
        };
        self.coerce(id, val, expected)
    }

    // Null, explicit quotations, projections and generators are already
    // value initializers. A name can be either; code_actual resolves it.
    fn implicit_field_quote(&self, id: LocalExprId) -> bool {
        match self.fragment.expr(id) {
            ExprView::Literal { kind, .. } => !matches!(kind, jai_ir::LiteralKind::Null),
            ExprView::TypeValue { .. }
            | ExprView::Ident { .. }
            | ExprView::Lambda { .. }
            | ExprView::Binary { .. }
            | ExprView::Unary {
                op: Operator::Minus | Operator::Plus | Operator::Bang | Operator::Tilde,
                ..
            } => true,
            _ => false,
        }
    }

    fn fully_positional(&self, args: List<CallArg>) -> bool {
        !args.is_empty()
            && self.fragment.list(args).all(|arg| {
                !arg.spread
                    && !arg.after_context_separator
                    && arg.name.is_none()
                    && !matches!(self.fragment.expr(arg.value), ExprView::Binary {
                        op: Operator::Assign,
                        ..
                    })
            })
    }

    pub(super) fn aggregate_literal(
        &mut self,
        id: LocalExprId,
        target: LiteralType,
        operand: Operand,
        args: List<CallArg>,
        span: TextRange,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let entries = &mut entries.nested();
        let pool = self.pool();
        if let LiteralType::Aggregate(Some(ty)) = target {
            match pool.type_view(ty) {
                TypeView::Any => {
                    let storage = self
                        .world
                        .any_storage_type()
                        .ok_or_else(|| invalid(span, "Any storage type is not admitted"))?;
                    self.aggregate_literal(
                        id,
                        LiteralType::Aggregate(Some(storage)),
                        Operand::Value(ExpectedType::None),
                        args,
                        span,
                        entries,
                    )?;
                    return Ok(Val::new(ty));
                },
                TypeView::String => {
                    return self.descriptor_literal(id, ty, TypeId::U8, args, span, entries);
                },
                TypeView::Slice { elem } | TypeView::DynArray { elem } => {
                    return self.descriptor_literal(id, ty, elem, args, span, entries);
                },
                _ => {},
            }
        }
        let mut selected = InitializerOrder::new();
        let value = match target {
            LiteralType::Aggregate(Some(context))
                if matches!(pool.type_view(context), TypeView::FixedArray { .. }) =>
            {
                let TypeView::FixedArray { elem, len } = pool.type_view(context) else {
                    unreachable!();
                };
                if (self.fragment.list(args).len() as u64) > len {
                    return Err(invalid(span, "too many array initializer entries"));
                }
                let mut values = Vec::with_capacity(self.fragment.list(args).len());
                let mut folds = ArrayFolds::default();
                for (i, arg) in self.fragment.list(args).enumerate() {
                    if arg.spread || arg.name.is_some() {
                        return Err(invalid(span, "unsupported array initializer entry"));
                    }
                    selected.push((smallvec::smallvec![i as u32], arg.value));
                    let value = self.literal_entry(arg.value, elem, None, entries)?;
                    values.push(folds.record(value));
                }
                if (values.len() as u64) < len {
                    self.check_implicit_default(elem, span)?;
                }
                // Only a constant aggregate needs a dense constant payload.
                if (values.len() as u64) < len && values.iter().all(Option::is_some) {
                    let len =
                        usize::try_from(len).map_err(|_| invalid(span, "array extent overflow"))?;
                    values
                        .try_reserve_exact(len - values.len())
                        .map_err(|_| invalid(span, "array constant cannot be staged"))?;
                    values.resize(len, Some(pool.intern_const(ConstView::Default(elem))));
                }
                self.array_literal_value(context, values, folds, span)?
            },
            LiteralType::Aggregate(context) => {
                let Some((ty, TypeView::Nominal(nominal))) =
                    context.map(|ty| (ty, pool.type_view(pool.representation(ty))))
                else {
                    return Err(invalid(
                        span,
                        diagnostics::missing_destination(jai_ir::ContextualResult::Aggregate),
                    ));
                };
                let shape = self.aggregate(nominal, span)?;
                // Check shape before demanding any operands from an overload trial.
                // Keep physical ordinals for lowering. `using` still supplies
                // one slot, not one per promoted member.
                let slots = || {
                    shape
                        .fields
                        .iter()
                        .enumerate()
                        .filter(|(_, field)| field.positional)
                };
                if shape.kind == AggregateKind::Struct && self.fully_positional(args) {
                    let expected = slots().count();
                    let found = self.fragment.list(args).len();
                    if found < expected {
                        return Err(invalid(
                            span,
                            format!(
                                "too few values for `{}`: expected {expected}, found {found}; use named fields to omit values",
                                pool.display_type(ty),
                            ),
                        ));
                    }
                    if found > expected {
                        let extra = self.fragment.list(args).nth(expected).unwrap();
                        return Err(invalid(
                            self.fragment.expr_span(extra.value),
                            format!(
                                "too many values for `{}`: expected at most {expected}, found {found}",
                                pool.display_type(ty),
                            ),
                        ));
                    }
                }
                let mut initializers = InitializerFields::default();
                let mut has_pending = false;
                let mut can_capture = true;
                // As before, a label overrides the destination at its entry
                // position; it does not renumber later positional arguments.
                let mut fields = slots();
                for (i, arg) in self.fragment.list(args).enumerate() {
                    if arg.spread || arg.after_context_separator {
                        return Err(invalid(span, "invalid aggregate initializer entry"));
                    }
                    let slot = fields.next();
                    let root = FieldScope::Complete(shape);
                    let (ty, path, rhs) = if let Some(name) = arg.name {
                        let span = self.fragment.expr_span(arg.value);
                        let Some((ty, path)) = self
                            .initializer_member(root, name, span)
                            .map_err(|error| error.at_selector(span, || self.argument_span(arg)))?
                        else {
                            let error = invalid(
                                self.argument_span(arg),
                                format!("`{}` has no field `{name}`", pool.display_type(ty)),
                            );
                            let rest = self
                                .fragment
                                .list(args)
                                .skip(i + 1)
                                .map(|arg| (fields.next().map(|(ordinal, _)| ordinal), arg));
                            return Err(
                                match self.literal_field_spelling(shape, name, initializers, rest) {
                                    Some(note) => error.with_note(note),
                                    None => error,
                                },
                            );
                        };
                        (ty, path, arg.value)
                    } else if let ExprView::Binary {
                        op: Operator::Assign,
                        lhs,
                        rhs,
                    } = self.fragment.expr(arg.value)
                    {
                        // Simple labels are already split by argument lowering;
                        // a qualified destination still owns its selector tree.
                        let (ty, path) = self.storage_path(root, lhs, true)?;
                        (ty, path, rhs)
                    } else if let Some((ordinal, field)) = slot {
                        (field.ty, smallvec::smallvec![ordinal as u32], arg.value)
                    } else {
                        return Err(invalid(
                            self.fragment.expr_span(arg.value),
                            format!(
                                "too many values for `{}`: expected at most {}, found {}",
                                pool.display_type(ty),
                                slots().count(),
                                self.fragment.list(args).len()
                            ),
                        ));
                    };
                    if ty == TypeId::VOID {
                        return Err(invalid(
                            self.fragment.expr_span(rhs),
                            "a void field marks an address and cannot be initialized",
                        ));
                    }
                    let value = self.literal_field(rhs, ty, operand, entries)?;
                    has_pending |= value.deferred_constant();
                    can_capture &= value.can_capture();
                    if !initializers.insert(&path, value.constant, i) {
                        let mut error = invalid(
                            self.argument_span(arg),
                            arg.name.map_or_else(
                                || "field initialized twice".to_owned(),
                                |name| format!("field `{name}` initialized twice"),
                            ),
                        );
                        if let Some(first) = selected.iter().position(|(other, _)| {
                            other.starts_with(&path) || path.starts_with(other)
                        }) && let Some(previous) = self.fragment.list(args).nth(first)
                        {
                            error = error.with_note(jai_core::DiagNote::note(
                                Some((self.fragment.file(), self.argument_span(previous))),
                                "first initialized here",
                            ));
                        }
                        return Err(error);
                    }
                    selected.push((path, rhs));
                }
                let assembly = (has_pending && can_capture)
                    .then(|| initializers.assembly(ty, &selected))
                    .flatten();
                let mut plan = initializer::LiteralPlan::default();
                let value =
                    self.initializer_record(ty, shape, initializers, None, &mut plan, span)?;
                for seed in plan.seeds {
                    self.draft.rows.payload_defaults.push((id, seed));
                }
                match assembly {
                    Some(assembly) => Val {
                        constant: self.defer_assembly(assembly),
                        ..Val::new(ty)
                    },
                    None => Val {
                        constant: value.into(),
                        ..Val::new(ty)
                    },
                }
            },
            LiteralType::Array(element) => self.array_literal(
                args,
                element,
                span,
                ArrayUse::Expression {
                    selected: &mut selected,
                    folds: ArrayFolds::default(),
                    sources: None,
                },
                entries,
            )?,
        };
        self.draft.rows.initializers.push((id, selected));
        Ok(value)
    }

    /// A direct field replaces its entire subobject. Earlier writes reserve
    /// their first ordinal even if they reached it through an embedded field.
    /// Do not resolve a later qualified/promoted path or evaluate its index.
    fn literal_field_spelling(
        &self,
        shape: &AggregateShape,
        name: SymId,
        mut occupied: InitializerFields,
        remaining: impl Iterator<Item = (Option<usize>, CallArg)>,
    ) -> Option<jai_core::DiagNote> {
        if shape.kind != AggregateKind::Struct {
            return None;
        }
        for (i, arg) in remaining {
            if arg.spread || arg.after_context_separator {
                return None;
            }
            let (ordinal, field) = if let Some(label) = arg.name {
                shape.fields.named(label)?
            } else if matches!(self.fragment.expr(arg.value), ExprView::Binary {
                op: Operator::Assign,
                ..
            }) {
                return None;
            } else {
                let ordinal = i?;
                (ordinal, &shape.fields[ordinal])
            };
            if field.ty == TypeId::VOID || !occupied.insert(&[ordinal as u32], None, 0) {
                return None;
            }
        }
        crate::body::diagnostics::member_spelling(
            name,
            shape
                .fields
                .iter()
                .enumerate()
                .filter(|&(ordinal, field)| field.ty != TypeId::VOID && !occupied.contains(ordinal))
                .map(|(_, field)| field.name.as_str()),
        )
    }

    fn literal_value(&self, ty: TypeId, values: Vec<Option<ConstId>>) -> Val {
        let value = if values.iter().all(Option::is_some) {
            let elements = values.into_iter().flatten().collect();
            Some(
                self.pool()
                    .intern_const(ConstView::Aggregate(&AggregateConst { ty, elements })),
            )
        } else {
            None
        };
        Val {
            constant: value.into(),
            ..Val::new(ty)
        }
    }

    fn array_literal_value(
        &mut self,
        ty: TypeId,
        values: Vec<Option<ConstId>>,
        folds: ArrayFolds,
        span: TextRange,
    ) -> Checked<Val> {
        let Some(inputs) = folds.into_inputs(&values) else {
            return Ok(self.literal_value(ty, values));
        };
        let TypeView::FixedArray { len, .. } = self.pool().type_view(ty) else {
            unreachable!("array literal has a fixed array type");
        };
        usize::try_from(len).map_err(|_| invalid(span, "array extent overflow"))?;
        Ok(Val {
            constant: self.defer_assembly(initializer::Assembly::array(ty, inputs)),
            ..Val::new(ty)
        })
    }

    fn array_literal(
        &mut self,
        args: List<CallArg>,
        element: ArrayElement,
        span: TextRange,
        mut usage: ArrayUse<'_>,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let pool = self.pool();
        let len = self.fragment.list(args).len() as u64;
        let fragment = self.fragment;
        let wrong_count = |count: u64| {
            let at = fragment
                .list(args)
                .nth(count as usize)
                .map_or(span, |arg| fragment.expr_span(arg.value));
            invalid(
                at,
                format!(
                    "array literal needs {count} {}, found {len}",
                    if count == 1 { "element" } else { "elements" }
                ),
            )
        };
        let mut first_value = None;
        let mut state = if let ArrayUse::Default(progress) = &mut usage
            && let FieldInitializer::Array(state) = std::mem::take(*progress)
        {
            state
        } else {
            let elem = match element {
                ArrayElement::Explicit(prefix) => {
                    let prefix_type = pool.type_view(prefix);
                    let (elem, extent) = match prefix_type {
                        TypeView::FixedArray { elem, len } => (elem, Some(len)),
                        TypeView::Slice { elem } | TypeView::DynArray { elem } => (elem, None),
                        _ => (prefix, None),
                    };
                    if prefix != elem
                        && let Some(first) = self.fragment.list(args).next()
                        && !first.spread
                        && first.name.is_none()
                    {
                        let hint = match self.fragment.expr(first.value) {
                            ExprView::BareBrace { literal: true, .. }
                                if self.bare_brace_target(elem).is_none() =>
                            {
                                prefix
                            },
                            ExprView::Aggregate {
                                ty: None,
                                is_array: true,
                                ..
                            } if !matches!(
                                pool.type_view(elem),
                                TypeView::FixedArray { .. }
                                    | TypeView::Slice { .. }
                                    | TypeView::DynArray { .. }
                            ) =>
                            {
                                prefix
                            },
                            _ => elem,
                        };
                        first_value = Some(self.operand_with_entries(
                            first.value,
                            Operand::Value(ExpectedType::Concrete(hint)),
                            entries,
                        )?);
                    }
                    // A row literal still has its fixed backing type here.
                    // Select the view before coercing every row below; scalar
                    // entries instead fill the array named by the prefix.
                    if first_value.is_some_and(|value| {
                        value.ty == prefix
                            || conversions::borrows_as_slice(pool.type_view(value.ty), prefix_type)
                    }) {
                        prefix
                    } else {
                        if let Some(count) = extent.filter(|&extent| extent != len) {
                            return Err(wrong_count(count));
                        }
                        elem
                    }
                },
                ArrayElement::Contextual(Some(ty)) => match pool.type_view(ty) {
                    TypeView::FixedArray { elem, len: count } => {
                        if len != count {
                            return Err(wrong_count(count));
                        }
                        elem
                    },
                    TypeView::Slice { elem } | TypeView::DynArray { elem } => elem,
                    _ => {
                        return Err(invalid(span, "array literal cannot initialize this type"));
                    },
                },
                ArrayElement::Contextual(None) => {
                    let first = self.fragment.list(args).next().ok_or_else(|| {
                        invalid(
                            span,
                            diagnostics::missing_destination(jai_ir::ContextualResult::EmptyArray),
                        )
                    })?;
                    let val = self.operand_with_entries(
                        first.value,
                        Operand::Value(ExpectedType::None),
                        entries,
                    )?;
                    first_value = Some(val);
                    val.ty.default_literal_type()
                },
            };
            ArrayProgress {
                elem,
                values: Vec::with_capacity(len as usize),
            }
        };

        for (i, arg) in self
            .fragment
            .list(args)
            .enumerate()
            .skip(state.values.len())
        {
            if arg.spread || arg.name.is_some() {
                return Err(invalid(span, "unsupported array initializer entry"));
            }
            if let ArrayUse::Expression { selected, .. } = &mut usage {
                selected.push((smallvec::smallvec![i as u32], arg.value));
            }
            let first = if i == 0 { first_value } else { None };
            let result = if let ArrayUse::Expression {
                sources: Some(sources),
                ..
            } = &mut usage
            {
                sources[i].0 = self.fragment.expr_span(arg.value);
                let value = self.operand_source(
                    arg.value,
                    Operand::Value(ExpectedType::Concrete(state.elem)),
                    entries,
                    Some(&mut sources[i].1),
                )?;
                self.coerce_entry(arg.value, value, state.elem, entries)
            } else {
                self.literal_entry(arg.value, state.elem, first, entries)
            };
            match result {
                Ok(value) => state.values.push(match &mut usage {
                    ArrayUse::Expression { folds, .. } => folds.record(value),
                    ArrayUse::Default(_) => value.known(),
                }),
                Err(error) => {
                    if let ArrayUse::Default(progress) = usage
                        && !state.values.is_empty()
                        && matches!(error, CheckError::Wait(..))
                    {
                        *progress = FieldInitializer::Array(state);
                    }
                    return Err(error);
                },
            }
        }
        let ty = pool.intern_type(TypeView::FixedArray {
            elem: state.elem,
            len,
        });
        match usage {
            ArrayUse::Expression { folds, .. } => {
                self.array_literal_value(ty, state.values, folds, span)
            },
            ArrayUse::Default(_) => Ok(self.literal_value(ty, state.values)),
        }
    }
}
