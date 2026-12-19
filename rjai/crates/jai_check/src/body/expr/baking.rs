//! Partial application. Only the supplied subset and prior captures can
//! determine this signature; no default or future invocation participates.

use super::*;
use crate::body::calls::structural_operand;
use crate::rules::generics::{deducible_binders, literal_binder};

struct Actual<'a> {
    name: SymId,
    expr: LocalExprId,
    formal: Option<(usize, &'a ParameterHeader)>,
    hint: TypeId,
    value_pattern: bool,
    value: Input,
}

enum Input {
    /// No complete destination yet. Required context is not itself evidence.
    Unchecked,
    /// Already fixed, or fixed by explicit (possibly later) inputs.
    Closed,
    Evidence(Val),
    /// Independently checked; convert after gathering the other inputs.
    Convert(Val),
}

impl Actual<'_> {
    fn parameter(&self) -> Option<&ParameterHeader> {
        self.formal.map(|(_, param)| param)
    }

    fn callback_needs_context(&self, checker: &BodyChecker<'_, '_>) -> bool {
        matches!(
            checker.fragment.expr(self.expr),
            ExprView::Lambda { .. } | ExprView::Procedure { .. }
        ) && matches!(checker.pool().type_view(self.hint), TypeView::Procedure(_))
            && !checker.independent_callback(self.parameter().expect("callback formal"), self.expr)
    }

    fn priority(&self) -> (u32, bool, usize) {
        let (index, param) = self.formal.expect("open type at a fixed baked formal");
        (param.stage.depth, !param.stage.binds, index)
    }
}

/// Each supplied pattern can provide evidence. A caller asking for context
/// can borrow it, but a bare T can only borrow from a stronger occurrence.
/// Store slots, not values: the source cursor alone owns evaluation.
#[derive(Default)]
struct Providers {
    pending: SmallVec<[usize; 2]>,
    producer: Option<usize>,
}

#[derive(Default)]
struct Evidence {
    sources: FxHashMap<SymId, Providers>,
    literals: PolyBindings,
}

impl Evidence {
    fn produces(&self, name: SymId, index: usize) -> bool {
        self.sources
            .get(&name)
            .is_some_and(|row| row.producer == Some(index))
    }

    fn index(pool: &InternPool, supplied: &[Actual<'_>], order: &[usize]) -> Self {
        let mut evidence = Self::default();
        for &index in order.iter().rev() {
            for name in deducible_binders(pool, supplied[index].hint) {
                evidence
                    .sources
                    .entry(name)
                    .or_default()
                    .pending
                    .push(index);
            }
        }
        evidence
    }

    /// Advance only as far as the first typed provider. In reverse named
    /// order, ask a required future operand for its signature, not its value.
    /// A failed speculative read belongs to that operand's own turn.
    fn supply(
        &mut self,
        checker: &mut BodyChecker<'_, '_>,
        supplied: &[Actual<'_>],
        name: SymId,
        before: Option<usize>,
        bindings: &mut PolyBindings,
        span: TextRange,
    ) -> Checked<()> {
        let Some(row) = self.sources.get_mut(&name) else {
            return Ok(());
        };
        let pool = checker.pool();
        while let Some(&next) = row.pending.last() {
            let peer = &supplied[next];
            if before.is_some_and(|index| peer.priority() >= supplied[index].priority()) {
                return Ok(());
            }
            row.pending.pop();
            let (ty, fallback) = if let Input::Evidence(val) = peer.value {
                (val.ty, val.operand_type(pool))
            } else if peer.callback_needs_context(checker) {
                continue;
            } else if matches!(checker.fragment.expr(peer.expr), ExprView::Quoted { .. }) {
                (TypeId::CODE, TypeId::CODE)
            } else {
                let mark = checker.draft.checkpoint();
                let projected = checker
                    .input_signature(peer.expr)
                    .map(|val| (val.ty, val.operand_type(pool)));
                checker.draft.rollback(mark);
                match projected {
                    Ok(result) => result,
                    Err(error)
                        if checker.overload_needs_signature(peer.hint, peer.expr, &error) =>
                    {
                        continue;
                    },
                    Err(CheckError::Invalid(..)) => return Ok(()),
                    Err(error) => return Err(error),
                }
            };
            let arg = if literal_binder(pool, peer.hint) == Some(name) {
                if matches!(ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT) {
                    self.literals
                        .bind_literal_defaults(std::iter::once((name, fallback)));
                    continue;
                }
                PolyArg::Type(ty.default_literal_type())
            } else {
                // Extract the corresponding component only. Check the actual
                // extent and projection constraints once all inputs are known.
                let mut probe = PolyBindings::default();
                if !checker.match_argument_type(
                    peer.hint,
                    ty,
                    &mut probe,
                    ProjectionCheck::AfterModify,
                    span,
                )? {
                    continue;
                }
                let Some(arg) = probe.get(name) else { continue };
                arg
            };
            bindings.bind(name, arg);
            row.producer = Some(next);
            return Ok(());
        }
        if before.is_none()
            && let Some(literal) = self.literals.get(name)
        {
            bindings.bind(name, literal);
        }
        Ok(())
    }
}

struct BakedInputs<'a> {
    supplied: SmallVec<[Actual<'a>; 4]>,
    owners: FxHashMap<SymId, usize>,
}

impl BodyChecker<'_, '_> {
    pub(in crate::body) fn bake_procedure(
        &mut self,
        expr: LocalExprId,
        callee: LocalExprId,
        args: List<CallArg>,
        formals: bool,
        span: TextRange,
    ) -> Checked<Val> {
        // Baking selects a declaration, not a runtime address. In particular
        // the resulting procedure can still expand at each later call.
        let value = self.operand(callee, Operand::Callee(expr))?;
        let def = match self.pool().type_view(value.ty) {
            TypeView::ProcedureTemplate { def, .. } => Some(DefId::from_u32(def)),
            _ => value
                .known()
                .and_then(|id| match self.pool().const_view(id) {
                    ConstView::Proc(id) => self.world.procedure_declaration(id),
                    _ => None,
                }),
        }
        .ok_or_else(|| invalid(span, "bake requires an authored procedure"))?;
        let Header::Procedure(header) = self.header_for(def, span)? else {
            return Err(invalid(span, "not a procedure"));
        };
        let request = self
            .plan_bake(BakeUse::Apply, def, header, args, formals, span)
            .map_err(|error| match error {
                CheckError::Invalid(..) => self.call_error(def, error),
                _ => error,
            })?;
        let baked = self
            .fact(span, self.world.baked_procedure(def, &request))?
            .ok_or_else(|| invalid(span, "procedure baking unavailable"))?;
        self.record_expression_use(expr);
        self.expression_def(expr, baked, ExpectedType::None, span)
    }

    /// Compute the remaining signature before asking for a callable identity.
    /// A quotation can inspect this plan without publishing a specialization.
    pub(in crate::body) fn plan_bake(
        &mut self,
        usage: BakeUse,
        def: DefId,
        header: &ProcedureHeader,
        args: List<CallArg>,
        formals: bool,
        span: TextRange,
    ) -> Checked<BakeRequest> {
        use jai_intern::Varargs;
        let source = self.pool().proc_sig(header.signature);
        if header.has_modify
            || header.foreign().is_some()
            || source
                .flags
                .intersects(ProcFlags::INTRINSIC | ProcFlags::COMPILER | ProcFlags::ENTRY_POINT)
            || source.varargs == Varargs::C
            || header.variadic.is_some_and(|p| {
                p.binder != ParameterBinder::Runtime
                    && (formals || p.constant_pack_binder().is_none())
            })
        {
            return Err(invalid(
                span,
                "this procedure cannot be partially specialized",
            ));
        }
        let pool = self.pool();
        let catalog = header.typed_binders(pool);
        let binders: SmallVec<[_; 4]> = catalog.iter().map(|&(name, _)| name).collect();
        // A pack's value belongs to the later call. Its element pattern can
        // still introduce independent constants, in their usual binder order.
        let constants: SmallVec<[_; 4]> = catalog
            .into_iter()
            .filter(|&(_, kind)| !matches!(kind, BinderType::Pack(_)))
            .collect();
        let inputs = self.associate_bake(usage, header, &constants, args, formals, span)?;
        // Associate before deferring: a contextual literal occupies its slot but
        // cannot supply a type. Only other explicitly baked arguments can do so.
        let prior = self.world.bake_request(def);
        let mut bindings = PolyBindings::from_bake(prior, &binders);
        let captured = self.capture_baked_inputs(header, inputs, formals, &mut bindings, span)?;
        let mut names = Vec::new();
        self.check_restrictions(header, &bindings, span)?;
        for name in binders {
            if let Some(arg) = bindings.get(name) {
                names.push((name, arg));
            } else {
                bindings.bind(
                    name,
                    PolyArg::Type(pool.intern_type(TypeView::PolymorphicVar(name))),
                );
            }
        }
        let mut sub = |ty| {
            // A baked header can be called without another specialization.
            // Publish closed slots as ordinary types, not template patterns.
            if type_binders(pool, ty)
                .iter()
                .all(|name| names.iter().any(|(key, _)| key == name))
            {
                return self.substitute_expected(ty, &bindings, span);
            }
            self.projection_fact(span, |world, reader| {
                remap_poly_pattern(world, ty, &bindings, reader)
            })?
            .ok_or_else(|| invalid(span, "cannot bind procedure parameter type"))
        };
        // A removed slot may depend on the type of a still-callable $ formal.
        // Recheck inherited slots too, retaining only unresolved obligations.
        let mut pending_types = Vec::new();
        let mut check_removed = |ty| {
            if !type_binders(pool, ty).is_empty() {
                pending_types.push(ty);
            }
        };
        if let Some(prior) = prior {
            for &ty in &prior.pending_types {
                check_removed(sub(ty)?);
            }
        }
        let mut signature = source.clone();
        let mut retained = SmallVec::<[bool; 4]>::new();
        for (i, p) in header.params.iter().enumerate() {
            let keep = !captured.iter().any(|b| b.formal && b.name == p.name);
            let ty = sub(p.ty)?;
            if keep {
                signature.params[i] = ty;
            } else {
                check_removed(ty);
            }
            retained.push(keep);
        }
        // Explicit baking cannot capture the declared pack.
        signature.retain_parameters(|i| i == retained.len() || retained[i]);
        signature.varargs = match signature.varargs {
            Varargs::Typed(TypeId::ANY) => Varargs::Any,
            Varargs::TypedAt {
                element: TypeId::ANY,
                index,
            } => Varargs::AnyAt(index),
            Varargs::Typed(element) => Varargs::Typed(sub(element)?),
            Varargs::TypedAt { element, index } => Varargs::TypedAt {
                element: sub(element)?,
                index,
            },
            other => other,
        };
        for ty in &mut signature.returns {
            *ty = sub(*ty)?;
        }
        crate::header::normalize_source_returns(&mut signature);
        Ok(BakeRequest {
            bound: captured.into_boxed_slice(),
            pending_types: pending_types.into_boxed_slice(),
            names: names.into_boxed_slice(),
            signature: pool.intern_proc_sig(&signature),
        })
    }

    fn associate_bake<'p>(
        &self,
        usage: BakeUse,
        header: &'p ProcedureHeader,
        constants: &[(SymId, BinderType)],
        args: List<CallArg>,
        formals: bool,
        span: TextRange,
    ) -> Checked<BakedInputs<'p>> {
        let pack_index = self.pool().proc_sig(header.signature).pack_index();
        let mut supplied = SmallVec::<[Actual; 4]>::new();
        let mut owners = FxHashMap::default();
        let mut next = 0;
        let available = |i: usize| {
            if formals {
                header.params.get(i).map(|p| p.name)
            } else {
                constants.get(i).map(|&(name, _)| name)
            }
        };
        {
            let mut arguments = self.fragment.list(args);
            let mut associate = |arg: CallArg| {
                if arg.spread || arg.after_context_separator {
                    return Err(invalid(span, "invalid baked argument"));
                }
                let name = if let Some(name) = arg.name {
                    if header.variadic.is_some_and(|p| {
                        p.name == name && (formals || p.constant_pack_binder().is_some())
                    }) {
                        return Err(invalid(
                            self.argument_span(arg),
                            "cannot bake a variadic pack",
                        ));
                    }
                    name
                } else {
                    while available(next)
                        .is_some_and(|name| supplied.iter().any(|b| b.name == name))
                    {
                        next += 1;
                    }
                    // Like a call, positional arguments reach the pack before any
                    // trailing fixed parameters. Those can still be baked by name.
                    if formals && pack_index.is_some_and(|pack| next >= pack) {
                        return Err(invalid(
                            self.argument_span(arg),
                            "cannot bake a variadic pack",
                        ));
                    }
                    available(next).ok_or_else(|| invalid(span, "too many baked arguments"))?
                };
                let formal = header
                    .params
                    .iter()
                    .enumerate()
                    .find(|(_, p)| p.name == name);
                let param = formal.map(|(_, param)| param);
                let binder = if formals {
                    None
                } else {
                    constants
                        .iter()
                        .find_map(|&(key, kind)| (key == name).then_some(kind))
                };
                let hint = if formals {
                    param.map(|p| p.ty)
                } else {
                    binder.map(|kind| kind.declaration().0.unwrap_or(TypeId::TYPE))
                };
                let Some(hint) = hint else {
                    return Err(self.unknown_argument(name, arg, !formals));
                };
                if supplied.iter().any(|b| b.name == name) {
                    return Err(invalid(
                        self.argument_span(arg),
                        format!("argument `{name}` supplied twice"),
                    ));
                }
                // #bake_constants names binders directly. #bake_arguments
                // also captures ordinary formals, which supply no binding.
                let is_binder =
                    !formals || param.is_some_and(|p| p.binder == ParameterBinder::TypeParameter);
                if matches!(binder, Some(BinderType::Inferred))
                    || param.is_some_and(|p| p.declares_type())
                    || (is_binder && hint.is_integer())
                {
                    owners.insert(name, supplied.len());
                }
                supplied.push(Actual {
                    name,
                    expr: arg.value,
                    formal,
                    hint,
                    value_pattern: matches!(binder, Some(BinderType::Pattern(_))),
                    value: Input::Unchecked,
                });
                Ok(())
            };
            if let Err(mut error) = arguments.try_for_each(&mut associate) {
                // Continue only the association after its first unknown label;
                // any later rejection suppresses help, not the original error.
                if usage == BakeUse::Apply
                    && let CheckError::Invalid(_, CheckReason::UnknownArgument { name, .. }, _) =
                        &error
                    && arguments.try_for_each(&mut associate).is_ok()
                {
                    let vacant = (0..)
                        .map_while(available)
                        .filter(|name| !supplied.iter().any(|actual| actual.name == *name));
                    if let Some(best) =
                        jai_core::spelling::closest(name.as_str(), vacant.map(SymId::as_str))
                    {
                        error = error
                            .with_note(jai_core::DiagNote::help(format!("did you mean `{best}`?")));
                        let best = SymId::intern(best);
                        if formals
                            || header.params.iter().any(|p| {
                                p.name == best && p.binder == ParameterBinder::TypeParameter
                            })
                        {
                            error = error.for_parameter(best);
                        }
                    }
                }
                return Err(error);
            }
        }
        Ok(BakedInputs { supplied, owners })
    }

    fn capture_baked_inputs(
        &mut self,
        header: &ProcedureHeader,
        inputs: BakedInputs<'_>,
        formals: bool,
        bindings: &mut PolyBindings,
        span: TextRange,
    ) -> Checked<Vec<BakeBinding>> {
        let pool = self.pool();
        let BakedInputs {
            mut supplied,
            owners,
        } = inputs;
        let mut captured = Vec::with_capacity(supplied.len());
        let mut capture = |this: &mut Self,
                           bindings: &mut PolyBindings,
                           actual: &Actual,
                           val: Val|
         -> Checked<()> {
            let Actual { name, expr, .. } = *actual;
            let param = actual.parameter();
            let value = val.known().ok_or_else(|| {
                invalid(
                    this.fragment.expr_span(expr),
                    "baked argument must be constant",
                )
            })?;
            let ty = val.ty.default_literal_type();
            let is_binder = param.is_some_and(|p| p.binder == ParameterBinder::TypeParameter);
            let formal = formals || is_binder;
            if !formal || is_binder {
                let arg = match pool.const_view(value) {
                    ConstView::Type(ty) if !actual.value_pattern => PolyArg::Type(ty),
                    _ => PolyArg::Const(value),
                };
                if !bindings.bind(name, arg) {
                    return Err(invalid(span, "inconsistent baked binder"));
                }
            }
            captured.push(BakeBinding {
                name,
                interface: param.and_then(|p| p.interface),
                ty,
                value,
                formal,
            });
            Ok(())
        };
        // Capture at each written position. Pull only the explicit type or
        // length actually needed here, never the intervening arguments.
        let baked = |this: &mut Self, expr, hint| {
            this.in_static_context(|this| {
                let val = this.operand(expr, Operand::Capture(hint))?;
                this.coerce(expr, val, hint)
            })
        };
        let check_operand = |this: &mut Self, expr, ty| {
            if formals && ty == TypeId::CODE {
                this.in_static_context(|this| this.code_actual(expr))
            } else {
                baked(this, expr, ExpectedType::Concrete(ty))
            }
        };
        let mut order = SmallVec::<[usize; 4]>::new();
        for (index, actual) in supplied.iter_mut().enumerate() {
            if type_binders(pool, actual.hint)
                .iter()
                .all(|&name| owners.contains_key(&name) || bindings.get(name).is_some())
            {
                actual.value = Input::Closed;
            } else if self.fragment.contextual_result(actual.expr).is_none() {
                order.push(index);
            }
        }
        order.sort_unstable_by_key(|&index| supplied[index].priority());
        let mut evidence = None;
        for index in 0..supplied.len() {
            let actual = &supplied[index];
            if owners.contains_key(&actual.name) && bindings.get(actual.name).is_some() {
                continue;
            }
            let names = type_binders(pool, actual.hint);
            let closed = matches!(actual.value, Input::Closed);
            if names
                .iter()
                .any(|name| owners.get(name).is_some_and(|&owner| owner > index))
                && structural_operand(pool, actual.hint, self.fragment, actual.expr)
            {
                // A written array can be evaluated before its extent. Only
                // its conversion (or the final pattern check) needs n.
                let val = baked(self, actual.expr, ExpectedType::None)?;
                supplied[index].value = if closed {
                    Input::Convert(val)
                } else {
                    Input::Evidence(val)
                };
                continue;
            }
            for &name in &names {
                if bindings.get(name).is_some() {
                    continue;
                }
                if let Some(&slot) = owners.get(&name) {
                    let owner = &supplied[slot];
                    let val = check_operand(self, owner.expr, owner.hint)?;
                    capture(self, bindings, owner, val)?;
                }
            }
            if closed {
                let ty = if names.is_empty() {
                    actual.hint
                } else {
                    self.substitute_expected(actual.hint, bindings, span)?
                };
                let val = check_operand(self, actual.expr, ty)?;
                capture(self, bindings, actual, val)?;
                continue;
            }
            let expr = self.fragment.expr(actual.expr);
            let contextual = self.fragment.contextual_result(actual.expr).is_some();
            let callback = actual.callback_needs_context(self);
            let direct = matches!(pool.type_view(actual.hint), TypeView::PolymorphicVar(_));
            let optional = matches!(
                expr,
                ExprView::Aggregate { ty: None, .. }
                    | ExprView::Lambda { .. }
                    | ExprView::Procedure { .. }
            );
            let mut context = |this: &mut Self, full: bool| -> Checked<Option<TypeId>> {
                let inputs =
                    evidence.get_or_insert_with(|| Evidence::index(pool, &supplied, &order));
                for &name in &names {
                    if bindings.get(name).is_none() {
                        inputs.supply(
                            this,
                            &supplied,
                            name,
                            (!full).then_some(index),
                            bindings,
                            span,
                        )?;
                    }
                    if direct && inputs.produces(name, index) {
                        // The producer of Code is a value; other Code formals
                        // quote their syntax, even another call to that producer.
                        return Ok(None);
                    }
                }
                this.generic_hint(actual.hint, bindings, span)
            };
            if (contextual
                || optional
                || (direct
                    && formals
                    && !matches!(expr, ExprView::Literal { .. } | ExprView::Quoted { .. })))
                && let Some(ty) = context(self, contextual || callback)?
                && (contextual
                    || optional
                    || ty == TypeId::CODE
                    || matches!(pool.type_view(ty), TypeView::Procedure(_)))
            {
                let val = check_operand(self, actual.expr, ty)?;
                capture(self, bindings, actual, val)?;
                continue;
            }
            if callback {
                let ty = self
                    .partial_proc_hint(
                        header,
                        actual.parameter().expect("callback formal"),
                        bindings,
                        span,
                    )?
                    .expect("procedure pattern");
                supplied[index].value = Input::Evidence(self.in_static_context(|this| {
                    this.operand(actual.expr, Operand::Capture(ExpectedType::Concrete(ty)))
                })?);
                continue;
            }
            let val = match baked(self, actual.expr, ExpectedType::None) {
                Ok(val) => val,
                Err(error) if self.overload_needs_signature(actual.hint, actual.expr, &error) => {
                    let Some(ty) = context(self, true)? else {
                        return Err(error);
                    };
                    let val = check_operand(self, actual.expr, ty)?;
                    capture(self, bindings, actual, val)?;
                    continue;
                },
                Err(error) => return Err(error),
            };
            supplied[index].value = Input::Evidence(val);
        }
        // Finish deductions by pattern priority, then convert the original
        // values in written order. A literal supplies fallback evidence for
        // the slot, but its destination is the selected member, not the slot.
        let mut defaults = SmallVec::<[_; 2]>::new();
        for index in order {
            let actual = &mut supplied[index];
            let Input::Evidence(val) = actual.value else {
                continue;
            };
            if let Some(key) = literal_binder(pool, actual.hint) {
                let direct = matches!(pool.type_view(actual.hint), TypeView::PolymorphicVar(_));
                if matches!(val.ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT) {
                    defaults.push((key, val.operand_type(pool)));
                    if !direct {
                        actual.value = Input::Convert(val);
                    }
                    continue;
                }
                if direct {
                    if bindings.get(key).is_none() {
                        bindings.bind(key, PolyArg::Type(val.ty.default_literal_type()));
                    }
                    continue;
                }
                // A typed proposal must prove identity, even when borrowed
                // early for context. Independent bindings allow conversion.
                if bindings.get(key).is_some()
                    && !evidence.as_ref().is_some_and(|e| e.produces(key, index))
                {
                    actual.value = Input::Convert(val);
                    continue;
                }
            }
            if !self.match_argument_type(
                actual.hint,
                val.ty.default_literal_type(),
                bindings,
                ProjectionCheck::Now,
                span,
            )? {
                return Err(invalid(span, "inconsistent baked parameter types"));
            }
        }
        defaults.retain(|(key, _)| bindings.get(*key).is_none());
        bindings.bind_literal_defaults(defaults.into_iter());
        for actual in &supplied {
            let mut val = match actual.value {
                Input::Unchecked | Input::Closed => continue,
                Input::Convert(val) => {
                    let ty = self.substitute_expected(actual.hint, bindings, span)?;
                    self.in_static_context(|this| {
                        this.coerce(actual.expr, val, ExpectedType::Concrete(ty))
                    })?
                },
                Input::Evidence(val) => val,
            };
            if let TypeView::PolymorphicVar(key) = pool.type_view(actual.hint) {
                let Some(PolyArg::Type(ty)) = bindings.get(key) else {
                    return Err(invalid(span, "inconsistent baked parameter types"));
                };
                val = if formals && ty == TypeId::CODE && val.ty != ty {
                    check_operand(self, actual.expr, ty)?
                } else {
                    self.in_static_context(|this| {
                        this.coerce(actual.expr, val, ExpectedType::Concrete(ty))
                    })?
                };
            }
            capture(self, bindings, actual, val)?;
        }
        captured.sort_unstable_by_key(|binding| binding.name.as_str());
        Ok(captured)
    }
}
