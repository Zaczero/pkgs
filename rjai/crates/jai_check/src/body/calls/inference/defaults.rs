//! Evaluate a default in the declaration scope with its converted static prefix.

use super::*;

struct DefaultValue {
    ty: DefaultType,
    value: Option<ConstId>,
    activation: Option<InferredDefault>,
    quote: Option<DefaultQuote>,
}

/// Prefix evidence is borrowed separately from the mutable Type bindings
/// while matching an omitted callback.
#[derive(Default)]
pub(super) struct Earlier<'p> {
    pub(super) slots: &'p mut [ArgumentSlot],
    pub(super) quotes: &'p mut [DefaultQuote],
}

/// Only omitted Code can follow this call's incoming Types. Record both
/// coordinates once: formal order controls visibility, specialization order
/// places named binders before automatic arguments.
pub(super) struct DefaultQuote {
    index: usize,
    position: usize,
    origin: QuoteOrigin,
}

impl DefaultQuote {
    fn new(header: &ProcedureHeader, names: &[SymId], index: usize, origin: QuoteOrigin) -> Self {
        let param = &header.params[index];
        let position = if param.binder == ParameterBinder::AutoBake {
            names.len()
                + header.params[..index]
                    .iter()
                    .filter(|p| p.binder == ParameterBinder::AutoBake)
                    .count()
        } else {
            names
                .iter()
                .position(|&n| n == param.name)
                .expect("named static input")
        };
        Self {
            index,
            position,
            origin,
        }
    }
}

// Within one Evidence, Type bindings and converted quotes only accumulate.
// A new earlier quote may arrive out of order, so count the formal prefix,
// not all conversions. Equal counts imply the same projected predecessors.
#[derive(Clone, Copy, PartialEq, Eq)]
struct QuoteEpoch {
    types: usize,
    predecessors: usize,
}

fn bound_types(names: &[SymId], bindings: &PolyBindings) -> usize {
    names
        .iter()
        .filter(|&&name| matches!(bindings.get(name), Some(PolyArg::Type(_))))
        .count()
}

enum QuoteOrigin {
    Direct {
        site: LocalExprId,
        epoch: QuoteEpoch,
        inputs: jai_intern::ModifyInputsId,
        value: ConstId,
        scope: ScopeId,
    },
    Forward(usize),
}

#[derive(Clone, Copy)]
struct ProjectedQuote {
    index: usize,
    position: usize,
    value: ConstId,
    scope: ScopeId,
}

#[derive(Default)]
pub(super) struct DefaultQuotes(SmallVec<[ProjectedQuote; 1]>);

impl DefaultQuotes {
    pub(super) fn complete(&self, row: &mut [PolyArg]) {
        for q in &self.0 {
            row[q.position] = PolyArg::Const(q.value);
        }
    }

    pub(super) fn update(&self, row: &mut [Option<PolyArg>]) {
        for q in &self.0 {
            if row[q.position].is_some() {
                row[q.position] = Some(PolyArg::Const(q.value));
            }
        }
    }
}

struct Recipe<'a, 'p> {
    slot: Option<&'p mut ArgumentSlot>,
    source: NodeRef,
    fragment: &'a Fragment,
    index: usize,
    inputs: Option<jai_intern::ModifyInputsId>,
    scope: ScopeId,
    names: &'p [SymId],
    quotes: &'p DefaultQuotes,
}

/// During collection, respect a pending publication. During ordinal
/// inference, never run the suspended owner or its blocked providers.
enum Prefix<'p> {
    Publication(
        &'p visibility::Exports,
        usize,
        &'p mut visibility::Publications,
        &'p mut Option<usize>,
    ),
    Forward(usize, &'p FxHashMap<usize, BlockedProvider>),
}

impl ReceiverType {
    fn capture(pool: &InternPool, pattern: TypeId, bindings: &PolyBindings) -> Option<Self> {
        if pattern.is_primitive() || matches!(pool.type_view(pattern), TypeView::PolymorphicVar(_))
        {
            return None;
        }
        let names = type_binders(pool, pattern);
        if names.is_empty() {
            return None;
        }
        let args = names
            .into_iter()
            .map(|name| bindings.get(name))
            .collect::<Option<SmallVec<[_; 4]>>>()?;
        Some(Self::Incoming {
            pattern,
            arguments: pool.intern_poly_args(&args),
        })
    }
}

// A computed application can rewrite its entire argument row, but not
// the outer constructors. A *Tag field cannot become a Tag value here.
fn possible_auto_destination(pool: &InternPool, mut pattern: TypeId, mut field: TypeId) -> bool {
    use TypeView::{
        DynArray, FixedArray, Nominal, Pointer, PolyApplication, PolyFixedArray, Slice,
    };
    loop {
        (pattern, field) = match (pool.type_view(pattern), pool.type_view(field)) {
            (PolyApplication { def, .. }, Nominal(id)) => {
                return pool
                    .nominal(id)
                    .template
                    .is_some_and(|(owner, _)| owner == def);
            },
            (Pointer { pointee: a }, Pointer { pointee: b })
            | (Slice { elem: a }, Slice { elem: b })
            | (DynArray { elem: a }, DynArray { elem: b })
            | (PolyFixedArray { elem: a, .. }, FixedArray { elem: b, .. }) => (a, b),
            (FixedArray { elem: a, len: m }, FixedArray { elem: b, len: n }) if m == n => (a, b),
            _ => return false,
        };
    }
}

impl<'a> BodyChecker<'a, '_> {
    /// An omitted argument may need an automatic value even though the
    /// result type and overload rank are already fixed. Never run a default
    /// on a provisional prefix: a later active call must see the same site.
    pub(in crate::body::calls) fn check_surface_defaults(
        &mut self,
        decl: DefId,
        args: &[ResolvedArg],
        automatic: &mut [(usize, LocalExprId, Val)],
        expr: Option<LocalExprId>,
        span: TextRange,
    ) -> Checked<()> {
        let Header::Procedure(header) = self.header_for(decl, span)? else {
            unreachable!("checked procedure surface")
        };
        let mut instance = None;
        for (index, arg) in args.iter().enumerate() {
            let ArgSource::Default(default) = arg.source else {
                continue;
            };
            let ParameterDefault::Value(source) = default else {
                self.default_argument(expr, default, arg.conversion.to, span)?;
                continue;
            };
            if instance.is_none() {
                if self.independent_recipe(decl, header, index, source, span)? {
                    self.generic_default_evidence(
                        decl,
                        (source, index, Earlier::default()),
                        &PolyBindings::default(),
                        header,
                        DefaultProbe::Check(header.params[index].ty),
                        span,
                    )?;
                    continue;
                }
                // Only automatic binders exist here. Use the already checked
                // source and the winner's final conversion, in formal order.
                automatic.sort_unstable_by_key(|&(slot, ..)| slot);
                let mut row = SmallVec::<[_; 4]>::new();
                for &(slot, id, val) in automatic.iter() {
                    let plan = args[slot].conversion.clone();
                    let value = self.specialization_constant(id, val, plan, span)?;
                    row.push(value.map_or(PolyArg::Type(val.ty), PolyArg::Const));
                }
                let key = ProcInstanceKey {
                    decl,
                    args: self.pool().intern_poly_args(&row),
                    signature: header.signature,
                };
                instance = Some(
                    self.procedure_instance(key, &PolyBindings::default(), span)?
                        .1,
                );
            }
            let Some(ParameterDefault::Value(site)) = instance.unwrap().params[index].default
            else {
                unreachable!("runtime default of a closed specialization")
            };
            self.fact(span, self.world.validate_default(site))?;
        }
        Ok(())
    }

    /// Prove the recipe check cannot need values owned by an instance.
    /// A prefix copy may need a narrowing fit; even `#run f()` can expand
    /// into a hidden caller read, or have a static default of its own.
    fn independent_recipe(
        &mut self,
        decl: DefId,
        header: &ProcedureHeader,
        index: usize,
        source: NodeRef,
        span: TextRange,
    ) -> Checked<bool> {
        let Some(ir) = self.world.signature_fragment(source.fragment) else {
            return Ok(false);
        };
        let expr = LocalExprId::from_u32(source.index);
        if matches!(ir.expr(expr), ExprView::Literal { .. }) {
            return Ok(true);
        }
        let prefix = &header.params[..index];
        if prefix.iter().any(|p| p.using) {
            return Ok(false);
        }
        let to = header.params[index].ty;
        let pool = self.pool();
        let type_only = |from| {
            ConversionRank::value_fit(from, to).is_none()
                || conversion(pool, from, to, None, ConversionMode::Implicit).is_some()
        };
        if let ExprView::Ident {
            symbol,
            backticks: 0,
        } = ir.expr(expr)
        {
            return Ok(prefix
                .iter()
                .rev()
                .find(|p| p.name == symbol)
                .is_none_or(|p| type_only(p.ty)));
        }
        let ExprView::Directive { directive } = ir.expr(expr) else {
            return Ok(false);
        };
        let run = ir.directive(directive);
        let mut operands = ir.list(run.arguments);
        if run.kind != DirectiveKind::Run || operands.len() != 1 {
            return Ok(false);
        }
        let ExprView::Call { callee, args, .. } = ir.expr(operands.next().unwrap()) else {
            return Ok(false);
        };
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = ir.expr(callee)
        else {
            return Ok(false);
        };
        if !args.is_empty() || prefix.iter().any(|p| p.name == symbol) {
            return Ok(false);
        }
        let Some(scope) = self.world.signature_scope(decl) else {
            return Ok(false);
        };
        let site = LookupSite {
            scope,
            syntax: ir.node_context(LocalNode::Expression(callee)),
        };
        let LookupAnswer::Single(hit) =
            self.lookup_at(symbol, 0, site, LookupKind::Callee, span)?
        else {
            return Ok(false);
        };
        if !self.world.is_procedure(hit.def) || self.world.infers_result(hit.def) {
            return Ok(false);
        }
        let Header::Procedure(producer) = self.header_for(hit.def, span)? else {
            return Ok(false);
        };
        let sig = pool.proc_sig(producer.signature);
        Ok(!producer.generic
            && !producer.has_modify
            && producer.params.is_empty()
            && sig.varargs == Varargs::None
            && !sig
                .flags
                .intersects(ProcFlags::EXPAND | ProcFlags::COMPILER | ProcFlags::INTRINSIC)
            && sig.returns.first().is_none_or(|&from| type_only(from)))
    }

    /// Only a complete specialization row needs a captured value. A
    /// projected operand may already have a constant producer without
    /// having executed it. Resolve it at the incoming conversion, never
    /// by checking the source again in a different context.
    fn specialization_constant(
        &mut self,
        expr: LocalExprId,
        mut val: Val,
        mut plan: ConversionPlan,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        if val.deferred_constant()
            && !matches!(
                plan.kind,
                Conversion::BoxAny | Conversion::PointeeValue { .. }
            )
        {
            val.constant = self.required_constant(val, span)?.into();
        }
        if matches!(plan.kind, Conversion::Slice | Conversion::StringToCString) {
            self.select_literal_view(expr, val, &mut plan);
        }
        let converted = self.converted_constant(val, &plan, span)?;
        Ok(self.static_actual_value(converted))
    }

    /// Before activating a static default, reject an already impossible
    /// candidate. An expansion can publish names to the next argument, so
    /// stop at the first missing destination or the current publication
    /// point. With #modify only closed parameters have final destinations,
    /// and a speculative lookup could observe an unpublished caller binding.
    pub(super) fn check_observers(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        prefix: usize,
        before: usize,
        mut publications: Option<&mut visibility::Publications>,
    ) -> Checked<()> {
        let TemplateCall { header, site, .. } = call;
        for (source, slot) in site.written_from(evidence.next_observer) {
            if source >= before {
                break;
            }
            if let Some(param) = header.params.get(slot) {
                let state = evidence.slots[slot];
                let observer = match state {
                    ArgumentSlot::Observer { prefix, checked }
                        if (!header.has_modify && !param.stage.projects_slot)
                            || (type_binders(self.pool(), param.ty).is_empty()
                                && matches!(
                                    self.fragment.expr(site.supplied(slot).1.value),
                                    ExprView::Literal { .. }
                                )) =>
                    {
                        Some((prefix, checked))
                    },
                    // A closed argument is due at its ordinal, or earlier
                    // if an omitted default needs a viable call first.
                    ArgumentSlot::Checked(_) | ArgumentSlot::Unprobed
                        if publications.is_none()
                            && !header.has_modify
                            && param.binder == ParameterBinder::Runtime
                            && type_binders(self.pool(), param.ty).is_empty() =>
                    {
                        Some((0, state.checked()))
                    },
                    _ => None,
                };
                if let Some((needed, checked)) = observer {
                    if needed > prefix {
                        break;
                    }
                    let Some(ty) = self.generic_hint(param.ty, &evidence.bindings, site.span)?
                    else {
                        // A forward probe can precede a written Type argument.
                        break;
                    };
                    let check = |this: &mut Self| {
                        this.fixed_argument(
                            site,
                            param,
                            site.supplied(slot),
                            ty,
                            this.pool().proc_sig(header.signature).flags,
                            ArgumentPass::Evidence(checked),
                        )?;
                        Ok(())
                    };
                    // A forward Type default can check an earlier observer in
                    // the middle of demand discovery. It owns its own effects.
                    publications
                        .as_deref_mut()
                        .map_or(&mut evidence.journal, |p| &mut p.journal)
                        .at_source(self, source, check)?;
                    if !header.has_modify {
                        evidence.slots[slot] = ArgumentSlot::Converted { ty, value: None };
                    }
                }
            }
            evidence.next_observer = source + 1;
        }
        Ok(())
    }

    pub(super) fn bind_supplied_type(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        index: usize,
    ) -> Checked<()> {
        if matches!(evidence.slots[index], ArgumentSlot::Checked(_)) {
            return Ok(());
        }
        let param = call.header.params[index];
        let (source, arg) = call.site.supplied(index);
        let value = self.call_actual(
            call.site.inputs,
            source,
            arg,
            param.binder,
            ExpectedType::Concrete(TypeId::TYPE),
        )?;
        let at = self.fragment.expr_span(arg.value);
        let bound = match value.known().map(|id| self.pool().const_view(id)) {
            Some(ConstView::Type(bound)) => bound,
            _ if value.ty != TypeId::TYPE => {
                return Err(self
                    .conversion_error(
                        at,
                        value,
                        TypeId::TYPE,
                        Some(argument_label(source, arg.name)),
                    )
                    .for_parameter(param.name));
            },
            _ => self
                .forwarded_modify_type(arg.value, call.site.span)
                .ok_or_else(|| {
                    invalid(at, "compile-time type parameter requires a type value")
                        .for_parameter(param.name)
                        .with_note(jai_core::DiagNote::help(format!(
                            "pass a constant type for `{}`",
                            param.name
                        )))
                })?,
        };
        if !evidence.bindings.bind(param.name, PolyArg::Type(bound)) {
            return Err(invalid(at, "conflicting compile-time arguments"));
        }
        evidence.slots[index] = ArgumentSlot::Checked(value);
        Ok(())
    }

    /// Probe an exact by-value endpoint with the conversion search. An
    /// ambiguous incoming projection supplies no capture. The actual call
    /// still diagnoses ambiguity at the completed runtime destination.
    fn auto_projection(
        &mut self,
        from: TypeId,
        value: ConstId,
        to: TypeId,
        span: TextRange,
    ) -> Checked<Option<Val>> {
        if from == to {
            return Ok(None); // Identity retains the relocation.
        }
        let Projection::Unique((), path) = crate::rules::conversions::projection(
            self.pool(),
            from,
            None,
            |id| self.aggregate(id, span),
            |ty| Ok((ty == to).then_some(())),
        )?
        else {
            return Ok(None);
        };
        let projected = self.using_as_constant(value, from, to, &path, span)?;
        Ok(self
            .static_actual_value(projected)
            .map(|id| Val::constant(to, id)))
    }

    /// Stop at the first viable endpoint before demanding an effectful
    /// aggregate application. A clean field can be shadowed by a nearer
    /// dirty field of the same type; only the selected path counts.
    fn possible_auto_projection(
        &mut self,
        from: TypeId,
        root: ConstId,
        pattern: TypeId,
        span: TextRange,
    ) -> Checked<Option<Val>> {
        let pool = self.pool();
        let mut tested = FxHashSet::default();
        // The stored constant can retain its representation type after a
        // variant conversion. Only follow #as edges in the declared shape.
        let mut pending = vec![(from, root)];
        let mut seen = FxHashSet::default();
        while let Some((ty, value)) = pending.pop() {
            let TypeView::Nominal(id) = pool.type_view(ty) else {
                continue;
            };
            if !seen.insert((id, value)) {
                continue;
            }
            for (index, field) in self.aggregate(id, span)?.fields.iter().enumerate() {
                if !field.as_conversion {
                    continue;
                }
                let Some(child) = self.projected_field(value, index, span)? else {
                    continue;
                };
                if !pool.const_requires_global_address(child)
                    && possible_auto_destination(pool, pattern, field.ty)
                    && tested.insert(field.ty)
                    && let Some(projected) = self.auto_projection(from, root, field.ty, span)?
                {
                    return Ok(Some(projected));
                }
                pending.push((field.ty, child));
            }
        }
        Ok(None)
    }

    /// Before #modify, an unavailable value supplies only its operand type.
    /// A clean value still needs ordinary conversion (None here). A mixed
    /// value can supply a capture only via a clean by-value projection.
    fn auto_observation(
        &mut self,
        val: Val,
        pattern: TypeId,
        bindings: &PolyBindings,
        mode: ConversionMode,
        span: TextRange,
    ) -> Checked<Option<Val>> {
        let runtime = Some(Val::new(val.ty));
        // Preserve the choice eligibility protocol. In particular a deferred
        // producer need not run just to classify a prospective capture.
        if !self.capture_eligible(val, span)? {
            return Ok(runtime);
        }
        let Some(value) = val.known() else {
            return Ok(None);
        };
        let pool = self.pool();
        if !pool.const_requires_global_address(value) {
            return Ok(None);
        }
        let (from, _) = record_source(pool, val.ty);
        if !matches!(pool.type_view(from), TypeView::Nominal(_)) {
            return Ok(runtime);
        }
        let possible = if aggregate_destination(pool, pattern) {
            let Some(first) = self.possible_auto_projection(from, value, pattern, span)? else {
                return Ok(runtime);
            };
            Some(first)
        } else {
            None
        };
        // If the incoming application refuses this row there is no field
        // to capture. Propagate waits and failed dependencies.
        let Ok(ty) = self.projection_fact(span, |world, reader| {
            specialize_type(world, pattern, bindings, reader)
        })?
        else {
            return Ok(runtime);
        };
        if let Some(first) = possible
            && first.ty == ty
        {
            return Ok(Some(first));
        }
        // A direct conversion (notably boxing into Any) takes precedence
        // over #as and cannot shed the relocation. A type parameter and
        // a computed application otherwise use the same projection rule.
        if crate::rules::conversions::conversion(pool, val.ty, ty, None, mode).is_some() {
            return Ok(runtime);
        }
        Ok(self.auto_projection(from, value, ty, span)?.or(runtime))
    }

    fn default_target(
        &mut self,
        param: &ParameterHeader,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<TypeId> {
        self.generic_hint(param.ty, bindings, span)?.ok_or_else(|| {
            invalid(
                span,
                format!("cannot infer type of default for `{}`", param.name),
            )
        })
    }

    /// Bind one argument of the incoming signature. Both a forward demand
    /// and the ordinal pass use this conversion: a name is not usable by
    /// later static defaults until it has the formal's type and width.
    pub(super) fn bind_formal(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        index: usize,
    ) -> Checked<()> {
        let TemplateCall {
            header, site, decl, ..
        } = call;
        let span = site.span;
        let pool = self.pool();
        let param = &header.params[index];
        let is_static = matches!(
            param.binder,
            ParameterBinder::TypeParameter | ParameterBinder::AutoBake
        );
        let mut quote = None;
        let (ty, value) = if let Some((source, arg)) = site.fixed[index] {
            // Forward demand can reach a slot before collection.
            if self.defer_auto_conversion(header, param)
                && !matches!(
                    evidence.slots[index],
                    ArgumentSlot::Checked(_) | ArgumentSlot::Converted { .. }
                )
            {
                self.observe_auto(call, evidence, index)?;
            }
            if matches!(evidence.slots[index], ArgumentSlot::Converted { .. }) {
                return Ok(());
            }
            let mut checked = evidence.slots[index].checked();
            let provisional = !arg.spread && self.defer_auto_conversion(header, param);
            // Do not demand a provisional application for a placement-only
            // operand. Preserve hint and selector order for deferred choices.
            let placement = provisional
                && checked
                    .and_then(|v| v.known())
                    .is_some_and(|id| pool.const_requires_global_address(id));
            let hint = if placement
                || (provisional
                    && param.stage.projects_slot
                    && checked.is_some_and(|v| !v.can_capture()))
            {
                None
            } else {
                self.generic_hint(param.ty, &evidence.bindings, span)?
            };
            let ty = hint.unwrap_or_else(|| checked.map_or(param.ty, |v| v.ty));
            let flags = pool.proc_sig(header.signature).flags;
            if provisional {
                let val = match checked {
                    Some(val) => val,
                    None if ty != TypeId::CODE => self.inference_actual(
                        call,
                        param,
                        (source, arg),
                        ExpectedType::Concrete(ty),
                    )?,
                    None => self.fixed_value(
                        site.inputs,
                        param,
                        (source, arg),
                        ty,
                        flags,
                        EntryPass::Required,
                    )?,
                };
                let mode = ConversionMode::Argument(self.world.argument_conversion_policy());
                if let Some(observed) = self.auto_observation(
                    val,
                    param.ty,
                    &evidence.bindings,
                    mode,
                    self.fragment.expr_span(arg.value),
                )? {
                    evidence.slots[index] = ArgumentSlot::Converted {
                        ty: observed.ty,
                        value: observed.known(),
                    };
                    return Ok(());
                }
                checked = Some(val);
            }
            let (val, plan) = self.fixed_argument(
                site,
                param,
                (source, arg),
                ty,
                flags,
                ArgumentPass::inference(param.binder, checked),
            )?;
            // Supplied explicit types were already bound when collecting
            // evidence. Keep that value even for a forwarded #modify local.
            if !is_static {
                evidence.slots[index] = ArgumentSlot::Converted { ty, value: None };
                return Ok(());
            }
            if param.declares_type() {
                return Ok(());
            }
            let value = self.specialization_constant(arg.value, val, plan, span)?;
            if value.is_none() && param.binder == ParameterBinder::TypeParameter {
                return Err(invalid(
                    self.fragment.expr_span(arg.value),
                    "compile-time parameter requires a constant",
                ));
            }
            (if value.is_some() { ty } else { val.ty }, value)
        } else {
            // A witness closed the callback without a second body probe.
            // Only its consumed prefix follows the final recipe.
            if let Some(mut prior) = evidence.slots[index].suspension()
                && let Some(proc) = prior.callback.take()
            {
                let input = InferredDefault {
                    scope: prior.scope,
                    callback: Some(proc),
                };
                evidence.slots[index] =
                    ArgumentSlot::DefaultProbed(Some(input), is_static.then_some(prior));
            }
            if !is_static {
                if let Some(input) = evidence.slots[index].inferred_default()
                    && let Some(ParameterDefault::Value(source)) = param.default
                {
                    evidence.activated.push((index, DefaultOrigin::Inferred {
                        fragment: source.fragment,
                        input,
                    }));
                }
                return Ok(());
            }
            let default = param
                .default
                .ok_or_else(|| site.missing(index, param, pool))?;
            if let ParameterDefault::Value(source) = default {
                let hint = if self.defer_auto_conversion(header, param)
                    && let Some(fragment) = self.world.signature_fragment(source.fragment)
                    && self.independent_auto(
                        header,
                        param,
                        fragment,
                        LocalExprId::from_u32(source.index),
                    ) {
                    None
                } else {
                    Some(self.default_target(param, &evidence.bindings, span)?)
                };
                let DefaultValue {
                    ty,
                    value,
                    activation,
                    quote: origin,
                } = self.generic_default_evidence(
                    decl,
                    (source, index, Earlier {
                        slots: &mut evidence.slots,
                        quotes: &mut evidence.quotes,
                    }),
                    &evidence.bindings,
                    header,
                    DefaultProbe::Argument(hint),
                    span,
                )?;
                quote = origin;
                if let Some(activation) = activation
                    && value.is_none()
                {
                    evidence.activated.push((index, DefaultOrigin::Evaluated {
                        fragment: source.fragment,
                        scope: activation.scope,
                        inferred: evidence.slots[index].inferred_default(),
                    }));
                }
                (ty.ty(), value)
            } else {
                let ty = self.default_target(param, &evidence.bindings, span)?;
                let Some(ArgSource::DefaultConstant(value)) =
                    self.default_argument(site.inputs.expression(), default, ty, span)?
                else {
                    return Err(invalid(
                        span,
                        "compile-time parameter requires a constant default",
                    ));
                };
                (ty, self.static_actual_value(Some(value)))
            }
        };
        if param.binder == ParameterBinder::TypeParameter {
            let value = value.ok_or_else(|| {
                invalid(span, "compile-time parameter requires a constant default")
            })?;
            let arg = match pool.const_view(value) {
                ConstView::Type(bound) if param.declares_type() => {
                    if evidence.bindings.get(param.name).is_none() {
                        for &(name, restriction) in header.restrictions() {
                            if name == param.name {
                                self.check_restriction(name, restriction, bound, span)?;
                            }
                        }
                    }
                    PolyArg::Type(bound)
                },
                _ => PolyArg::Const(value),
            };
            if !evidence.bindings.bind(param.name, arg) {
                return Err(invalid(span, "conflicting compile-time arguments"));
            }
        }
        if let Some(quote) = quote {
            // Forward demand can convert a later default first.
            let at = evidence.quotes.partition_point(|q| q.index < index);
            evidence.quotes.insert(at, quote);
        }
        evidence.slots[index] = ArgumentSlot::Converted { ty, value };
        Ok(())
    }

    /// A lexical export may need `$T: Type = ...` before
    /// its ordinal turn. Advance independent inputs in declaration order. A
    /// blocked observer (e.g. `$x: T`) is not itself a cycle. A recipe that
    /// reads it must not fall through to a same-named outer declaration.
    pub(super) fn require_type_default(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        owner: usize,
        (exports, position, pending): (&visibility::Exports, usize, &mut visibility::Publications),
    ) -> Checked<Probe<TypeId>> {
        let TemplateCall { header, site, .. } = call;
        let name = header.params[owner].name;
        if let Some(PolyArg::Type(ty)) = evidence.bindings.get(name) {
            return Ok(Probe::Now(ty));
        }
        let mut barrier = None;
        let blocked = self.advance_static_prefix(
            call,
            evidence,
            owner,
            Prefix::Publication(exports, position, pending, &mut barrier),
        )?;
        match (evidence.bindings.get(name), barrier, blocked) {
            (Some(PolyArg::Type(ty)), _, _) => Ok(Probe::Now(ty)),
            (_, Some(after), _) => Ok(Probe::After(after)),
            (_, _, Some(blocked)) => Err(blocked.error),
            _ => Err(invalid(
                site.span,
                format!("cannot resolve the default for `{name}` before the arguments that need its type"),
            ).with_note(jai_core::DiagNote::help(
                "supply the type explicitly or bind the dependent argument before the call",
            ))),
        }
    }

    /// A callback or Type recipe probed ahead of its ordinal turn can
    /// capture intervening static values. Use the existing prefix selection
    /// for those values only; omitted Types have their own demand sites.
    pub(super) fn prepare_static_prefix(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        current: usize,
        index: usize,
        source: NodeRef,
        suspended: &FxHashMap<usize, BlockedProvider>,
    ) -> Checked<Option<BlockedProvider>> {
        let ir = self
            .world
            .signature_fragment(source.fragment)
            .ok_or_else(|| invalid(call.site.span, "default signature source is unavailable"))?;
        let expr = LocalExprId::from_u32(source.index);
        let (literal, arrow) = match ir.expr(expr) {
            ExprView::Procedure { header } => (Some(header), false),
            ExprView::Lambda { header, .. } => (header, true),
            _ if call.header.params[index].declares_type() => (None, false),
            _ => return Ok(None),
        };
        let names: FxHashSet<_> = ir.lexical_inputs(ir.expr_span(expr)).collect();
        if let Some(last) = (current + 1..index).rev().find(|&i| {
            let p = &call.header.params[i];
            matches!(
                p.binder,
                ParameterBinder::TypeParameter | ParameterBinder::AutoBake
            ) && !p.declares_type()
                && !matches!(evidence.slots[i], ArgumentSlot::Converted { .. })
                && (p.using || names.contains(&None) || names.contains(&Some(p.name)))
        }) {
            // Captures are installed before body admission. Do not execute
            // their defaults to find out that admission needs another input.
            let pool = self.pool();
            let param = &call.header.params[index];
            // bind_formal can supply an intervening static argument itself
            // (including an extent). Recheck after conversion in probe_provider.
            let external = |mut needs: SmallVec<[SymId; 4]>| {
                needs.retain(|name| {
                    evidence.bindings.get(*name).is_none()
                        && !call.header.params[current + 1..=last].iter().any(|p| {
                            p.binder == ParameterBinder::TypeParameter
                                && !p.declares_type()
                                && p.name == *name
                        })
                });
                BlockedProvider::missing(needs, param, call.site.span)
            };
            if let Some(pending) = external(provider_inputs(
                pool,
                call.header,
                param.ty,
                &evidence.bindings,
            )) {
                return Ok(Some(pending));
            }
            if let Some(literal) = literal
                && let TypeView::Procedure(sig) = pool.type_view(param.ty)
            {
                let expected = pool.proc_sig(sig);
                let procedure = ir.procedure(literal);
                // Only anonymous (not possibly templated) parameters inherit
                // their omitted types directly from the expected signature.
                if !Self::may_be_generic_literal(ir, procedure) {
                    let mut slot = 0;
                    for p in &procedure.params {
                        if p.spread.is_some() {
                            continue;
                        }
                        if p.ty.is_none()
                            && p.default.is_none()
                            && let Some(&ty) = expected.params.get(slot)
                            && let Some(pending) = external(type_binders(pool, ty))
                        {
                            return Ok(Some(pending));
                        }
                        slot += p.bindings.len().max(1);
                    }
                }
                if arrow
                    && !procedure.explicit_returns
                    && let [result] = expected.returns.as_slice()
                    && procedure.body.contextual_result().is_some()
                    && let Some(pending) = external(type_binders(pool, *result))
                {
                    return Ok(Some(pending));
                }
            }
            return self.advance_static_prefix(
                call,
                evidence,
                last,
                Prefix::Forward(current, suspended),
            );
        }
        Ok(None)
    }

    fn advance_static_prefix(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        owner: usize,
        mut prefix: Prefix<'_>,
    ) -> Checked<Option<BlockedProvider>> {
        let TemplateCall { header, site, .. } = call;
        let mut blocked = FxHashSet::default();
        let mut using = false;
        for (i, p) in header.params[..=owner].iter().enumerate() {
            if !matches!(
                p.binder,
                ParameterBinder::TypeParameter | ParameterBinder::AutoBake
            ) || matches!(evidence.slots[i], ArgumentSlot::Converted { .. })
                || (p.declares_type() && evidence.bindings.get(p.name).is_some())
            {
                continue;
            }
            if let Prefix::Forward(current, suspended) = prefix {
                if p.declares_type() {
                    continue;
                }
                if i <= current || suspended.contains_key(&i) {
                    blocked.insert(p.name);
                    using |= p.using;
                    continue;
                }
            }
            let ready = type_binders(self.pool(), p.ty)
                .iter()
                .all(|&n| evidence.bindings.get(n).is_some())
                && match site.fixed[i] {
                    Some((source, arg)) => match &mut prefix {
                        Prefix::Publication(exports, position, queue, barrier)
                            if evidence.slots[i].checked().is_none() =>
                        {
                            match self.fragment.expr(arg.value) {
                                ExprView::Literal { .. } => true,
                                ExprView::Ident { backticks: 0, .. }
                                    if source > *position && !queue.settled(source) =>
                                {
                                    // A read such as *o between the writer and a Type
                                    // name is not itself a publication barrier.
                                    match self.peer_visibility(
                                        call,
                                        queue,
                                        source,
                                        PeerKind::Type,
                                        arg.value,
                                        Some(exports),
                                    )? {
                                        Probe::Now(visible) => visible,
                                        Probe::After(after) => {
                                            **barrier = (**barrier).max(Some(after));
                                            false
                                        },
                                    }
                                },
                                _ => false,
                            }
                        },
                        _ => true,
                    },
                    None => {
                        if !blocked.is_empty()
                            && let Some(ParameterDefault::Value(source)) = p.default
                        {
                            let ir = self
                                .world
                                .signature_fragment(source.fragment)
                                .expect("default recipe");
                            let id = LocalExprId::from_u32(source.index);
                            !ir.lexical_inputs(ir.expr_span(id))
                                .any(|input| input.is_none_or(|n| using || blocked.contains(&n)))
                        } else {
                            true
                        }
                    },
                };
            if ready {
                if site.fixed[i].is_none() {
                    let (before, queue) = match &mut prefix {
                        Prefix::Publication(_, position, queue, _) => {
                            (*position, Some(&mut **queue))
                        },
                        Prefix::Forward(..) => (site.inputs.args().len(), None),
                    };
                    self.check_observers(call, evidence, i, before, queue)?;
                } else if p.declares_type() {
                    self.bind_supplied_type(call, evidence, i)?;
                }
                let result = self.bind_formal(call, evidence, i);
                if result.is_err()
                    && site.fixed[i].is_none()
                    && let Some(ParameterDefault::Value(source)) = p.default
                {
                    if let Err(waiting) =
                        BlockedProvider::recipe(result, source, &evidence.bindings)?
                    {
                        return Ok(Some(waiting));
                    }
                } else {
                    result?;
                }
            } else {
                blocked.insert(p.name);
                using |= p.using;
            }
        }
        Ok(None)
    }

    /// Only a plain use of an earlier omitted bare pattern must wait.
    /// Use the declaration, never tokens in the recipe, to find the owner.
    pub(super) fn reference_owner(
        &self,
        call: TemplateCall<'_>,
        index: usize,
        param: ParameterHeader,
    ) -> Checked<Option<(SymId, usize)>> {
        if param.stage.binds || call.site.inputs.expression().is_none() {
            return Ok(None);
        }
        let TypeView::PolymorphicVar(name) = self.pool().type_view(param.ty) else {
            return Ok(None);
        };
        let Some(owner) = call.omitted_owner(name) else {
            return Ok(None);
        };
        if call.priority(owner) >= call.priority(index)
            || call.header.params[owner].ty != param.ty
            || call.is_output(owner)
        {
            return Ok(None);
        }
        Ok(matches!(
            self.default_binding(call.header, owner, call.site.span)?,
            Some(DefaultBinding::Evidence(DefaultProvider::InferType(_)))
        )
        .then_some((name, owner)))
    }

    /// An independent owner can quote an observer `x: T`, or give `xx`
    /// its provisional context. Never ask a dependent default `y: $T = x`
    /// to choose its own input, or bind an ordinary value to its fallback.
    pub(super) fn independent_default(
        &mut self,
        call: TemplateCall<'_>,
        name: SymId,
        bindings: &PolyBindings,
    ) -> Checked<Option<DefaultType>> {
        let TemplateCall {
            decl, header, site, ..
        } = call;
        let Some(index) = call.omitted_owner(name) else {
            return Ok(None);
        };
        let Some(DefaultBinding::Evidence(DefaultProvider::InferType(source))) =
            self.default_binding(header, index, site.span)?
        else {
            return Ok(None);
        };
        let fragment = self
            .world
            .signature_fragment(source.fragment)
            .expect("default recipe");
        let expr = LocalExprId::from_u32(source.index);
        if !matches!(fragment.expr(expr), ExprView::Quoted { .. })
            && fragment
                .lexical_inputs(fragment.expr_span(expr))
                .any(|input| {
                    input.is_none_or(|input| {
                        input == name
                            || header.params[..index]
                                .iter()
                                .any(|p| p.using || p.name == input)
                    })
                })
        {
            return Ok(None);
        }
        let result = self.generic_default_evidence(
            decl,
            (source, index, Earlier::default()),
            bindings,
            header,
            DefaultProbe::InferType,
            site.span,
        );
        let Ok(DefaultValue { ty, .. }) = BlockedProvider::recipe(result, source, bindings)? else {
            // A publication hint cannot force an unresolved prefix.
            return Ok(None);
        };
        if self.pool().type_view(header.params[index].ty) == TypeView::PolymorphicVar(name) {
            return Ok(Some(ty));
        }
        let mut probe = PolyBindings::default();
        if self.projection_fact(site.span, |world, reader| {
            unify_poly_type(world, header.params[index].ty, ty.ty(), &mut probe, reader)
        })? && let Some(PolyArg::Type(ty)) = probe.get(name)
        {
            return Ok(Some(DefaultType::Typed(ty)));
        }
        Ok(None)
    }

    /// A quote can escape its default before later Types are grounded. Reuse
    /// its own row, filling only missing Types and projecting earlier quotes
    /// already present there. No static argument or recipe is evaluated here.
    pub(super) fn project_default_quotes(
        &mut self,
        decl: DefId,
        header: &ProcedureHeader,
        names: &[SymId],
        bindings: &PolyBindings,
        prefix: &mut [DefaultQuote],
        span: TextRange,
    ) -> Checked<DefaultQuotes> {
        let pool = self.pool();
        let mut quotes = DefaultQuotes::default();
        if prefix.is_empty() {
            return Ok(quotes);
        }
        let types = bound_types(names, bindings);
        for (predecessors, quote) in prefix.iter_mut().enumerate() {
            let epoch = QuoteEpoch {
                types,
                predecessors,
            };
            let index = quote.index;
            let position = quote.position;
            let (site, original, value, scope) = match quote.origin {
                QuoteOrigin::Forward(formal) => {
                    let i = quotes
                        .0
                        .binary_search_by_key(&formal, |q| q.index)
                        .expect("earlier quote");
                    let source = quotes.0[i];
                    quotes.0.push(ProjectedQuote {
                        index,
                        position,
                        ..source
                    });
                    continue;
                },
                QuoteOrigin::Direct {
                    site,
                    epoch: saved,
                    inputs,
                    value,
                    scope,
                } => {
                    if saved == epoch {
                        quotes.0.push(ProjectedQuote {
                            index,
                            position,
                            value,
                            scope,
                        });
                        continue;
                    }
                    (site, inputs, value, scope)
                },
            };
            let saved = pool.modify_inputs(original);
            let mut row = SmallVec::<[_; 4]>::from_slice(saved);
            for (input, &name) in row.iter_mut().zip(names) {
                if input.is_none()
                    && let Some(ty @ PolyArg::Type(_)) = bindings.get(name)
                {
                    *input = Some(ty);
                }
            }
            quotes.update(&mut row);
            let (inputs, value, scope) = if row.as_slice() == saved {
                (original, value, scope)
            } else {
                let Some(ParameterDefault::Value(source)) = header.params[index].default else {
                    unreachable!("authored quote")
                };
                let inputs = pool.intern_modify_inputs(&row);
                let owner = self
                    .fact(
                        span,
                        self.world.default_scope(crate::DefaultScope {
                            decl,
                            inputs,
                            retry: None,
                        }),
                    )?
                    .ok_or_else(|| invalid(span, "default signature scope is unavailable"))?;
                let mut projected = PolyBindings::default();
                for (&name, &arg) in names.iter().zip(&row) {
                    if let Some(arg) = arg {
                        projected.bind(name, arg);
                    }
                }
                let recipe = Recipe {
                    slot: None,
                    source,
                    fragment: self
                        .world
                        .signature_fragment(source.fragment)
                        .expect("default recipe"),
                    index,
                    inputs: Some(inputs),
                    scope: owner,
                    names,
                    quotes: &quotes,
                };
                let value = self
                    .probe_default(
                        decl,
                        recipe,
                        &projected,
                        header,
                        DefaultProbe::Capture(site),
                        span,
                    )?
                    .value
                    .expect("captured quote");
                (inputs, value, owner)
            };
            // Publish only after successful capture. The next projection can
            // start here: filling Types and replacing quotes preserve presence.
            quote.origin = QuoteOrigin::Direct {
                site,
                epoch,
                inputs,
                value,
                scope,
            };
            quotes.0.push(ProjectedQuote {
                index,
                position,
                value,
                scope,
            });
        }
        Ok(quotes)
    }

    /// Probe the declaration's signature, not the caller's local names. Runtime
    /// defaults supply type evidence only. Baked callbacks and `$$` defaults
    /// also need value evidence before the enclosing instance can be selected.
    fn generic_default_evidence(
        &mut self,
        decl: DefId,
        (source, index, earlier): (NodeRef, usize, Earlier<'_>),
        bindings: &PolyBindings,
        header: &ProcedureHeader,
        probe: DefaultProbe,
        span: TextRange,
    ) -> Checked<DefaultValue> {
        let fragment = self
            .world
            .signature_fragment(source.fragment)
            .ok_or_else(|| invalid(span, "default signature source is unavailable"))?;
        let expr = LocalExprId::from_u32(source.index);
        let literal = matches!(fragment.expr(expr), ExprView::Literal { .. });
        let pool = self.pool();
        let names = if literal {
            SmallVec::new()
        } else {
            header.binders(pool)
        };
        let prefix = earlier
            .slots
            .get(..if literal { 0 } else { index })
            .unwrap_or_default();
        let count = earlier.quotes.partition_point(|q| q.index < prefix.len());
        let quotes = self.project_default_quotes(
            decl,
            header,
            &names,
            bindings,
            &mut earlier.quotes[..count],
            span,
        )?;
        let inputs = if !literal {
            // A known Type is visible across the signature. Give #run the
            // same type bindings as the probe, but only earlier static values.
            let hidden: FxHashSet<_> = header.params[index..]
                .iter()
                .filter(|p| p.binder == ParameterBinder::TypeParameter)
                .map(|p| p.name)
                .filter(|&name| matches!(bindings.get(name), Some(PolyArg::Const(_))))
                .collect();
            let mut row = names
                .iter()
                .map(|&name| bindings.get(name).filter(|_| !hidden.contains(&name)))
                .collect::<SmallVec<[_; 4]>>();
            row.extend(
                header
                    .params
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p.binder == ParameterBinder::AutoBake)
                    .map(|(i, _)| prefix.get(i).and_then(ArgumentSlot::auto_binding)),
            );
            quotes.update(&mut row);
            Some(pool.intern_modify_inputs(&row))
        } else {
            None
        };
        let slot = earlier.slots.get_mut(index);
        let scope = if let Some(inputs) = inputs {
            let retry = slot
                .as_deref()
                .and_then(ArgumentSlot::suspension)
                .filter(|prior| bindings.get(prior.missing).is_some())
                .map(|prior| (source, prior.scope));
            self.fact(
                span,
                self.world.default_scope(crate::DefaultScope {
                    decl,
                    inputs,
                    retry,
                }),
            )?
        } else {
            self.world.signature_scope(decl)
        }
        .ok_or_else(|| invalid(span, "default signature scope is unavailable"))?;
        let recipe = Recipe {
            source,
            fragment,
            index,
            inputs,
            scope,
            slot,
            names: &names,
            quotes: &quotes,
        };
        self.probe_default(decl, recipe, bindings, header, probe, span)
    }

    fn probe_default(
        &mut self,
        decl: DefId,
        recipe: Recipe<'a, '_>,
        bindings: &PolyBindings,
        header: &ProcedureHeader,
        probe: DefaultProbe,
        span: TextRange,
    ) -> Checked<DefaultValue> {
        let Recipe {
            slot,
            source,
            fragment,
            index,
            inputs,
            scope,
            names,
            quotes,
        } = recipe;
        let expr = LocalExprId::from_u32(source.index);
        let pool = self.pool();
        let constant = header.params[index].binder == ParameterBinder::TypeParameter;
        let parent = self.default_inference;
        if std::iter::successors(parent, |site| site.parent).any(|site| site.source == source) {
            return Err(invalid(span, "cyclic default type inference"));
        }
        let active = DefaultInference {
            inferred: slot.as_deref().and_then(ArgumentSlot::inferred_default),
            retain_sites: std::cell::Cell::new(false),
            suspended_arrow: std::cell::Cell::new(None),
            folding: matches!(probe, DefaultProbe::Argument(_)),
            source,
            parent,
            constant,
        };
        let mut draft = BodyDraft::default();
        let mut check = BodyChecker::new(
            self.world,
            fragment,
            source.fragment,
            scope,
            self.consumer,
            &mut draft,
        );
        check.default_inference = Some(&active);
        check.demand = ExpressionDemand::TypeQuery;
        for &name in names {
            if let Some(PolyArg::Type(ty)) = bindings.get(name) {
                check.seed_type_parameter(name, ty);
            }
        }
        let result = (|| {
            let mut prefix = SmallVec::<[_; 4]>::new();
            let row = inputs.map_or(&[][..], |id| pool.modify_inputs(id));
            let mut automatic = row[names.len()..].iter();
            let mut projected = quotes.0.iter().peekable();
            for (i, param) in header.params[..if inputs.is_some() { index } else { 0 }]
                .iter()
                .enumerate()
            {
                let quote = projected.next_if(|q| q.index == i);
                let arg = match param.binder {
                    ParameterBinder::AutoBake => *automatic.next().expect("automatic input"),
                    ParameterBinder::TypeParameter => match quote {
                        Some(q) => row[q.position],
                        None => bindings.get(param.name),
                    },
                    _ => None,
                };
                // A prefix binding shadows outer declarations even when its
                // type is never demanded. `using` needs the shape up front.
                if !param.using && matches!(param.name, SymId::EMPTY | SymId::UNDERSCORE) {
                    continue;
                }
                if header.has_modify
                    && param.binder == ParameterBinder::Runtime
                    && !param.using
                    && let Some(ty) = ReceiverType::capture(pool, param.ty, bindings)
                {
                    check.draft.bind_name(param.name, LocalName::Incoming {
                        ty,
                        scope,
                        interface: param.interface,
                    });
                    continue;
                }
                // Leave a missing Type to the declaration scope instead of
                // masking it with a runtime local in the prefix.
                if param.declares_type() && arg.is_none() {
                    continue;
                }
                let ty = match arg {
                    Some(PolyArg::Type(ty))
                        if param.binder == ParameterBinder::AutoBake
                            && header.has_modify
                            && aggregate_destination(pool, param.ty) =>
                    {
                        ty
                    },
                    // This reader is in the declaration fragment. Its
                    // outer call site is attached when a request escapes.
                    _ => check
                        .generic_hint(param.ty, bindings, fragment.expr_span(expr))?
                        .unwrap_or(param.ty),
                };
                let constant = match arg {
                    Some(PolyArg::Const(value)) => Some(value),
                    Some(PolyArg::Type(ty)) if param.binder == ParameterBinder::TypeParameter => {
                        Some(check.pool().intern_const(ConstView::Type(ty)))
                    },
                    _ => None,
                };
                prefix.push(((param.name, ty, param.using, param.interface), constant));
            }
            check.seed_default_prefix(expr, prefix.into_iter())?;
            match probe {
                DefaultProbe::Capture(site) => check.captured_code(
                    CodeSite::Quoted(check.expression_site(site)),
                    fragment.expr_span(site),
                    None,
                ),
                DefaultProbe::InferType => check.inferred_default_value(expr),
                DefaultProbe::Check(ty) => {
                    check.demand = ExpressionDemand::InferArgument;
                    check.check_expected(expr, ExpectedType::Concrete(ty))
                },
                DefaultProbe::Callback(ty) => {
                    // A partially known callback can supply missing types even
                    // before its preceding value arguments have been bound.
                    check.fold = false;
                    check.demand = ExpressionDemand::InferDefault;
                    check.evaluation = EvaluationContext::Static;
                    check.expr(expr, ty.map_or(ExpectedType::None, ExpectedType::Concrete))
                },
                DefaultProbe::Argument(Some(ty)) if constant => {
                    check.demand = ExpressionDemand::InferDefault;
                    let val = check.check_static(expr, ExpectedType::Concrete(ty))?;
                    Ok(if check.static_actual_value(val.known()).is_some() {
                        val
                    } else {
                        Val::new(val.ty)
                    })
                },
                DefaultProbe::Argument(hint) => {
                    check.demand = ExpressionDemand::InferDefault;
                    let provisional = check.defer_auto_conversion(header, &header.params[index]);
                    let at = fragment.expr_span(expr);
                    let val = match hint {
                        Some(to) if provisional && to != TypeId::CODE => {
                            check.incoming_operand(expr, to)?
                        },
                        _ => check.expr(
                            expr,
                            hint.map_or(ExpectedType::None, ExpectedType::Concrete),
                        )?,
                    };
                    if provisional
                        && let Some(observed) = check.auto_observation(
                            val,
                            header.params[index].ty,
                            bindings,
                            ConversionMode::Implicit,
                            at,
                        )?
                    {
                        // The selected instance checks the runtime recipe
                        // against the final type, resuming any active #run.
                        return Ok(observed);
                    }
                    let ty = match hint {
                        Some(ty) => ty,
                        None => check.default_target(
                            &header.params[index],
                            bindings,
                            fragment.expr_span(expr),
                        )?,
                    };
                    let plan = check
                        .plan(val, ty, ConversionMode::Implicit, at)?
                        .ok_or_else(|| check.conversion_error(at, val, ty, None))?;
                    let value = check.specialization_constant(expr, val, plan, at)?;
                    // Boxing a constant as Any also selects the runtime
                    // branch. Report the operand type, just as for a
                    // written argument; only captures use the destination.
                    Ok(value.map_or_else(|| Val::new(val.ty), |value| Val::constant(ty, value)))
                },
            }
        })();
        if let Some(local) = check.draft.take_local_admission() {
            self.draft.local_admission = Some(local);
        }
        self.draft.bypasses.extend(check.take_bypasses());
        self.draft.reads.extend(check.draft.reads.as_slice());
        result
            // Only completed binding facts cross this boundary, never the
            // default checker's temporary expression or conversion evidence.
            .map(|val| {
                let callback = if matches!(probe, DefaultProbe::Callback(_))
                    && matches!(fragment.expr(expr), ExprView::Lambda { .. })
                    && let Some(value) = val.known()
                    && let ConstView::Proc(proc) = pool.const_view(value)
                    && self.world.has_inferred_inputs(proc)
                {
                    Some(proc)
                } else {
                    None
                };
                let quote = if matches!(probe, DefaultProbe::Argument(_))
                    && let Some(value) = val.known()
                    && matches!(pool.const_view(value), ConstView::Code(_))
                {
                    // A choice can create a quote or forward an earlier one.
                    // Retain the selected occurrence, never rerun the selector.
                    let site = check
                        .draft
                        .rows
                        .values
                        .iter()
                        .rev()
                        .find_map(|&(id, result)| {
                            (result == value
                                && matches!(fragment.expr(id), ExprView::Quoted { .. }))
                            .then_some(id)
                        });
                    let origin = if let Some(site) = site {
                        Some(QuoteOrigin::Direct {
                            site,
                            epoch: QuoteEpoch {
                                types: bound_types(names, bindings),
                                predecessors: quotes.0.len(),
                            },
                            inputs: inputs.expect("quoted default"),
                            value,
                            scope,
                        })
                    } else {
                        quotes
                            .0
                            .iter()
                            .find(|q| q.value == value)
                            .map(|q| QuoteOrigin::Forward(q.index))
                    };
                    origin.map(|origin| DefaultQuote::new(header, names, index, origin))
                } else {
                    None
                };
                DefaultValue {
                    quote,
                    ty: if matches!(probe, DefaultProbe::InferType) {
                        val.default_type(pool)
                    } else {
                        DefaultType::Typed(val.ty)
                    },
                    value: val.known(),
                    activation: (active.retain_sites.get() || callback.is_some())
                        .then_some(InferredDefault { scope, callback }),
                }
            })
            .map_err(|mut error| {
                // A nested default can read an outer binder with the same
                // spelling. Only its declaring activation can request it.
                if let CheckError::Wait(WaitTarget::InferenceInput(owner, name), _) = error
                    && (owner == scope || quotes.0.iter().any(|q| q.scope == owner))
                {
                    if let Some(slot) = slot
                        && bindings.get(name).is_none()
                    {
                        slot.suspend(SuspendedDefault {
                            scope,
                            missing: name,
                            callback: active.suspended_arrow.get(),
                        });
                    }
                    error = CheckError::callback_context(
                        fragment.expr_span(expr),
                        check.expression_site(expr),
                        CallbackContextKind::DefaultInput(name),
                        vec![name],
                    );
                }
                if let CheckError::Wait(wait, operand) = error
                    && wait.activates_default(scope)
                {
                    let wait = self.world.default_wait(decl, scope, source, operand, wait);
                    return CheckError::Wait(wait, span);
                }
                error.with_inline_site(
                    fragment.file(),
                    (self.fragment.file(), span),
                    "default type required by this call",
                )
            })
    }

    /// Classify before requesting any other bindings. Context-dependent
    /// defaults can leave a slot for #modify but cannot supply a type.
    pub(super) fn default_binding(
        &self,
        header: &ProcedureHeader,
        index: usize,
        span: TextRange,
    ) -> Checked<Option<DefaultBinding>> {
        let param = &header.params[index];
        let Some(ParameterDefault::Value(source)) = param.default else {
            return Ok(None);
        };
        let ty = self.pool().type_view(param.ty);
        Ok(match param.binder {
            ParameterBinder::TypeParameter if matches!(ty, TypeView::Procedure(_)) => {
                Some(DefaultBinding::Evidence(DefaultProvider::Callback(source)))
            },
            ParameterBinder::Runtime
            | ParameterBinder::AutoBake
            | ParameterBinder::TypeParameter
                if param.stage.binds =>
            {
                let fragment = self
                    .world
                    .signature_fragment(source.fragment)
                    .ok_or_else(|| invalid(span, "default signature source is unavailable"))?;
                let expr = LocalExprId::from_u32(source.index);
                if let ExprView::Procedure { header: literal }
                | ExprView::Lambda {
                    header: Some(literal),
                    ..
                } = fragment.expr(expr)
                    && (matches!(ty, TypeView::Procedure(_))
                        || (matches!(ty, TypeView::PolymorphicVar(_))
                            && Self::self_typed_literal(fragment, fragment.procedure(literal))))
                {
                    Some(DefaultBinding::Evidence(DefaultProvider::Callback(source)))
                } else if !contextual_actual(fragment, expr) {
                    Some(DefaultBinding::Evidence(DefaultProvider::InferType(source)))
                } else if param.binder != ParameterBinder::TypeParameter
                    && header.has_modify
                    && let TypeView::PolymorphicVar(name) = ty
                {
                    Some(DefaultBinding::Hook(name))
                } else {
                    None
                }
            },
            _ => None,
        })
    }

    pub(super) fn infer_default_binding(
        &mut self,
        call: TemplateCall<'_>,
        index: usize,
        provider: DefaultProvider,
        evidence: &mut Evidence,
    ) -> Checked<ArgumentSlot> {
        let TemplateCall {
            decl, header, site, ..
        } = call;
        let span = site.span;
        let param = &header.params[index];
        let source = match provider {
            DefaultProvider::InferType(source) => source,
            DefaultProvider::Callback(source) => {
                return self.infer_callback_default(
                    call,
                    index,
                    source,
                    &mut evidence.bindings,
                    Earlier {
                        slots: &mut evidence.slots,
                        quotes: &mut evidence.quotes,
                    },
                );
            },
        };
        let owner = match self.pool().type_view(param.ty) {
            TypeView::PolymorphicVar(name) if evidence.references(name) => Some(name),
            _ => None,
        };
        if owner.is_some() {
            self.check_observers(call, evidence, index, site.inputs.args().len(), None)?;
        }
        let DefaultValue { ty, activation, .. } = self.generic_default_evidence(
            decl,
            (source, index, Earlier {
                slots: &mut evidence.slots,
                quotes: &mut evidence.quotes,
            }),
            &evidence.bindings,
            header,
            DefaultProbe::InferType,
            span,
        )?;
        if let (DefaultType::Fallback(_), Some(name)) = (ty, owner)
            && self.infer_references(call, name, evidence)?
        {
            return Ok(ArgumentSlot::DefaultProbed(activation, None));
        }
        self.bind_default_type(call, index, ty.ty(), activation, &mut evidence.bindings)
    }

    pub(super) fn infer_references(
        &mut self,
        call: TemplateCall<'_>,
        name: SymId,
        evidence: &mut Evidence,
    ) -> Checked<bool> {
        let site = call.site;
        let Some(row) = evidence.forward.get_mut(&name) else {
            return Ok(false);
        };
        let mut references = std::mem::take(&mut row.references);
        // Formal priority chooses the witness. The journal restores the
        // written prefix independently, including for a middle pack.
        references.sort_unstable_by_key(|&slot| call.priority(slot));
        // No destination yet. Use exactly the usual written evidence
        // (including spreads, type sets and late literal ranking).
        let start = evidence.late_literals.len();
        let mut journal = std::mem::take(&mut evidence.journal);
        journal.at_sources(
            self,
            references
                .into_iter()
                .map(|slot| (site.supplied(slot).0, slot)),
            |this, _, slot| {
                let arg = site.supplied(slot).1;
                if !contextual_actual(this.fragment, arg.value) {
                    this.supplied_evidence(call, evidence, slot, None)?;
                }
                Ok(())
            },
        )?;
        evidence.journal = journal;
        evidence.settle_literals(start);
        self.check_restrictions(call.header, &evidence.bindings, site.span)?;
        Ok(evidence.bindings.get(name).is_some())
    }

    pub(super) fn infer_callback_default(
        &mut self,
        call: TemplateCall<'_>,
        index: usize,
        source: NodeRef,
        bindings: &mut PolyBindings,
        earlier: Earlier<'_>,
    ) -> Checked<ArgumentSlot> {
        let hint = self.partial_proc_hint(
            call.header,
            &call.header.params[index],
            bindings,
            call.site.span,
        )?;
        let DefaultValue { ty, activation, .. } = self.generic_default_evidence(
            call.decl,
            (source, index, earlier),
            bindings,
            call.header,
            DefaultProbe::Callback(hint),
            call.site.span,
        )?;
        self.bind_default_type(call, index, ty.ty(), activation, bindings)
    }

    fn bind_default_type(
        &mut self,
        call: TemplateCall<'_>,
        index: usize,
        ty: TypeId,
        activation: Option<InferredDefault>,
        bindings: &mut PolyBindings,
    ) -> Checked<ArgumentSlot> {
        let header = call.header;
        let span = call.site.span;
        let param = &header.params[index];
        if !self.match_argument_type(
            param.ty,
            ty,
            bindings,
            match projection_check(header, param) {
                // A typed default can itself be the only source of a slot.
                ProjectionCheck::BeforeSignature
                    if matches!(
                        self.pool().type_view(param.ty),
                        TypeView::TemplateMember { .. }
                    ) =>
                {
                    ProjectionCheck::Now
                },
                mode => mode,
            },
            span,
        )? {
            return Err(invalid(
                span,
                "default does not match the generic type pattern",
            ));
        }
        self.check_restrictions(header, bindings, span)?;
        Ok(ArgumentSlot::DefaultProbed(activation, None))
    }
}
