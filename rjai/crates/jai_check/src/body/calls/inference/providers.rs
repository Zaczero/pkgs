//! Resolve supplied and default callbacks only when their input types are known.

use super::*;

impl BlockedProvider {
    pub(super) fn recipe<T>(
        result: Checked<T>,
        source: NodeRef,
        bindings: &PolyBindings,
    ) -> Checked<Result<T, Self>> {
        let site = jai_ir::ExprRef {
            fragment: source.fragment,
            id: LocalExprId::from_u32(source.index),
        };
        Self::at_site(result, site, bindings)
    }

    /// Only a request at this exact admission site may suspend it. A
    /// nested callback error or a wait must escape unmodified.
    fn at_site<T>(
        result: Checked<T>,
        site: jai_ir::ExprRef,
        bindings: &PolyBindings,
    ) -> Checked<Result<T, Self>> {
        match result {
            Ok(slot) => Ok(Ok(slot)),
            Err(CheckError::Invalid(at, CheckReason::CallbackContext(mut context), details))
                if context.site == site =>
            {
                let mut needs = std::mem::take(&mut context.inputs);
                needs.retain(|&name| bindings.get(name).is_none());
                let error = CheckError::Invalid(at, CheckReason::CallbackContext(context), details);
                if needs.is_empty() {
                    return Err(error);
                }
                Ok(Err(BlockedProvider { needs, error }))
            },
            Err(error) => Err(error),
        }
    }

    pub(super) fn missing(
        needs: SmallVec<[SymId; 4]>,
        param: &ParameterHeader,
        span: TextRange,
    ) -> Option<Self> {
        let name = needs.first()?;
        let error = invalid(
            span,
            format!("cannot infer `${name}` for argument `{}`", param.name),
        );
        Some(Self {
            needs: needs.into_vec(),
            error,
        })
    }
}

impl<'a> BodyChecker<'a, '_> {
    pub(super) fn pattern_error(
        &self,
        decl: DefId,
        param: &ParameterHeader,
        argument: LocalExprId,
        actual: TypeId,
    ) -> CheckError {
        CheckError::Invalid(
            self.fragment.expr_span(argument),
            CheckReason::Pattern {
                decl,
                name: param.name,
                actual,
            },
            None,
        )
    }

    pub(super) fn deferred_actual(
        &mut self,
        call: TemplateCall<'_>,
        param: &ParameterHeader,
        (source, arg): (usize, CallArg),
        checked: Option<Val>,
        bindings: &mut PolyBindings,
        journal: &mut visibility::Journal,
    ) -> Checked<Val> {
        let TemplateCall {
            decl, header, site, ..
        } = call;
        let span = site.span;
        let mut check = |this: &mut Self, expected| {
            if let Some(val) = checked {
                return Ok(val);
            }
            let probe =
                |this: &mut Self| this.inference_actual(call, param, (source, arg), expected);
            journal.at_source(this, source, |this| {
                if header.has_modify && param.binder == ParameterBinder::Runtime {
                    this.infer_signature(probe)
                } else {
                    probe(this)
                }
            })
        };
        let is_anon = matches!(
            self.fragment.expr(arg.value),
            ExprView::Lambda { .. } | ExprView::Procedure { .. }
        );
        // A reference that had to wait for a prerequisite should use the
        // completed destination when available, not reopen its pattern.
        let partial = if param.stage.binds && self.independent_callback(param, arg.value) {
            Some(param.ty)
        } else if (!param.stage.projects_slot
            || (checked.is_none() && contextual_actual(self.fragment, arg.value)))
            && let Some(ty) = self.generic_hint(param.ty, bindings, span)?
        {
            return check(self, ExpectedType::Concrete(ty));
        } else if is_anon
            || matches!(self.pool().type_view(param.ty), TypeView::Procedure(_))
            || !contextual_actual(self.fragment, arg.value)
        {
            self.partial_proc_hint(header, param, bindings, span)?
        } else {
            let binder = type_binders(self.pool(), param.ty)
                .into_iter()
                .find(|&name| bindings.get(name).is_none());
            let what = binder.map_or_else(|| "a type".into(), |name| format!("`${name}`"));
            let mut error = invalid(
                self.fragment.expr_span(arg.value),
                format!("cannot infer {what} from argument `{}`", param.name),
            );
            if self.fragment.is_dotless_enum_mask(arg.value) {
                error = error.with_note(jai_core::DiagNote::help(
                    "qualify the member with its enum type",
                ));
            } else if matches!(self.fragment.expr(arg.value), ExprView::Cast {
                ty: None,
                ..
            }) {
                error = error.with_note(jai_core::DiagNote::help(
                    "replace `xx` with `cast(<type>)` to specify the argument type",
                ));
            }
            return Err(error);
        };
        let val = check(
            self,
            partial.map_or(ExpectedType::None, ExpectedType::Concrete),
        )?;
        // The provider is needed for a binding, not merely a conversion.
        // Independent evidence may have settled the entire destination;
        // in that case ordinary argument conversion is sufficient.
        let mut projections = projection_check(header, param);
        if projections == ProjectionCheck::BeforeSignature
            && (matches!(
                self.pool().type_view(param.ty),
                TypeView::TemplateMember { .. }
            ) || matches!(
                self.argument_pattern(param, val.ty),
                ArgumentPattern::Projected(..)
            ))
        {
            if type_binders(self.pool(), param.ty)
                .iter()
                .all(|&n| bindings.get(n).is_some())
            {
                return Ok(val);
            }
            projections = if self.defer_auto_conversion(header, param) && !val.can_capture() {
                // A runtime $$ supplies only its incoming type to #modify.
                ProjectionCheck::AfterModify
            } else {
                ProjectionCheck::Now
            };
        }
        if self.deduce_argument(
            param,
            val.ty.default_literal_type(),
            projections,
            &[],
            bindings,
            span,
        )? != Deduction::Matched
        {
            return Err(self.pattern_error(decl, param, arg.value, val.ty));
        }
        Ok(val)
    }

    fn mask_hint(
        &mut self,
        header: &ProcedureHeader,
        name: SymId,
        bindings: &mut PolyBindings,
        span: TextRange,
    ) -> Checked<()> {
        if bindings.get(name).is_none()
            && let Some(ty) =
                self.type_set_hint(header.restrictions(), name, TypeSetInput::EnumMember, span)?
        {
            bindings.bind(name, PolyArg::Type(ty));
            self.check_restrictions(header, bindings, span)?;
        }
        Ok(())
    }

    /// Only a request for context at this callback's own admission site
    /// can be deferred. In particular, never replay a failure in its body,
    /// its hook or a nested expression. No binding has been committed yet.
    fn probe_provider(
        &mut self,
        header: &ProcedureHeader,
        site: jai_ir::ExprRef,
        param: &ParameterHeader,
        span: TextRange,
        bindings: &mut PolyBindings,
        probe: impl FnOnce(&mut Self, &mut PolyBindings) -> Checked<ArgumentSlot>,
    ) -> Checked<Result<ArgumentSlot, BlockedProvider>> {
        // An observer such as (A.Item) -> $T cannot be checked until A is
        // known. In (A) -> A.Item the callback can supply A itself.
        let needs = provider_inputs(self.pool(), header, param.ty, bindings);
        if let Some(pending) = BlockedProvider::missing(needs, param, span) {
            return Ok(Err(pending));
        }
        let result = self.transaction(|this| probe(this, bindings));
        BlockedProvider::at_site(result, site, bindings)
    }

    fn supplied_provider(
        &mut self,
        call: TemplateCall<'_>,
        param: &ParameterHeader,
        actual: (usize, CallArg),
        checked: Option<Val>,
        bindings: &mut PolyBindings,
        journal: &mut visibility::Journal,
    ) -> Checked<Result<ArgumentSlot, BlockedProvider>> {
        if call.observes_bound(param, || {
            type_binders(self.pool(), param.ty)
                .into_iter()
                .all(|n| bindings.get(n).is_some())
        }) {
            return Ok(Ok(ArgumentSlot::Observer {
                prefix: 0,
                checked: None,
            }));
        }
        self.probe_provider(
            call.header,
            self.expression_site(actual.1.value),
            param,
            self.fragment.expr_span(actual.1.value),
            bindings,
            |this, bindings| {
                let val = this.deferred_actual(call, param, actual, checked, bindings, journal)?;
                this.check_restrictions(call.header, bindings, call.site.span)?;
                Ok(ArgumentSlot::Checked(val))
            },
        )
    }

    // All omitted defaults have been visited. Only deferred providers can
    // supply new types. Wake a blocked site on new evidence, not on every
    // round through the argument list. A chain need not grow the Rust stack.
    pub(super) fn finish_deferred(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
    ) -> Checked<()> {
        let header = call.header;
        let span = call.site.span;
        let pool = self.pool();
        let slots = &mut evidence.slots;
        let bindings = &mut evidence.bindings;
        let deferred = &evidence.deferred;
        if !header.restrictions().is_empty() {
            for &i in deferred {
                if let ArgumentSlot::Deferred(DeferredKind::Mask(name)) = slots[i] {
                    self.mask_hint(header, name, bindings, span)?;
                }
            }
        }
        let mut blocked = FxHashMap::<usize, BlockedProvider>::default();
        let mut waiting = FxHashMap::<SymId, SmallVec<[usize; 2]>>::default();
        let mut ready = std::collections::VecDeque::new();
        let mut initial = deferred.iter().copied();
        while let Some(i) = initial.next().or_else(|| ready.pop_front()) {
            if !matches!(
                slots[i],
                ArgumentSlot::Deferred(DeferredKind::Provider(_) | DeferredKind::Projection(_))
            ) || blocked.get(&i).is_some_and(|prior| !prior.ready(bindings))
            {
                continue;
            }
            let (param, actual) = call.supplied(pool, i);
            match self.supplied_provider(
                call,
                &param,
                actual,
                slots[i].checked(),
                bindings,
                &mut evidence.journal,
            )? {
                Ok(slot) => {
                    slots[i] = slot;
                    blocked.remove(&i);
                    if !blocked.is_empty() {
                        for name in deducible_binders(self.pool(), param.ty) {
                            if bindings.get(name).is_some()
                                && let Some(sites) = waiting.remove(&name)
                            {
                                ready.extend(sites);
                            }
                        }
                    }
                },
                Err(pending) => {
                    for &name in &pending.needs {
                        waiting.entry(name).or_default().push(i);
                    }
                    blocked.insert(i, pending);
                },
            }
        }
        for &i in deferred {
            if let Some(pending) = blocked.remove(&i) {
                return Err(pending.error);
            }
            if matches!(slots[i], ArgumentSlot::Deferred(_)) {
                let (param, actual) = call.supplied(pool, i);
                slots[i] = ArgumentSlot::Checked(self.deferred_actual(
                    call,
                    &param,
                    actual,
                    slots[i].checked(),
                    bindings,
                    &mut evidence.journal,
                )?);
            }
        }
        Ok(())
    }

    /// An ordinal conversion can need a type even with a closed destination.
    /// A recipe can resume only on real progress. Never retry a supplied
    /// operand or infer prerequisites from a diagnostic string.
    pub(super) fn resolve_recipe<T>(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        index: usize,
        mut check: impl FnMut(&mut Self, &mut Evidence) -> Checked<T>,
    ) -> Checked<T> {
        loop {
            let result = check(self, evidence);
            if result.is_ok() || call.site.fixed[index].is_some() {
                return result;
            }
            let Some(ParameterDefault::Value(source)) = call.header.params[index].default else {
                return result;
            };
            let blocked = match BlockedProvider::recipe(result, source, &evidence.bindings)? {
                Ok(value) => return Ok(value),
                Err(blocked) => blocked,
            };
            self.forward_evidence(
                call,
                evidence,
                index,
                &blocked.needs,
                ForwardRequest::Recipe,
            )?;
            if !blocked.ready(&evidence.bindings) {
                return Err(blocked.error);
            }
        }
    }

    /// Pull missing type evidence for a static slot or omitted callback. A future
    /// default can see the converted prefix, not future static values. Its
    /// argument probe and any activation still belong to its own slot.
    pub(super) fn forward_evidence(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        current: usize,
        missing: &[SymId],
        request: ForwardRequest,
    ) -> Checked<()> {
        let TemplateCall { header, site, .. } = call;
        evidence.index_providers(call, self.pool());
        let mapped = site.fixed;
        let span = site.span;
        enum Work {
            Need,
            Fallback,
            Witness,
            Mask,
            Site(usize),
            Inputs(usize),
            Retry(usize),
            Probe(usize, NodeRef),
        }
        let pool = self.pool();
        let mut expanded = FxHashSet::default();
        let mut visiting = FxHashSet::default();
        let mut blocked = FxHashMap::<usize, BlockedProvider>::default();
        let mut work: Vec<_> = missing
            .iter()
            .copied()
            .rev()
            .map(|name| (name, Work::Need, false))
            .collect();
        // Preserve the current callback's chance to supply a concrete type
        // before any future default or deferred observer chooses it.
        if let Some(&ParameterHeader { ty, .. }) = header.params.get(current)
            && (request == ForwardRequest::Callback
                || (matches!(
                    evidence.slots[current],
                    ArgumentSlot::Deferred(DeferredKind::Provider(_))
                ) && matches!(pool.type_view(ty), TypeView::Procedure(_))))
            && let Some(name) = deducible_binders(pool, ty)
                .into_iter()
                .find(|name| missing.contains(name))
        {
            work.push((name, Work::Inputs(current), false));
            work.push((name, Work::Site(current), false));
        }
        while let Some((mut name, action, supplied_only)) = work.pop() {
            if let Work::Probe(index, _) | Work::Retry(index) = action {
                visiting.remove(&index);
            }
            if evidence.bindings.get(name).is_some() {
                if matches!(action, Work::Retry(i) if i == current)
                    && let Some(&next) = missing
                        .iter()
                        .find(|&&dep| evidence.bindings.get(dep).is_none())
                {
                    name = next;
                } else {
                    continue;
                }
            }
            match action {
                Work::Need => {
                    // A supplied fallback can be displaced by concrete
                    // evidence, including a chain of supplied callbacks.
                    // It must not activate a later default speculatively.
                    let weak = evidence.fallback(name);
                    let written = supplied_only || weak;
                    if !expanded.insert((name, written)) {
                        continue;
                    }
                    if !written
                        && let Some(i) = header.type_parameter(name)
                        && mapped[i].is_none()
                    {
                        // Unlike a callback, an explicit Type cannot be
                        // inferred from a use. Its own conversion can in
                        // turn request another Type at the same boundary.
                        if request != ForwardRequest::Recipe || i != current {
                            work.push((name, Work::Inputs(i), written));
                            work.push((name, Work::Site(i), written));
                        }
                        continue;
                    }
                    // LIFO: owner defaults, mask and supplied callbacks,
                    // then their prerequisites. Only an ungrounded recipe
                    // may ask its own references to provide a witness.
                    let row = evidence.forward.get(&name);
                    if weak {
                        work.push((name, Work::Fallback, written));
                    }
                    if !written && evidence.references(name) {
                        work.push((name, Work::Witness, written));
                    }
                    let owners = header
                        .pattern_owner(name)
                        .into_iter()
                        .flatten()
                        .filter(|&i| {
                            !written
                                && (i > current
                                    || (i == current && request != ForwardRequest::Recipe))
                                && mapped[i].is_none()
                        });
                    let callbacks = row.into_iter().flat_map(|r| r.callbacks.iter().copied());
                    for i in callbacks.clone().rev().chain(owners.clone().rev()) {
                        work.push((name, Work::Inputs(i), written));
                    }
                    work.extend(callbacks.rev().map(|i| (name, Work::Site(i), written)));
                    if row.is_some_and(|r| r.mask) {
                        work.push((name, Work::Mask, written));
                    }
                    work.extend(owners.rev().map(|i| (name, Work::Site(i), written)));
                },
                Work::Fallback => {
                    let fallback = evidence
                        .forward
                        .get_mut(&name)
                        .and_then(|row| row.pending.take())
                        .expect("pending literal fallback");
                    evidence.bindings.bind(name, PolyArg::Type(fallback));
                    self.check_restrictions(header, &evidence.bindings, span)?;
                },
                Work::Witness => {
                    if let Some(owner) = call.omitted_owner(name)
                        && ((request == ForwardRequest::Recipe && owner == current)
                            || blocked.get(&owner).is_some_and(|p| p.needs.contains(&name)))
                    {
                        self.infer_references(call, name, evidence)?;
                    }
                },
                Work::Mask => self.mask_hint(header, name, &mut evidence.bindings, span)?,
                Work::Site(i) => {
                    if matches!(
                        evidence.slots[i],
                        ArgumentSlot::Checked(_)
                            | ArgumentSlot::DefaultProbed(..)
                            | ArgumentSlot::Converted { .. }
                    ) || visiting.contains(&i)
                    {
                        continue;
                    }
                    let omitted = matches!(mapped.get(i), Some(None));
                    let (param, actual) = if omitted {
                        (header.params[i], None)
                    } else {
                        let (param, actual) = call.supplied(pool, i);
                        (param, Some(actual))
                    };
                    if blocked
                        .get(&i)
                        .is_some_and(|prior| !prior.ready(&evidence.bindings))
                    {
                        continue;
                    }
                    if omitted && param.declares_type() {
                        self.check_observers(call, evidence, i, site.inputs.args().len(), None)?;
                        if let Some(ParameterDefault::Value(source)) = param.default {
                            if i > current + 1
                                && let Some(pending) = self.prepare_static_prefix(
                                    call, evidence, current, i, source, &blocked,
                                )?
                            {
                                blocked.insert(i, pending);
                                continue;
                            }
                            let result = self.bind_formal(call, evidence, i);
                            if let Err(pending) =
                                BlockedProvider::recipe(result, source, &evidence.bindings)?
                            {
                                blocked.insert(i, pending);
                            }
                        } else {
                            self.bind_formal(call, evidence, i)?;
                        }
                        continue;
                    }
                    let names = deducible_binders(pool, param.ty);
                    // A bake can remove a pattern occurrence. An omitted xx
                    // cannot supply evidence, even through a mixed pattern.
                    if !names.contains(&name) {
                        continue;
                    }
                    let provider = if omitted {
                        match self.default_binding(header, i, span)? {
                            None | Some(DefaultBinding::Hook(_)) => continue,
                            Some(DefaultBinding::Evidence(provider)) => Some(provider),
                        }
                    } else {
                        None
                    };
                    if let Some(DefaultProvider::InferType(source)) = provider {
                        visiting.insert(i);
                        work.push((name, Work::Probe(i, source), supplied_only));
                        for dep in type_binders(pool, param.ty).into_iter().rev() {
                            if dep != name
                                && header
                                    .pattern_owner(dep)
                                    .is_none_or(|group| !group.contains(&i))
                            {
                                work.push((dep, Work::Need, supplied_only));
                            }
                        }
                        continue;
                    }
                    // A callback may supply its observed inputs as well as
                    // its result. Ask only for context the provider needs.
                    if let Some(DefaultProvider::Callback(source)) = provider
                        && i > current + 1
                    {
                        if let Some(pending) = self
                            .prepare_static_prefix(call, evidence, current, i, source, &blocked)?
                        {
                            blocked.insert(i, pending);
                            continue;
                        }
                        if evidence.bindings.get(name).is_some() {
                            continue;
                        }
                    }
                    let bindings = &mut evidence.bindings;
                    let result = if let Some(DefaultProvider::Callback(source)) = provider {
                        let site = jai_ir::ExprRef {
                            fragment: source.fragment,
                            id: LocalExprId::from_u32(source.index),
                        };
                        self.probe_provider(
                            header,
                            site,
                            &param,
                            span,
                            bindings,
                            |this, bindings| {
                                this.infer_callback_default(
                                    call,
                                    i,
                                    source,
                                    bindings,
                                    defaults::Earlier {
                                        slots: &mut evidence.slots,
                                        quotes: &mut evidence.quotes,
                                    },
                                )
                            },
                        )?
                    } else {
                        self.supplied_provider(
                            call,
                            &param,
                            actual.expect("supplied callback"),
                            evidence.slots[i].checked(),
                            bindings,
                            &mut evidence.journal,
                        )?
                    };
                    match result {
                        Ok(slot) => {
                            blocked.remove(&i);
                            evidence.slots[i] = slot;
                        },
                        Err(pending) => {
                            blocked.insert(i, pending);
                        },
                    }
                },
                Work::Inputs(i) => {
                    let Some(pending) = blocked.get(&i) else {
                        continue;
                    };
                    if visiting.contains(&i) {
                        continue;
                    }
                    if pending.ready(&evidence.bindings) {
                        blocked.remove(&i);
                        work.push((name, Work::Inputs(i), supplied_only));
                        work.push((name, Work::Site(i), supplied_only));
                    } else if let Some(&dep) = pending.needs.iter().find(|&&dep| {
                        !expanded.contains(&(dep, supplied_only || evidence.fallback(dep)))
                            && (dep != name || i == current)
                    }) {
                        // One new slot may suffice: ($X)->X can infer X from
                        // either side. Don't pull both defaults in advance.
                        visiting.insert(i);
                        work.push((name, Work::Retry(i), supplied_only));
                        work.push((dep, Work::Need, supplied_only));
                    } else if header.params.get(i).is_some_and(|p| p.declares_type()) {
                        // No alternative provider can supply an explicit
                        // Type; preserve the failed demand at its use.
                        return Err(blocked.remove(&i).expect("blocked Type").error);
                    }
                },
                Work::Retry(i) => work.push((name, Work::Inputs(i), supplied_only)),
                Work::Probe(i, source) => {
                    let provider = DefaultProvider::InferType(source);
                    let result = self.infer_default_binding(call, i, provider, evidence);
                    match BlockedProvider::recipe(result, source, &evidence.bindings)? {
                        Ok(slot) => {
                            evidence.slots[i] = slot;
                            blocked.remove(&i);
                        },
                        Err(pending) => {
                            blocked.insert(i, pending);
                        },
                    }
                },
            }
        }
        if let Some(pending) = blocked.remove(&current)
            && !pending.ready(&evidence.bindings)
        {
            return Err(pending.error);
        }
        Ok(())
    }
}
