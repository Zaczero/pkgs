//! Associate authored and prepared arguments before checking their values.
//! Keep the first association failure and use the same cursor for any advice.

use super::*;

pub(in crate::body) type PendingFits = Option<Box<FitQueue>>;

/// Allocate only for the first conditional conversion. Cache the earliest
/// rank-sensitive argument in written order for repeated dominance checks.
#[derive(Default)]
pub(in crate::body) struct FitQueue {
    first_shape: Option<u32>,
    pending: SmallVec<[PendingFit; 1]>,
}

fn stage_fit(fits: &mut PendingFits, fit: PendingFit) {
    let queue = fits.get_or_insert_with(Default::default);
    if let PendingFit::Pair { written, .. } = &fit {
        queue.first_shape.get_or_insert(*written);
    }
    queue.pending.push(fit);
}

impl Candidate {
    pub(super) fn fit_state(&self) -> ranking::FitState {
        use ranking::FitState;
        match &self.fits {
            None => FitState::Ready,
            Some(queue) => queue
                .first_shape
                .map_or(FitState::Conditional, |first| FitState::Shape { first }),
        }
    }
}

enum PendingFit {
    Argument(FormalIndex, ArgumentFit),
    // A projection needs an applicability proof, not an executable conversion.
    // A splice's local expression ID would name the wrong fragment on return.
    Entry {
        value: Val,
        ty: TypeId,
        file: FileId,
        span: TextRange,
        context: Vec<EntryContext>,
    },
    /// A nested pair affects applicability, not the argument's rank.
    NestedPair(Box<PairFit>),
    Pair {
        source: usize,
        written: u32,
        slot: usize,
        capture: Option<usize>,
        borrow: ConversionPlan,
        choice: Box<PairFit>,
    },
}

/// The two alternatives share checked operands, never a converted element.
/// Own the error boundary until the retry decision, before outer insertions.
pub(in crate::body) struct PairFit {
    backing: Option<deferred::FoldId>,
    elements: Box<FitQueue>,
    descriptor: PendingFits,
    spans: [TextRange; 2],
    file: FileId,
    context: Vec<EntryContext>,
}

enum EntryContext {
    Inserted((FileId, TextRange)),
    Elements(FileId, Box<CheckError>),
}

/// The permission to stage entry conversions follows an actual's result
/// positions, not every expression checked while matching the argument.
pub(in crate::body) enum EntryPass<'p> {
    Required,
    Evidence,
    Trial(&'p mut PendingFits, Option<&'p mut Option<Box<PairFit>>>),
}

impl EntryPass<'_> {
    // A field or a joined arm consumes its value. Its backing cannot
    // determine the enclosing argument's conversion rank.
    pub(in crate::body) fn nested(&mut self) -> EntryPass<'_> {
        match self {
            Self::Required => EntryPass::Required,
            Self::Evidence => EntryPass::Evidence,
            Self::Trial(fits, _) => EntryPass::Trial(fits, None),
        }
    }

    pub(in crate::body) fn inserted<T>(
        &mut self,
        caller: (FileId, TextRange),
        check: impl FnOnce(EntryPass<'_>) -> Checked<T>,
    ) -> Checked<T> {
        self.with_context(|| EntryContext::Inserted(caller), check)
    }

    // If even the descriptor fails, retain the original element error.
    pub(in crate::body) fn descriptor<T>(
        &mut self,
        file: FileId,
        error: &CheckError,
        check: impl FnOnce(EntryPass<'_>) -> Checked<T>,
    ) -> Checked<T> {
        self.with_context(
            || EntryContext::Elements(file, Box::new(error.clone())),
            check,
        )
    }

    fn with_context<T>(
        &mut self,
        context: impl Fn() -> EntryContext,
        check: impl FnOnce(EntryPass<'_>) -> Checked<T>,
    ) -> Checked<T> {
        let (fits, choice) = match self {
            Self::Required => return check(EntryPass::Required),
            Self::Evidence => return check(EntryPass::Evidence),
            Self::Trial(fits, choice) => (fits, choice),
        };
        let start = fits.as_ref().map_or(0, |row| row.pending.len());
        let result = check(EntryPass::Trial(fits, choice.as_deref_mut()))?;
        if let Some(Some(pair)) = choice.as_deref_mut() {
            pair.context.push(context());
        }
        if let Some(row) = fits.as_deref_mut() {
            for fit in &mut row.pending[start..] {
                match fit {
                    PendingFit::Entry {
                        context: frames, ..
                    } => frames.push(context()),
                    PendingFit::NestedPair(pair) => pair.context.push(context()),
                    PendingFit::Argument(..) | PendingFit::Pair { .. } => {},
                }
            }
        }
        Ok(result)
    }

    pub(super) fn inference(binder: ParameterBinder) -> Self {
        if binder == ParameterBinder::Runtime {
            Self::Evidence
        } else {
            Self::Required
        }
    }
}

#[derive(Clone, Copy)]
enum Formal {
    Fixed(SymId),
    Pack,
    Ellipsis,
}

#[derive(Clone, Copy)]
struct ArgumentFit {
    value: Val,
    ty: TypeId,
    actual: (usize, CallArg),
    formal: Formal,
}

pub(super) enum ArgumentPass<'p> {
    Required(Option<Val>),
    /// A runtime formal with no competing candidate in an inferred signature.
    Projected,
    /// Runtime operands are rematched after specialization. Check known
    /// mismatches now, but don't activate a value for a conditional fit.
    Evidence(Option<Val>),
    Trial(
        &'p mut PendingFits,
        FormalIndex,
        &'p mut Option<Box<PairFit>>,
    ),
}

impl ArgumentPass<'_> {
    pub(super) fn inference(binder: ParameterBinder, checked: Option<Val>) -> Self {
        if binder == ParameterBinder::Runtime {
            Self::Evidence(checked)
        } else {
            Self::Required(checked)
        }
    }

    fn entries(&mut self) -> EntryPass<'_> {
        match self {
            Self::Required(_) | Self::Projected => EntryPass::Required,
            Self::Evidence(_) => EntryPass::Evidence,
            Self::Trial(fits, _, choice) => EntryPass::Trial(fits, Some(choice)),
        }
    }

    fn checked(&self, expected: Option<TypeId>) -> Option<Val> {
        let checked = match self {
            Self::Required(value) | Self::Evidence(value) => *value,
            Self::Trial(..) | Self::Projected => None,
        };
        // A provisional number established no binding. If a later peer
        // chose Code, the caller owes syntax, not a numeric conversion.
        checked.filter(|v| expected != Some(TypeId::CODE) || v.ty == TypeId::CODE)
    }
}

impl BodyChecker<'_, '_> {
    fn argument_plan(
        &mut self,
        pass: ArgumentPass<'_>,
        fit: ArgumentFit,
        span: TextRange,
    ) -> Checked<ConversionPlan> {
        let mode = ConversionMode::Argument(self.world.argument_conversion_policy());
        let ArgumentFit {
            value,
            ty,
            actual: (source, arg),
            ..
        } = fit;
        // Layout queries on an open Type have an untyped integer result.
        // Only the executable call needs its fit here; ranking and static
        // arguments still require the actual bits in the current scope.
        if matches!(pass, ArgumentPass::Projected)
            && value.ty == TypeId::UNTYPED_INT
            && ty.is_integer()
            && self.is_inference_input(value)
        {
            return Ok(ConversionPlan::numeric_fit(ty));
        }
        if !matches!(pass, ArgumentPass::Required(_) | ArgumentPass::Projected)
            && value.deferred_fit(ty)
            && let Some(rank) = ConversionRank::value_fit(value.ty, ty)
        {
            if let Some(plan) = conversion(self.pool(), value.ty, ty, None, mode) {
                return Ok(plan);
            }
            // Retain the unconverted operand and its conditional rank. In
            // particular no ByteLiteral exists until we know the byte.
            if let ArgumentPass::Trial(fits, slot, _) = pass {
                stage_fit(fits, PendingFit::Argument(slot, fit));
            }
            return Ok(ConversionPlan {
                rank,
                ..ConversionPlan::identity(value.ty)
            });
        }
        let mut plan = self.plan(value, ty, mode, span)?.ok_or_else(|| {
            let at = self.fragment.expr_span(arg.value);
            let argument = argument_label(source, arg.name);
            let label = match fit.formal {
                Formal::Pack if arg.spread => format!("incompatible variadic {argument} (spread)"),
                Formal::Pack => format!("incompatible variadic {argument}"),
                _ => argument,
            };
            let error = self.conversion_error(at, value, ty, Some(label));
            match fit.formal {
                Formal::Fixed(name) => error.for_parameter(name),
                _ => error,
            }
        })?;
        self.select_literal_view(arg.value, value, &mut plan);
        Ok(plan)
    }

    fn conditional_entry(&self, value: Val, ty: TypeId) -> bool {
        value.deferred_fit(ty)
            && ConversionRank::value_fit(value.ty, ty).is_some()
            && conversion(self.pool(), value.ty, ty, None, ConversionMode::Implicit).is_none()
    }

    pub(in crate::body) fn coerce_entry(
        &mut self,
        id: LocalExprId,
        value: Val,
        ty: TypeId,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        if !matches!(entries, EntryPass::Required)
            // BodyCheck infers an arrow result with Value demand, but never
            // lowers it. In contrast, !fold alone can be a short-circuit RHS.
            && (self.demand != ExpressionDemand::Value
                || self.projects_type())
            && self.conditional_entry(value, ty)
        {
            if let EntryPass::Trial(fits, _) = entries {
                stage_fit(fits, self.entry_fit(value, ty, self.fragment.expr_span(id)));
            }
            // No plan yet. A selected automatic default can still need the
            // converted aggregate, independently of its entry fit proofs.
            return Ok(Val {
                constant: self.deferred_entry(value, ty),
                ..Val::new(ty)
            });
        }
        self.coerce(id, value, ExpectedType::Concrete(ty))
    }

    fn entry_fit(&self, value: Val, ty: TypeId, span: TextRange) -> PendingFit {
        PendingFit::Entry {
            value,
            ty,
            file: self.fragment.file(),
            span,
            context: Vec::new(),
        }
    }

    fn verify_entry(&mut self, fit: &PendingFit) -> Checked<()> {
        match fit {
            PendingFit::Entry {
                value,
                ty,
                file,
                span,
                context,
            } => self
                .plan(*value, *ty, ConversionMode::Implicit, *span)
                .and_then(|plan| {
                    plan.map(|_| ())
                        .ok_or_else(|| self.conversion_error(*span, *value, *ty, None))
                })
                .map_err(|error| Self::entry_error(error, *file, context)),
            PendingFit::NestedPair(pair) => self.use_descriptor(pair).map(|_| ()),
            PendingFit::Argument(..) | PendingFit::Pair { .. } => {
                unreachable!("argument rank inside a literal")
            },
        }
    }

    fn entry_error(mut error: CheckError, file: FileId, context: &[EntryContext]) -> CheckError {
        let mut origin = file;
        for frame in context {
            match frame {
                EntryContext::Inserted(caller) => {
                    error = error.with_inline_site(origin, *caller, "inserted here");
                    origin = caller.0;
                },
                EntryContext::Elements(file, original)
                    if matches!(error, CheckError::Invalid(..)) =>
                {
                    error = (**original).clone();
                    origin = *file;
                },
                EntryContext::Elements(..) => {},
            }
        }
        error
    }

    /// Only a whole-entry fit can change the shape. Try the conversion
    /// table on independent operands, without probing another expression
    /// or requesting its deferred payload. A negative proof in either
    /// field wins even when the other source needs contextual checking.
    pub(in crate::body) fn finish_pair_fits(
        &mut self,
        entries: &mut EntryPass<'_>,
        elements: Box<FitQueue>,
        sources: [(TextRange, Option<Val>); 2],
        elem: TypeId,
        backing: ConstEvidence,
    ) -> Checked<()> {
        // Even a single target must check both entries before demanding
        // a narrowing fit: null data can already exclude an element list.
        if matches!(entries, EntryPass::Required) {
            return self.verify_entries(&elements);
        }
        let spans = sources.map(|(span, _)| span);
        let retryable = elements.pending.iter().any(|fit| {
            matches!(fit, PendingFit::Entry { context, span, .. }
            if context.is_empty() && spans.contains(span))
        });
        let mut descriptor: PendingFits = None;
        let mut independent = true;
        let mut possible = retryable;
        if possible {
            for (slot, (span, source)) in sources.into_iter().enumerate() {
                let Some(value) = source else {
                    independent = false;
                    continue;
                };
                // Avoid shape lookup, projection through using fields, and
                // value-sensitive joins on an alternative not yet demanded.
                if !(value.ty.is_numeric()
                    || matches!(
                        value.ty,
                        TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT | TypeId::STRING | TypeId::NULL
                    ))
                    || value.choice_storage().is_some()
                    || matches!(value.category, ValueCategory::ChoiceFits(..))
                {
                    independent = false;
                    continue;
                }
                let ty = self.descriptor_initializer_type(elem, slot, span)?;
                if self.conditional_entry(value, ty) {
                    stage_fit(&mut descriptor, self.entry_fit(value, ty, span));
                } else {
                    let literal = value.numeric_fit().known().map(|id| {
                        crate::rules::conversions::ConversionConstant {
                            value: self.pool().const_view(id),
                            string_literal: value.category == ValueCategory::StringLiteral,
                        }
                    });
                    if conversion(self.pool(), value.ty, ty, literal, ConversionMode::Implicit)
                        .is_none()
                    {
                        possible = false;
                        break;
                    }
                }
            }
        }
        if !possible {
            if let EntryPass::Trial(fits, _) = entries {
                match fits {
                    None => **fits = Some(elements),
                    Some(queue) => queue.pending.extend(elements.pending),
                }
            }
            return Ok(());
        }
        if matches!(entries, EntryPass::Evidence) {
            return Ok(());
        }
        // Type queries publish observations and a result type only. Never
        // publish the provisional expression rows as an executable body.
        if independent
            && self.projects_type()
            && let EntryPass::Trial(fits, choice) = entries
        {
            let pair = Box::new(PairFit {
                backing: match backing {
                    ConstEvidence::Deferred(id) => Some(id),
                    _ => None,
                },
                elements,
                descriptor,
                spans,
                file: self.fragment.file(),
                context: Vec::new(),
            });
            if let Some(choice) = choice {
                **choice = Some(pair);
            } else {
                stage_fit(fits, PendingFit::NestedPair(pair));
            }
            return Ok(());
        }
        // A consumer of the actual backing, or a contextual source which
        // must be checked under the alternate hint, still needs the local
        // transaction and the original descriptor retry.
        self.verify_entries(&elements)
    }

    fn verify_entries(&mut self, entries: &FitQueue) -> Checked<()> {
        entries
            .pending
            .iter()
            .try_for_each(|fit| self.verify_entry(fit))
    }

    fn use_descriptor(&mut self, pair: &PairFit) -> Checked<bool> {
        let descriptor = match self.verify_entries(&pair.elements) {
            Ok(()) => Ok(false),
            Err(error) => {
                if let CheckError::Invalid(range, _, details) = &error
                    && details.as_ref().is_none_or(|d| d.inline_file.is_none())
                    && pair.spans.contains(range)
                {
                    match &pair.descriptor {
                        None => Ok(true),
                        Some(entries) => match self.verify_entries(entries) {
                            Ok(()) => Ok(true),
                            Err(CheckError::Invalid(..)) => Err(error),
                            Err(other) => Err(other),
                        },
                    }
                } else {
                    Err(error)
                }
            },
        }
        .map_err(|error| Self::entry_error(error, pair.file, &pair.context))?;
        if descriptor && let Some(backing) = pair.backing {
            self.discard_array(backing);
        }
        Ok(descriptor)
    }

    pub(super) fn verify_fits(
        &mut self,
        call: &mut Candidate,
        span: TextRange,
        mut score: Option<&mut MatchScore>,
    ) -> Checked<()> {
        // Check in written order; the argument vector is now in formal order.
        for pending in &call.fits.as_deref().expect("conditional call").pending {
            match pending {
                PendingFit::Argument(slot, fit) => {
                    let plan = self.argument_plan(ArgumentPass::Required(None), *fit, span)?;
                    let staged = &mut call.args[slot.index()].conversion;
                    assert_eq!(staged.rank, plan.rank, "fit changed overload rank");
                    *staged = plan;
                },
                PendingFit::Pair {
                    source,
                    written,
                    slot,
                    capture,
                    borrow,
                    choice,
                } => {
                    let plan = &mut call.args[*slot].conversion;
                    if self.use_descriptor(choice)? {
                        if let CandidateValues::Defaults { automatic, .. } = &mut call.values
                            && let Some(index) = capture
                        {
                            automatic[*index].2 = Val::new(plan.to);
                        }
                    } else {
                        *plan = borrow.clone();
                        let score = score.as_deref_mut().expect("ranked pair");
                        score.arguments[*source] = plan.rank;
                        // A borrow can only break the precomputed prefix,
                        // never move the first inferred formal or extend it.
                        use ranking::AnyPrefix;
                        match score.any_prefix {
                            AnyPrefix::Exact { count } if *written < count => {
                                score.any_prefix = AnyPrefix::Other
                            },
                            AnyPrefix::Inferred { first } if *written <= first => {
                                score.any_prefix = AnyPrefix::Other
                            },
                            _ => {},
                        }
                    }
                },
                entry => self.verify_entry(entry)?,
            }
        }
        call.fits = None;
        Ok(())
    }
}

type MappedArguments = (
    SmallVec<[Option<(usize, CallArg)>; 4]>,
    SmallVec<[(usize, CallArg); 4]>,
);

/// Only a single, non-reversible signature can own a suggested label.
/// A procedure query can use trial rollback even for this case.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ArgumentOrder {
    Direct,
    ForwardTrial,
    ReversedTrial,
}

impl ArgumentOrder {
    pub(super) fn alternatives(overloaded: bool, reversible: bool) -> &'static [Self] {
        if reversible {
            &[Self::ForwardTrial, Self::ReversedTrial]
        } else if overloaded {
            &[Self::ForwardTrial]
        } else {
            &[Self::Direct]
        }
    }
}

impl BodyChecker<'_, '_> {
    /// A slot that remained vacant did not receive any positional argument.
    /// Naming a pack, or its first trailing formal, can change the cursor;
    /// only consider those edits after the last positional.
    fn vacant_label(
        &self,
        name: SymId,
        formals: impl Iterator<Item = (SymId, bool)> + Clone,
        mapped: &[Option<(usize, CallArg)>],
        pack: Option<SymId>,
        actuals: &[CallArg],
        bad: usize,
    ) -> Option<SymId> {
        if actuals
            .iter()
            .any(|a| matches!(self.fragment.expr(a.value), ExprView::Skipped))
        {
            return None;
        }
        let free = formals
            .zip(mapped)
            .filter_map(|(slot, actual)| actual.is_none().then_some(slot));
        let mut required = free.clone().filter(|(_, required)| *required);
        let first = required.next();
        if required.next().is_some() {
            return None;
        }
        let fixed = free
            .filter(|&(_, required)| !actuals[bad].spread && (required || first.is_none()))
            .map(|(slot, _)| slot);
        let pack = pack
            .filter(|_| first.is_none() && actuals[bad + 1..].iter().all(|arg| arg.name.is_some()));
        jai_core::spelling::closest(name.as_str(), fixed.chain(pack).map(SymId::as_str))
            .map(SymId::intern)
    }

    pub(super) fn map_arguments(
        &self,
        formals: impl ExactSizeIterator<Item = (SymId, bool)> + Clone,
        variadic: Option<SymId>,
        varargs: Varargs,
        inputs: CallInputs<'_>,
        direction: ArgumentOrder,
        span: TextRange,
    ) -> Checked<MappedArguments> {
        let actuals = inputs.args();
        let positional_limit = varargs.index(formals.len()).unwrap_or(formals.len());
        let mut mapped: SmallVec<[Option<(usize, CallArg)>; 4]> =
            smallvec::smallvec![None; formals.len()];
        let mut extra = SmallVec::<[(usize, CallArg); 4]>::new();
        let mut next = 0;
        let mut bind_tail = false;
        let mut named = None;
        let mut steps = 0..actuals.len();
        let mut associate = |step: usize| {
            let order = if direction == ArgumentOrder::ReversedTrial {
                actuals.len() - 1 - step
            } else {
                step
            };
            let arg = actuals[order];
            if arg.name.is_none()
                && matches!(inputs, CallInputs::Authored(..))
                && matches!(self.fragment.expr(arg.value), ExprView::Skipped)
            {
                if next >= mapped.len() {
                    return Err(invalid(span, "omission is outside fixed arguments"));
                }
                next += 1;
                return Ok(());
            }
            if let Some(name) = arg.name {
                if variadic == Some(name) {
                    if let Some(&(_, first)) = extra.first() {
                        return Err(self.duplicate_argument(name, arg, first));
                    }
                    next = positional_limit;
                    bind_tail |= arg.spread;
                    extra.push((order, arg));
                    return Ok(());
                }
                let index = named
                    .get_or_insert_with(|| {
                        formals
                            .clone()
                            .enumerate()
                            .map(|(index, (name, _))| (name, index))
                            .collect::<FxHashMap<_, _>>()
                    })
                    .get(&name)
                    .copied()
                    .ok_or_else(|| self.unknown_argument(name, arg, false))?;
                if let Some((_, first)) = mapped[index].replace((order, arg)) {
                    return Err(self.duplicate_argument(name, arg, first));
                }
                // Naming the first fixed formal after a pack ends the pack,
                // just like forwarding it with `..xs`. Resume at the next
                // unbound fixed formal, even when the pack was empty.
                bind_tail |= index == positional_limit;
            } else {
                while mapped.get(next).is_some_and(Option::is_some) {
                    next += 1;
                }
                if next < positional_limit || (bind_tail && !arg.spread && next < mapped.len()) {
                    mapped[next] = Some((order, arg));
                    next += 1;
                } else {
                    bind_tail |= arg.spread;
                    extra.push((order, arg));
                }
            }
            Ok(())
        };
        if let Err(mut error) = steps.try_for_each(&mut associate) {
            // Skip just the rejected label and finish association, never the
            // operands. Keep the first rejection even if another slot fails.
            if direction == ArgumentOrder::Direct
                && inputs.expression().is_some()
                && let CheckError::Invalid(_, CheckReason::UnknownArgument { name, .. }, _) = &error
                && (positional_limit == formals.len()
                    || actuals[steps.start..].iter().all(|arg| arg.name.is_some()))
            {
                let bad = steps.start - 1;
                if steps.try_for_each(&mut associate).is_ok()
                    && !mapped.iter().flatten().any(|(_, arg)| arg.spread)
                    && (extra.is_empty() || varargs != Varargs::None)
                    && (varargs.element().is_some() || !actuals.iter().any(|a| a.spread))
                    && let Some(slot) = self.vacant_label(
                        *name,
                        formals,
                        &mapped,
                        variadic.filter(|_| extra.is_empty()),
                        actuals,
                        bad,
                    )
                {
                    error = error
                        .with_note(jai_core::DiagNote::help(format!("did you mean `{slot}`?")))
                        .for_parameter(slot);
                }
            }
            return Err(error);
        }
        Ok((mapped, extra))
    }
}

impl<'a> BodyChecker<'a, '_> {
    /// A declaration whose only specializations are automatic captures
    /// already has a usable call surface. When checking only an invocation's
    /// type, match it directly instead of inventing a runtime specialization
    /// for every as-yet unevaluated constant. A procedure *value*, inferred
    /// result or hook needs the actual instance. Only the winner checks its
    /// omitted runtime arguments, including any that need this instance.
    fn closed_call_surface(
        &self,
        decl: DefId,
        header: &ProcedureHeader,
        site: &Arguments<'_>,
    ) -> bool {
        if header.has_modify
            || !self.run_type_only()
            || !matches!(site.inputs, CallInputs::Authored(.., CallPurpose::Invoke))
            || header.proc.is_none()
            || header.generics.is_some()
            || header.variadic.is_some()
            || self.world.bake_request(decl).is_some()
        {
            return false;
        }
        let pool = self.pool();
        let sig = pool.proc_sig(header.signature);
        !sig.flags
            .intersects(ProcFlags::EXPAND | ProcFlags::COMPILER | ProcFlags::INTRINSIC)
            && sig.varargs == Varargs::None
            && !self.world.infers_result(decl)
            && header.results.iter().all(|r| r.interface.is_none())
            && sig
                .returns
                .iter()
                .all(|&ty| type_binders(pool, ty).is_empty())
            && header.params.iter().zip(site.fixed).all(|(param, slot)| {
                (param.binder == ParameterBinder::Runtime
                    || param.binder == ParameterBinder::AutoBake && slot.is_some())
                    && type_binders(pool, param.ty).is_empty()
            })
    }

    pub(super) fn match_arguments(
        &mut self,
        callee: Callee<'_>,
        inputs: CallInputs<'_>,
        score: Option<&mut MatchScore>,
        span: TextRange,
        direction: ArgumentOrder,
    ) -> Checked<Candidate> {
        let (signature, parameters, direct) = match callee {
            Callee::Direct(decl, header) => (
                header.signature,
                header.call_parameters(),
                Some((decl, header)),
            ),
            Callee::Interface(signature, parameters) => (signature, parameters, None),
        };
        let actuals = inputs.args();
        let pool = self.pool();
        let sig = pool.proc_sig(signature);
        let params = parameters.fixed;
        let positional_limit = sig.varargs.index(params.len()).unwrap_or(params.len());
        let positional = direction != ArgumentOrder::ReversedTrial
            && positional_limit == params.len()
            && actuals.len() == params.len()
            && actuals.iter().all(|arg| {
                arg.name.is_none() && !matches!(self.fragment.expr(arg.value), ExprView::Skipped)
            });
        let (mapped, extra) = if positional {
            (
                actuals.iter().copied().enumerate().map(Some).collect(),
                SmallVec::new(),
            )
        } else {
            self.map_arguments(
                params
                    .iter()
                    .map(|param| (param.name, param.default.is_none())),
                parameters.variadic.map(|p| p.name),
                sig.varargs,
                inputs,
                direction,
                span,
            )?
        };
        if !extra.is_empty() && sig.varargs == Varargs::None {
            return Err(invalid(
                span,
                format!(
                    "too many arguments: expected at most {}, found {}",
                    params.len(),
                    actuals.len()
                ),
            ));
        }
        let permutation = (!positional).then(|| {
            let mut written = smallvec::smallvec![None; actuals.len()];
            for (index, (source, _)) in mapped
                .iter()
                .copied()
                .chain(extra.iter().copied().map(Some))
                .enumerate()
                .filter_map(|(i, entry)| Some((i, entry?)))
            {
                written[source] = Some(FormalIndex::from_u32(index as u32));
            }
            written
        });
        let mut arguments = Arguments {
            inputs,
            span,
            fixed: &mapped,
            extra: &extra,
            permutation,
        };
        // The passive closed surface is still declaration-aligned. It
        // has neither a selected capture row nor a callable projection.
        if let Some((decl, header)) = direct
            && (header.generic || header.has_modify)
            && !self.closed_call_surface(decl, header, &arguments)
        {
            // Evidence from a different overload (or nested call) cannot
            // authorize a rematch, even when both signatures are identical.
            let outer = std::mem::replace(&mut self.supplied_arrows, SuppliedArrows::new(inputs));
            let result = self.specialize_call(decl, header, &mut arguments, score);
            self.supplied_arrows = outer;
            return result;
        }
        self.concrete_call(
            signature,
            parameters,
            direct.map(|(decl, h)| (HeaderKey::Decl(decl), h)),
            inference::IncomingCaptures::default(),
            &mut arguments,
            score,
        )
    }

    pub(super) fn fixed_value(
        &mut self,
        inputs: CallInputs<'_>,
        param: &ParameterHeader,
        (source_index, arg): (usize, CallArg),
        ty: TypeId,
        flags: ProcFlags,
        entries: EntryPass<'_>,
    ) -> Checked<Val> {
        if ty == TypeId::CODE
            && flags.contains(ProcFlags::COMPILER)
            && param.default.is_some()
            && matches!(inputs, CallInputs::Authored(..))
            && matches!(self.fragment.expr(arg.value), ExprView::Literal {
                kind: jai_ir::LiteralKind::Null,
                ..
            })
        {
            // The optional Compiler scope takes a null Code value, not the
            // caller's syntax for `null`. Ordinary Code formals still quote.
            self.expr(arg.value, ExpectedType::Concrete(ty))
        } else {
            self.match_actual(
                inputs,
                source_index,
                arg,
                param.binder,
                ExpectedType::Concrete(ty),
                entries,
            )
        }
    }

    pub(super) fn fixed_argument(
        &mut self,
        site: &Arguments<'_>,
        param: &ParameterHeader,
        (source_index, arg): (usize, CallArg),
        ty: TypeId,
        flags: ProcFlags,
        mut pass: ArgumentPass<'_>,
    ) -> Checked<(Val, ConversionPlan)> {
        let pool = self.pool();
        let span = site.span;
        let inputs = site.inputs;
        if arg.spread {
            return Err(invalid(span, "spread requires a variadic parameter"));
        }
        let val = match pass.checked(Some(ty)) {
            Some(val) => val,
            None => self.fixed_value(
                inputs,
                param,
                (source_index, arg),
                ty,
                flags,
                pass.entries(),
            )?,
        };
        // This is a static constraint, not a conversion to a procedure pointer.
        // Keep the flagged type on the operand, including during rematching.
        if param.binder == ParameterBinder::TypeParameter
            && val.ty != ty
            && let Some(value) = val.known()
            && crate::rules::captured_parameter_type(self.world, value, ty) == val.ty
        {
            return Ok((val, ConversionPlan::identity(val.ty)));
        }
        let template = pool.is_procedure_template(ty);
        if template && val.known().is_none() {
            return Err(invalid(
                span,
                "an unspecialized callback must be a compile-time binding",
            ));
        }
        let plan = self.argument_plan(
            pass,
            ArgumentFit {
                value: val,
                ty,
                actual: (source_index, arg),
                formal: Formal::Fixed(param.name),
            },
            span,
        )?;
        Ok((val, plan))
    }

    pub(super) fn pack_argument(
        &mut self,
        site: &Arguments<'_>,
        (source_index, arg): (usize, CallArg),
        binder: ParameterBinder,
        item: Option<TypeId>,
        mut pass: ArgumentPass<'_>,
        constant_items: Option<&mut Vec<ConstId>>,
    ) -> Checked<(Val, ConversionPlan)> {
        let pool = self.pool();
        let span = site.span;
        let inputs = site.inputs;
        if arg.spread && item.is_none() {
            return Err(invalid(
                self.fragment.expr_span(arg.value),
                "C varargs do not take a spread",
            ));
        }
        let expected = item.map(|ty| pack_actual_type(pool, ty, arg.spread));
        let val = if let Some(val) = pass.checked(expected) {
            val
        } else {
            self.match_actual(
                inputs,
                source_index,
                arg,
                binder,
                expected.map_or(ExpectedType::None, ExpectedType::Concrete),
                pass.entries(),
            )?
        };
        // A captured pack contains stored array elements, not individual
        // names that can be resolved as direct callees.
        if self.demand == ExpressionDemand::Value && binder == ParameterBinder::TypeParameter {
            self.check_known_procedure_address(val, self.fragment.expr_span(arg.value))?;
        }
        // A C ellipsis has no element type. Fit an untyped integer to C int
        // here, before ordinary literal defaulting could make it an s64.
        // ABI lowering promotes the resulting concrete operands.
        let ty = match expected {
            Some(ty) => ty,
            None if val.ty == TypeId::UNTYPED_INT => TypeId::S32,
            None => val.ty.default_literal_type(),
        };
        let plan = self.argument_plan(
            pass,
            ArgumentFit {
                value: val,
                ty,
                actual: (source_index, arg),
                formal: if expected.is_some() {
                    Formal::Pack
                } else {
                    Formal::Ellipsis
                },
            },
            span,
        )?;
        if let Some(items) = constant_items {
            // A spread contributes its backing elements, not the converted
            // slice descriptor. A scalar contributes its converted value.
            let value = if arg.spread {
                val.known()
            } else {
                self.converted_constant(val, &plan, self.fragment.expr_span(arg.value))?
            };
            let c = self.static_actual_value(value).ok_or_else(|| {
                invalid(
                    self.fragment.expr_span(arg.value),
                    "compile-time pack requires constant arguments",
                )
            })?;
            if arg.spread {
                // A static spread takes the initialized elements, not the
                // view's storage identity (nor contents of a runtime view).
                let array = match pool.const_view(c) {
                    ConstView::LiteralView(view) => pool.const_view(view.backing),
                    other => other,
                };
                let ConstView::Aggregate(array) = array else {
                    return Err(invalid(
                        span,
                        "compile-time spread requires a constant array",
                    ));
                };
                items.extend_from_slice(&array.elements);
            } else {
                items.push(c);
            }
        }
        Ok((val, plan))
    }

    pub(super) fn concrete_call(
        &mut self,
        signature: ProcSigId,
        parameters: CallParameters<'_>,
        direct: Option<(HeaderKey, &ProcedureHeader)>,
        captures: inference::IncomingCaptures<'_>,
        site: &mut Arguments<'_>,
        mut score: Option<&mut MatchScore>,
    ) -> Checked<Candidate> {
        let inputs = site.inputs;
        let span = site.span;
        let pool = self.pool();
        let sig = pool.proc_sig(signature);
        let params = parameters.fixed;
        let actuals = inputs.args();
        let pack = match sig.varargs {
            Varargs::None => PackPlan::None,
            Varargs::Typed(element) => PackPlan::Typed {
                start: params.len() as u32,
                element,
            },
            Varargs::Any => PackPlan::Any {
                start: params.len() as u32,
            },
            Varargs::AnyAt(index) => PackPlan::AnyAt {
                start: params.len() as u32,
                index,
            },
            Varargs::TypedAt { element, index } => PackPlan::TypedAt {
                start: params.len() as u32,
                index,
                element,
            },
            Varargs::C => PackPlan::C {
                start: params.len() as u32,
            },
        };
        let expand = sig.flags.contains(ProcFlags::EXPAND);
        // A generic declaration reaching this point without an instance is
        // a closed surface. Its automatic slots do not affect ranking.
        let surface = direct.and_then(|(key, header)| match key {
            HeaderKey::Decl(decl) if header.generic => Some(decl),
            _ => None,
        });
        let values = if expand {
            CandidateValues::Expansion {
                constants: SmallVec::new(),
                pack: None,
            }
        } else if let Some(decl) = surface
            && self.demand == ExpressionDemand::Value
            && site.fixed.iter().any(Option::is_none)
        {
            CandidateValues::Defaults {
                decl,
                automatic: Vec::new(),
            }
        } else {
            CandidateValues::Ordinary
        };
        let mut candidate = Candidate {
            fits: None,
            signature,
            args: SmallVec::new(),
            order: SmallVec::new(),
            pack,
            proc: direct.and_then(|(_, header)| header.proc),
            values,
        };
        if let Some(rank) = score.as_deref_mut() {
            rank.variadic = pack != PackPlan::None;
            let exact = ConversionRank::new(MatchClass::ExactOrContextualFit, 0);
            rank.arguments.resize(actuals.len(), exact);
        }
        let binder = parameters
            .variadic
            .map_or(ParameterBinder::Runtime, |p| p.binder);
        let item = captures.pack.or_else(|| sig.varargs.element());
        let mut constant_items = item
            .filter(|&ty| expand && ty == TypeId::CODE && binder != ParameterBinder::TypeParameter)
            .map(|ty| (ty, Vec::with_capacity(site.extra.len())));
        let trial = score.is_some() && !expand;
        // Visit operands in lexical order. In particular an expansion can
        // publish bindings to later arguments, never to earlier ones.
        for (source_index, index) in site.written() {
            let arg = actuals[source_index];
            let actual = (source_index, arg);
            let mut choice = None;
            let mut capture = None;
            let param = params.get(index);
            let incoming = match param {
                Some(_) => captures.fixed(index),
                None => captures.pack,
            };
            // A capture already needed its incoming fit before #modify.
            // Only completed runtime destinations can use conditional fits.
            let runtime = param.map_or(binder, |p| p.binder) == ParameterBinder::Runtime;
            let pass = if trial && incoming.is_none() && (surface.is_some() || runtime) {
                ArgumentPass::Trial(
                    &mut candidate.fits,
                    FormalIndex::from_u32(index as u32),
                    &mut choice,
                )
            } else if score.is_none()
                && !expand
                && self.track_inputs
                && incoming.is_none()
                && runtime
            {
                ArgumentPass::Projected
            } else {
                ArgumentPass::Required(None)
            };
            let (val, mut plan) = if let Some(param) = param {
                let ty = incoming.unwrap_or(param.ty);
                let (val, plan) = self.fixed_argument(site, param, actual, ty, sig.flags, pass)?;
                // Only runtime formals can gain a constant from rematching.
                // The selected scope owns the final `$` and baked `$$` values.
                if let CandidateValues::Expansion { constants, .. } = &mut candidate.values
                    && incoming.is_none()
                    && param.binder == ParameterBinder::Runtime
                {
                    let converted = self.converted_constant(val, &plan, span)?;
                    if let Some(value) = self.static_actual_value(converted) {
                        constants.push((index as u32, value));
                    }
                } else if let CandidateValues::Defaults { automatic, .. } = &mut candidate.values
                    && param.binder == ParameterBinder::AutoBake
                {
                    // Automatic values stay in written order until defaults
                    // are resolved, after the winner's fits have been verified.
                    capture = Some(automatic.len());
                    automatic.push((index, arg.value, val));
                }
                (val, plan)
            } else {
                self.pack_argument(
                    site,
                    actual,
                    binder,
                    item,
                    pass,
                    constant_items.as_mut().map(|(_, items)| items),
                )?
            };
            // Score the best possible argument, not its provisional
            // backing. Both plans agree on the destination. Only the
            // argument itself may publish a shape through this slot.
            if let Some(choice) = choice {
                let written = candidate.order.len() as u32;
                let identity = ConversionPlan::identity(plan.to);
                let borrow = std::mem::replace(&mut plan, identity);
                stage_fit(&mut candidate.fits, PendingFit::Pair {
                    capture,
                    source: source_index,
                    written,
                    slot: index,
                    borrow,
                    choice,
                });
            }
            if let Some(rank) = score.as_deref_mut() {
                rank.arguments[source_index] = authored_argument_rank(inputs, val, &plan);
            }
            // Store the authored ordinal on the conversion, not the operand.
            if matches!(inputs, CallInputs::Authored(..))
                && let Conversion::PointeeValue { argument } | Conversion::UsingAs { argument, .. } =
                    &mut plan.kind
            {
                *argument = std::num::NonZeroU32::new(
                    u32::try_from(source_index + 1)
                        .map_err(|_| invalid(span, "call argument ordinal exceeds u32"))?,
                );
            }
            let source = if index < params.len() && pool.is_procedure_template(plan.to) {
                ArgSource::Template
            } else {
                inputs.source(source_index, arg)
            };
            candidate.order.push(index as u32);
            candidate.args.push(ResolvedArg {
                source,
                conversion: plan,
                spread: arg.spread,
            });
        }
        if let Some((element, items)) = constant_items
            && let CandidateValues::Expansion { pack, .. } = &mut candidate.values
        {
            *pack = Some(self.pool().intern_constant_pack(element, items));
        }
        // Reuse the consumed schedule for an in-place permutation into
        // formal order, with defaults following the supplied evaluation.
        let Some(mut map) = site.permutation.take() else {
            return Ok(candidate);
        };
        map.retain(|slot| slot.is_some());
        for (index, param) in params.iter().enumerate() {
            if site.fixed[index].is_some() {
                continue;
            }
            let default = param
                .default
                .ok_or_else(|| site.missing(index, param, pool))?;
            map.push(Some(FormalIndex::from_u32(index as u32)));
            candidate.args.push(ResolvedArg {
                source: ArgSource::Default(default),
                conversion: ConversionPlan::identity(param.ty),
                spread: false,
            });
        }
        if let Some(rank) = score {
            rank.defaults = candidate.args.len() - candidate.order.len();
        }
        for i in 0..map.len() {
            while let Some(dest) = map[i]
                && dest.index() != i
            {
                candidate.args.swap(i, dest.index());
                map.swap(i, dest.index());
            }
        }
        Ok(candidate)
    }
}
