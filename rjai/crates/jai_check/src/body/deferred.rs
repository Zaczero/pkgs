//! A signature can need the value of a projected expression for a conversion
//! or a specialization key. Keep just the checked operations, not syntax:
//! asking for evidence must not recheck a call or repeat a lexical effect.

use super::*;
use crate::rules::conversions::{self, Conversion, ConversionRank};

jai_core::define_index!(pub(super) struct FoldId, unordered);
jai_core::define_index!(pub(super) struct FitId, unordered);
jai_core::define_index!(pub(super) struct IncomingId, unordered);
jai_core::define_index!(struct AssemblyId, unordered);
jai_core::define_index!(struct CoercionId, unordered);

#[derive(Clone, Copy)]
pub(super) enum Input {
    Known(ConstId),
    Fold(FoldId),
}

#[derive(Clone, Copy)]
enum Fold {
    /// A slice descriptor replaced this trial's tentative element array.
    Runtime,
    /// The immutable scope can never supply the value. A demand restarts
    /// inference with a different input row, never a placeholder constant.
    InferenceInput(ScopeId, SymId),
    Run(RunRead, u32, TypeId),
    Unary(Unary, Input),
    Binary(Binary, Input, Input),
    Aggregate(AssemblyId),
    /// Count and truth can both use the fixed length from the type. Only
    /// eligibility depends on the receiver: a runtime arm must still run.
    Extent(FoldId, ConstId),
    Select(FoldId, Option<Input>, Option<Input>),
    Selected(Input),
}

#[derive(Clone, Copy)]
enum Unary {
    Eval(Operator, TypeId),
    Convert(TypeId),
    Byte,
    Truncate(TypeId),
    Bitcast(const_eval::ScalarBitcast),
    Coerce(CoercionId),
    Field(u32),
    Count(TypeId),
}

#[derive(Clone, Copy)]
enum Binary {
    Eval(Operator, TypeId),
    Element(TypeId),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Demand {
    /// Prove capture without demanding even a selector.
    Guaranteed,
    Eligibility,
    Value,
}

enum Folded {
    Eligible,
    Value(ConstId),
}

struct Coercion {
    from: TypeId,
    plan: ConversionPlan,
    owner: jai_intern::consts::ViewOwner,
}

/// A choice has two independent proof obligations, not a fold of its
/// selector. Keep nested requirements as links rather than copying arms.
#[derive(Clone, Copy)]
enum Fit {
    Operand(Input, TypeId),
    Both(FitId, FitId),
    Rejected(IncomingId),
}

/// A saved invocation or argument trial can still own an ID after rollback.
/// Keep indices stable for the whole attempt, including expression splices.
/// A resolved choice only memoizes its original, immutable selector result.
/// None of this scratch is published in CheckedBody.
#[derive(Default)]
pub(super) struct Folds {
    steps: IndexVec<FoldId, Fold>,
    fits: IndexVec<FitId, Fit>,
    incoming: IndexVec<IncomingId, Option<Box<CheckError>>>,
    assemblies: IndexVec<AssemblyId, Arc<initializer::Assembly>>,
    conversions: IndexVec<CoercionId, Coercion>,
}

impl ConstEvidence {
    pub(super) fn fold_input(self) -> Option<Input> {
        match self {
            Self::Deferred(id) => Some(Input::Fold(id)),
            other => other.known().map(Input::Known),
        }
    }
}

impl Val {
    pub(super) fn fold_input(self) -> Option<Input> {
        self.constant.fold_input()
    }

    pub(super) fn deferred_constant(self) -> bool {
        matches!(self.constant, ConstEvidence::Deferred(_))
    }

    pub(super) fn can_capture(self) -> bool {
        self.fold_input().is_some()
    }

    pub(super) fn deferred_fit(self, to: TypeId) -> bool {
        self.deferred_constant()
            || matches!(self.category, ValueCategory::ChoiceFits(ty, Some(_)) if ty == to)
    }
}

impl BodyChecker<'_, '_> {
    /// Record the first contradictory arm independently of the temporary
    /// choice category. A parent join, literal storage or a block can
    /// replace that category before we know which path was selected.
    pub(super) fn incoming_operand(&mut self, expr: LocalExprId, to: TypeId) -> Checked<Val> {
        if !matches!(
            self.fragment.expr(expr),
            ExprView::If(_) | ExprView::Block { .. } | ExprView::Directive { .. }
        ) {
            return self.operand(expr, Operand::Capture(ExpectedType::Concrete(to)));
        }
        let incoming = self.folds.get_or_insert_default().incoming.push(None);
        let mut value = self.operand(expr, Operand::Incoming(to, incoming))?;
        let folds = self.folds.as_deref_mut().expect("incoming operand");
        if folds.incoming[incoming].is_some() {
            let proof = folds.fits.push(Fit::Rejected(incoming));
            value.category = ValueCategory::ChoiceFits(to, Some(proof));
        }
        Ok(value)
    }

    pub(super) fn reject_incoming(&mut self, id: IncomingId, error: CheckError) {
        self.folds
            .as_deref_mut()
            .expect("incoming operand")
            .incoming[id]
            .get_or_insert_with(|| Box::new(error));
    }

    /// An error retained past the splice must still identify the inserted
    /// file. Do not append sites to an earlier sibling's rejection.
    pub(super) fn splice_operand(
        &mut self,
        id: LocalExprId,
        operand: Operand,
        entries: &mut calls::EntryPass<'_>,
        source: Option<&mut Option<Val>>,
        site: (FileId, TextRange),
    ) -> Checked<Val> {
        let Operand::Incoming(_, incoming) = operand else {
            return self.operand_source(id, operand, entries, source);
        };
        let previous = self.folds.as_ref().expect("incoming operand").incoming[incoming].is_some();
        let value = self.operand_source(id, operand, entries, source)?;
        if !previous {
            let error = &mut self.folds.as_mut().expect("incoming operand").incoming[incoming];
            if let Some(reason) = error.take() {
                *error = Some(Box::new(reason.with_inline_site(
                    self.fragment.file(),
                    site,
                    "inserted here",
                )));
            }
        }
        Ok(value)
    }

    fn defer(&mut self, step: Fold) -> FoldId {
        let folds = self.folds.get_or_insert_default();
        folds.steps.push(step)
    }

    pub(super) fn inference_type(
        &mut self,
        scope: ScopeId,
        name: SymId,
        span: TextRange,
    ) -> Checked<Val> {
        if !self.run_type_only() {
            return Err(CheckError::Wait(
                WaitTarget::InferenceInput(scope, name),
                span,
            ));
        }
        Ok(Val {
            constant: ConstEvidence::Deferred(self.defer(Fold::InferenceInput(scope, name))),
            ..Val::new(TypeId::TYPE)
        })
    }

    pub(super) fn is_inference_input(&self, value: Val) -> bool {
        let ConstEvidence::Deferred(id) = value.constant else {
            return false;
        };
        let folds = self.folds.as_deref().expect("deferred fold owner");
        matches!(folds.steps[id], Fold::InferenceInput(..))
    }

    /// Parent recipes may already reference this array through a conversion.
    /// Retire just the private assembly, not its sources or enclosing choice.
    pub(super) fn discard_array(&mut self, id: FoldId) {
        let step = &mut self.folds.as_mut().expect("array fold owner").steps[id];
        debug_assert!(matches!(step, Fold::Aggregate(_)));
        *step = Fold::Runtime;
    }

    pub(super) fn run_value(&mut self, site: RunRead, index: usize, ty: TypeId) -> Val {
        if self.track_inputs {
            self.draft
                .rows
                .inputs
                .push(((), probe::Observation::Projected(site)));
        }
        let index = u32::try_from(index).expect("result index");
        Val {
            constant: ConstEvidence::Deferred(self.defer(Fold::Run(site, index, ty))),
            ..Val::new(ty)
        }
    }

    pub(super) fn defer_assembly(&mut self, assembly: initializer::Assembly) -> ConstEvidence {
        let id = self
            .folds
            .get_or_insert_default()
            .assemblies
            .push(Arc::new(assembly));
        ConstEvidence::Deferred(self.defer(Fold::Aggregate(id)))
    }

    pub(super) fn deferred_choice(&mut self, cond: Val, yes: Val, no: Val) -> ConstEvidence {
        let ConstEvidence::Deferred(test) = cond.constant else {
            return ConstEvidence::Runtime;
        };
        match (yes.fold_input(), no.fold_input()) {
            (None, None) => ConstEvidence::Runtime,
            (yes, no) => ConstEvidence::Deferred(self.defer(Fold::Select(test, yes, no))),
        }
    }

    pub(super) fn deferred_conversion(
        &mut self,
        expr: LocalExprId,
        from: TypeId,
        source: FoldId,
        plan: &ConversionPlan,
    ) -> ConstEvidence {
        let operation = match plan.kind {
            Conversion::BoxAny | Conversion::PointeeValue { .. } => return ConstEvidence::Runtime,
            Conversion::Identity => return ConstEvidence::Deferred(source),
            Conversion::Numeric => Unary::Convert(plan.to),
            Conversion::ToBool
                if let TypeView::FixedArray { len, .. } = self.pool().type_view(from) =>
            {
                // Like `.count`, truth needs the operand's eligibility,
                // including a selected runtime arm, but not its elements.
                let truth = if len == 0 {
                    ConstId::FALSE
                } else {
                    ConstId::TRUE
                };
                return self.fixed_extent(ConstEvidence::Deferred(source), truth);
            },
            Conversion::ByteLiteral(byte) => {
                return ConstEvidence::Known(self.pool().intern_byte(byte));
            },
            _ => {
                let conversion = Coercion {
                    from,
                    plan: plan.clone(),
                    owner: jai_intern::consts::ViewOwner::Expression {
                        scope: self.scope.to_u32(),
                        fragment: self.fragment_id.to_u32(),
                        expression: expr.to_u32(),
                    },
                };
                Unary::Coerce(
                    self.folds
                        .get_or_insert_default()
                        .conversions
                        .push(conversion),
                )
            },
        };
        ConstEvidence::Deferred(self.defer(Fold::Unary(operation, Input::Fold(source))))
    }

    /// Record just the arms which need a value. A known incompatible
    /// sibling can then rule out the destination without executing them.
    pub(super) fn defer_arm(&mut self, arm: Val, to: TypeId, pending: &mut Option<FitId>) -> bool {
        let next = match arm.category {
            ValueCategory::ChoiceFits(ty, Some(id)) if ty == to => id,
            ValueCategory::ChoiceFits(ty, None) if ty == to => return true,
            _ if arm.deferred_constant()
                && ConversionRank::value_fit(arm.ty, to).is_some()
                && conversions::conversion(
                    self.pool(),
                    arm.ty,
                    to,
                    None,
                    ConversionMode::Implicit,
                )
                .is_none() =>
            {
                let input = arm.fold_input().expect("projected arm");
                self.folds
                    .get_or_insert_default()
                    .fits
                    .push(Fit::Operand(input, arm.ty))
            },
            _ => return false,
        };
        *pending = Some(match *pending {
            None => next,
            Some(first) => self
                .folds
                .as_mut()
                .expect("choice owner")
                .fits
                .push(Fit::Both(first, next)),
        });
        true
    }

    pub(super) fn choice_fits(
        &mut self,
        proof: FitId,
        to: TypeId,
        span: TextRange,
    ) -> Checked<bool> {
        let mut pending = SmallVec::<[FitId; 4]>::new();
        pending.push(proof);
        while let Some(id) = pending.pop() {
            match self.folds.as_ref().expect("choice owner").fits[id] {
                Fit::Both(left, right) => pending.extend([right, left]),
                Fit::Rejected(id) => {
                    let error = self.folds.as_ref().expect("choice owner").incoming[id]
                        .as_deref()
                        .expect("rejected arm");
                    return Err(error.clone());
                },
                Fit::Operand(input, from) => {
                    let Some(value) = self.fold_constant(input, span)? else {
                        return Ok(false);
                    };
                    let constant = conversions::ConversionConstant {
                        value: self.pool().const_view(value),
                        string_literal: false,
                    };
                    if conversions::conversion(
                        self.pool(),
                        from,
                        to,
                        Some(constant),
                        ConversionMode::Implicit,
                    )
                    .is_none()
                    {
                        return Ok(false);
                    }
                },
            }
        }
        Ok(true)
    }

    /// Only a winner may fold this recipe. Fit verification independently
    /// checks every written entry, even in a nonconstant aggregate.
    pub(super) fn deferred_entry(&mut self, value: Val, ty: TypeId) -> ConstEvidence {
        let Some(input) = value.fold_input() else {
            return ConstEvidence::Runtime;
        };
        let op = if value.ty == TypeId::STRING {
            debug_assert_eq!(ty, TypeId::U8);
            Unary::Byte
        } else {
            Unary::Convert(ty)
        };
        ConstEvidence::Deferred(self.defer(Fold::Unary(op, input)))
    }

    pub(super) fn deferred_cast(
        &mut self,
        input: Val,
        repr: TypeId,
        truncate: bool,
    ) -> ConstEvidence {
        let op = if truncate {
            Unary::Truncate(repr)
        } else {
            Unary::Convert(repr)
        };
        let value = input.fold_input().expect("deferred cast operand");
        ConstEvidence::Deferred(self.defer(Fold::Unary(op, value)))
    }

    pub(super) fn deferred_bitcast(
        &mut self,
        input: Val,
        operation: const_eval::ScalarBitcast,
    ) -> ConstEvidence {
        let value = input.fold_input().expect("deferred bitcast operand");
        ConstEvidence::Deferred(self.defer(Fold::Unary(Unary::Bitcast(operation), value)))
    }

    pub(super) fn deferred_unary(
        &mut self,
        op: Operator,
        input: Val,
        repr: TypeId,
    ) -> ConstEvidence {
        let value = input.fold_input().expect("deferred unary operand");
        ConstEvidence::Deferred(self.defer(Fold::Unary(Unary::Eval(op, repr), value)))
    }

    pub(super) fn deferred_binary(
        &mut self,
        op: Operator,
        a: Val,
        b: Val,
        repr: TypeId,
    ) -> ConstEvidence {
        // An open layout query has no bits to fold until its scope is
        // replaced. Keep that prerequisite through literal arithmetic. A
        // runtime operand or an unrelated deferred read still needs its
        // own eligibility and evaluation order below.
        if repr == TypeId::UNTYPED_INT && expr::arithmetic(op) {
            if self.is_inference_input(a) && (b.known().is_some() || self.is_inference_input(b)) {
                return a.constant;
            }
            if self.is_inference_input(b) && a.known().is_some() {
                return b.constant;
            }
        }
        // A runtime right operand need not make a short circuit runtime.
        if a.deferred_constant() {
            match op {
                Operator::LogicalAnd => {
                    return self.deferred_choice(a, b, Val::constant(TypeId::BOOL, ConstId::FALSE));
                },
                Operator::LogicalOr => {
                    return self.deferred_choice(a, Val::constant(TypeId::BOOL, ConstId::TRUE), b);
                },
                _ => {},
            }
        }
        self.strict_pair(Binary::Eval(op, repr), a, b)
    }

    pub(super) fn deferred_element(&mut self, array: Val, index: Val) -> ConstEvidence {
        self.strict_pair(Binary::Element(array.ty), array, index)
    }

    pub(super) fn fixed_extent(&mut self, base: ConstEvidence, value: ConstId) -> ConstEvidence {
        match base {
            ConstEvidence::Deferred(source) => {
                ConstEvidence::Deferred(self.defer(Fold::Extent(source, value)))
            },
            _ => ConstEvidence::Runtime,
        }
    }

    fn strict_pair(&mut self, op: Binary, a: Val, b: Val) -> ConstEvidence {
        match (a.fold_input(), b.fold_input()) {
            (Some(a), Some(b)) => ConstEvidence::Deferred(self.defer(Fold::Binary(op, a, b))),
            _ => ConstEvidence::Runtime,
        }
    }

    pub(super) fn deferred_member(
        &mut self,
        base: Val,
        name: SymId,
        path: &[PlaceStep],
    ) -> ConstEvidence {
        let ConstEvidence::Deferred(mut source) = base.constant else {
            return ConstEvidence::Runtime;
        };
        if name == SymId::COUNT
            && matches!(
                self.pool().type_view(self.pool().representation(base.ty)),
                TypeView::String | TypeView::Slice { .. }
            )
        {
            return ConstEvidence::Deferred(
                self.defer(Fold::Unary(Unary::Count(base.ty), Input::Fold(source))),
            );
        }
        // Only inline value fields, never a pointer load or a descriptor's data.
        for &step in path {
            let PlaceStep::Field(ordinal) = step else {
                return ConstEvidence::Runtime;
            };
            source = self.defer(Fold::Unary(Unary::Field(ordinal), Input::Fold(source)));
        }
        ConstEvidence::Deferred(source)
    }

    fn result_constant(
        &mut self,
        site: RunRead,
        index: u32,
        ty: TypeId,
        span: TextRange,
    ) -> Checked<ConstId> {
        self.run_results(site, span)?
            .get(index as usize)
            .filter(|result| result.ty == ty)
            .map(|result| result.value)
            .ok_or_else(|| invalid(span, "#run result does not match its inferred type"))
    }

    pub(super) fn required_constant(
        &mut self,
        value: Val,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        match value.constant {
            ConstEvidence::Deferred(id) => self.fold_constant(Input::Fold(id), span),
            other => Ok(other.known()),
        }
    }

    /// An all-arm proof may be demanded only for a captured choice. Resolve
    /// its selection before even attempting that proof. Other conversions
    /// still own materialization (including boxing a constant as Any).
    pub(super) fn capture_eligible(&mut self, value: Val, span: TextRange) -> Checked<bool> {
        let (ValueCategory::ChoiceFits(_, Some(_)), Some(input @ Input::Fold(_))) =
            (value.category, value.fold_input())
        else {
            return Ok(value.can_capture());
        };
        self.with_fold_selections(|check, selected| {
            let mut resolves = |demand| {
                check
                    .resolve_fold(input, span, demand, selected)
                    .map(|result| result.is_some())
            };
            // If every path supplies a constant, an impossible arm should
            // reject the candidate without even executing the selector.
            if resolves(Demand::Guaranteed)? {
                return Ok(true);
            }
            if !resolves(Demand::Eligibility)? {
                return Ok(false);
            }
            // Selection pruned all unselected arms. A projection still
            // lacking a constant representation can itself select runtime.
            Ok(resolves(Demand::Guaranteed)? || resolves(Demand::Value)?)
        })
    }

    fn fold_constant(&mut self, input: Input, span: TextRange) -> Checked<Option<ConstId>> {
        self.with_fold_selections(|check, selected| {
            match check.resolve_fold(input, span, Demand::Value, selected)? {
                Some(Folded::Value(value)) => Ok(Some(value)),
                _ => Ok(None),
            }
        })
    }

    // Keep selections through all passes of one decision. A shared invocation
    // can outlive a losing trial, so the winner must be able to observe the
    // selector's inputs again, even if the earlier decision failed.
    fn with_fold_selections<T>(
        &mut self,
        decide: impl FnOnce(&mut Self, &mut Vec<(FoldId, Fold)>) -> Checked<T>,
    ) -> Checked<T> {
        let mut selected = Vec::new();
        let result = decide(self, &mut selected);
        if !selected.is_empty() {
            let folds = self.folds.as_mut().expect("selector fold owner");
            for (id, original) in selected {
                folds.steps[id] = original;
            }
        }
        result
    }

    // First resolve the selectors that determine whether this could be a
    // constant at all. For example {#run seed(), ifx #run flag() then x else 1}
    // with runtime x needs the flag before we know whether to request seed.
    // Keep both traversals iterative, even for long chains of nested choices.
    fn resolve_fold(
        &mut self,
        input: Input,
        span: TextRange,
        demand: Demand,
        selected: &mut Vec<(FoldId, Fold)>,
    ) -> Checked<Option<Folded>> {
        use Demand::{Eligibility, Guaranteed, Value};
        enum Work {
            Visit(Input, Demand),
            Select(FoldId),
            Unary(Unary),
            Binary(Binary),
            Assemble(AssemblyId),
            EligibilityDone,
        }
        let mut work = SmallVec::<[Work; 8]>::new();
        let mut values = SmallVec::<[ConstId; 4]>::new();
        match demand {
            Guaranteed | Eligibility => {
                work.extend([Work::EligibilityDone, Work::Visit(input, demand)])
            },
            Value => work.extend([Work::Visit(input, Value), Work::Visit(input, Eligibility)]),
        }
        let pool = self.pool();
        let bad_fold = |error| invalid(span, format!("constant expression: {error}"));
        while let Some(step) = work.pop() {
            let folds = self.folds.as_deref_mut().expect("deferred fold owner");
            match step {
                Work::EligibilityDone => return Ok(Some(Folded::Eligible)),
                Work::Visit(Input::Known(id), demand) => {
                    if demand == Value {
                        values.push(id);
                    }
                },
                Work::Visit(Input::Fold(id), demand) => match folds.steps[id] {
                    Fold::Runtime => return Ok(None),
                    Fold::InferenceInput(scope, name) => {
                        if demand == Value {
                            return Err(CheckError::Wait(
                                WaitTarget::InferenceInput(scope, name),
                                span,
                            ));
                        }
                    },
                    Fold::Run(site, index, ty) => {
                        if demand == Value {
                            values.push(self.result_constant(site, index, ty, span)?);
                        }
                    },
                    Fold::Selected(input) => work.push(Work::Visit(input, demand)),
                    Fold::Extent(source, value) => match demand {
                        Guaranteed | Eligibility => {
                            work.push(Work::Visit(Input::Fold(source), demand))
                        },
                        Value => values.push(value),
                    },
                    Fold::Select(test, yes, no) if demand == Guaranteed => {
                        let (Some(yes), Some(no)) = (yes, no) else {
                            return Ok(None);
                        };
                        work.extend([
                            Work::Visit(no, demand),
                            Work::Visit(yes, demand),
                            Work::Visit(Input::Fold(test), demand),
                        ]);
                    },
                    Fold::Binary(Binary::Element(_), ..)
                    | Fold::Unary(Unary::Field(_) | Unary::Count(_) | Unary::Coerce(_), _)
                        if demand == Guaranteed =>
                    {
                        return Ok(None);
                    },
                    Fold::Select(test, ..) => {
                        debug_assert!(demand == Eligibility);
                        work.extend([
                            Work::Select(id),
                            Work::Visit(Input::Fold(test), Value),
                            Work::Visit(Input::Fold(test), Eligibility),
                        ]);
                    },
                    Fold::Aggregate(handle) => {
                        if demand == Value {
                            work.push(Work::Assemble(handle));
                        }
                        work.extend(
                            folds.assemblies[handle]
                                .inputs
                                .iter()
                                .rev()
                                .map(|&input| Work::Visit(input, demand)),
                        );
                    },
                    Fold::Binary(op, left, right) => {
                        if demand == Value {
                            work.push(Work::Binary(op));
                        }
                        work.extend([Work::Visit(right, demand), Work::Visit(left, demand)]);
                    },
                    Fold::Unary(op, value) => {
                        if demand == Value {
                            work.push(Work::Unary(op));
                        }
                        work.push(Work::Visit(value, demand));
                    },
                },
                Work::Select(id) => {
                    let Fold::Select(_, yes, no) = folds.steps[id] else {
                        unreachable!()
                    };
                    let taken = const_eval::condition(pool, values.pop().expect("choice selector"))
                        .map_err(|error| invalid(span, format!("constant selector: {error}")))?;
                    let Some(arm) = (if taken { yes } else { no }) else {
                        return Ok(None);
                    };
                    if self.track_inputs {
                        selected.push((id, folds.steps[id]));
                    }
                    folds.steps[id] = Fold::Selected(arm);
                    work.push(Work::Visit(arm, Eligibility));
                },
                Work::Assemble(handle) => {
                    let assembly = Arc::clone(&folds.assemblies[handle]);
                    let offset = values.len() - assembly.inputs.len();
                    let value = self.finish_assembly(&assembly, &values[offset..], span)?;
                    values.truncate(offset);
                    values.push(value);
                },
                Work::Binary(operation) => {
                    let right = values.pop().expect("right operand");
                    let left = values.pop().expect("left operand");
                    let value = match operation {
                        Binary::Eval(op, repr) => {
                            const_eval::binary(pool, op, left, right, repr).map_err(bad_fold)?
                        },
                        Binary::Element(ty) => {
                            let Some(element) =
                                self.projected_element(pool.const_view(left), right, ty, span)?
                            else {
                                return Ok(None);
                            };
                            element
                        },
                    };
                    values.push(value);
                },
                Work::Unary(operation) => {
                    let value = values.last_mut().expect("unary operand");
                    *value = match operation {
                        Unary::Eval(op, repr) => {
                            const_eval::unary(pool, op, *value, repr).map_err(bad_fold)?
                        },
                        Unary::Byte => {
                            let byte = conversions::string_byte(pool.const_view(*value))
                                .ok_or_else(|| invalid(span, "expected a single byte"))?;
                            pool.intern_byte(byte)
                        },
                        Unary::Convert(repr) => {
                            const_eval::convert_numeric(pool, *value, repr).map_err(bad_fold)?
                        },
                        Unary::Truncate(repr) => {
                            const_eval::convert_unchecked_integer(pool, *value, repr)
                                .map_err(bad_fold)?
                        },
                        Unary::Bitcast(operation) => {
                            let Some(folded) = operation.fold(pool, *value) else {
                                return Ok(None);
                            };
                            folded
                        },
                        Unary::Field(ordinal) => {
                            let Some(field) =
                                self.projected_fields(*value, [PlaceStep::Field(ordinal)], span)?
                            else {
                                return Ok(None);
                            };
                            field
                        },
                        Unary::Count(ty) => {
                            let Some(count) = self.projected_count(ty, *value) else {
                                return Ok(None);
                            };
                            count
                        },
                        Unary::Coerce(handle) => {
                            let conversion = &folds.conversions[handle];
                            let mut plan = conversion.plan.clone();
                            let source = Val::constant(conversion.from, *value);
                            let owner = conversion.owner;
                            self.select_literal_storage(owner, *value, &mut plan);
                            let Some(value) = self.converted_constant(source, &plan, span)? else {
                                return Ok(None);
                            };
                            value
                        },
                    };
                },
            }
        }
        debug_assert_eq!(values.len(), 1);
        Ok(values.pop().map(Folded::Value))
    }
}
