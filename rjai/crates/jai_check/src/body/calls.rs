//! Candidate-local argument matching and winner-only publication.

mod arguments;
mod inference;
mod invocations;
pub(super) use arguments::EntryPass;
use arguments::{ArgumentOrder, ArgumentPass, PendingFits};
pub(super) use inference::structural_operand;
pub(super) use invocations::{OperandInvocations, SuppliedArrows};
use jai_intern::{ConstView, PolyArg, PolyArgsId, ProcFlags, Varargs};
use jai_ir::{CallArg, DirectiveKind, List, LocalNode, TypeArg};

use super::*;
use crate::rules::conversions::{
    Conversion, ConversionRank, MatchClass, NumericFit, Projection, conversion,
};
use crate::rules::generics::{
    PolyBindings, ProjectionCheck, Unification, deducible_binders, match_callback, omitted_result,
    template_projection, type_binders, unify_argument, unify_poly_type,
};
use crate::rules::ranking::{self, MatchScore, Ranked};
use crate::scope::Search;

/// A named value can start a field path, but never a declaration lookup.
/// Keep the path in reverse order so its next member is at the end.
enum QualifiedTarget {
    Lookup(LookupAnswer),
    Fields(TypeId, SmallVec<[SymId; 4]>),
}

pub(super) enum OperatorUse<'a> {
    Value(Option<&'a mut OperatorRejections>),
    Subscript,
    Effect,
}

/// Retain a bounded sample only for operand types the operator declares.
/// A rejection is not an error until the built-in operation also fails.
#[derive(Default)]
pub(super) struct OperatorRejections(SmallVec<[(DefId, CheckReason); 4]>);

impl OperatorRejections {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn explain(
        &mut self,
        checker: &BodyChecker<'_, '_>,
        fallback: CheckError,
        op: Operator,
        lhs: TypeId,
        rhs: TypeId,
    ) -> CheckError {
        let CheckError::Invalid(span, ..) = fallback else {
            return fallback;
        };
        let pool = checker.pool();
        let mut error = invalid(
            span,
            format!(
                "no `operator{}` accepts `{}` and `{}`",
                op.spelling(),
                pool.display_type(lhs),
                pool.display_type(rhs)
            ),
        );
        for (def, reason) in self.0.drain(..) {
            error = error.with_note(jai_core::DiagNote::note(
                checker.world.declaration_location(def),
                reason.render(checker.world),
            ));
        }
        error
    }
}

enum CodeOperand {
    Local(TypeId),
    Forward,
    Binding(LookupAnswer),
    // An expansion parameter can carry a checked procedure constant. Its
    // identifier is still inert syntax when quoted as an ordinary argument.
    StoredProcedure(DefId),
}

enum CodeActual {
    Forward,
    Capture(Option<CodeArgumentFact>),
}

struct QuotedCall {
    callee: LocalExprId,
    args: List<CallArg>,
    bake: Option<DirectiveKind>,
}

#[derive(Clone, Copy)]
struct PreparedActual {
    value: Val,
    source: ArgSource,
}

// Score how the source obtained its width, without changing its conversion
// or applying contextual preferences to an already prepared operand.
fn authored_argument_rank(
    inputs: CallInputs<'_>,
    value: Val,
    plan: &ConversionPlan,
) -> ConversionRank {
    let mut rank = plan.rank;
    if matches!(inputs, CallInputs::Authored(..))
        && plan.kind == Conversion::Identity
        && value.contextual_float64()
    {
        rank.fit = NumericFit::ContextualFloat64Arithmetic;
    }
    rank
}

#[derive(Clone, Copy)]
enum CallInputs<'a> {
    Authored(LocalExprId, &'a [CallArg], CallPurpose),
    Prepared(&'a [CallArg], &'a [PreparedActual]),
}

impl<'a> CallInputs<'a> {
    fn args(self) -> &'a [CallArg] {
        match self {
            Self::Authored(_, args, _) | Self::Prepared(args, _) => args,
        }
    }

    fn expression(self) -> Option<LocalExprId> {
        match self {
            Self::Authored(id, ..) => Some(id),
            Self::Prepared(..) => None,
        }
    }

    fn source(self, index: usize, arg: CallArg) -> ArgSource {
        match self {
            Self::Authored(..) => ArgSource::Actual(arg.value),
            Self::Prepared(_, values) => values[index].source,
        }
    }
}

/// A declaration can be specialized. An indirect interface (including a
/// quoted-call probe) is already concrete and need not have a declaration.
enum Callee<'p> {
    Direct(DefId, &'p ProcedureHeader),
    Interface(ProcSigId, CallParameters<'p>),
}

jai_core::define_index!(pub(super) struct FormalIndex, unordered);

/// The association cannot change during specialization. Inference visits
/// binding sites by dependency; the concrete caller owns source order.
struct Arguments<'p> {
    inputs: CallInputs<'p>,
    span: TextRange,
    fixed: &'p [Option<(usize, CallArg)>],
    extra: &'p [(usize, CallArg)],
    /// Only calls not already in formal order need a permutation. A hole
    /// in that map is an explicit omission, not a supplied expression.
    permutation: Option<SmallVec<[Option<FormalIndex>; 4]>>,
}

impl Arguments<'_> {
    fn written(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.written_from(0)
    }

    fn written_from(&self, first: usize) -> impl Iterator<Item = (usize, usize)> + '_ {
        (first..self.inputs.args().len()).filter_map(|source| {
            let slot = match &self.permutation {
                Some(map) => map[source]?.index(),
                None => source,
            };
            Some((source, slot))
        })
    }

    fn supplied(&self, slot: usize) -> (usize, CallArg) {
        if let Some(entry) = self.fixed.get(slot) {
            entry.expect("supplied fixed argument")
        } else {
            self.extra[slot - self.fixed.len()]
        }
    }

    fn missing(&self, index: usize, param: &ParameterHeader, pool: &InternPool) -> CheckError {
        let span = self.span;
        let name = param.name;
        if name == SymId::EMPTY {
            invalid(span, format!("missing argument {}", index + 1))
        } else {
            invalid(
                span,
                format!(
                    "missing argument {} (`{name}: {}`)",
                    index + 1,
                    pool.display_type(param.ty)
                ),
            )
            .for_parameter(name)
        }
    }
}

struct Candidate {
    fits: PendingFits,
    signature: ProcSigId,
    args: SmallVec<[ResolvedArg; 4]>,
    order: SmallVec<[u32; 4]>,
    pack: PackPlan,
    proc: Option<ProcId>,
    values: CandidateValues,
}

fn argument_label(source: usize, name: Option<SymId>) -> String {
    name.map_or_else(
        || format!("argument {}", source + 1),
        |n| format!("argument `{n}`"),
    )
}

/// A failed match, never a blocked lookup or a failed dependency.
struct Rejection(TextRange, CheckReason, Option<Box<ErrorDetails>>);

impl Rejection {
    fn error(self) -> CheckError {
        CheckError::Invalid(self.0, self.1, self.2)
    }
}

/// A checked argument outlives matching only for an expansion or for
/// checking an omitted recipe of a selected, otherwise closed call.
enum CandidateValues {
    Ordinary,
    Expansion {
        constants: SmallVec<[(u32, ConstId); 4]>,
        pack: Option<ConstId>,
    },
    Defaults {
        decl: DefId,
        automatic: Vec<(usize, LocalExprId, Val)>,
    },
}

impl Candidate {
    fn any_prefix(&self, header: &ProcedureHeader, pool: &InternPool) -> ranking::AnyPrefix {
        use ranking::AnyPrefix;
        let limit = match self.pack {
            PackPlan::Any { start } => start,
            PackPlan::AnyAt { index, .. } => u32::from(index),
            _ => return AnyPrefix::Other,
        };
        let mut count = 0;
        for &slot in &self.order {
            if slot >= limit {
                break;
            }
            let plan = &self.args[slot as usize].conversion;
            // Staged source identities always carry a non-exact fit rank.
            if plan.rank.class != MatchClass::ExactOrContextualFit
                || plan.kind != Conversion::Identity
            {
                return AnyPrefix::Other;
            }
            let param = &header.params[slot as usize];
            if header.generic
                && param.stage.binds
                && matches!(pool.type_view(param.ty), TypeView::PolymorphicVar(_))
            {
                return AnyPrefix::Inferred { first: count };
            }
            count += 1;
        }
        if header.generic {
            AnyPrefix::Other
        } else {
            AnyPrefix::Exact { count }
        }
    }
}

struct TrialProducts {
    rows: Rows,
    caller: CallerEffects,
}

// Only valid on the exact draft prefix from which these slots and export
// reservations were taken. Checked rows reference their original indices.
struct CallerEffects {
    locals: Vec<LocalInfo>,
    local_values: Vec<LocalValue>,
    outer_targets: Vec<Option<OuterLocal>>,
    pending_exports: Vec<inline::Export>,
    bindings: Vec<(SymId, LocalName)>,
    import_scope: Option<ScopeId>,
}

impl BodyDraft {
    // Operand scopes have closed. Only caller-visible bindings remain.
    fn take_caller_effects(&mut self, mark: &DraftMark) -> CallerEffects {
        let import_scope = self.import_scope;
        let mut bindings = Vec::new();
        self.unwind_scope(mark.lexical, |name, binding| bindings.push((name, binding)));
        CallerEffects {
            locals: self.locals.split_off(mark.locals),
            local_values: self.local_values.split_off(mark.locals),
            outer_targets: self.outer_targets.split_off(mark.locals),
            pending_exports: self.pending_exports.take_after(mark.exports),
            bindings,
            import_scope,
        }
    }

    fn apply_caller_effects(&mut self, effects: &CallerEffects) {
        self.locals.extend_from_slice(&effects.locals);
        self.local_values.extend_from_slice(&effects.local_values);
        self.outer_targets.extend_from_slice(&effects.outer_targets);
        self.pending_exports.append(&effects.pending_exports);
        for (name, binding) in effects.bindings.iter().rev() {
            self.bind_name(*name, binding.clone());
        }
        if let Some(scope) = effects.import_scope
            && self.import_scope != Some(scope)
        {
            self.enter_import(scope);
        }
    }
}

struct TrialResult {
    call: Candidate,
    foreign: bool,
    deprecated: Option<SymId>,
    products: Option<Box<TrialProducts>>,
}

impl Ranked<TrialResult> {
    /// Leave the private trial representation only after every staged
    /// source has been replaced with a verified conversion.
    fn winner(self) -> TrialResult {
        assert!(self.result.call.fits.is_none(), "unverified argument fit");
        self.result
    }
}

/// A known target is independent of the static interface used to match
/// arguments. A foreign declaration has no executable Jai body.
#[derive(Clone, Copy)]
enum KnownProcedure {
    Body(ProcId),
    Foreign(DefId),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum CallPurpose {
    Invoke,
    SelectProcedure,
    BakeArguments,
}

impl<'a> BodyChecker<'a, '_> {
    /// Only inferred storage inherits the initializer's call interface. An
    /// annotation supplies its own parameters, possibly all unnamed.
    pub(crate) fn storage_interface(
        &self,
        ty: TypeId,
        annotation: Option<TypeAnnotation>,
        value: Option<Val>,
    ) -> Option<CallInterface> {
        if let Some(annotation) = annotation {
            return annotation.value_interface(self.pool());
        }
        if !matches!(self.pool().type_view(ty), TypeView::Procedure(_)) {
            return None;
        }
        value.and_then(|v| v.call_interface(self.pool()))
    }

    pub(super) fn procedure_interface(
        &mut self,
        header: jai_ir::LocalProcId,
        checked: &ProcedureHeader,
        span: TextRange,
        defer: bool,
    ) -> Checked<Option<ProcedureTypeId>> {
        let params = || checked.params.iter().chain(&checked.variadic);
        if params().all(|p| p.name == SymId::EMPTY && p.default.is_none())
            && checked.results.iter().all(|slot| slot.interface.is_none())
        {
            return Ok(None);
        }
        let fact = self.world.procedure_type(
            ProcedureTypeRef {
                fragment: self.fragment_id,
                scope: self.lexical_scope(),
                context: self.argument_context(),
                header,
                signature: checked.signature,
            },
            checked,
            defer,
        );
        // Only deferred expressions can read local names. For an inline
        // result, capture here too: its defaults are deferred past this scope.
        if matches!(fact, Err(WaitTarget::ProcedureType(_)))
            && (checked
                .results
                .iter()
                .any(|r| matches!(r.interface, Some(ParameterInterface::Inline(_))))
                || params().any(|p| {
                    let Some(ParameterDefault::Value(source)) = p.default else {
                        return false;
                    };
                    let expr = LocalExprId::from_u32(source.index);
                    !matches!(self.fragment.expr(expr), ExprView::Literal { .. })
                }))
        {
            self.capture_local_admission(None);
        }
        self.fact(span, fact)
    }

    /// A call and a typed procedure value must choose from the same family.
    /// A Single probe only bridges the live procedure index into value lookup;
    /// without indexed sites let the ordinary identifier reader do its work.
    /// NotFound also leaves live slots to the value reader: resolving a place
    /// as a declaration would lose its address or static callback interface.
    pub(super) fn procedure_candidates(
        &mut self,
        symbol: SymId,
        backticks: u8,
        callee: LocalExprId,
        kind: LookupKind,
        span: TextRange,
    ) -> Checked<LookupAnswer> {
        Ok(self
            .procedure_lookup(symbol, backticks, LocalNode::Expression(callee), kind, span)?
            .unwrap_or(LookupAnswer::NotFound))
    }

    /// None is a live value barrier. Unlike a missing selector it also
    /// prevents a for loop from reintroducing a shadowed type-module export.
    fn procedure_lookup(
        &mut self,
        symbol: SymId,
        backticks: u8,
        node: LocalNode,
        kind: LookupKind,
        span: TextRange,
    ) -> Checked<Option<LookupAnswer>> {
        let syntax = self.fragment.node_context(node);
        let callee = match node {
            LocalNode::Expression(id) => Some(id),
            _ => None,
        };
        let request = LookupRequest {
            site: LookupSite {
                scope: self.scope,
                syntax,
            },
            symbol,
            backticks: u16::from(backticks),
            kind,
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span,
            consumer: self.consumer,
        };
        let mut family = Hits::new();
        let mut depth = 0;
        {
            let grafted = backticks == 0 && self.graft(symbol, callee).is_some();
            let mut sites = SmallVec::<[_; 4]>::new();
            if backticks == 0 && !grafted {
                for block in self.proc_scopes().rev() {
                    if let Some(overloads) = block.get(&symbol) {
                        sites.extend_from_slice(overloads);
                    }
                }
            }
            if backticks == 0 && kind == LookupKind::Single && sites.is_empty() {
                return Ok(None);
            }
            // No local layer participates in this spelling.
            if backticks == 0
                && !grafted
                && sites.is_empty()
                && !self.draft.visible.contains_key(&symbol)
                && self.lexical_parent.is_none()
                && self.draft.import_scope.is_none()
            {
                return self.resolve_lookup(request, Search::Lexical).map(Some);
            }
            let mut sites = sites.into_iter().peekable();
            let layers = self.lookup_layers(symbol, backticks, callee);
            if kind == LookupKind::Single
                && sites.peek().is_none()
                && !layers
                    .iter()
                    .any(|layer| self.layer_procedures(layer, symbol).next().is_some())
            {
                return Ok(None);
            }
            for layer in layers {
                let mut direct = Hits::new();
                let mut promoted = SmallVec::<[DefId; 2]>::new();
                let hit = |def| LookupHit::direct(def, depth);
                // Indexing a site is not an admission. Only request declarations
                // once the spelling reaches their block, never past a barrier.
                while layer.frame == 0
                    && let Some(site) = sites.next_if(|site| site.block == layer.block)
                {
                    direct.push(hit(self.local_proc_id(site, span)?));
                }
                if backticks != 0 {
                    for (site, owner) in self.layer_procedures(&layer, symbol) {
                        let Ok(Some(def)) = self.world.local_procedure(LocalCallable::Named(site))
                        else {
                            return Err(CheckError::Wait(
                                WaitTarget::ReadLocalProcedure(site, owner),
                                span,
                            ));
                        };
                        scope::merge(&mut direct, hit(def));
                    }
                }
                if let Some(binding) = self.layer_bindings(&layer).next() {
                    match *binding {
                        LocalName::Procedure(..)
                        | LocalName::PendingProcedure(..)
                        | LocalName::Overloads(_) => {
                            // Only declarations from this layer's index are already present.
                            let indexed = !direct.is_empty();
                            for binding in self.layer_bindings(&layer) {
                                let (def, source) = match *binding {
                                    LocalName::Procedure(def, source) => (def, source),
                                    LocalName::Overloads(ref members) => {
                                        for member in members.iter() {
                                            scope::merge(
                                                &mut direct,
                                                hit(member.def).through(*member),
                                            );
                                        }
                                        continue;
                                    },
                                    LocalName::PendingProcedure(site, owner) => {
                                        return Err(CheckError::Wait(
                                            WaitTarget::ReadLocalProcedure(site, owner),
                                            span,
                                        ));
                                    },
                                    _ => break,
                                };
                                if !indexed || matches!(source, ProcOrigin::Captured) {
                                    direct.push(hit(def));
                                }
                            }
                        },
                        LocalName::Pending(def) => direct.push(hit(def)),
                        LocalName::UsingStatic(def) => promoted.push(def),
                        LocalName::AmbiguousStatics(a, b) => {
                            promoted.push(a);
                            promoted.push(b);
                        },
                        LocalName::Poisoned => return Err(CheckError::Poisoned),
                        LocalName::Namespace => break,
                        LocalName::Forward { stmt, block, .. } => {
                            // The initializer may declare a callable alias. Resolve it
                            // in its owning frame before continuing this family.
                            return Err(CheckError::Forward {
                                frame: self.frames.len() - usize::from(layer.frame),
                                block,
                                stmt,
                                name: symbol,
                            });
                        },
                        _ if self.live_promotion(&layer, binding) && !direct.is_empty() => {},
                        _ => {
                            let draft = self.layer_draft(&layer);
                            if kind.is_family()
                                && let LocalName::Storage(slot, _) = *binding
                                && draft.locals[slot.index()].parameter.is_none()
                                && let LocalValue::Constant(value, _) =
                                    draft.local_values[slot.index()]
                                && let Some(def) =
                                    self.constant_procedure(draft.locals[slot.index()].ty, value)
                            {
                                direct.push(hit(def));
                            } else {
                                return Ok(if family.is_empty() {
                                    None
                                } else {
                                    Some(LookupAnswer::Overloads(family))
                                });
                            }
                        },
                    }
                }
                if !direct.is_empty() || !promoted.is_empty() || layer.imports.is_some() {
                    let level = self.resolve_lookup(request, Search::LocalLevel {
                        depth,
                        direct: &mut direct,
                        promoted: &promoted,
                        imports: layer.imports,
                    })?;
                    match level {
                        LookupAnswer::NotFound => {},
                        LookupAnswer::Overloads(hits) => {
                            for hit in hits {
                                scope::merge(&mut family, hit);
                            }
                        },
                        barrier => {
                            return Ok(Some(if family.is_empty() {
                                barrier
                            } else {
                                LookupAnswer::Overloads(family)
                            }));
                        },
                    }
                }
                depth += 1;
            }
        }
        if kind == LookupKind::Single {
            // Escapes, grafts and sites outside the occurrence's active
            // layers cannot supply a procedure from this index.
            return Ok(None);
        }
        if !family.is_empty() {
            return self
                .resolve_lookup(request, Search::AfterLocals {
                    depth,
                    family: &mut family,
                })
                .map(Some);
        }
        // Escapes, free grafts and bindings borrowed from a parent frame
        // retain the occurrence's identity rather than the insertion's.
        let local = self.probe_local(symbol, backticks, callee);
        if let Some(hits) = self.bound_procedures(local) {
            return Ok(Some(hits));
        }
        if let Some(def) = local.using_static(symbol, span)? {
            return Ok(Some(LookupAnswer::Single(LookupHit::direct(def, 0))));
        }
        if matches!(
            local,
            inline::LocalRead::Missing
                | inline::LocalRead::Bound {
                    binding: LocalName::Namespace,
                    ..
                }
        ) {
            self.resolve_lookup(request, Search::Lexical).map(Some)
        } else {
            Ok(None)
        }
    }

    /// Only declarations already in the lexical frame. In particular this
    /// does not admit a forward declaration or demand an alias's header.
    fn bound_procedures(&self, local: inline::LocalRead<'_>) -> Option<LookupAnswer> {
        if let inline::LocalRead::Bound {
            binding: LocalName::Overloads(members),
            ..
        } = local
        {
            return Some(LookupAnswer::Overloads(Hits::from_slice(members)));
        }
        if let Some(hits) = self.exported_family(local) {
            return Some(LookupAnswer::Overloads(hits));
        }
        local
            .definition()
            .map(|def| LookupAnswer::Single(LookupHit::direct(def, 0)))
    }

    fn call_expr(
        &mut self,
        id: LocalExprId,
        callee: LocalExprId,
        args: List<CallArg>,
        span: TextRange,
        purpose: CallPurpose,
    ) -> Checked<Val> {
        if let ExprView::Directive { directive } = self.fragment.expr(callee)
            && self.fragment.directive(directive).kind == jai_ir::DirectiveKind::ProcedureName
        {
            if purpose != CallPurpose::Invoke {
                return Err(invalid(
                    span,
                    "#procedure_of_call requires a concrete procedure",
                ));
            }
            let mut args_iter = self.fragment.list(args);
            let name = if let Some(arg) = args_iter.next() {
                // Like a constant alias, the name query needs the identity,
                // not an address. Preserve value-producing directives here.
                let val = self.operand(arg.value, Operand::Alias(ExpectedType::None))?;
                match val.known().map(|v| self.pool().const_view(v)) {
                    Some(ConstView::Proc(proc)) => {
                        self.world.proc_name(proc).unwrap_or(SymId::EMPTY)
                    },
                    _ => SymId::EMPTY,
                }
            } else {
                self.procedure_name()
            };
            let c = self.pool().intern_const(ConstView::String(name));
            self.draft.rows.bindings.push((id, Binding::Const(c)));
            return Ok(Val::constant(TypeId::STRING, c));
        }
        if let ExprView::Directive { directive } = self.fragment.expr(callee)
            && self.fragment.directive(directive).kind == jai_ir::DirectiveKind::Location
        {
            if purpose != CallPurpose::Invoke {
                return Err(invalid(
                    span,
                    "#procedure_of_call requires a concrete procedure",
                ));
            }
            let mut args = self.fragment.list(args);
            let Some(arg) = args.next() else {
                return self.directive(directive, Operand::Value(ExpectedType::None));
            };
            if arg.name.is_some() || arg.spread || arg.after_context_separator || args.len() != 0 {
                return Err(invalid(
                    span,
                    "#location expects zero or one positional argument",
                ));
            }
            return self.location_of_code(arg.value, span);
        }
        let mut arguments = SmallVec::<[CallArg; 4]>::new();
        let mut overrides = SmallVec::<[CallArg; 2]>::new();
        for arg in self.fragment.list(args) {
            if arg.after_context_separator {
                overrides.push(arg);
            } else {
                arguments.push(arg);
            }
        }
        let lookup_kind = if purpose == CallPurpose::Invoke {
            LookupKind::Callee
        } else {
            LookupKind::OverloadSet
        };
        let mut template = None;
        let mut checked_member = None;
        let lookup = match self.fragment.expr(callee) {
            ExprView::Ident { symbol, backticks } => {
                let answer =
                    self.procedure_candidates(symbol, backticks, callee, lookup_kind, span)?;
                if answer == LookupAnswer::NotFound
                    && let Some(alias) =
                        self.local_type_at(symbol, backticks, Some(callee), span)?
                {
                    template = self.alias_template(alias.ty, span)?;
                }
                answer
            },
            ExprView::Member {
                base: Some(base),
                name,
            } => {
                let lookup =
                    self.qualified_call_candidates(base, name, lookup_kind, span, Some(id))?;
                if lookup == LookupAnswer::NotFound && purpose != CallPurpose::BakeArguments {
                    let member_span = self.fragment.expr_span(callee);
                    match self.member(callee, Some(base), name, Operand::Callee(id), member_span)? {
                        super::expr::Member::Module(_) => {
                            return Err(invalid(member_span, "module is not callable"));
                        },
                        super::expr::Member::Value(val) => {
                            checked_member = Some(self.finish_operand(
                                callee,
                                Operand::Callee(id),
                                val,
                                member_span,
                            )?);
                            LookupAnswer::NotFound
                        },
                        super::expr::Member::Candidates(scope) => self.namespace_lookup(
                            scope,
                            name,
                            lookup_kind,
                            span,
                            Search::Namespace,
                        )?,
                    }
                } else {
                    lookup
                }
            },
            _ => LookupAnswer::NotFound,
        };
        let mut definitions = match &lookup {
            LookupAnswer::Single(hit) if self.world.is_procedure(hit.def) => {
                std::slice::from_ref(hit)
            },
            LookupAnswer::Single(hit) => {
                let header = self.header_for(hit.def, span)?;
                if let Header::Overloads(hits) = header {
                    hits.as_ref()
                } else {
                    template = self.aggregate_template(hit.def, header, span)?;
                    &[]
                }
            },
            LookupAnswer::Overloads(hits) => hits.as_slice(),
            LookupAnswer::Ambiguous(_) => return Err(invalid(span, "ambiguous callee")),
            _ => &[],
        };
        if let Some(template) = template {
            use super::expr::TemplateUse;
            let usage = match purpose {
                CallPurpose::Invoke => TemplateUse::Apply,
                CallPurpose::BakeArguments => TemplateUse::Bake,
                CallPurpose::SelectProcedure => {
                    return Err(invalid(
                        span,
                        "#procedure_of_call requires a concrete procedure",
                    ));
                },
            };
            if !overrides.is_empty() || arguments.iter().any(|arg| arg.spread) {
                return Err(invalid(span, "invalid aggregate template arguments"));
            }
            let args = arguments.iter().map(|arg| TypeArg::Value {
                name: arg.name,
                value: arg.value,
            });
            let ty = self.aggregate_application(template, args, usage, span)?;
            let val = self.type_value(ty);
            self.draft
                .rows
                .bindings
                .push((id, Binding::Const(val.known().expect("type constant"))));
            return Ok(val);
        }
        self.require_closed(id)?;
        if purpose == CallPurpose::BakeArguments {
            return self.bake_procedure(id, callee, args, true, span);
        }
        if let LookupAnswer::NotFound = lookup
            && definitions.is_empty()
            && let ExprView::Ident {
                symbol,
                backticks: 0,
            } = self.fragment.expr(callee)
            && matches!(symbol.as_str(), "compare_and_swap" | "lock_cmpxchg")
            && {
                let binding = self.local(symbol, 0, Some(callee), span)?;
                binding.storage().is_none() && binding.ty().is_none()
            }
        {
            if purpose != CallPurpose::Invoke || !overrides.is_empty() {
                return Err(invalid(
                    span,
                    "atomic compare-and-swap is a #no_context builtin call",
                ));
            }
            return self.atomic_cmpxchg(
                id,
                &arguments,
                symbol.as_str() == "compare_and_swap",
                span,
            );
        }
        let constant;
        let callee_value = if definitions.is_empty() {
            let val = match checked_member {
                Some(val) => val,
                None => self.operand(callee, Operand::Callee(id))?,
            };
            if val.interface.is_none()
                && let Some(def) = val
                    .known()
                    .and_then(|value| self.constant_procedure(val.ty, value))
            {
                constant = LookupHit::direct(def, 0);
                definitions = std::slice::from_ref(&constant);
            }
            Some(val)
        } else {
            None
        };
        let inputs = CallInputs::Authored(id, &arguments, purpose);
        let (target, source, mut candidate) = if definitions.is_empty() {
            let val = callee_value.expect("indirect callee evaluated");
            let source = val.call_interface(self.pool());
            // A selected constant has no declaration to rematch. Keep the
            // direct edge (including its provider notes) but match only its
            // value interface. Retained revisions still use the indirect path.
            let selected = match source {
                Some(CallInterface::Procedure(proc)) => {
                    self.fact(span, self.world.selected_instance(proc, None))?
                },
                _ => None,
            };
            let known = match val.known().map(|id| self.pool().const_view(id)) {
                Some(ConstView::Proc(id)) if val.interface.is_some() || selected.is_some() => {
                    Some(KnownProcedure::Body(id))
                },
                Some(ConstView::ForeignProc(id)) => Some(KnownProcedure::Foreign(id)),
                _ => None,
            };
            if purpose == CallPurpose::SelectProcedure && known.is_none() {
                return Err(invalid(
                    span,
                    "#procedure_of_call requires a direct procedure call",
                ));
            }
            let TypeView::Procedure(signature) = self.pool().type_view(val.ty) else {
                return Err(invalid(
                    self.fragment.expr_span(callee),
                    format!(
                        "callee is not a procedure: found `{}`",
                        self.pool().display_type(val.ty)
                    ),
                ));
            };
            let interface = match source {
                // Ordinary positional calls can use the concrete signature directly.
                // A non-final pack may omit later fixed arguments.
                Some(CallInterface::Inline(_))
                    if {
                        let sig = self.pool().proc_sig(signature);
                        arguments.len() >= sig.params.len()
                            && sig.pack_index().is_none_or(|i| i == sig.params.len())
                            && arguments.iter().all(|arg| {
                                arg.name.is_none()
                                    && !matches!(self.fragment.expr(arg.value), ExprView::Skipped)
                            })
                    } =>
                {
                    None
                },
                Some(CallInterface::Procedure(_)) if let Some(header) = selected => {
                    Some(header.projected_parameters())
                },
                Some(source) => self.fact(span, self.world.call_parameters(source))?,
                None => None,
            };
            let unnamed: SmallVec<[ParameterHeader; 4]>;
            let params = if let Some(params) = interface {
                params
            } else {
                unnamed = self
                    .pool()
                    .proc_sig(signature)
                    .params
                    .iter()
                    .map(|&ty| ParameterHeader {
                        interface: None,
                        stage: BindingStage::INDEPENDENT,
                        using: false,
                        name: SymId::EMPTY,
                        ty,
                        default: None,
                        binder: ParameterBinder::Runtime,
                    })
                    .collect();
                CallParameters {
                    fixed: &unnamed,
                    variadic: None,
                }
            };

            // The target may be known even when its declaration is not the
            // call interface. Match the formal, then use that exact target.
            if purpose == CallPurpose::SelectProcedure {
                let mark = self.draft.checkpoint();
                let result = self.match_arguments(
                    Callee::Interface(signature, params),
                    inputs,
                    None,
                    span,
                    ArgumentOrder::Direct,
                );
                self.discard_evidence(mark);
                result?;
                return self.selected_procedure(signature, known, &overrides, span);
            }
            let candidate = self.match_arguments(
                Callee::Interface(signature, params),
                inputs,
                None,
                span,
                ArgumentOrder::Direct,
            )?;
            let flags = self.pool().proc_sig(signature).flags;
            let target = match known {
                Some(KnownProcedure::Body(proc)) if flags.contains(ProcFlags::INTRINSIC) => {
                    let def = self.world.procedure_declaration(proc).ok_or_else(|| {
                        invalid(span, "direct call requires a procedure declaration")
                    })?;
                    self.intrinsic_target(def, signature, span)?
                },
                Some(KnownProcedure::Body(proc))
                    if flags.contains(ProcFlags::EXPAND)
                        && self.world.procedure_target(proc, None).is_none() =>
                {
                    return Err(invalid(
                        span,
                        "direct call requires a procedure declaration",
                    ));
                },
                Some(KnownProcedure::Body(proc)) => CallTarget::Direct(proc),
                Some(KnownProcedure::Foreign(def)) => CallTarget::Foreign(def),
                None => {
                    if self.demand == ExpressionDemand::Value {
                        let at = self.fragment.expr_span(callee);
                        if flags.intersects(ProcFlags::EXPAND | ProcFlags::INTRINSIC) {
                            self.require_procedure_address(signature, None, at)?;
                        } else {
                            self.check_known_procedure_address(val, at)?;
                        }
                    }
                    CallTarget::Indirect {
                        value: callee,
                        signature,
                    }
                },
            };
            (target, source.unwrap_or(CallInterface::Erased), candidate)
        } else {
            let (declaration, result) = self.select_direct(definitions, inputs, purpose, span)?;
            let TrialResult {
                call,
                products,
                foreign,
                deprecated,
            } = result;
            let flags = self.pool().proc_sig(call.signature).flags;
            if purpose == CallPurpose::SelectProcedure {
                if self.track_inputs
                    && let Some(mut products) = products
                {
                    self.draft.rows.inputs.append(&mut products.rows.inputs);
                }
                return self.selected_procedure(
                    call.signature,
                    if foreign {
                        Some(KnownProcedure::Foreign(declaration))
                    } else {
                        call.proc.map(KnownProcedure::Body)
                    },
                    &overrides,
                    span,
                );
            }
            if let Some(message) = deprecated
                && self.demand == ExpressionDemand::Value
            {
                self.warn_deprecated(callee, declaration, message);
            }
            if let Some(products) = products {
                self.commit_trial(*products);
            }
            let target = if foreign {
                CallTarget::Foreign(declaration)
            } else if flags.contains(ProcFlags::INTRINSIC) {
                self.intrinsic_target(declaration, call.signature, span)?
            } else {
                CallTarget::Direct(
                    call.proc
                        .ok_or_else(|| invalid(span, "selected procedure has no body identity"))?,
                )
            };
            let source = match target {
                CallTarget::Direct(proc) => CallInterface::Procedure(proc),
                CallTarget::Foreign(def) => CallInterface::Foreign(def),
                _ => CallInterface::Erased,
            };
            (target, source, call)
        };
        // A constant procedure can be reached through a typed callback
        // interface or a literal with no declaration. Check the definition
        // in all cases, without forcing a body or changing its call ABI.
        if matches!(self.fragment.expr(id), ExprView::Call {
            inlining: jai_base::Inlining::Always,
            ..
        }) {
            let proc = match target {
                CallTarget::Direct(proc) => Some(proc),
                CallTarget::Indirect { .. } => match callee_value
                    .and_then(|v| v.known())
                    .map(|id| self.pool().const_view(id))
                {
                    Some(ConstView::Proc(proc) | ConstView::RetainedProc { proc, .. }) => {
                        Some(proc)
                    },
                    _ => None,
                },
                _ => None,
            };
            if let Some(proc) = proc
                && self
                    .fact(span, self.world.procedure_policy(proc))?
                    .is_no_call()
            {
                let mut error = invalid(span, "cannot inline a #no_call procedure");
                if let Some(decl) = self.world.procedure_declaration(proc) {
                    error = error.with_note(jai_core::DiagNote::note(
                        self.world.declaration_location(decl),
                        "callee is declared here",
                    ));
                }
                return Err(error);
            }
        }
        // Preserve the interface before resolving defaults into constants or recipes.
        // A selected pointer may have a direct edge but still use an annotation.
        if let CallInterface::Annotation(site) | CallInterface::Inline(site) = source
            && matches!(target, CallTarget::Direct(_) | CallTarget::Foreign(_))
            && candidate.args.len() > candidate.order.len()
        {
            self.draft.rows.default_annotations.push((id, site));
        }
        self.publish_call(id, callee, span, overrides, target, &mut candidate)?;
        let returns = &self.pool().proc_sig(candidate.signature).returns;
        // Preserve the producer even for a zero-result call. The consumer
        // distinguishes an effect from a single void marker and checks #must.
        let ret = Val {
            category: ValueCategory::CallResults(candidate.signature, source),
            ..Val::new(returns.first().copied().unwrap_or(TypeId::VOID))
        };
        self.draft.rows.calls.push((id, ResolvedCall {
            target,
            signature: candidate.signature,
            args: candidate.args,
            evaluation_order: candidate.order,
            pack: candidate.pack,
        }));
        Ok(ret)
    }

    /// The static callee, not a known code pointer, owns the result interface.
    pub(super) fn call_result(
        &self,
        source: CallInterface,
        index: usize,
        ty: TypeId,
        span: TextRange,
    ) -> Checked<Val> {
        let mut result = Val::new(ty);
        if !ty.is_primitive()
            && source != CallInterface::Erased
            && matches!(self.pool().type_view(ty), TypeView::Procedure(_))
        {
            result.interface = self.fact(span, self.world.result_interface(source, index, ty))?;
        }
        Ok(result)
    }

    fn selected_procedure(
        &mut self,
        signature: ProcSigId,
        target: Option<KnownProcedure>,
        overrides: &[CallArg],
        span: TextRange,
    ) -> Checked<Val> {
        let flags = self.pool().proc_sig(signature).flags;
        if flags.contains(ProcFlags::ENTRY_POINT) {
            return Err(invalid(
                span,
                "#procedure_of_call target is not a procedure value",
            ));
        }
        if !overrides.is_empty() {
            return Err(invalid(
                span,
                "#procedure_of_call does not accept Context overrides",
            ));
        }
        // The sample arguments select a specialization but are not
        // evaluated. In particular, do not publish their body edges.
        let (constant, signature) =
            match target.ok_or_else(|| invalid(span, "selected procedure has no body identity"))? {
                KnownProcedure::Foreign(def) => {
                    self.require_procedure_address(signature, None, span)?;
                    (ConstView::ForeignProc(def), signature)
                },
                KnownProcedure::Body(proc) => {
                    self.require_procedure_address(signature, Some(proc), span)?;
                    let selected = self.fact(span, self.world.selected_instance(proc, None))?;
                    (
                        ConstView::Proc(proc),
                        selected.map_or(signature, ProcedureHeader::callable_signature),
                    )
                },
            };
        let pool = self.pool();
        Ok(Val::constant(
            pool.intern_type(TypeView::Procedure(signature)),
            pool.intern_const(constant),
        ))
    }

    fn publish_call(
        &mut self,
        id: LocalExprId,
        callee: LocalExprId,
        span: TextRange,
        overrides: SmallVec<[CallArg; 2]>,
        target: CallTarget,
        candidate: &mut Candidate,
    ) -> Checked<()> {
        let sig = self.pool().proc_sig(candidate.signature);
        let inline =
            matches!(target, CallTarget::Direct(_)) && sig.flags.contains(ProcFlags::EXPAND);
        // Matching checked the written arguments. Each override sees only
        // earlier operands; the copy and defaults see all of their pushes.
        let override_count = overrides.len();
        for (index, arg) in overrides.into_iter().enumerate() {
            let name = match arg.name {
                Some(name) => name,
                None => {
                    if index + 1 != override_count {
                        return Err(invalid(
                            span,
                            "a bare Context allocator override must be the final call argument",
                        ));
                    }
                    SymId::ALLOCATOR
                },
            };
            let (member, ty, _) = self.context_member(name, span)?;
            if matches!(member, ContextMember::ExtConstant(_)) {
                return Err(invalid(span, "cannot override a Context constant"));
            }
            self.check_expected(arg.value, ExpectedType::Concrete(ty))?;
            self.draft.rows.context_overrides.push((arg.value, member));
        }
        if self.demand != ExpressionDemand::Value {
            return Ok(());
        }
        if override_count != 0 || (sig.has_context() && !inline) {
            self.require_context(id, "this call");
        }
        self.resolve_defaults(candidate, Some(id), span, inline)?;
        if let CallTarget::Direct(proc) = target {
            self.record_expression_use(callee);
            self.draft.rows.expr_types.push((
                callee,
                self.pool()
                    .intern_type(TypeView::Procedure(candidate.signature)),
            ));
            self.draft
                .rows
                .bindings
                .push((callee, Binding::ProcValue(proc)));
            if !inline {
                self.record_proc(proc);
            } else {
                // A detached assertion rechecks the same condition. Keep
                // the expansion's declaration origins, too: a later #run
                // can capture a local introduced by this very invocation.
                let fragment = self
                    .assertion_parent()
                    .map_or(self.fragment_id, |p| p.site.fragment);
                let Some(expansion) = self.fact(
                    span,
                    self.world
                        .expand_call(jai_ir::ExprRef { fragment, id }, proc),
                )?
                else {
                    return Err(invalid(span, "#expand has no admitted expansion product"));
                };
                let checked = self.check_expansion(proc, expansion, candidate, None, span)?;
                self.draft.rows.expansions.push((id, CheckedExpansion {
                    fragment: expansion.fragment,
                    live_formals: Default::default(),
                    arguments: Default::default(),
                    assertion: false,
                    body: Box::new(checked),
                }));
            }
        }
        Ok(())
    }

    fn call_header(
        &mut self,
        decl: DefId,
        count: usize,
        span: TextRange,
    ) -> Checked<(&'a ProcedureHeader, bool)> {
        let Header::Procedure(header) = self.header_for(decl, span)? else {
            return Err(invalid(span, "callee outline and header disagree"));
        };
        let reversible = count == 2
            && self
                .pool()
                .proc_sig(header.signature)
                .flags
                .contains(ProcFlags::SYMMETRIC);
        Ok((header, reversible))
    }

    // A single, non-reversible invocation publishes directly into this draft.
    // Never keep a ranking table and rollback products live on its recursive
    // argument path. #procedure_of_call still needs a disposable trial.
    fn select_direct(
        &mut self,
        definitions: &[LookupHit],
        inputs: CallInputs<'_>,
        purpose: CallPurpose,
        span: TextRange,
    ) -> Checked<(DefId, TrialResult)> {
        let decl = definitions[0].def;
        let (header, reversible) = self.call_header(decl, inputs.args().len(), span)?;
        let alternatives = definitions.len() != 1 || reversible;
        let retry =
            !inputs.args().is_empty() && (alternatives || header.generic || header.has_modify);
        let outer = retry.then(|| {
            let scope = OperandInvocations::new(self);
            self.invocations.replace(scope)
        });
        let mut result = if alternatives || purpose != CallPurpose::Invoke {
            self.rank_calls(definitions, (header, reversible), inputs, span)
        } else {
            self.single_call(decl, header, inputs, span)
        };
        if let Some(outer) = outer {
            self.invocations = outer;
            // Drop this selection's cache and all losing trials before moving
            // the winner. Inner selections still belong to an enclosing trial.
            if self.invocations.is_none() {
                self.draft.rows.flatten();
                if purpose == CallPurpose::Invoke
                    && let Ok((_, trial)) = &mut result
                    && let Some(products) = &mut trial.products
                {
                    products.rows.flatten();
                }
            }
        }
        result
    }

    fn single_call(
        &mut self,
        decl: DefId,
        header: &'a ProcedureHeader,
        inputs: CallInputs<'_>,
        span: TextRange,
    ) -> Checked<(DefId, TrialResult)> {
        let call = match self.match_arguments(
            Callee::Direct(decl, header),
            inputs,
            None,
            span,
            ArgumentOrder::Direct,
        ) {
            Err(error @ CheckError::Invalid(..)) => {
                return Err(self.call_error(decl, error));
            },
            result => result?,
        };
        Ok((decl, TrialResult {
            call,
            foreign: header.foreign().is_some(),
            deprecated: header.deprecated,
            products: None,
        }))
    }

    pub(super) fn overload_notes(
        &self,
        mut error: CheckError,
        declarations: &[DefId],
    ) -> CheckError {
        for &decl in declarations.iter().take(4) {
            let signature = self
                .world
                .procedure_source(decl)
                .and_then(|(name, fragment, proc)| {
                    let args = match (proc.params.first(), proc.params.last()) {
                        (Some(first), Some(last)) => fragment.text(TextRange::new(
                            first.span.start as usize,
                            last.span.end as usize,
                        )),
                        _ => &[],
                    };
                    if args.len() > 120 || args.contains(&b'\n') {
                        return None;
                    }
                    Some(format!("`{name}({})`", String::from_utf8_lossy(args)))
                });
            error = error.with_note(jai_core::DiagNote::note(
                self.world.declaration_location(decl),
                signature.unwrap_or_else(|| "overload declared here".into()),
            ));
        }
        if let Some(omitted) = declarations.len().checked_sub(4).filter(|n| *n > 0) {
            error = error.with_note(jai_core::DiagNote::note(
                None,
                format!(
                    "{omitted} more overload{} omitted",
                    if omitted == 1 { "" } else { "s" }
                ),
            ));
        }
        error
    }

    fn ambiguous_call(
        &self,
        span: TextRange,
        name: &str,
        best: &[usize],
        ranked: &[Ranked<TrialResult>],
    ) -> CheckError {
        let mut declarations = SmallVec::<[DefId; 4]>::new();
        for &index in best {
            let decl = ranked[index].declaration;
            if !declarations.contains(&decl) {
                declarations.push(decl);
            }
        }
        let message = if declarations.len() == 1 {
            format!("{name} is ambiguous between the two argument orders")
        } else {
            format!(
                "{name} is ambiguous between {} overloads",
                declarations.len()
            )
        };
        self.overload_notes(invalid(span, message), &declarations)
    }

    // Keep each trial's products detached. Checking fit consults only the
    // original value and the conversion table, never the operand or callee.
    fn best_call<A: smallvec::Array<Item = Ranked<TrialResult>>>(
        &mut self,
        ranked: &mut SmallVec<A>,
        span: TextRange,
        mut reject: impl FnMut(&mut Self, DefId, bool, Rejection) -> Checked<()>,
    ) -> Checked<SmallVec<[usize; 2]>> {
        let mut decisions = Vec::new();
        let best = ranking::best_with_fits(
            ranked,
            |trial| trial.call.fit_state(),
            |trial, decl, reversed, score| match self.verify_trial_fits(
                trial,
                span,
                score,
                &mut decisions,
            ) {
                Ok(()) => Ok(true),
                Err(CheckError::Invalid(at, reason, details)) => {
                    reject(self, decl, reversed, Rejection(at, reason, details))?;
                    Ok(false)
                },
                Err(blocked_or_failed) => Err(blocked_or_failed),
            },
        )?;
        if !decisions.is_empty()
            && let [winner] = best.as_slice()
        {
            let rows = &mut ranked[*winner]
                .result
                .products
                .as_mut()
                .expect("ranked trial")
                .rows;
            rows.inputs.extend(
                decisions
                    .into_iter()
                    .map(|read| ((), probe::Observation::Fit(read))),
            );
        }
        Ok(best)
    }

    // Keep ordinary trial observations private. Only reads demanded by
    // ranking itself can also contribute to another trial's selection.
    fn verify_trial_fits(
        &mut self,
        trial: &mut TrialResult,
        span: TextRange,
        score: Option<&mut MatchScore>,
        decisions: &mut Vec<RunRead>,
    ) -> Checked<()> {
        let mark = self.draft.rows.inputs.len();
        let result = self.verify_fits(&mut trial.call, span, score);
        if self.draft.rows.inputs.len() != mark {
            let rows = &mut trial.products.as_mut().expect("ranked trial").rows;
            for item in self.draft.rows.inputs.drain(mark..) {
                if let probe::Observation::Input(InferredInput::Run(read)) = item.1 {
                    decisions.push(read);
                }
                rows.inputs.push(item);
            }
        }
        result
    }

    fn rank_calls(
        &mut self,
        definitions: &[LookupHit],
        first: (&'a ProcedureHeader, bool),
        inputs: CallInputs<'_>,
        span: TextRange,
    ) -> Checked<(DefId, TrialResult)> {
        let arguments = inputs.args();
        let definition_count = definitions.len();
        let overloaded = definition_count > 1;
        // With no supplied conversions, a non-generic match always beats a
        // generic one. Resolve declaration headers in lookup order first:
        // even a losing header can demand a constant. Do not activate hooks
        // or defaults of a dominated specialization just to discard it.
        let mut empty_headers = SmallVec::<[&ProcedureHeader; 4]>::new();
        if overloaded && arguments.is_empty() {
            empty_headers.push(first.0);
            for hit in &definitions[1..] {
                empty_headers.push(self.call_header(hit.def, 0, span)?.0);
            }
        }
        let mut actual_error = None;
        let mut ambiguous_operand = None;
        let mut ranked = SmallVec::<[Ranked<TrialResult>; 2]>::new();
        let mut rejected = SmallVec::<[(usize, Rejection); 4]>::new();
        let mut reject = |checker: &Self, i: usize, reversed: bool, error: Rejection| {
            if overloaded && checker.rejected_actual(&error, arguments) {
                actual_error.get_or_insert(error.error());
                return;
            }
            // Keep the operand independent of the four-note display limit. This
            // is formal-dependent: a typed alternative can still resolve it.
            if overloaded
                && !reversed
                && let Rejection(_, _, Some(details)) = &error
                && details.inline_file.is_none()
                && details.overload_for_any.is_some_and(|site| {
                    arguments
                        .iter()
                        .any(|arg| checker.expression_site(arg.value) == site)
                })
                && ambiguous_operand.is_none()
            {
                ambiguous_operand = Some((i, error));
                return;
            }
            // Delayed failures can arrive after a reversed trial or a later
            // declaration. Keep the first four reasons in lookup order.
            let at = rejected.partition_point(|&(prior, _)| prior < i);
            if let Some((prior, reason)) = rejected.get_mut(at)
                && *prior == i
            {
                if !reversed {
                    *reason = error;
                }
            } else if at < 4
                && !rejected
                    .iter()
                    .any(|&(prior, _)| definitions[prior].def == definitions[i].def)
            {
                if rejected.len() == 4 {
                    rejected.pop();
                }
                rejected.insert(at, (i, error));
            }
        };
        let mut generic_tier = false;
        loop {
            for (i, &LookupHit { def: decl, rank }) in definitions.iter().enumerate() {
                let (header, reversible) = if let Some(&header) = empty_headers.get(i) {
                    if header.generic != generic_tier {
                        continue;
                    }
                    (header, false)
                } else if i == 0 {
                    first
                } else {
                    self.call_header(decl, arguments.len(), span)?
                };
                for &order in ArgumentOrder::alternatives(overloaded, reversible) {
                    match self.run_candidate(decl, header, inputs, span, order) {
                        Ok(mut result) => {
                            result.score.visibility = rank;
                            ranked.push(result);
                        },
                        Err(CheckError::Invalid(at, reason, details)) => {
                            reject(
                                self,
                                i,
                                order == ArgumentOrder::ReversedTrial,
                                Rejection(at, reason, details),
                            );
                        },
                        Err(blocked_or_failed) => return Err(blocked_or_failed),
                    }
                }
            }
            // A non-generic #modify can reject the call. Only a successful
            // match (even a tie) makes every generic trial unnecessary.
            if empty_headers.is_empty() || generic_tier || !ranked.is_empty() {
                break;
            }
            generic_tier = true;
        }
        let best = self.best_call(&mut ranked, span, |checker, decl, reversed, error| {
            let i = definitions
                .iter()
                .position(|hit| hit.def == decl)
                .expect("trial declaration");
            reject(checker, i, reversed, error);
            Ok(())
        })?;
        let index = match *best.as_slice() {
            [] => {
                if !overloaded && let Some((i, error)) = rejected.pop() {
                    return Err(self.call_error(definitions[i].def, error.error()));
                }
                if let Some(error) = actual_error {
                    return Err(error);
                }
                let (mut error, primary) = match ambiguous_operand {
                    Some((index, rejection)) => (rejection.error(), Some(index)),
                    None => (invalid(span, "no overload accepts the arguments"), None),
                };
                let mut omitted = definition_count - usize::from(primary.is_some());
                for (i, Rejection(_, reason, _)) in rejected {
                    if Some(i) == primary {
                        continue;
                    }
                    omitted -= 1;
                    let decl = definitions[i].def;
                    error = error.with_note(jai_core::DiagNote::note(
                        self.world.declaration_location(decl),
                        reason.render(self.world),
                    ));
                }
                if omitted > 0 {
                    error = error.with_note(jai_core::DiagNote::note(
                        None,
                        format!(
                            "{omitted} more candidate{} omitted",
                            if omitted == 1 { "" } else { "s" }
                        ),
                    ));
                }
                return Err(error);
            },
            [one] => one,
            _ => return Err(self.ambiguous_call(span, "call", &best, &ranked)),
        };
        let selected = ranked.swap_remove(index);
        Ok((selected.declaration, selected.winner()))
    }

    fn atomic_representation(
        &mut self,
        pointee: TypeId,
        span: TextRange,
        operation: &str,
    ) -> Checked<TypeId> {
        let mut representation = pointee;
        loop {
            match self.pool().type_view(representation) {
                TypeView::Bool => {
                    representation = TypeId::U8;
                    break;
                },
                TypeView::Int {
                    bits: 8 | 16 | 32 | 64,
                    ..
                }
                | TypeView::Pointer { .. } => break,
                TypeView::Variant { underlying, .. } => representation = underlying,
                TypeView::Nominal(nominal)
                    if self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum =>
                {
                    representation = self.aggregate(nominal, span)?.backing.ok_or_else(|| {
                        invalid(span, "atomic enum has no integer representation")
                    })?;
                },
                _ => {
                    return Err(invalid(
                        span,
                        format!(
                            "{operation} requires a 1-, 2-, 4-, or 8-byte integer, enum, bool, or pointer"
                        ),
                    ));
                },
            }
        }
        Ok(representation)
    }

    fn intrinsic_target(
        &mut self,
        declaration: DefId,
        signature: ProcSigId,
        span: TextRange,
    ) -> Checked<CallTarget> {
        let Header::Procedure(ProcedureHeader {
            linkage: ProcedureLinkage::Intrinsic(name),
            ..
        }) = self.header_for(declaration, span)?
        else {
            return Err(invalid(span, "expected an intrinsic declaration"));
        };
        let sig = self.pool().proc_sig(signature);
        let op = match name.as_deref() {
            Some("atomic_load_acquire") => AtomicOperation::LoadAcquire,
            Some("atomic_store_release") => AtomicOperation::StoreRelease,
            _ => return Ok(CallTarget::Intrinsic(declaration)),
        };
        let invalid_signature = || invalid(span, "invalid ordered atomic intrinsic signature");
        let Some(TypeView::Pointer { pointee }) =
            sig.params.first().map(|&ty| self.pool().type_view(ty))
        else {
            return Err(invalid_signature());
        };
        let valid = match op {
            AtomicOperation::LoadAcquire => {
                sig.params.len() == 1 && sig.returns.as_slice() == [pointee]
            },
            AtomicOperation::StoreRelease => sig.params[1..] == [pointee] && sig.returns.is_empty(),
            _ => unreachable!(),
        };
        if !valid || sig.varargs != Varargs::None {
            return Err(invalid_signature());
        }
        Ok(CallTarget::Atomic {
            representation: self.atomic_representation(pointee, span, "ordered atomic access")?,
            op,
        })
    }

    fn atomic_cmpxchg(
        &mut self,
        id: LocalExprId,
        arguments: &[CallArg],
        return_success: bool,
        span: TextRange,
    ) -> Checked<Val> {
        let names = ["address", "expected", "desired"].map(SymId::intern);
        let (mapped, extra) = self.map_arguments(
            names.into_iter().map(|name| (name, true)),
            None,
            Varargs::None,
            CallInputs::Authored(id, arguments, CallPurpose::Invoke),
            ArgumentOrder::Direct,
            span,
        )?;
        let [
            Some((address_order, address)),
            Some((expected_order, expected)),
            Some((desired_order, desired)),
        ] = *mapped.as_slice()
        else {
            return Err(invalid(
                span,
                "atomic compare-and-swap requires address, expected, and desired arguments",
            ));
        };
        if !extra.is_empty() || [address, expected, desired].iter().any(|arg| arg.spread) {
            return Err(invalid(
                span,
                "atomic compare-and-swap requires exactly three arguments",
            ));
        }
        let addr = self.expr(address.value, ExpectedType::None)?;
        let TypeView::Pointer { pointee } = self.pool().type_view(addr.ty) else {
            return Err(invalid(
                span,
                "atomic compare-and-swap address must be a typed pointer",
            ));
        };
        let representation =
            self.atomic_representation(pointee, span, "atomic compare-and-swap")?;
        let mut returns = SmallVec::new();
        if return_success {
            returns.push(TypeId::BOOL);
        }
        returns.push(pointee);
        let first = returns[0];
        let signature = self.pool().intern_proc_sig(&jai_intern::ProcSig {
            params: smallvec::smallvec![addr.ty, pointee, pointee],
            returns,
            flags: ProcFlags::NO_CONTEXT,
            ..Default::default()
        });
        let mut args = smallvec::smallvec![ResolvedArg {
            source: ArgSource::Actual(address.value),
            conversion: ConversionPlan::identity(addr.ty),
            spread: false,
        }];
        let mode = ConversionMode::Argument(self.world.argument_conversion_policy());
        for arg in [expected, desired] {
            let val = self.expr(arg.value, ExpectedType::Concrete(pointee))?;
            let mut conversion = self.plan(val, pointee, mode, span)?.ok_or_else(|| {
                invalid(
                    span,
                    "atomic compare-and-swap value does not match the pointee type",
                )
            })?;
            self.select_literal_view(arg.value, val, &mut conversion);
            args.push(ResolvedArg {
                source: ArgSource::Actual(arg.value),
                conversion,
                spread: false,
            });
        }
        let mut order = [(address_order, 0), (expected_order, 1), (desired_order, 2)];
        order.sort_unstable();
        self.draft.rows.calls.push((id, ResolvedCall {
            target: CallTarget::Atomic {
                representation,
                op: AtomicOperation::CompareExchange { return_success },
            },
            signature,
            args,
            evaluation_order: order.into_iter().map(|(_, index)| index).collect(),
            pack: PackPlan::None,
        }));
        Ok(Val {
            category: ValueCategory::CallResults(signature, CallInterface::Erased),
            ..Val::new(first)
        })
    }

    /// Look up operators in the lexical and operand-type namespaces.
    /// A missing `!=` may use `==`, but an ambiguous overload is still an error.
    pub(super) fn overloaded_operator<const N: usize>(
        &mut self,
        id: LocalExprId,
        operands: [(LocalExprId, Val); N],
        op: Operator,
        span: TextRange,
        mut rejected: Option<&mut OperatorRejections>,
    ) -> Checked<Option<Val>> {
        for actual in [op, Operator::Equal]
            .into_iter()
            .take(if op == Operator::NotEqual { 2 } else { 1 })
        {
            if let Some(result) = self.operator_named(
                id,
                operands,
                actual.spelling(),
                OperatorUse::Value(rejected.as_deref_mut()),
                span,
            )? {
                if super::expr::is_comparison(op) && result.ty != TypeId::BOOL {
                    return Err(invalid(span, "comparison operator must return bool"));
                }
                if actual != op {
                    self.draft
                        .rows
                        .operations
                        .push((id, CheckedOperation::NegateEquality));
                }
                return Ok(Some(result));
            }
        }
        Ok(None)
    }

    pub(super) fn operator_named<const N: usize>(
        &mut self,
        id: LocalExprId,
        operands: [(LocalExprId, Val); N],
        spelling: &str,
        mut usage: OperatorUse<'_>,
        span: TextRange,
    ) -> Checked<Option<Val>> {
        let borrow_receiver = !matches!(usage, OperatorUse::Value(_));
        let effect = matches!(usage, OperatorUse::Effect);
        let syntax = self.fragment.node_context(LocalNode::Expression(id));
        let mut scopes = SmallVec::<[_; 2]>::new();
        for (_, value) in operands {
            if let Some(scope) = self.fact(span, self.world.type_module_scope(value.ty))?
                && !scopes.contains(&scope)
            {
                scopes.push(scope);
            }
        }
        let args = operands.map(|(value, _)| CallArg {
            name: None,
            spread: false,
            after_context_separator: false,
            value,
        });
        let prepared = operands.map(|(expr, value)| PreparedActual {
            value,
            source: ArgSource::Actual(expr),
        });
        let name = SymId::intern(&format!("operator{spelling}"));
        // A borrowed receiver never qualifies: its pointer formal differs
        // from the original type, and the adjusted pointer is not a record.
        // Borrowing also excludes reversal, so both checks use the same i.
        let mut reject = |checker: &Self, def, header: &ProcedureHeader, reversed: bool, reason| {
            if N == 2
                && let OperatorUse::Value(Some(rejected)) = &mut usage
                && rejected.0.len() < 4
                && header.params.iter().take(N).enumerate().any(|(i, param)| {
                    let ty = prepared[if reversed { 1 - i } else { i }].value.ty;
                    param.ty == ty && checker.has_aggregate_operators(ty)
                })
                && !rejected.0.iter().any(|(prior, _)| *prior == def)
            {
                rejected.0.push((def, reason));
            }
        };
        let mut candidates = SmallVec::<[_; 4]>::new();
        let mut seen = FxHashSet::default();
        let mut lookups = SmallVec::<[_; 3]>::new();
        lookups.push(self.lookup_symbol(name, 0, syntax, LookupKind::OverloadSet, span)?);
        for &scope in &scopes {
            lookups.push(self.lookup_at(
                name,
                0,
                LookupSite {
                    scope,
                    syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
                },
                LookupKind::OverloadSet,
                span,
            )?);
        }
        for lookup in &lookups {
            let hits = match lookup {
                LookupAnswer::Single(hit) => std::slice::from_ref(hit),
                LookupAnswer::Overloads(hits) => hits.as_slice(),
                LookupAnswer::Ambiguous(_) => {
                    return Err(invalid(span, format!("ambiguous {name}")));
                },
                LookupAnswer::NotFound
                | LookupAnswer::Automatic(_)
                | LookupAnswer::InferenceInput(_)
                | LookupAnswer::Receiver(..) => {
                    continue;
                },
            };
            for hit in hits {
                if !self.world.is_procedure(hit.def) || !seen.insert(hit.def) {
                    continue;
                }
                let Header::Procedure(header) = self.header_for(hit.def, span)? else {
                    continue;
                };
                let flags = self.pool().proc_sig(header.signature).flags;
                if header.foreign().is_some()
                    || flags.intersects(ProcFlags::EXPAND | ProcFlags::INTRINSIC)
                {
                    continue;
                }
                let mut prepared = prepared;
                if borrow_receiver
                    && prepared[0].value.is_place()
                    && matches!(
                        header.params.first().map(|p| self.pool().type_view(p.ty)),
                        Some(TypeView::Pointer { .. })
                    )
                    && !matches!(
                        self.pool().type_view(prepared[0].value.ty),
                        TypeView::Pointer { .. }
                    )
                {
                    prepared[0].value = Val::new(self.pool().intern_type(TypeView::Pointer {
                        pointee: prepared[0].value.ty,
                    }));
                    prepared[0].source = ArgSource::Address(operands[0].0);
                }
                let inputs = CallInputs::Prepared(&args, &prepared);
                let reversible = !borrow_receiver && N == 2 && flags.contains(ProcFlags::SYMMETRIC);
                for &order in ArgumentOrder::alternatives(true, reversible) {
                    match self.run_candidate(hit.def, header, inputs, span, order) {
                        Ok(mut candidate) => {
                            if matches!(prepared[0].source, ArgSource::Address(_)) {
                                candidate.score.arguments[0].class = MatchClass::ImplicitConversion;
                            }
                            candidates.push(candidate);
                        },
                        Err(CheckError::Invalid(_, reason, _)) => {
                            reject(
                                self,
                                hit.def,
                                header,
                                order == ArgumentOrder::ReversedTrial,
                                reason,
                            );
                        },
                        Err(blocked_or_failed) => return Err(blocked_or_failed),
                    }
                }
            }
        }
        let best = self.best_call(
            &mut candidates,
            span,
            |checker, def, reversed, Rejection(_, reason, _)| {
                if let Header::Procedure(header) = checker.header_for(def, span)? {
                    reject(checker, def, header, reversed, reason);
                }
                Ok(())
            },
        )?;
        match *best.as_slice() {
            [] => Ok(None),
            [one] => {
                let TrialResult { call, products, .. } = candidates.swap_remove(one).winner();
                let proc = call
                    .proc
                    .ok_or_else(|| invalid(span, format!("{name} has no executable body")))?;
                let result = match self.pool().proc_sig(call.signature).returns.as_slice() {
                    [] if effect => Val::effect(),
                    [ty] if !effect => {
                        self.call_result(CallInterface::Procedure(proc), 0, *ty, span)?
                    },
                    _ => return Err(invalid(span, format!("invalid result count for {name}"))),
                };
                if let Some(products) = products {
                    self.commit_trial(*products);
                }
                if self.pool().proc_sig(call.signature).has_context() {
                    self.require_context(id, "this operator");
                }
                self.record_proc(proc);
                self.draft.rows.calls.push((id, ResolvedCall {
                    target: CallTarget::Direct(proc),
                    signature: call.signature,
                    args: call.args,
                    evaluation_order: call.order,
                    pack: call.pack,
                }));
                Ok(Some(result))
            },
            _ => Err(self.ambiguous_call(span, &format!("`{name}`"), &best, &candidates)),
        }
    }

    pub(super) fn qualified_call_candidates(
        &mut self,
        base: LocalExprId,
        member: SymId,
        kind: LookupKind,
        span: TextRange,
        call: Option<LocalExprId>,
    ) -> Checked<LookupAnswer> {
        Ok(
            match self.qualified_target(base, member, kind, span, call)? {
                QualifiedTarget::Lookup(answer) => answer,
                QualifiedTarget::Fields(..) => LookupAnswer::NotFound,
            },
        )
    }

    fn qualified_target(
        &mut self,
        base: LocalExprId,
        member: SymId,
        kind: LookupKind,
        span: TextRange,
        call: Option<LocalExprId>,
    ) -> Checked<QualifiedTarget> {
        // Keep the declaration on a qualified call rather than converting
        // it to a procedure value (whose type has no names or defaults).
        let mut path = SmallVec::<[SymId; 4]>::from_slice(&[member]);
        let mut base = base;
        while let ExprView::Member {
            base: Some(parent),
            name,
        } = self.fragment.expr(base)
        {
            path.push(name);
            base = parent;
        }
        let head_kind = if kind == LookupKind::Callee {
            LookupKind::CallQualifier
        } else {
            LookupKind::Single
        };
        let member_kind = |path: &[SymId]| {
            if path.is_empty() {
                kind
            } else {
                LookupKind::OverloadSet
            }
        };
        let mut answer;
        if self.context_qualifier(base) {
            answer = self.nominal_call_member(
                self.world.context_type(),
                path.pop().expect("nonempty member path"),
                member_kind(&path),
                span,
            )?;
        } else {
            let ExprView::Ident { symbol, backticks } = self.fragment.expr(base) else {
                return Ok(QualifiedTarget::Lookup(LookupAnswer::NotFound));
            };
            if let Some(ty) = self.query_field_receiver(base, symbol, backticks)? {
                return Ok(QualifiedTarget::Fields(ty, path));
            }
            let syntax = self.fragment.node_context(LocalNode::Expression(base));
            answer = LookupAnswer::NotFound;
            if let Some(module) =
                self.bare_import_module(symbol, backticks, Some(base), syntax, head_kind, span)?
            {
                let member = *path.last().expect("nonempty member path");
                answer =
                    self.module_lookup::<true>(module, member, LookupKind::OverloadSet, span)?;
                if answer == LookupAnswer::NotFound {
                    // Never search the argument list for the failing selector.
                    let mut selector = call.and_then(|id| match self.fragment.expr(id) {
                        ExprView::Call { callee, .. } => Some(callee),
                        _ => None,
                    });
                    for _ in 1..path.len() {
                        selector = selector.and_then(|id| match self.fragment.expr(id) {
                            ExprView::Member { base, .. } => base,
                            _ => None,
                        });
                    }
                    let selector = selector.map_or(span, |id| self.fragment.expr_span(id));
                    let usage = if path.len() > 1 {
                        NameUse::Path
                    } else {
                        call.map_or(NameUse::Value(ExpectedType::None), NameUse::Callee)
                    };
                    self.bare_member_miss(module, symbol, member, selector, usage)?;
                } else {
                    path.pop();
                }
            }
            if answer == LookupAnswer::NotFound {
                let local = self.local_qualifier(symbol, backticks, Some(base), span)?;
                if let inline::LocalQualifier::Module(module) = local {
                    answer = self.module_lookup::<false>(
                        module,
                        path.pop().expect("nonempty member path"),
                        LookupKind::OverloadSet,
                        span,
                    )?;
                } else if let inline::LocalQualifier::Static(def, header) = local {
                    if let Header::Constant { ty, .. } | Header::Global { ty, .. } = *header {
                        return Ok(QualifiedTarget::Fields(ty, path));
                    }
                    let alias = self.header_type(def, header, false, span)?;
                    answer = self.nominal_call_member(
                        alias.ty,
                        path.pop().expect("nonempty member path"),
                        member_kind(&path),
                        span,
                    )?;
                } else if let inline::LocalQualifier::Type(alias) = local {
                    answer = self.nominal_call_member(
                        alias.ty,
                        path.pop().expect("nonempty member path"),
                        member_kind(&path),
                        span,
                    )?;
                } else if let inline::LocalQualifier::Other(Some(ty)) = local {
                    return Ok(QualifiedTarget::Fields(ty.resolve(self, span)?, path));
                } else {
                    if !matches!(local, inline::LocalQualifier::Missing) {
                        return Ok(QualifiedTarget::Lookup(LookupAnswer::NotFound));
                    }
                    answer = self.lookup_symbol(symbol, backticks, syntax, head_kind, span)?;
                }
            }
        }
        while let Some(member) = path.pop() {
            let LookupAnswer::Single(hit) = answer else {
                return Ok(QualifiedTarget::Lookup(LookupAnswer::NotFound));
            };
            answer = match *self.header_for(hit.def, span)? {
                Header::Module(module) => {
                    self.module_lookup::<false>(module, member, LookupKind::OverloadSet, span)?
                },
                Header::Aggregate(AggregateHeader { ty, .. })
                | Header::Alias(TypeAnnotation { ty, .. }) => {
                    self.nominal_call_member(ty, member, member_kind(&path), span)?
                },
                Header::Constant { ty, .. } | Header::Global { ty, .. } => {
                    path.push(member);
                    return Ok(QualifiedTarget::Fields(ty, path));
                },
                _ => return Ok(QualifiedTarget::Lookup(LookupAnswer::NotFound)),
            };
        }
        Ok(QualifiedTarget::Lookup(answer))
    }

    fn nominal_call_member(
        &mut self,
        ty: TypeId,
        member: SymId,
        kind: LookupKind,
        span: TextRange,
    ) -> Checked<LookupAnswer> {
        let TypeView::Nominal(nominal) = self.pool().type_view(ty) else {
            return Ok(LookupAnswer::NotFound);
        };
        match self.fact(
            span,
            self.world
                .aggregate_member(nominal, member, Some(self.consumer)),
        )? {
            None => Ok(LookupAnswer::NotFound),
            Some(AggregateMember::Single(def)) => {
                Ok(LookupAnswer::Single(LookupHit::direct(def, 0)))
            },
            Some(AggregateMember::Candidates(scope)) => {
                self.namespace_lookup(scope, member, kind, span, Search::Namespace)
            },
        }
    }

    fn register_actual(&mut self, expr: LocalExprId) -> Checked<RegisterLocal> {
        if let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.fragment.expr(expr)
            && let Some(LocalName::Register(reg)) = self.draft.binding(symbol)
        {
            return Ok(*reg);
        }
        Err(invalid(
            self.fragment.expr_span(expr),
            "__reg expects a named #asm register",
        ))
    }

    fn register_value(&mut self, expr: LocalExprId) -> Checked<Val> {
        let reg = self.register_actual(expr)?;
        let ty = self.draft.locals[reg.slot.index()].ty;
        self.draft.rows.expr_types.push((expr, ty));
        self.draft
            .rows
            .bindings
            .push((expr, Binding::Local(reg.slot)));
        Ok(Val::place(ty))
    }

    pub(super) fn callable_alias(&mut self, def: DefId) -> Fact<Option<CallableAlias>> {
        if !self.world.may_alias_procedure(def) {
            return Ok(None);
        }
        let key = HeaderKey::Decl(def);
        self.draft.reads.record(FacetKey::Header(key));
        Ok(match *self.world.header(key)? {
            Header::Overloads(ref members) => Some(CallableAlias::Family(members.clone())),
            Header::Constant {
                ty,
                interface: None,
                ..
            } if matches!(
                self.pool().type_view(ty),
                TypeView::ProcedureTemplate { .. } | TypeView::Procedure(_)
            ) =>
            {
                self.draft.reads.record(FacetKey::Value(def));
                self.constant_procedure(ty, self.world.value(def)?)
                    .map(CallableAlias::Procedure)
            },
            _ => None,
        })
    }

    /// A baked callable has its own declaration with the remaining parameters.
    /// Keep that identity when calling through a constant, including a for selector.
    fn constant_procedure(&self, ty: TypeId, value: ConstId) -> Option<DefId> {
        match self.pool().type_view(ty) {
            TypeView::ProcedureTemplate { def, .. } => Some(DefId::from_u32(def)),
            TypeView::Procedure(_) if let ConstView::Proc(id) = self.pool().const_view(value) => {
                self.world.procedure_declaration(id)
            },
            _ => None,
        }
    }

    fn resolve_defaults(
        &mut self,
        candidate: &mut Candidate,
        expr: Option<LocalExprId>,
        span: TextRange,
        inline: bool,
    ) -> Checked<()> {
        if let CandidateValues::Defaults { decl, automatic } = &mut candidate.values {
            return self.check_surface_defaults(*decl, &candidate.args, automatic, expr, span);
        }
        for (index, arg) in candidate.args.iter_mut().enumerate() {
            let ArgSource::Default(default) = arg.source else {
                continue;
            };
            // A skipped ordinary call still checks its recipe in the
            // defining prefix. Expansions need the full parameter reads
            // for lexical exports and selection of caller arguments.
            if !inline
                && self.run_type_only()
                && let ParameterDefault::Value(site) = default
            {
                self.fact(span, self.world.validate_default(site))?;
                continue;
            }
            let Some(source) = self.default_argument(expr, default, arg.conversion.to, span)?
            else {
                continue;
            };
            match source {
                ArgSource::DefaultProcedure { proc, signature } => {
                    // Expansion defaults are gated by actual use after
                    // selection, unlike ordinary calls.
                    if !inline && self.pool().proc_sig(signature).has_context() {
                        self.require_context(expr.expect("ordinary call"), "this default argument");
                    }
                    self.record_proc(proc);
                },
                ArgSource::DefaultConstant(value)
                    if default == ParameterDefault::CallerCode
                        && let CandidateValues::Expansion { constants, .. } =
                            &mut candidate.values =>
                {
                    // The expansion can inspect the constant without another
                    // actual or a change to the caller's evaluation order.
                    constants.push((index as u32, value));
                },
                _ => {},
            }
            arg.source = source;
        }
        Ok(())
    }

    /// Resolve only for the selected call, or earlier when a constant argument
    /// is needed to select a specialization. Both use the same call occurrence.
    fn default_argument(
        &mut self,
        expr: Option<LocalExprId>,
        default: ParameterDefault,
        destination: TypeId,
        span: TextRange,
    ) -> Checked<Option<ArgSource>> {
        match default {
            ParameterDefault::Value(node) => self.fact(span, self.world.default_argument(node)),
            ParameterDefault::Captured(value) => Ok(Some(ArgSource::DefaultConstant(value))),
            ParameterDefault::CallerLocation => {
                // A dependent location parameter has its concrete type only
                // now. Never publish location bytes with a different ABI.
                ParameterDefault::check_location(self.world, destination, span)?;
                let Some(id) = expr else {
                    return Ok(None);
                };
                let call = self.fragment.expr_span(id);
                let Some((path, position)) =
                    self.world.source_location(self.fragment.file(), call.start)
                else {
                    return Ok(None);
                };
                let location =
                    self.location_value(destination, path.as_os_str().as_encoded_bytes(), position);
                Ok(location.known().map(ArgSource::DefaultConstant))
            },
            ParameterDefault::CallerCode => {
                let Some(id) = expr else {
                    return Err(invalid(span, "#caller_code requires a call expression"));
                };
                let code = self
                    .capture_argument(id, None)?
                    .known()
                    .expect("captured Code");
                Ok(Some(ArgSource::DefaultConstant(code)))
            },
        }
    }

    fn capture_argument(
        &mut self,
        id: LocalExprId,
        argument: Option<CodeArgumentFact>,
    ) -> Checked<Val> {
        self.captured_code(
            CodeSite::Argument(jai_ir::ExprRef {
                fragment: self.fragment_id,
                id,
            }),
            self.fragment.expr_span(id),
            argument,
        )
    }

    fn quoted_call(&self, id: LocalExprId) -> Option<QuotedCall> {
        let (call, bake) = match self.fragment.expr(id) {
            ExprView::Directive { directive } => {
                let directive = self.fragment.directive(directive);
                if !matches!(
                    directive.kind,
                    DirectiveKind::BakeArguments | DirectiveKind::BakeConstants
                ) {
                    return None;
                }
                let mut operands = self.fragment.list(directive.arguments);
                (
                    operands.next().filter(|_| operands.len() == 0)?,
                    Some(directive.kind),
                )
            },
            _ => (id, None),
        };
        let ExprView::Call { callee, args, .. } = self.fragment.expr(call) else {
            return None;
        };
        Some(QuotedCall { callee, args, bake })
    }

    // Record lexical shadowing without looking up a name, checking an
    // argument or forcing a forward declaration merely to capture syntax.
    fn quoted_callee(&self, callee: LocalExprId) -> Option<CodeArgumentFact> {
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.fragment.expr(callee)
        else {
            return None;
        };
        let local = self.probe_local(symbol, 0, Some(callee));
        let def = local.definition();
        if def.is_none() && !matches!(local, inline::LocalRead::Missing) {
            return None;
        }
        let procedures = self
            .proc_scopes()
            .filter_map(|scope| scope.get(&symbol))
            .flatten();
        if procedures.take(2).count() > usize::from(def.is_some()) {
            return None;
        }
        Some(CodeArgumentFact::Call { local: def })
    }

    /// A bare call can expose its declared result without being evaluated.
    /// Feed the normal planner only independent evidence: never check an
    /// arbitrary argument, instantiate a template, expand a body or run a hook.
    pub(super) fn quoted_call_result(&mut self, locals: &CodeLocals) -> Fact<Option<TypeId>> {
        let Some(CodeArgumentFact::Call { local }) = locals.argument else {
            return Ok(None);
        };
        let FragmentRoot::Expression(id) = self.fragment.root() else {
            return Ok(None);
        };
        let Some(QuotedCall { callee, args, bake }) = self.quoted_call(id) else {
            return Ok(None);
        };
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.fragment.expr(callee)
        else {
            return Ok(None);
        };
        let span = self.fragment.expr_span(id);
        let actuals: SmallVec<[_; 4]> = self.fragment.list(args).collect();
        let mut prepared = SmallVec::<[_; 4]>::new();
        for arg in &actuals {
            if arg.spread || arg.after_context_separator {
                return Ok(None);
            }
            if bake.is_some() {
                match self.fragment.expr(arg.value) {
                    ExprView::Literal { .. } => (),
                    ExprView::Ident {
                        symbol,
                        backticks: 0,
                    } if self.bind_bake_name(locals, symbol) => (),
                    _ => return Ok(None),
                }
                continue;
            }
            let value = match self.fragment.expr(arg.value) {
                ExprView::Literal { kind, token } => Val::literal(
                    self.pool(),
                    self.fragment,
                    kind,
                    token,
                    self.fragment.expr_span(arg.value),
                )
                .ok(),
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } => locals.actual(symbol),
                _ => None,
            };
            let Some(value) = value else {
                return Ok(None);
            };
            prepared.push(PreparedActual {
                value,
                source: ArgSource::Actual(arg.value),
            });
        }
        let request = LookupRequest {
            site: LookupSite {
                scope: self.lexical_scope(),
                syntax: self.fragment.node_context(LocalNode::Expression(callee)),
            },
            symbol,
            backticks: 0,
            kind: LookupKind::OverloadSet,
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span,
            consumer: self.consumer,
        };
        let def = match scope::lookup(self.world, request, &mut self.draft.bypasses) {
            Ok(LookupAnswer::NotFound) => local,
            Ok(LookupAnswer::Single(hit))
                if local.is_none_or(|def| def == hit.def) && self.world.is_procedure(hit.def) =>
            {
                Some(hit.def)
            },
            Err(LookupError::Wait(target)) => return Err(target),
            _ => None,
        };
        let Some(def) = def else {
            return Ok(None);
        };
        let Header::Procedure(header) = self.world.header(HeaderKey::Decl(def))? else {
            return Ok(None);
        };
        let pool = self.pool();
        if let Some(kind) = bake {
            let request = match self.plan_bake(
                super::expr::BakeUse::Probe,
                def,
                header,
                args,
                kind == DirectiveKind::BakeArguments,
                span,
            ) {
                Ok(request) => request,
                Err(CheckError::Wait(target, _)) => return Err(target),
                Err(_) => return Ok(None),
            };
            let remaining = header.baked(pool, &request);
            return Ok((!remaining.generic)
                .then(|| pool.intern_type(TypeView::Procedure(remaining.signature))));
        }
        let sig = pool.proc_sig(header.signature);
        let [result] = sig.returns.as_slice() else {
            return Ok(None);
        };
        if !matches!(pool.type_view(*result), TypeView::Procedure(_))
            || !type_binders(pool, *result).is_empty()
            || header.has_modify
            || !header.restrictions().is_empty()
            || header.variadic.is_some()
            || header.params.iter().any(|p| {
                p.binder == ParameterBinder::Register || !type_binders(pool, p.ty).is_empty()
            })
        {
            return Ok(None);
        }
        // No declaration argument: match the concrete interface, not a
        // specialization. Check value binders on the planner's mapped slots.
        let plan = match self.match_arguments(
            Callee::Interface(header.signature, header.call_parameters()),
            CallInputs::Prepared(&actuals, &prepared),
            None,
            span,
            ArgumentOrder::ForwardTrial,
        ) {
            Ok(plan) => plan,
            Err(CheckError::Wait(target, _)) => return Err(target),
            Err(_) => return Ok(None),
        };
        for (i, p) in header.params.iter().enumerate() {
            if p.binder == ParameterBinder::TypeParameter
                && matches!(plan.args[i].source, ArgSource::Default(_))
            {
                return Ok(None);
            }
        }
        for (&slot, actual) in plan.order.iter().zip(&prepared) {
            if header.params[slot as usize].binder == ParameterBinder::TypeParameter
                && actual.value.known().is_none()
            {
                return Ok(None);
            }
        }
        Ok(Some(*result))
    }

    fn call_actual(
        &mut self,
        input: CallInputs<'_>,
        index: usize,
        arg: CallArg,
        binder: ParameterBinder,
        expected: ExpectedType,
    ) -> Checked<Val> {
        self.match_actual(
            input,
            index,
            arg,
            binder,
            expected,
            EntryPass::inference(binder),
        )
    }

    fn match_actual(
        &mut self,
        input: CallInputs<'_>,
        index: usize,
        arg: CallArg,
        binder: ParameterBinder,
        expected: ExpectedType,
        mut entries: EntryPass<'_>,
    ) -> Checked<Val> {
        if binder == ParameterBinder::Register {
            return self.register_value(arg.value);
        }
        match input {
            CallInputs::Prepared(_, ready) => Ok(ready[index].value),
            CallInputs::Authored(..) if expected.ty() == Some(TypeId::CODE) => {
                if binder == ParameterBinder::TypeParameter {
                    self.static_operand(|this| this.code_actual(arg.value))
                } else {
                    self.code_actual(arg.value)
                }
            },
            CallInputs::Authored(..) if binder == ParameterBinder::TypeParameter => self
                .static_operand(|this| this.operand(arg.value, Operand::BakedArgument(expected))),
            // A runtime `$$` is rematched with a Runtime binder and needs
            // an address then, just like an ordinary argument.
            CallInputs::Authored(..) if binder == ParameterBinder::AutoBake => {
                self.operand_with_entries(arg.value, Operand::Capture(expected), &mut entries)
            },
            CallInputs::Authored(..) => {
                self.operand_with_entries(arg.value, Operand::Value(expected), &mut entries)
            },
        }
        .map_err(|error| error.argument_label_actual(self.expression_site(arg.value)))
    }

    // A global initializer can form relocations for lowering, not for a
    // specialization key, a default prefix or an #expand local. Preserve
    // the original actual and its selected conversion for the caller.
    fn static_actual_value(&self, value: Option<ConstId>) -> Option<ConstId> {
        value.filter(|&id| !self.pool().const_requires_global_address(id))
    }

    pub(super) fn code_actual(&mut self, actual: LocalExprId) -> Checked<Val> {
        // Look through #run only to recognize an existing Code value. Both
        // forwarding and capture keep the original operand: #run record.code
        // evaluates the projection, but #run f() stays inert syntax. Never
        // invoke a generator to find out which mode to choose.
        let mut id = actual;
        while let ExprView::Directive { directive } = self.fragment.expr(id) {
            let run = self.fragment.directive(directive);
            let mut args = self.fragment.list(run.arguments);
            if !matches!(run.payload, jai_ir::DirectivePayload::Run {
                body: None,
                ..
            }) || args.len() != 1
            {
                break;
            }
            id = args.next().expect("one #run operand");
        }
        match self.classify_code_actual(id)? {
            CodeActual::Forward => self.expr(actual, ExpectedType::Concrete(TypeId::CODE)),
            CodeActual::Capture(fact) => {
                // A peeled #run is not its operand.
                let root = if id == actual { fact } else { None };
                let val = self.capture_argument(actual, root)?;
                Ok(self.remember_expr(actual, val))
            },
        }
    }

    fn code_operand_binding(&mut self, id: LocalExprId) -> Checked<CodeOperand> {
        let span = self.fragment.expr_span(id);
        let binding = match self.fragment.expr(id) {
            ExprView::Quoted { .. }
            | ExprView::Builtin {
                kind: jai_ir::Builtin::CodeOf,
                ..
            } => return Ok(CodeOperand::Forward),
            ExprView::Ident { symbol, backticks } => {
                // As in an untyped identifier read, consult indexed siblings
                // before live slots. An ambiguous spelling is still quotable;
                // never publish just the last procedure visited as its type.
                let indexed =
                    self.procedure_candidates(symbol, backticks, id, LookupKind::Single, span)?;
                if indexed != LookupAnswer::NotFound {
                    indexed
                } else {
                    match self.unique_local(symbol, backticks, Some(id), span)? {
                        Some(inline::LocalRead::Missing) => {
                            let context = self.fragment.node_context(LocalNode::Expression(id));
                            self.lookup_symbol(
                                symbol,
                                backticks,
                                context,
                                LookupKind::Single,
                                span,
                            )?
                        },
                        Some(local) => {
                            if let Some(def) =
                                local.selected_static().or_else(|| local.definition())
                            {
                                LookupAnswer::Single(LookupHit::direct(def, 0))
                            } else {
                                let ty = local.value_type();
                                if ty == Some(TypeId::CODE) {
                                    return Ok(CodeOperand::Forward);
                                }
                                if let Some((_, info, value)) = local.storage()
                                    && let Some(value) = value.constant()
                                    && let Some(def) = self.constant_procedure(info.ty, value)
                                {
                                    return Ok(CodeOperand::StoredProcedure(def));
                                }
                                if let Some(ty) = ty {
                                    return Ok(CodeOperand::Local(ty));
                                }
                                LookupAnswer::NotFound
                            }
                        },
                        None => LookupAnswer::NotFound,
                    }
                }
            },
            ExprView::Member {
                base: Some(base),
                name,
            } => match self.qualified_target(base, name, LookupKind::OverloadSet, span, None)? {
                QualifiedTarget::Lookup(answer) => answer,
                QualifiedTarget::Fields(ty, path) => {
                    if self.is_code_field(ty, path.iter().rev().copied(), span)? {
                        return Ok(CodeOperand::Forward);
                    }
                    LookupAnswer::NotFound
                },
            },
            _ => LookupAnswer::NotFound,
        };
        Ok(CodeOperand::Binding(binding))
    }

    pub(super) fn code_of(&mut self, id: LocalExprId) -> Checked<Val> {
        let span = self.fragment.expr_span(id);
        let def = match self.code_operand_binding(id)? {
            CodeOperand::Binding(LookupAnswer::Single(hit))
                if self.world.is_procedure(hit.def)
                    || self.world.is_aggregate_declaration(hit.def) =>
            {
                hit.def
            },
            CodeOperand::StoredProcedure(def) => def,
            CodeOperand::Binding(LookupAnswer::Ambiguous(_) | LookupAnswer::Overloads(_)) => {
                return Err(invalid(span, "code_of requires an unambiguous definition"));
            },
            _ => {
                return Err(invalid(
                    span,
                    "code_of expects a named procedure or aggregate definition",
                ));
            },
        };
        self.captured_code(CodeSite::Definition(def), span, None)
    }

    fn classify_code_actual(&mut self, id: LocalExprId) -> Checked<CodeActual> {
        let span = self.fragment.expr_span(id);
        let binding = match self.code_operand_binding(id)? {
            CodeOperand::Forward => return Ok(CodeActual::Forward),
            CodeOperand::StoredProcedure(_) => return Ok(CodeActual::Capture(None)),
            CodeOperand::Local(ty) => {
                return Ok(CodeActual::Capture(Some(CodeArgumentFact::Identifier(ty))));
            },
            CodeOperand::Binding(binding) => binding,
        };
        let fact = match binding {
            LookupAnswer::Single(hit) if self.world.is_procedure(hit.def) => {
                Some(CodeArgumentFact::Declaration(hit.def))
            },
            LookupAnswer::Single(hit) => match self.header_for(hit.def, span)? {
                Header::Constant {
                    ty: TypeId::CODE, ..
                }
                | Header::Global {
                    ty: TypeId::CODE, ..
                } => return Ok(CodeActual::Forward),
                Header::Constant { ty, .. } | Header::Global { ty, .. }
                    if matches!(self.fragment.expr(id), ExprView::Ident { .. }) =>
                {
                    Some(CodeArgumentFact::Identifier(*ty))
                },
                _ => None,
            },
            _ => self
                .quoted_call(id)
                .and_then(|call| self.quoted_callee(call.callee)),
        };
        Ok(CodeActual::Capture(fact))
    }

    fn captured_iterator(&self, selector: jai_ir::Name) -> Option<(DefId, HeaderKey)> {
        let (_, info, local) = self
            .probe_local(selector.symbol, selector.backticks, None)
            .storage()?;
        let ConstView::Proc(proc) = self.pool().const_view(local.constant()?) else {
            return None;
        };
        let TypeView::Procedure(signature) = self.pool().type_view(info.ty) else {
            return None;
        };
        if !self
            .pool()
            .proc_sig(signature)
            .flags
            .contains(ProcFlags::EXPAND)
        {
            return None;
        }
        self.world.procedure_target(proc, None)
    }

    pub(super) fn for_expansion(
        &mut self,
        stmt: LocalStmtId,
        node: jai_ir::ForLoop,
        source: (LocalExprId, Val),
        flags: (bool, bool),
        span: TextRange,
    ) -> Checked<()> {
        let (iteration, value) = source;
        let (pointer, reverse) = flags;
        let selector = node.selector.unwrap_or(jai_ir::Name {
            symbol: SymId::intern("for_expansion"),
            backticks: 0,
        });
        let mut definitions = Hits::new();
        let own = self.procedure_lookup(
            selector.symbol,
            selector.backticks,
            LocalNode::Statement(stmt),
            LookupKind::OverloadSet,
            span,
        )?;
        // A live value shadows every outer family, including associated
        // exports. Only an actual constant identity can be an iterator.
        let captured = if own.is_none() {
            let (def, key) = self
                .captured_iterator(selector)
                .ok_or_else(|| invalid(span, "no applicable for expansion"))?;
            definitions.push(LookupHit::direct(def, 0));
            Some(key)
        } else {
            None
        };
        let ty = match self.pool().type_view(value.ty) {
            TypeView::Pointer { pointee } => pointee,
            _ => value.ty,
        };
        let scope = if captured.is_some() {
            None
        } else {
            self.fact(span, self.world.type_module_scope(ty))?
        };
        let exported = scope
            .map(|scope| {
                self.lookup_at(
                    selector.symbol,
                    0,
                    LookupSite {
                        scope,
                        syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
                    },
                    LookupKind::OverloadSet,
                    span,
                )
            })
            .transpose()?;
        for (associated, answer) in [(false, own), (true, exported)] {
            let hits = match answer {
                Some(LookupAnswer::Single(mut hit)) => {
                    if !self.world.is_procedure(hit.def) {
                        let def =
                            if let Header::Constant { ty, .. } = *self.header_for(hit.def, span)? {
                                let value = self.dependency(
                                    FacetKey::Value(hit.def),
                                    span,
                                    self.world.value(hit.def),
                                )?;
                                self.constant_procedure(ty, value)
                            } else {
                                None
                            };
                        let Some(def) = def else {
                            if associated {
                                continue;
                            }
                            return Err(invalid(span, "no applicable for expansion"));
                        };
                        hit.def = def;
                    }
                    Hits::from_slice(&[hit])
                },
                Some(LookupAnswer::Overloads(hits)) => hits,
                Some(LookupAnswer::Ambiguous(_)) => {
                    return Err(invalid(span, "ambiguous for expansion selector"));
                },
                _ => continue,
            };
            for mut hit in hits {
                // Type-associated candidates supplement lexical lookup. They
                // must not outrank a nearer route to the same declaration.
                if associated {
                    hit = LookupHit::type_associated(hit.def);
                }
                scope::merge(&mut definitions, hit);
            }
        }
        if definitions.is_empty() {
            return Err(invalid(span, "no applicable for expansion"));
        }
        let site = StmtRef {
            fragment: self.fragment_id,
            id: stmt,
        };
        let code = self.captured_code(CodeSite::ForBody(site), span, None)?;
        let code_id = code.known().expect("captured code constant");
        let flags_ty = self
            .fact(span, self.world.for_flags_type())?
            .ok_or_else(|| invalid(span, "for expansion needs the admitted For_Flags type"))?;
        let TypeView::Nominal(flags_nominal) = self.pool().type_view(flags_ty) else {
            return Err(invalid(span, "For_Flags is not an enum"));
        };
        let shape = self.dependency(
            FacetKey::AggregateShape(flags_nominal),
            span,
            self.world.aggregate_shape(flags_nominal),
        )?;
        let mut bits = 0;
        for (selected, name) in [(pointer, "POINTER"), (reverse, "REVERSE")] {
            if selected {
                let mask = shape
                    .variants
                    .named(SymId::intern(name))
                    .and_then(|(_, variant)| {
                        const_eval::as_integer(self.pool().const_view(variant.value))
                    })
                    .ok_or_else(|| invalid(span, format!("missing For_Flags.{name}")))?;
                bits |= mask;
            }
        }
        let flags_id = self
            .pool()
            .intern_const(jai_intern::ConstView::signed(bits));
        let args = [CallArg {
            name: None,
            spread: false,
            after_context_separator: false,
            value: iteration,
        }; 3];
        let mut ranked = SmallVec::<[Ranked<TrialResult>; 4]>::new();
        let mut addresses = SmallVec::<[bool; 4]>::new();
        let mut rejection = None;
        for &LookupHit { def, rank } in &definitions {
            let key = captured.unwrap_or(HeaderKey::Decl(def));
            let Header::Procedure(header) =
                self.dependency(FacetKey::Header(key), span, self.world.header(key))?
            else {
                continue;
            };
            let sig = self.pool().proc_sig(header.signature);
            if !sig.flags.contains(ProcFlags::EXPAND)
                || header.params.len() < args.len()
                || sig.varargs != Varargs::None
            {
                continue;
            }
            let address = !matches!(self.pool().type_view(value.ty), TypeView::Pointer { .. })
                && matches!(
                    self.pool().type_view(header.params[0].ty),
                    TypeView::Pointer { .. }
                );
            let actual = if address {
                Val::new(
                    self.pool()
                        .intern_type(TypeView::Pointer { pointee: value.ty }),
                )
            } else {
                value
            };
            let ready = [
                PreparedActual {
                    value: actual,
                    source: ArgSource::Actual(iteration),
                },
                PreparedActual {
                    value: code,
                    source: ArgSource::DefaultConstant(code_id),
                },
                PreparedActual {
                    value: Val::constant(flags_ty, flags_id),
                    source: ArgSource::DefaultConstant(flags_id),
                },
            ];
            match self.run_candidate(
                def,
                header,
                CallInputs::Prepared(&args, &ready),
                span,
                ArgumentOrder::ForwardTrial,
            ) {
                Ok(mut candidate) => {
                    candidate.score.visibility = rank;
                    if address {
                        candidate.score.arguments[0].class = MatchClass::ImplicitConversion;
                    }
                    ranked.push(candidate);
                    addresses.push(address);
                },
                Err(error @ CheckError::Invalid(..)) => {
                    if rejection.is_none() {
                        rejection = Some(error);
                    }
                },
                Err(error) => return Err(error),
            }
        }
        let best = ranking::best(&ranked);
        let index = match *best.as_slice() {
            [] => {
                // Only diagnose shape after all overloads have failed; unrelated
                // malformed headers must not obscure the iterable's declaration.
                for hit in &definitions {
                    let key = captured.unwrap_or(HeaderKey::Decl(hit.def));
                    let Ok(Header::Procedure(header)) = self.world.header(key) else {
                        continue;
                    };
                    if !header.params.first().is_some_and(|p| p.ty == value.ty || matches!(self.pool().type_view(p.ty), TypeView::Pointer { pointee } if pointee == ty)) { continue; }
                    let sig = self.pool().proc_sig(header.signature);
                    let reason = if !sig.flags.contains(ProcFlags::EXPAND) {
                        "this procedure must be marked `#expand`"
                    } else if sig.varargs != Varargs::None {
                        "the iterator procedure cannot be variadic"
                    } else if header.params.len() == 2 {
                        "missing third parameter `flags: For_Flags`"
                    } else if header.params.len() < args.len() {
                        "expected the iterable, `Code` and `For_Flags`"
                    } else {
                        continue;
                    };
                    return Err(invalid(
                        self.fragment.expr_span(iteration),
                        format!(
                            "no `{}` accepts `{}`",
                            selector.symbol,
                            self.pool().display_type(value.ty)
                        ),
                    )
                    .with_note(jai_core::DiagNote::note(
                        self.world.declaration_location(hit.def),
                        reason,
                    )));
                }
                return Err(rejection.unwrap_or_else(|| {
                    invalid(
                        self.fragment.expr_span(iteration),
                        format!(
                            "no `{}` accepts `{}`",
                            selector.symbol,
                            self.pool().display_type(value.ty)
                        ),
                    )
                }));
            },
            [index] => index,
            _ => return Err(invalid(span, "ambiguous for expansion")),
        };
        let TrialResult {
            mut call, products, ..
        } = ranked.swap_remove(index).winner();
        if let Some(products) = products {
            self.commit_trial(*products);
        }
        self.resolve_defaults(&mut call, None, span, true)?;
        let proc = call
            .proc
            .ok_or_else(|| invalid(span, "for expansion has no procedure identity"))?;
        let plan = self
            .fact(span, self.world.expand_for(site, proc))?
            .ok_or_else(|| invalid(span, "for expansion was not admitted"))?;
        let for_names = (
            node.value.map_or(SymId::IT, |name| name.symbol),
            node.index.map_or(SymId::IT_INDEX, |name| name.symbol),
        );
        let mark = self.draft.lexical.len();
        let result = self.check_expansion(proc, plan, &call, Some(for_names), span);
        self.draft.leave_scope(mark);
        let body = result?;
        self.draft
            .rows
            .controls
            .push((stmt, CheckedControl::ForExpansion));
        self.draft
            .rows
            .for_expansions
            .push((stmt, CheckedForExpansion {
                iteration,
                address: addresses[index],
                call: ResolvedCall {
                    target: CallTarget::Direct(proc),
                    signature: call.signature,
                    args: call.args,
                    evaluation_order: call.order,
                    pack: call.pack,
                },
                expansion: CheckedExpansion {
                    fragment: plan.fragment,
                    live_formals: Default::default(),
                    arguments: Default::default(),
                    assertion: false,
                    body: Box::new(body),
                },
            }));
        Ok(())
    }

    fn commit_trial(&mut self, products: TrialProducts) {
        self.draft.rows.append(products.rows);
        self.draft.apply_caller_effects(&products.caller);
    }

    fn check_expansion(
        &mut self,
        proc: ProcId,
        plan: &ExpansionPlan,
        candidate: &Candidate,
        for_names: Option<(SymId, SymId)>,
        span: TextRange,
    ) -> Checked<CheckedBody> {
        let (_, key) = self
            .world
            .procedure_target(proc, None)
            .ok_or_else(|| invalid(span, "expansion has no procedure header"))?;
        let Header::Procedure(header) =
            self.dependency(FacetKey::Header(key), span, self.world.header(key))?
        else {
            return Err(invalid(span, "expansion header is not a procedure"));
        };
        let source = self
            .world
            .expansion_source(plan.fragment)
            .ok_or_else(|| invalid(span, "expansion source was not admitted"))?;
        let input = BodyInput {
            proc,
            revision: 0,
            fragment_id: plan.fragment,
            fragment: source.fragment,
            scope: source.signature_scope,
            signature: candidate.signature,
            params: &header.params,
            results: &header.results,
        };
        let sig = self.pool().proc_sig(candidate.signature);
        let CandidateValues::Expansion { constants, pack } = &candidate.values else {
            unreachable!("expansion arguments were not collected")
        };
        let mut constants: SmallVec<[_; 4]> = constants
            .iter()
            .map(|&(index, value)| (sig.formal_index(index as usize) as u32, value))
            .collect();
        let constant_pack = pack.or_else(|| {
            // Fixed arguments include defaults. Even an empty runtime spread
            // is an additional argument and must keep its evaluation.
            (plan.constant_empty_pack
                && candidate.args.len() == sig.params.len()
                && sig.varargs.element() == Some(TypeId::ANY))
            .then(|| self.pool().intern_constant_pack(TypeId::ANY, Vec::new()))
        });
        if let Some(pack) = constant_pack {
            constants.push((
                sig.pack_index().expect("variadic expansion pack") as u32,
                pack,
            ));
        }
        let mut registers = Vec::new();
        for (i, p) in header.params.iter().enumerate() {
            if p.binder == ParameterBinder::Register {
                let ArgSource::Actual(expr) = candidate.args[i].source else {
                    return Err(invalid(span, "missing __reg actual"));
                };
                let reg = self.register_actual(expr)?;
                registers.push((sig.formal_index(i), reg));
            }
        }
        self.check_inline(input, source.body_scope, span, inline::InlineOptions {
            registers: &registers,
            constants: &constants,
            for_names,
            variadic: header.variadic,
            lexical_owner: plan.lexical_owner,
            ..inline::InlineOptions::default()
        })
        .map(|result| result.body)
    }

    #[inline(never)]
    fn run_candidate(
        &mut self,
        decl: DefId,
        header: &'a ProcedureHeader,
        arguments: CallInputs<'_>,
        span: TextRange,
        order: ArgumentOrder,
    ) -> Checked<Ranked<TrialResult>> {
        let mut score = MatchScore {
            generic: header.generic,
            ..MatchScore::default()
        };
        let mark = self.draft.checkpoint();
        let result = self.match_arguments(
            Callee::Direct(decl, header),
            arguments,
            Some(&mut score),
            span,
            order,
        );
        let call = match result {
            Ok(call) => call,
            Err(error) => {
                self.draft.rollback(mark);
                return Err(error);
            },
        };
        let products = Some(Box::new(TrialProducts {
            caller: self.draft.take_caller_effects(&mark),
            rows: self.draft.rows.take_after(mark.rows),
        }));
        score.any_prefix = call.any_prefix(header, self.pool());
        Ok(Ranked {
            declaration: decl,
            reversed: order == ArgumentOrder::ReversedTrial,
            score,
            result: TrialResult {
                call,
                foreign: header.foreign().is_some(),
                deprecated: header.deprecated,
                products,
            },
        })
    }

    /// Keep a rejected nested operand ahead of the enclosing overload notes.
    /// A default, even with an identical local ID, is not a caller operand.
    fn rejected_actual(&self, error: &Rejection, arguments: &[CallArg]) -> bool {
        let Rejection(range, reason, Some(details)) = error else {
            return false;
        };
        if matches!(reason, CheckReason::UnknownArgument { .. }) {
            return details.invalid_actual.is_some_and(|site| {
                arguments
                    .iter()
                    .any(|arg| self.expression_site(arg.value) == site)
            });
        }
        details.inline_file.is_none()
            && (details.invalid_actual.is_some()
                || (details.missing_name.is_some()
                    && arguments
                        .iter()
                        .any(|arg| self.fragment.expr_span(arg.value) == *range)))
    }

    fn modified_procedure_arguments(
        &mut self,
        decl: DefId,
        header: &ProcedureHeader,
        names: &[SymId],
        inputs: &[Option<PolyArg>],
        span: TextRange,
    ) -> Checked<PolyArgsId> {
        let args = self.run_modify(decl, inputs, span)?;
        // Restrictions normally filter incoming evidence. When the hook
        // supplied the only evidence, filter its output instead.
        if !header.restrictions().is_empty() {
            for ((before, &after), &name) in
                inputs.iter().zip(self.pool().poly_args(args)).zip(names)
            {
                if before.is_none()
                    && let PolyArg::Type(bound) = after
                {
                    for &(binder, restriction) in header.restrictions() {
                        if binder == name {
                            self.check_restriction(name, restriction, bound, span)?;
                        }
                    }
                }
            }
        }
        Ok(args)
    }

    fn procedure_instance(
        &mut self,
        instance: ProcInstanceKey,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<(HeaderKey, &'a ProcedureHeader)> {
        // Value arguments (including defaults) are now final. A previous bake
        // may have deduced one from an aggregate even though its own parameter
        // is still part of the call.
        if let Some(request) = self.world.bake_request(instance.decl) {
            for &(name, expected) in &request.names {
                if bindings.get(name).is_some_and(|arg| arg != expected) {
                    return Err(invalid(
                        span,
                        format!("${name} conflicts with a baked argument"),
                    ));
                }
            }
            for &ty in &request.pending_types {
                self.substitute_expected(ty, bindings, span)?;
            }
        }
        let key = self
            .fact(span, self.world.specialized_header(instance))?
            .ok_or_else(|| invalid(span, "no admitted specialization key"))?;
        match self.dependency(FacetKey::Header(key), span, self.world.header(key))? {
            Header::Procedure(completed) => Ok((key, completed)),
            Header::RejectedInstance(hook) => {
                Err(CheckError::Invalid(span, CheckReason::Modify(*hook), None))
            },
            _ => Err(invalid(span, "specialization is not a procedure")),
        }
    }

    /// A concrete callback constraint supplies the types for specialization.
    /// Only a baked argument can bind an expansion without an address.
    pub(super) fn contextual_procedure(
        &mut self,
        id: LocalExprId,
        def: DefId,
        expected: ProcSigId,
        baked: bool,
        span: TextRange,
    ) -> Checked<(ProcId, TypeId)> {
        let pool = self.pool();
        let Header::Procedure(header) = self.header_for(def, span)? else {
            return Err(invalid(span, "not a procedure template"));
        };
        // This path creates a specialized Jai body, not a foreign symbol reference.
        if header.foreign().is_some() {
            return Err(invalid(
                span,
                "a foreign callback needs a concrete declaration",
            ));
        }
        let expected = pool.proc_sig(expected);
        // Forwarding a template by name does not make it a literal again.
        let signature = match self.fragment.expr(id) {
            ExprView::Procedure { header: literal }
            | ExprView::Lambda {
                header: Some(literal),
                ..
            } => header.literal_signature(
                pool,
                self.fragment.procedure(literal),
                expected,
                self.expression_site(id),
                span,
            )?,
            _ => header.signature,
        };
        // The instance key still names the source-aligned signature. Only
        // surviving slots can provide evidence for its static arguments.
        let mut formal = std::borrow::Cow::Borrowed(pool.proc_sig(signature));
        // A fixed template type identifies its provider. A pack type only
        // describes the elements. Value-only `$$` has no constant here.
        let hidden = |i: usize| match header.params.get(i) {
            Some(p) => (p.binder == ParameterBinder::TypeParameter
                || pool.is_procedure_template(p.ty))
            .then_some(p.name),
            None => header
                .variadic
                .and_then(ParameterHeader::constant_pack_binder),
        };
        if let Some(name) = (0..=header.params.len()).find_map(hidden) {
            if formal.params.len() == expected.params.len() && formal.varargs == expected.varargs {
                return Err(invalid(
                    span,
                    format!(
                        "callback cannot expose compile-time parameter `{name}` as a runtime argument"
                    ),
                ));
            }
            formal.to_mut().retain_parameters(|i| hidden(i).is_none());
        }
        let pack = formal.varargs.element().zip(expected.varargs.element());
        let omitted = omitted_result(pool, &formal.returns, &expected.returns);
        // Independently inferred arrows supply only parameter evidence here.
        // The caller matches their completed result after specialization.
        if formal.params.len() != expected.params.len()
            || (formal.flags != expected.flags
                && !(baked && formal.flags == (expected.flags | ProcFlags::EXPAND)))
            || (formal.varargs != expected.varargs
                && (pack.is_none() || formal.pack_index() != expected.pack_index()))
            || (formal.returns.len() != expected.returns.len()
                && omitted.is_none()
                && !self.world.infers_result(def))
        {
            return Err(invalid(
                span,
                "callback signature does not match the expected procedure",
            ));
        }
        let pairs = || {
            formal
                .params
                .iter()
                .zip(&expected.params)
                .chain(formal.returns.iter().zip(&expected.returns))
                .map(|(&formal, &actual)| (formal, actual))
                .chain(pack)
        };
        let binders = header.binders(pool);
        let mut bindings = PolyBindings::from_bake(self.world.bake_request(def), &binders);
        let outcome = self.projection_fact(span, |world, reader| {
            match_callback(
                world,
                pairs(),
                &mut bindings,
                reader,
                if header.has_modify {
                    ProjectionCheck::AfterModify
                } else {
                    ProjectionCheck::BeforeSignature
                },
            )
        })?;
        match outcome {
            Unification::Rejected(key) => {
                return Err(CheckError::Invalid(span, CheckReason::Modify(key), None));
            },
            Unification::Incompatible => {
                return Err(invalid(
                    span,
                    "incompatible callback parameter or result type",
                ));
            },
            _ => {},
        }
        self.check_restrictions(header, &bindings, span)?;
        let missing = |name| {
            // Only a skipped slot which can *deduce* the missing binder can
            // help. A hidden value formal has no such slot and stays invalid.
            let mut seen = FxHashSet::default();
            let inputs = pairs()
                .filter(|&(slot, _)| deducible_binders(pool, slot).contains(&name))
                .flat_map(|(_, slot)| type_binders(pool, slot))
                .filter(|&name| seen.insert(name))
                .collect();
            CheckError::callback_context(
                span,
                self.expression_site(id),
                CallbackContextKind::Binder(name),
                inputs,
            )
        };
        if let Unification::MissingOwner(name) = outcome {
            return Err(missing(name));
        }
        let mut args = SmallVec::<[PolyArg; 4]>::new();
        for name in binders {
            args.push(bindings.get(name).ok_or_else(|| missing(name))?);
        }
        if let Some(slot) = omitted
            && self.substitute_expected(slot, &bindings, span)? != TypeId::VOID
        {
            return Err(invalid(
                span,
                "incompatible callback parameter or result type",
            ));
        }
        // A callback type supplies no constant for a value-only `$$`.
        // Use the same runtime row as a direct call with a nonconstant.
        for param in &header.params {
            if param.binder == ParameterBinder::AutoBake {
                args.push(PolyArg::Type(
                    self.substitute_expected(param.ty, &bindings, span)?,
                ));
            }
        }
        let args = if header.has_modify {
            let inputs: SmallVec<[_; 4]> = args.into_iter().map(Some).collect();
            self.run_modify(def, &inputs, span)?
        } else {
            pool.intern_poly_args(&args)
        };
        let (_, instance) = self.procedure_instance(
            ProcInstanceKey {
                decl: def,
                args,
                signature,
            },
            &bindings,
            span,
        )?;
        // A hook may have changed what the slot resolves to.
        if omitted.is_some()
            && !pool
                .proc_sig(instance.callable_signature())
                .returns
                .is_empty()
        {
            return Err(invalid(
                span,
                "incompatible callback parameter or result type",
            ));
        }
        let proc = instance
            .proc
            .ok_or_else(|| invalid(span, "specialized callback has no executable body"))?;
        Ok((
            proc,
            pool.intern_type(TypeView::Procedure(instance.callable_signature())),
        ))
    }
}

fn pack_actual_type(pool: &InternPool, item: TypeId, spread: bool) -> TypeId {
    if spread {
        pool.intern_type(TypeView::Slice { elem: item })
    } else {
        item
    }
}
