//! Staged specialization. Deduce a template's type and value arguments;
//! only the concrete call can publish conversions or contribute to ranking.

mod defaults;
mod providers;
mod quotation;
mod visibility;

use std::cell::OnceCell;

use jai_intern::ApplicationKind;
use quotation::{Hook, Mode};

use super::*;
use crate::body::expr::DefaultType;
use crate::rules::conversions::record_source;
use crate::rules::generics::specialize_type;

/// A supplied value can contribute type evidence without being a runtime
/// argument. Each pack element has its own slot after the fixed arguments.
#[derive(Clone, Copy)]
struct TemplateCall<'p> {
    decl: DefId,
    header: &'p ProcedureHeader,
    site: &'p Arguments<'p>,
    hook: Option<&'p Hook>,
    signature: &'p jai_intern::ProcSig,
    peers: &'p OnceCell<FxHashMap<SymId, Peers>>,
}

impl<'p> TemplateCall<'p> {
    fn is_output(self, slot: usize) -> bool {
        self.hook
            .is_some_and(|h| h.outputs.contains(slot.min(self.header.params.len())))
    }

    fn inputs(self) -> impl Iterator<Item = (usize, usize)> + 'p {
        self.site
            .written()
            .filter(move |&(_, slot)| !self.is_output(slot))
    }

    fn omitted_owner(self, name: SymId) -> Option<usize> {
        let owners = self.header.pattern_owner(name)?;
        let first = owners.start;
        owners
            .into_iter()
            .all(|i| self.site.fixed[i].is_none())
            .then_some(first)
    }

    /// A runtime reference to explicit types or computed lengths supplies no evidence.
    /// Neither does a fixed runtime parameter of a modifying procedure.
    /// Return the prefix needed to validate it: supplied types are available
    /// after collection, omitted types and values only after conversion.
    fn type_prefix(self, pool: &InternPool, param: ParameterHeader) -> Option<usize> {
        if param.binder != ParameterBinder::Runtime
            || (param.stage.binds && !self.header.has_modify)
        {
            return None;
        }
        let names = type_binders(pool, param.ty);
        if names.is_empty() {
            return self.header.has_modify.then_some(0);
        }
        if param.stage.binds {
            return None;
        }
        // A computed type only observes other arguments. In particular,
        // don't run its aggregate hook on a procedure's provisional row.
        if self.header.has_modify && deducible_binders(pool, param.ty).is_empty() {
            return Some(0);
        }
        let mut end = 0;
        let mut deductions = None;
        for name in names {
            let owner = self.header.pattern_owner(name)?.start;
            let slot = self.header.params[owner];
            if slot.name != name || slot.binder != ParameterBinder::TypeParameter {
                return None;
            }
            if slot.declares_type() {
                if self.site.fixed[owner].is_some() {
                    continue;
                }
            } else if !slot.ty.is_integer()
                || deductions
                    .get_or_insert_with(|| deducible_binders(pool, param.ty))
                    .contains(&name)
            {
                // Bare [n] can still supply evidence. A computed length
                // needs even a supplied value to pass formal conversion.
                return None;
            }
            end = end.max(owner + 1);
        }
        Some(end)
    }

    /// Structural observers checked during collection are also direct
    /// readers of earlier publications, even though conversion must wait.
    fn reads_observer(
        self,
        pool: &InternPool,
        param: ParameterHeader,
        fragment: &Fragment,
        source: usize,
        arg: CallArg,
    ) -> bool {
        !self.header.has_modify
            && source + 1 < self.site.inputs.args().len()
            && structural_operand(pool, param.ty, fragment, arg.value)
    }

    /// Once every binder is known, even a mixed pattern is just an
    /// observer. Constructing its input type can run a nested aggregate
    /// hook on a row the procedure will replace before use.
    fn observes_bound(self, param: &ParameterHeader, bound: impl FnOnce() -> bool) -> bool {
        param.binder == ParameterBinder::Runtime
            && projection_check(self.header, param) != ProjectionCheck::Now
            && bound()
    }

    /// One slot per written item or spread. Reference-only static packs
    /// normally wait until their owner's default can decide quotation.
    fn track_pack(
        self,
        pool: &InternPool,
        pack: ParameterHeader,
        first: usize,
        scoped: bool,
    ) -> bool {
        let names = deducible_binders(pool, pack.ty);
        if names.is_empty() {
            // Even a closed item can publish to a later fixed argument.
            let fixed = self.site.fixed;
            return scoped
                && type_binders(pool, pack.ty).is_empty()
                && self.signature.varargs != Varargs::C
                && fixed.iter().flatten().any(|&(source, _)| source > first);
        }
        pack.binder == ParameterBinder::Runtime
            || pack.stage.binds
            || names.iter().all(|&name| self.omitted_owner(name).is_none())
    }

    fn supplied(self, pool: &InternPool, slot: usize) -> (ParameterHeader, (usize, CallArg)) {
        let actual = self.site.supplied(slot);
        let param = if let Some(&param) = self.header.params.get(slot) {
            param
        } else {
            let mut pack = self.header.variadic.expect("mapped pack element");
            pack.ty = pack_actual_type(pool, pack.ty, actual.1.spread);
            pack
        };
        (param, actual)
    }
}

/// A peer can supply provisional expression context. It cannot bind an
/// earlier value or decide which names will be visible at its own position.
#[derive(Clone, Copy)]
struct Peer {
    slot: usize,
    kind: PeerKind,
}

type Peers = SmallVec<[Peer; 1]>;

/// The absence of independent evidence permits structural deduction. A
/// disputed read does not: it can depend on the very quotation in question.
enum Hint {
    Typed(TypeId),
    Pattern(usize, TypeId),
    Fallback(Option<TypeId>),
    Blocked { needs_prefix: bool },
}

/// A forward probe can require an intervening operand's publication.
/// `After` is a written source position, never a formal ordinal.
enum Probe<T> {
    Now(T),
    After(usize),
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PeerKind {
    Reference,
    Structural,
    Pattern,
    Type,
}

impl<'p> TemplateCall<'p> {
    /// Extras are stored last even for a middle pack. Within the pack,
    /// preserve item order. Never use this key to visit caller effects.
    fn priority(self, slot: usize) -> (usize, usize) {
        (self.signature.formal_index(slot), slot)
    }

    fn peers(
        self,
        pool: &InternPool,
        fragment: &Fragment,
        slots: usize,
        name: SymId,
    ) -> &'p [Peer] {
        self.peers
            .get_or_init(|| self.index_peers(pool, fragment, slots))
            .get(&name)
            .map_or(&[], |row| row.as_slice())
    }

    fn index_peers(
        self,
        pool: &InternPool,
        fragment: &Fragment,
        slots: usize,
    ) -> FxHashMap<SymId, Peers> {
        let mut peers = FxHashMap::<_, Peers>::default();
        let mut pack_literal = false;
        for (_, index) in self.inputs() {
            if index >= slots {
                continue;
            }
            let (other, (_, input)) = self.supplied(pool, index);
            let mut record = |name, kind| {
                peers
                    .entry(name)
                    .or_default()
                    .push(Peer { slot: index, kind });
            };
            if index < self.header.params.len() && other.declares_type() {
                record(other.name, PeerKind::Type);
            } else if !contextual_actual(fragment, input.value) {
                if let TypeView::PolymorphicVar(binder) = pool.type_view(other.ty) {
                    // This index is for lookahead, not deduction. Only the
                    // first numeric leaf of a pack can be a provisional
                    // hint. All elements still participate in the real join.
                    if index >= self.header.params.len()
                        && matches!(fragment.expr(input.value), ExprView::Literal {
                            kind: jai_ir::LiteralKind::Number(_) | jai_ir::LiteralKind::Character,
                            ..
                        })
                        && std::mem::replace(&mut pack_literal, true)
                    {
                        continue;
                    }
                    record(
                        binder,
                        if other.stage.binds {
                            PeerKind::Pattern
                        } else {
                            PeerKind::Reference
                        },
                    );
                } else if other.stage.binds {
                    for name in deducible_binders(pool, other.ty) {
                        record(name, PeerKind::Structural);
                    }
                }
            }
        }
        for row in peers.values_mut() {
            row.sort_unstable_by_key(|peer| {
                (std::cmp::Reverse(peer.kind), self.priority(peer.slot))
            });
        }
        peers
    }
}

#[derive(Default)]
struct Evidence {
    slots: SmallVec<[ArgumentSlot; 4]>,
    quotes: Vec<defaults::DefaultQuote>,
    journal: visibility::Journal,
    /// Written argument cursor shared by ordered and forward default demand.
    next_observer: usize,
    deferred: SmallVec<[usize; 4]>,
    forward: FxHashMap<SymId, ForwardEvidence>,
    providers_indexed: bool,
    bindings: PolyBindings,
    hook_type_slots: SmallVec<[SymId; 4]>,
    late_literals: SmallVec<[LateLiteral; 2]>,
    activated: SmallVec<[(usize, DefaultOrigin); 1]>,
}

/// A live prefix can outlast the need to infer the callback's result.
/// The suspension itself supplies no type evidence.
#[derive(Clone, Copy)]
struct SuspendedDefault {
    scope: ScopeId,
    missing: SymId,
    callback: Option<ProcId>,
}

impl Evidence {
    /// Late providers are indexed only if an open argument can need one.
    /// References already registered during collection retain written order.
    fn index_providers(&mut self, call: TemplateCall<'_>, pool: &InternPool) {
        if self.providers_indexed {
            return;
        }
        self.providers_indexed = true;
        for &i in &self.deferred {
            match self.slots[i] {
                ArgumentSlot::Deferred(DeferredKind::Mask(name)) => {
                    self.forward.entry(name).or_default().mask = true;
                },
                ArgumentSlot::Deferred(DeferredKind::Provider(_) | DeferredKind::Projection(_)) => {
                    let (param, (_, arg)) = call.supplied(pool, i);
                    for name in deducible_binders(pool, param.ty) {
                        let row = self.forward.entry(name).or_default();
                        row.callbacks.push(i);
                        // Only an actual declaring this type can postpone
                        // numeric fallback. An observer can borrow context.
                        row.owns |= param.stage.binds
                            && !arg.spread
                            && (param.stage.projects_slot
                                || matches!(pool.type_view(param.ty), TypeView::Procedure(_)))
                            && call
                                .header
                                .pattern_owner(name)
                                .is_none_or(|owners| owners.contains(&i));
                    }
                },
                _ => {},
            }
        }
    }

    fn references(&self, name: SymId) -> bool {
        self.forward
            .get(&name)
            .is_some_and(|row| !row.references.is_empty())
    }

    fn fallback(&self, name: SymId) -> bool {
        self.forward
            .get(&name)
            .is_some_and(|row| row.pending.is_some())
    }

    /// Only unbound names are eligible for fallback. Retain source order
    /// for ranking, and defer only the joined type of a disputed group.
    fn settle_literals(&mut self, start: usize) {
        let mut next = start;
        for i in start..self.late_literals.len() {
            if self.bindings.get(self.late_literals[i].binder).is_none() {
                self.late_literals.swap(next, i);
                next += 1;
            }
        }
        self.late_literals.truncate(next);
        self.bindings
            .bind_literal_defaults(self.late_literals[start..].iter().filter_map(|lit| {
                if let Some(row) = self.forward.get_mut(&lit.binder)
                    && row.owns
                {
                    row.pending = Some(row.pending.map_or(lit.fallback, |prior| {
                        PolyBindings::literal_default(prior, lit.fallback)
                    }));
                    return None;
                }
                Some((lit.binder, lit.fallback))
            }));
    }

    fn pending_projection(&self, header: &ProcedureHeader, name: SymId, index: usize) -> bool {
        self.bindings.get(name).is_none()
            && header.pattern_owner(name).is_some_and(|mut owners| {
                !owners.contains(&index)
                    && owners.any(|owner| {
                        matches!(
                            self.slots[owner],
                            ArgumentSlot::Deferred(DeferredKind::Projection(_))
                        )
                    })
            })
    }

    fn defer(&mut self, index: usize, kind: DeferredKind) {
        self.slots[index] = ArgumentSlot::Deferred(kind);
        self.deferred.push(index);
    }
}

#[derive(Clone, Copy)]
enum DeferredKind {
    /// Matching can wait for an owner; an already checked operand must
    /// not be looked up again under later publications.
    Provider(Option<Val>),
    /// A checked operand whose proposed bindings still require exact
    /// member or #as path selection. References must wait for that choice.
    Projection(Val),
    Mask(SymId),
    Contextual,
}

#[derive(Clone, Copy)]
enum ArgumentSlot {
    Unprobed,
    /// Only the completed signature determines this operand. Without a
    /// hook, its destination is final after this many default slots.
    Observer {
        prefix: usize,
        checked: Option<Val>,
    },
    Deferred(DeferredKind),
    Checked(Val),
    /// An argument has passed conversion, not just expression checking. A runtime
    /// `$$` observation carries the actual type and no captured value.
    Converted {
        ty: TypeId,
        value: Option<ConstId>,
    },
    /// Still eligible to supply type evidence.
    Suspended(SuspendedDefault),
    /// Inference finished, but conversion may itself suspend. Keep the
    /// selected activation independent of that later demand.
    DefaultProbed(Option<InferredDefault>, Option<SuspendedDefault>),
}

impl ArgumentSlot {
    fn checked(self) -> Option<Val> {
        match self {
            Self::Checked(value) => Some(value),
            Self::Deferred(DeferredKind::Projection(value)) => Some(value),
            Self::Deferred(DeferredKind::Provider(value))
            | Self::Observer { checked: value, .. } => value,
            _ => None,
        }
    }

    fn inferred_default(&self) -> Option<InferredDefault> {
        match *self {
            Self::DefaultProbed(input, _) => input,
            _ => None,
        }
    }

    fn suspension(&self) -> Option<SuspendedDefault> {
        match *self {
            Self::Suspended(retry) | Self::DefaultProbed(_, Some(retry)) => Some(retry),
            _ => None,
        }
    }

    fn suspend(&mut self, retry: SuspendedDefault) {
        *self = match *self {
            Self::DefaultProbed(input, _) => Self::DefaultProbed(input, Some(retry)),
            Self::Unprobed | Self::Suspended(_) => Self::Suspended(retry),
            _ => unreachable!("only an omitted default can suspend"),
        };
    }

    fn auto_binding(&self) -> Option<PolyArg> {
        let Self::Converted { ty, value } = *self else {
            return None;
        };
        Some(value.map_or(PolyArg::Type(ty), PolyArg::Const))
    }
}

/// A hook replaces captured values, not the caller's expressions. Keep their
/// destinations per trial: different inputs can produce the same instance.
#[derive(Default)]
pub(super) struct IncomingCaptures<'a> {
    slots: &'a [ArgumentSlot],
    pub(super) pack: Option<TypeId>,
}

impl IncomingCaptures<'_> {
    pub(super) fn fixed(&self, index: usize) -> Option<TypeId> {
        match self.slots.get(index) {
            Some(ArgumentSlot::Converted { ty, value: Some(_) }) => Some(*ty),
            // A runtime `$$` carries only an observation. Explicit Type
            // inputs always have destination Type, even if the value changed.
            _ => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ForwardRequest {
    Formal,
    Callback,
    /// A selected default reached an unavailable Type in its own scope.
    Recipe,
}

struct BlockedProvider {
    needs: Vec<SymId>,
    error: CheckError,
}

impl BlockedProvider {
    fn ready(&self, bindings: &PolyBindings) -> bool {
        self.needs.iter().any(|&name| bindings.get(name).is_some())
    }
}

/// One row per disputed type. A group of numeric literals is a last
/// resort, not a binding; only the selected sources count for ranking.
#[derive(Default)]
struct ForwardEvidence {
    callbacks: SmallVec<[usize; 1]>,
    references: SmallVec<[usize; 1]>,
    pending: Option<TypeId>,
    mask: bool,
    owns: bool,
}

#[derive(Clone, Copy)]
enum DefaultBinding {
    Evidence(DefaultProvider),
    Hook(SymId),
}

#[derive(Clone, Copy)]
enum DefaultProvider {
    InferType(NodeRef),
    Callback(NodeRef),
}

#[derive(Clone, Copy)]
enum DefaultProbe {
    Capture(LocalExprId),
    InferType,
    /// Validate a selected call's independent default without issuing an
    /// executable recipe or manufacturing an automatic specialization row.
    Check(TypeId),
    Callback(Option<TypeId>),
    Argument(Option<TypeId>),
}

struct LateLiteral {
    binder: SymId,
    fallback: TypeId,
    slot: usize,
    source: usize,
}

/// Only a structural projection can change its #as path when another
/// generic input becomes known. Direct components do not depend on it.
enum ArgumentPattern {
    Direct(TypeId),
    Bare(TypeId, TypeId),
    Projected(TypeId, TypeId),
}

#[derive(PartialEq, Eq)]
enum Deduction {
    Matched,
    Incompatible,
    NeedsProjection,
}

enum TypeSetInput {
    Numeric(TypeId),
    EnumMember,
}

fn projection_check(header: &ProcedureHeader, param: &ParameterHeader) -> ProjectionCheck {
    if header.has_modify && param.binder == ParameterBinder::Runtime {
        ProjectionCheck::AfterModify
    } else if param.stage.projects_slot {
        ProjectionCheck::BeforeSignature
    } else {
        ProjectionCheck::Now
    }
}

impl<'a> BodyChecker<'a, '_> {
    /// An unavailable owner supplies no evidence yet. A settled hook refusal
    /// must reach the candidate diagnostic rather than a pattern mismatch.
    pub(in crate::body) fn match_argument_type(
        &mut self,
        formal: TypeId,
        actual: TypeId,
        bindings: &mut PolyBindings,
        projections: ProjectionCheck,
        span: TextRange,
    ) -> Checked<bool> {
        match self.projection_fact(span, |world, reader| {
            unify_argument(world, formal, actual, bindings, reader, projections)
        })? {
            Unification::Complete => Ok(true),
            Unification::MissingOwner(_) | Unification::Incompatible => Ok(false),
            Unification::Rejected(key) => {
                Err(CheckError::Invalid(span, CheckReason::Modify(key), None))
            },
        }
    }

    /// Only call arguments have an implicit conversion site. A record pattern
    /// binds the embedded instance, not the outer receiver ($T/Box). Never
    /// project inside a callback signature, array element or nested pointer.
    fn deduce_argument(
        &mut self,
        param: &ParameterHeader,
        actual: TypeId,
        projections: ProjectionCheck,
        restrictions: &[(SymId, TypeRestriction)],
        bindings: &mut PolyBindings,
        span: TextRange,
    ) -> Checked<Deduction> {
        use Deduction::*;
        let pool = self.pool();
        let formal = param.ty;
        if !restrictions.is_empty()
            && param.binder == ParameterBinder::Runtime
            && matches!(
                pool.type_view(actual),
                TypeView::Int { .. } | TypeView::Float { .. }
            )
            && let TypeView::PolymorphicVar(name) = pool.type_view(formal)
        {
            // No fit: let the common membership check diagnose the original type.
            let ty = self
                .type_set_hint(restrictions, name, TypeSetInput::Numeric(actual), span)?
                .unwrap_or(actual);
            return Ok(if bindings.bind(name, PolyArg::Type(ty)) {
                Matched
            } else {
                Incompatible
            });
        }
        let matched = match self.argument_pattern(param, actual) {
            ArgumentPattern::Projected(pattern, source) => {
                match self.projection_fact(span, |world, reader| {
                    crate::rules::generics::stage_projected_type(
                        world,
                        pattern,
                        source,
                        bindings,
                        reader,
                        projections,
                    )
                })? {
                    Projection::Missing => false,
                    _ if projections == ProjectionCheck::BeforeSignature => {
                        return Ok(NeedsProjection);
                    },
                    Projection::Unique(staged, _) => {
                        bindings.commit(staged);
                        true
                    },
                    Projection::Ambiguous(paths) => {
                        return Err(self.ambiguous_projection(span, source, paths));
                    },
                }
            },
            ArgumentPattern::Bare(pattern, source) => {
                let matched = self.fact(span, template_projection(self.world, pattern, source))?;
                let embedded = match matched {
                    Projection::Unique((ty, _), _) => ty,
                    Projection::Missing => return Ok(Incompatible),
                    Projection::Ambiguous(paths) => {
                        return Err(self.ambiguous_projection(span, source, paths));
                    },
                };
                self.match_argument_type(pattern, embedded, bindings, projections, span)?
            },
            ArgumentPattern::Direct(ty) => {
                if projections == ProjectionCheck::BeforeSignature
                    && matches!(pool.type_view(formal), TypeView::TemplateMember { .. })
                {
                    // A conversion (even a fitting constant) cannot prove a
                    // slot deduction. Check identity when the owner is due.
                    // Still reject impossible structures like Box(*$A).T
                    // against an integer before activating any other provider.
                    let mut staged = PolyBindings::default();
                    let outcome = self.projection_fact(span, |world, reader| {
                        crate::rules::generics::stage_unification(
                            world,
                            formal,
                            ty,
                            bindings,
                            &mut staged,
                            reader,
                            projections,
                        )
                    })?;
                    return match outcome {
                        Unification::Complete if staged.is_empty() => Ok(Matched),
                        Unification::Complete => Ok(NeedsProjection),
                        Unification::Rejected(key) => {
                            Err(CheckError::Invalid(span, CheckReason::Modify(key), None))
                        },
                        _ => Ok(Incompatible),
                    };
                }
                self.match_argument_type(formal, ty, bindings, projections, span)?
            },
        };
        Ok(if matched { Matched } else { Incompatible })
    }

    fn argument_pattern(&self, param: &ParameterHeader, actual: TypeId) -> ArgumentPattern {
        let pool = self.pool();
        let formal = param.ty;
        // A record pattern can deduce its arguments from a supplied pointer.
        // Keep the actual intact for conversion and ranking; never peel a
        // pointer for a free $T or inside a nested type pattern.
        let actual = if param.binder == ParameterBinder::Runtime
            && matches!(
                pool.type_view(formal),
                TypeView::PolyApplication { .. } | TypeView::TemplateBinder { .. }
            )
            && let TypeView::Pointer { pointee } = pool.type_view(actual)
            && let TypeView::Nominal(id) = pool.type_view(pointee)
            && crate::rules::conversions::pointee_value_target(
                pool,
                id,
                ConversionMode::Argument(self.world.argument_conversion_policy()),
            ) {
            pointee
        } else if param.binder == ParameterBinder::Runtime
            && matches!(pool.type_view(formal), TypeView::PolyApplication {
                kind: ApplicationKind::Structural | ApplicationKind::Bare,
                ..
            })
        {
            record_source(pool, actual).0
        } else {
            actual
        };
        let (pattern, source) = match (pool.type_view(formal), pool.type_view(actual)) {
            (TypeView::Pointer { pointee: a }, TypeView::Pointer { pointee: b }) => (a, b),
            _ => (formal, actual),
        };
        if param.binder == ParameterBinder::Runtime
            && let TypeView::PolyApplication {
                kind: ApplicationKind::Structural,
                def,
                ..
            } = pool.type_view(pattern)
            && let TypeView::Nominal(id) = pool.type_view(source)
            && matches!(
                pool.nominal(id).kind,
                jai_intern::NominalKind::Struct | jai_intern::NominalKind::Union
            )
            && pool
                .nominal(id)
                .template
                .is_none_or(|(owner, _)| owner != def)
        {
            ArgumentPattern::Projected(pattern, source)
        } else if matches!(pool.type_view(pattern), TypeView::PolyApplication {
            kind: ApplicationKind::Bare,
            ..
        }) {
            ArgumentPattern::Bare(pattern, source)
        } else {
            ArgumentPattern::Direct(actual)
        }
    }

    pub(in crate::body) fn generic_hint(
        &mut self,
        ty: TypeId,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<Option<TypeId>> {
        let pool = self.pool();
        let names = type_binders(pool, ty);
        if names.is_empty() {
            return Ok(Some(ty));
        }
        if names.iter().any(|&name| bindings.get(name).is_none()) {
            return Ok(None);
        }
        // A probe that cannot yet provide context may be retried. A settled
        // hook rejection is not missing evidence for a later argument.
        match self.projection_fact(span, |world, reader| {
            specialize_type(world, ty, bindings, reader)
        })? {
            Ok(ty) => Ok(Some(ty)),
            Err(SpecializationError::Rejected(key)) => {
                Err(CheckError::Invalid(span, CheckReason::Modify(key), None))
            },
            Err(SpecializationError::Unbound | SpecializationError::Invalid(_)) => Ok(None),
        }
    }

    /// A reference can occur before the formal declaring its type. If the
    /// operands can affect each other's lexical scope, check the reference
    /// here but defer *deduction* until the declaring occurrence. In
    /// particular a later Code argument can quote a call that must not run.
    fn prepare_reference(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut visibility::Publications,
        index: usize,
    ) -> Checked<()> {
        let site = call.site;
        let pool = self.pool();
        let (param, (source, arg)) = call.supplied(pool, index);
        let hint = if let TypeView::PolymorphicVar(name) = pool.type_view(param.ty) {
            if call.header.has_modify
                || matches!(
                    self.fragment.expr(arg.value),
                    ExprView::Lambda { .. }
                        | ExprView::Procedure { .. }
                        | ExprView::Literal { .. }
                        | ExprView::Quoted { .. }
                        | ExprView::Uninitialized
                        | ExprView::Member { base: None, .. }
                )
            {
                return Ok(());
            }
            if param.stage.depth != 0 && !param.stage.binds && evidence.bindings.get(name).is_none()
            {
                // No speculative #as search. Only an actual lexical reader
                // can require selecting a mixed pattern before its turn.
                return self.pending_reference(call, pending, index);
            }
            let Probe::Now((hint, needs_prefix)) =
                self.reference_hint(call, evidence, pending, index, name, None)?
            else {
                // The mixed pass checks this source under its own prefix.
                // A publication needed sooner uses the usual demand queue.
                return self.pending_reference(call, pending, index);
            };
            if hint == Some(TypeId::CODE) {
                return Ok(());
            }
            // A preceding peer can itself be a literal. Without a hint,
            // keep an independent publication at its written position,
            // unless an omitted owner would quote it.
            if hint.is_none() {
                if contextual_actual(self.fragment, arg.value)
                    || !may_publish(self.fragment, arg.value)
                {
                    return Ok(());
                }
                if !needs_prefix
                    && !param.stage.follows_pattern
                    && call.omitted_owner(name).is_none()
                {
                    return Ok(());
                }
            }
            hint
        } else if structural_operand(pool, param.ty, self.fragment, arg.value) {
            // A component may be Code, but the whole expression cannot be
            // quoted. Preserve even a read-only operand before a shadow.
            None
        } else {
            return Ok(());
        };
        let value = self.call_actual(
            site.inputs,
            source,
            arg,
            param.binder,
            hint.map_or(ExpectedType::None, ExpectedType::Concrete),
        )?;
        evidence.slots[index] = ArgumentSlot::Checked(value);
        Ok(())
    }

    /// Only a value name can suspend here. A computed receiver may already
    /// have published bindings; neither it nor a nested invocation is a name.
    pub(in crate::body) fn overload_needs_signature(
        &self,
        ty: TypeId,
        id: LocalExprId,
        error: &CheckError,
    ) -> bool {
        matches!(self.pool().type_view(ty), TypeView::Procedure(_))
            && error.needs_signature_at(self.expression_site(id))
            && self.is_name_path(id)
    }

    fn is_name_path(&self, mut id: LocalExprId) -> bool {
        while let ExprView::Member {
            base: Some(base), ..
        } = self.fragment.expr(id)
        {
            id = base;
        }
        matches!(self.fragment.expr(id), ExprView::Ident { .. })
    }

    /// Look ahead for a destination, never an authoritative binding. The
    /// declaration itself is read again after the preceding operand. Avoid
    /// even a provisional read of a disputed #modify input.
    fn reference_hint(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut visibility::Publications,
        index: usize,
        name: SymId,
        exports: Option<&visibility::Exports>,
    ) -> Checked<Probe<(Option<TypeId>, bool)>> {
        let pool = self.pool();
        let site = call.site;
        let (param, (source, arg)) = call.supplied(pool, index);
        if let Some(PolyArg::Type(ty)) = evidence.bindings.get(name) {
            return Ok(Probe::Now((Some(ty), false)));
        }
        if let Some(owner) = call.header.type_parameter(name)
            && site.fixed[owner].is_none()
        {
            return Ok(Probe::Now((None, false)));
        }
        // An omitted owner can quote every reference, including the peer
        // we might otherwise look up to decide this argument's visibility.
        let default = if !param.stage.binds {
            self.independent_default(call, name, &evidence.bindings)?
        } else {
            None
        };
        // A typed earlier owner outranks a written reference. A later
        // omitted Code can still quote the reference before lookup.
        if let Some(DefaultType::Typed(ty)) = default
            && (ty == TypeId::CODE || evidence.references(name))
        {
            return Ok(Probe::Now((Some(ty), false)));
        }
        let decision = self.peer_hint(
            call,
            evidence,
            pending,
            source,
            exports,
            name,
            param.stage.depth,
        )?;
        let ty = match decision {
            Probe::After(after) => return Ok(Probe::After(after)),
            Probe::Now(Hint::Typed(ty)) => Some(ty),
            Probe::Now(Hint::Pattern(slot, ty)) => {
                match self.projected_hint(
                    call,
                    evidence,
                    pending,
                    source,
                    exports,
                    name,
                    (slot, ty),
                )? {
                    Probe::Now(hint) => hint,
                    Probe::After(after) => return Ok(Probe::After(after)),
                }
            },
            Probe::Now(Hint::Blocked { needs_prefix }) => {
                return Ok(Probe::Now((None, needs_prefix)));
            },
            Probe::Now(Hint::Fallback(fallback)) => {
                if evidence.references(name) || contextual_actual(self.fragment, arg.value) {
                    default.map(DefaultType::ty).or(fallback)
                } else {
                    fallback
                }
            },
        };
        Ok(Probe::Now((ty, false)))
    }

    fn peer_hint(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &Evidence,
        pending: &mut visibility::Publications,
        source: usize,
        exports: Option<&visibility::Exports>,
        name: SymId,
        depth: u32,
    ) -> Checked<Probe<Hint>> {
        let pool = self.pool();
        let site = call.site;
        let blocked = Probe::Now(Hint::Blocked {
            needs_prefix: false,
        });
        let mut fallback = None;
        for &peer in call.peers(pool, self.fragment, evidence.slots.len(), name) {
            let (formal, (later_source, later)) = call.supplied(pool, peer.slot);
            if later_source == source {
                break;
            }
            // A mixed Pair(L, $R) observes L at a later stage. It cannot
            // supply L to the very peer needed to choose its #as path.
            if formal.stage.depth > depth {
                continue;
            }
            // A postponed earlier peer has its own lexical prefix. A
            // literal is prefix-independent, and a quotation's type is
            // known without even admitting its captured syntax.
            let direct = matches!(peer.kind, PeerKind::Pattern | PeerKind::Reference);
            let expr = self.fragment.expr(later.value);
            if direct && matches!(expr, ExprView::Quoted { .. }) {
                return Ok(Probe::Now(Hint::Typed(TypeId::CODE)));
            }
            let probe = |this: &mut Self| {
                let mark = this.draft.checkpoint();
                let result = if peer.kind == PeerKind::Type {
                    this.call_actual(
                        site.inputs,
                        later_source,
                        later,
                        ParameterBinder::TypeParameter,
                        ExpectedType::Concrete(TypeId::TYPE),
                    )
                } else {
                    this.infer_signature(|this| {
                        this.operand_with_entries(
                            later.value,
                            Operand::Value(ExpectedType::None),
                            &mut EntryPass::Evidence,
                        )
                    })
                };
                this.draft.rollback(mark);
                result
            };
            let earlier = pending.settled(later_source);
            let result = if earlier && let Some(val) = evidence.slots[peer.slot].checked() {
                Ok(val)
            } else if direct && let ExprView::Literal { kind, token } = expr {
                Val::literal(
                    pool,
                    self.fragment,
                    kind,
                    token,
                    self.fragment.expr_span(later.value),
                )
            } else if earlier {
                // A delayed name can already denote Code. Inspect it only
                // under its original prefix. Do not retry a possible call:
                // even its signature may depend on effectful static inputs.
                let path = match expr {
                    ExprView::Unary {
                        op: Operator::Star,
                        value,
                    } if peer.kind == PeerKind::Structural => value,
                    _ => later.value,
                };
                if peer.kind == PeerKind::Type || !self.is_name_path(path) {
                    return Ok(blocked);
                }
                pending.journal.at_source(self, later_source, probe)
            } else {
                match self.peer_visibility(
                    call,
                    pending,
                    later_source,
                    peer.kind,
                    later.value,
                    exports,
                )? {
                    Probe::After(writer) => return Ok(Probe::After(writer)),
                    Probe::Now(false) => {
                        return Ok(blocked);
                    },
                    Probe::Now(true) => {},
                }
                probe(self)
            };
            return match result {
                Ok(val) if peer.kind == PeerKind::Type => {
                    Ok(match val.known().map(|id| pool.const_view(id)) {
                        Some(ConstView::Type(bound)) => Probe::Now(Hint::Typed(bound)),
                        _ => blocked,
                    })
                },
                Ok(val) if peer.kind == PeerKind::Structural => {
                    Ok(Probe::Now(Hint::Pattern(peer.slot, val.ty)))
                },
                // A later typed peer can still supply Code.
                Ok(val) if matches!(val.ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT) => {
                    fallback.get_or_insert_with(|| val.operand_type(pool));
                    continue;
                },
                Ok(val) if !call.header.restrictions().is_empty() => {
                    // A numeric owner can widen to a member of its type set.
                    Ok(Probe::Now(Hint::Pattern(peer.slot, val.operand_type(pool))))
                },
                Ok(val) => Ok(Probe::Now(Hint::Typed(val.operand_type(pool)))),
                Err(error) if self.overload_needs_signature(formal.ty, later.value, &error) => {
                    continue;
                },
                Err(CheckError::Invalid(..)) if earlier => Ok(blocked),
                Err(CheckError::Invalid(_, _, Some(details))) if details.missing_name.is_some() => {
                    Ok(Probe::Now(Hint::Blocked { needs_prefix: true }))
                },
                Err(error) => Err(error),
            };
        }
        Ok(Probe::Now(Hint::Fallback(fallback)))
    }

    /// A structural peer can expose a whole Code component through a
    /// projection. Select that path with the same earlier-stage evidence
    /// as ordinary deduction. A deeper #as path may be the only compatible
    /// one. The original source and disputed exports apply transitively.
    fn projected_hint(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut visibility::Publications,
        source: usize,
        exports: Option<&visibility::Exports>,
        name: SymId,
        root: (usize, TypeId),
    ) -> Checked<Probe<Option<TypeId>>> {
        enum Work {
            Need(SymId, u32),
            Pattern(usize, TypeId),
            Match(usize, TypeId),
        }
        let pool = self.pool();
        let mut probe = PolyBindings::default();
        let mut work = SmallVec::<[Work; 4]>::new();
        work.push(Work::Pattern(root.0, root.1));
        while let Some(task) = work.pop() {
            match task {
                Work::Need(key, depth) => {
                    if probe.get(key).is_some() {
                        continue;
                    }
                    if let Some(value) = evidence.bindings.get(key) {
                        probe.bind(key, value);
                        continue;
                    }
                    if let Some(owner) = call.header.type_parameter(key)
                        && call.site.fixed[owner].is_none()
                    {
                        let Some(exports) = exports else {
                            return Ok(Probe::Now(None));
                        };
                        let ty = match self.require_type_default(
                            call,
                            evidence,
                            owner,
                            (exports, source, pending),
                        )? {
                            Probe::Now(ty) => ty,
                            Probe::After(after) => return Ok(Probe::After(after)),
                        };
                        probe.bind(key, PolyArg::Type(ty));
                        continue;
                    }
                    match self.peer_hint(call, evidence, pending, source, exports, key, depth)? {
                        Probe::After(after) => return Ok(Probe::After(after)),
                        Probe::Now(Hint::Typed(ty)) => {
                            probe.bind(key, PolyArg::Type(ty));
                        },
                        Probe::Now(Hint::Pattern(slot, ty)) => work.push(Work::Pattern(slot, ty)),
                        // No independent type: the pattern can still supply
                        // this component. Never install a numeric fallback.
                        Probe::Now(Hint::Fallback(_)) => {},
                        Probe::Now(Hint::Blocked { .. }) => return Ok(Probe::Now(None)),
                    }
                },
                Work::Pattern(slot, ty) => {
                    let (formal, _) = call.supplied(pool, slot);
                    work.push(Work::Match(slot, ty));
                    if let Some(depth) = formal.stage.depth.checked_sub(1)
                        && matches!(
                            self.argument_pattern(&formal, ty),
                            ArgumentPattern::Projected(..)
                        )
                    {
                        for key in type_binders(pool, formal.ty).into_iter().rev() {
                            work.push(Work::Need(key, depth));
                        }
                    }
                },
                Work::Match(slot, ty) => {
                    let (formal, _) = call.supplied(pool, slot);
                    if self.deduce_argument(
                        &formal,
                        ty,
                        projection_check(call.header, &formal),
                        call.header.restrictions(),
                        &mut probe,
                        call.site.span,
                    )? != Deduction::Matched
                    {
                        return Ok(Probe::Now(None));
                    }
                },
            }
        }
        Ok(Probe::Now(match probe.get(name) {
            Some(PolyArg::Type(ty)) => Some(ty),
            _ => None,
        }))
    }

    fn collect_supplied(&mut self, call: TemplateCall<'_>, evidence: &mut Evidence) -> Checked<()> {
        let TemplateCall { header, site, .. } = call;
        let pool = self.pool();
        let params = &header.params;
        let actuals = site.inputs.args();
        for (index, (entry, param)) in site.fixed.iter().zip(params.iter()).enumerate() {
            if entry.is_none() && param.default.is_none() {
                return Err(site.missing(index, param, pool));
            }
        }
        let mut mixed = SmallVec::<[_; 2]>::new();
        let mut pending = visibility::Publications::default();
        // Most calls need no forward context. Do not disturb admission of
        // an overloaded name or an anonymous callback just to order types.
        let scoped = self.demand == ExpressionDemand::Value
            && site.inputs.expression().is_some()
            && actuals.len() > 1
            && actuals
                .iter()
                .any(|arg| may_publish(self.fragment, arg.value));
        // Pack consumers observe the original element, even for a spread.
        let (extras, pack_owner) = if let Some(&(first, _)) = site.extra.first()
            && !call.is_output(params.len())
            && let Some(pack) = header.variadic
            && (pack.binder == ParameterBinder::Runtime || pack.constant_pack_binder().is_some())
        {
            let owner = self.reference_owner(call, params.len(), pack)?;
            let track = owner.is_some() || call.track_pack(pool, pack, first, scoped);
            (if track { site.extra.len() } else { 0 }, owner)
        } else {
            (0, None)
        };
        evidence
            .slots
            .resize(params.len() + extras, ArgumentSlot::Unprobed);
        // A fixed runtime input cannot inform the hook. Check it before
        // selection only if it can publish to a later signature input.
        let last_input = if scoped && header.has_modify {
            call.inputs()
                .filter_map(|(source, i)| {
                    let param = params.get(i).or(header.variadic.as_ref())?;
                    call.type_prefix(pool, *param).is_none().then_some(source)
                })
                .last()
                .unwrap_or(0)
        } else {
            actuals.len()
        };
        // A mixed Pair(L,$R) cannot choose L before $L. Only these later
        // deductions need a schedule; keep the common positional path linear.
        for (source, index) in call.inputs() {
            self.resume_publications(call, evidence, &mut pending, source)?;
            if index >= evidence.slots.len()
                || matches!(evidence.slots[index], ArgumentSlot::Converted { .. })
            {
                continue;
            }
            let (param, (_, arg)) = call.supplied(pool, index);
            let stage = param.stage;
            let precedes_input = scoped && source < last_input && source + 1 < actuals.len();
            let before = (self.draft.lexical.len(), self.draft.pending_exports.len());
            if let Some(prefix) = call.type_prefix(pool, param) {
                // An explicit Type observer must still wait for conversion,
                // but an independent structural value has a lexical position.
                let checked =
                    if scoped && call.reads_observer(pool, param, self.fragment, source, arg) {
                        let value = self.call_actual(
                            site.inputs,
                            source,
                            arg,
                            param.binder,
                            ExpectedType::None,
                        )?;
                        pending.journal.record(self.draft, source, before);
                        Some(value)
                    } else {
                        None
                    };
                evidence.slots[index] = ArgumentSlot::Observer { prefix, checked };
                if checked.is_none()
                    && precedes_input
                    && param.ty != TypeId::CODE
                    && may_publish(self.fragment, arg.value)
                {
                    self.pending_reference(call, &mut pending, index)?;
                    self.publish_needed(call, evidence, &mut pending, index)?;
                }
                continue;
            }
            let owner = if index < params.len() {
                self.reference_owner(call, index, param)?
            } else {
                pack_owner
            };
            if let Some((name, owner)) = owner {
                if arg.spread && index < params.len() {
                    return Err(invalid(site.span, "spread requires a variadic parameter"));
                }
                // Defer deduction, not lexical publication. A demanded writer
                // can still establish a checked value at this source.
                evidence
                    .forward
                    .entry(name)
                    .or_default()
                    .references
                    .push(index);
                if header.has_modify && param.binder == ParameterBinder::Runtime {
                    // A hook may quote an incoming value. Only a fallback
                    // can require deduction before the final rematch.
                    evidence.slots[index] = ArgumentSlot::Observer {
                        prefix: owner + 1,
                        checked: None,
                    };
                } else {
                    evidence.defer(index, DeferredKind::Contextual);
                }
                if precedes_input && may_publish(self.fragment, arg.value) {
                    self.pending_reference(call, &mut pending, index)?;
                    self.publish_needed(call, evidence, &mut pending, index)?;
                }
                continue;
            }
            let contextual = self.fragment.contextual_result(arg.value).is_some();
            // A grouped owner can arrive before another binding of the
            // same pattern. Only its deduction may have to wait. Likewise a
            // publishing reference to an omitted owner cannot outrank an
            // earlier declared peer just because it has lexical effects.
            let follower = stage.follows_pattern && site.permutation.is_some();
            let independent = precedes_input
                && !stage.binds
                && may_publish(self.fragment, arg.value)
                && !contextual_actual(self.fragment, arg.value)
                && matches!(pool.type_view(param.ty), TypeView::PolymorphicVar(name) if call.omitted_owner(name).is_some());
            let delayed = if (follower || independent)
                && let TypeView::PolymorphicVar(name) = pool.type_view(param.ty)
            {
                call.peers(pool, self.fragment, evidence.slots.len(), name)
                    .first()
                    .is_none_or(|peer| peer.slot != index)
            } else {
                stage.depth != 0 || !stage.binds || follower
            };
            if precedes_input && (delayed || contextual) {
                if header.has_modify && param.binder == ParameterBinder::Runtime {
                    if !type_binders(pool, param.ty).is_empty() {
                        self.pending_reference(call, &mut pending, index)?;
                    }
                } else {
                    self.prepare_reference(call, evidence, &mut pending, index)?;
                }
            }
            if delayed {
                mixed.push((stage.depth, !stage.binds, call.priority(index), source));
            } else {
                self.supplied_evidence(
                    call,
                    evidence,
                    index,
                    (scoped && source < last_input).then_some(&mut pending),
                )?;
            }
            pending.journal.record(self.draft, source, before);
            if precedes_input {
                self.publish_needed(call, evidence, &mut pending, index)?;
            }
        }
        mixed.sort_unstable();
        pending.journal.at_sources(
            self,
            mixed
                .into_iter()
                .map(|(.., (_, index), source)| (source, index)),
            |this, _, index| this.supplied_evidence(call, evidence, index, None),
        )?;
        evidence.journal = pending.journal;
        if !evidence.late_literals.is_empty()
            && !evidence.deferred.is_empty()
            && site.inputs.expression().is_some()
        {
            evidence.index_providers(call, pool);
        }
        evidence.settle_literals(0);
        self.check_restrictions(header, &evidence.bindings, site.span)
    }

    /// An aggregate destination cannot quote the expression or supply a
    /// callback signature. Its incoming type only matters for captures and
    /// expressions which need context. Leave opaque expansions and static
    /// branches on the contextual path: their result syntax is not known.
    fn independent_auto(
        &self,
        header: &ProcedureHeader,
        param: &ParameterHeader,
        fragment: &Fragment,
        expr: LocalExprId,
    ) -> bool {
        header.has_modify
            && param.binder == ParameterBinder::AutoBake
            && aggregate_destination(self.pool(), param.ty)
            && independent_operand(fragment, expr)
    }

    /// A fully bound observer cannot deduce a different row from the
    /// operand, even when it needs no contextual hint. Check it once in the
    /// normal evidence pass; bind_formal still converts any capture.
    fn observe_auto(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        index: usize,
    ) -> Checked<bool> {
        let param = &call.header.params[index];
        let (source, arg) = call.site.supplied(index);
        if arg.spread
            || !self.independent_auto(call.header, param, self.fragment, arg.value)
            || type_binders(self.pool(), param.ty)
                .iter()
                .any(|&name| evidence.bindings.get(name).is_none())
        {
            return Ok(false);
        }
        let val = match evidence.slots[index].checked() {
            Some(val) => val,
            None => self.call_actual(
                call.site.inputs,
                source,
                arg,
                param.binder,
                ExpectedType::None,
            )?,
        };
        evidence.slots[index] = if !val.can_capture() {
            ArgumentSlot::Converted {
                ty: val.ty,
                value: None,
            }
        } else {
            ArgumentSlot::Checked(val)
        };
        Ok(true)
    }

    /// Like a typed name, a written signature can settle an open reference
    /// before numeric fallback. Only its ABI comes from the formal; the
    /// collection order already gives declaring occurrences priority.
    pub(in crate::body) fn independent_callback(
        &self,
        param: &ParameterHeader,
        arg: LocalExprId,
    ) -> bool {
        matches!(self.pool().type_view(param.ty), TypeView::Procedure(_))
            && matches!(self.fragment.expr(arg), ExprView::Procedure { header } if {
                let procedure = self.fragment.procedure(header);
                procedure.explicit_returns && procedure.params.iter().all(|p| p.ty.is_some())
                    && !self.generic_literal(procedure)
            })
    }

    /// A runtime `$$` supplies its operand type to the hook, not a value at
    /// the provisional destination. Constants still need conversion now:
    /// the hook reads them at the incoming formal's type and width.
    fn defer_auto_conversion(&self, header: &ProcedureHeader, param: &ParameterHeader) -> bool {
        header.has_modify
            && param.binder == ParameterBinder::AutoBake
            && !type_binders(self.pool(), param.ty).is_empty()
    }

    /// Only inference of a hook-dependent automatic parameter has a
    /// provisional destination. In particular a Code hint must still quote
    /// the argument and prepared inputs must not re-read their syntax.
    fn inference_actual(
        &mut self,
        call: TemplateCall<'_>,
        param: &ParameterHeader,
        (source, arg): (usize, CallArg),
        expected: ExpectedType,
    ) -> Checked<Val> {
        let inputs = call.site.inputs;
        if matches!(inputs, CallInputs::Authored(..))
            && let ExpectedType::Concrete(to) = expected
            && to != TypeId::CODE
            && self.defer_auto_conversion(call.header, param)
        {
            return self
                .incoming_operand(arg.value, to)
                .map_err(|error| error.argument_label_actual(self.expression_site(arg.value)));
        }
        self.call_actual(inputs, source, arg, param.binder, expected)
    }

    fn supplied_evidence(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        index: usize,
        publications: Option<&mut visibility::Publications>,
    ) -> Checked<()> {
        let TemplateCall {
            decl, header, site, ..
        } = call;
        let pool = self.pool();
        let span = site.span;
        let inputs = site.inputs;
        let (param, (source, arg)) = call.supplied(pool, index);
        let param = &param;
        if index < header.params.len() && param.declares_type() {
            return self.bind_supplied_type(call, evidence, index);
        }
        let names = type_binders(pool, param.ty);
        if names.is_empty() {
            if publications.is_some() {
                let val = if index < header.params.len() {
                    self.fixed_value(
                        inputs,
                        param,
                        (source, arg),
                        param.ty,
                        call.signature.flags,
                        EntryPass::inference(param.binder),
                    )?
                } else {
                    self.call_actual(
                        inputs,
                        source,
                        arg,
                        param.binder,
                        ExpectedType::Concrete(param.ty),
                    )?
                };
                evidence.slots[index] = ArgumentSlot::Checked(val);
            }
            return Ok(());
        }
        if arg.spread && index < header.params.len() {
            return Err(invalid(span, "spread requires a variadic parameter"));
        }
        if call.observes_bound(param, || {
            names.iter().all(|&n| evidence.bindings.get(n).is_some())
        }) {
            // Delayed arguments already queued their publications at the
            // original source position. Immediate arguments must do so now.
            if let Some(pending) = publications
                && may_publish(self.fragment, arg.value)
            {
                self.pending_reference(call, pending, index)?;
            }
            evidence.slots[index] = ArgumentSlot::Observer {
                prefix: 0,
                checked: None,
            };
            return Ok(());
        }
        let defer_provider = |this: &mut Self, evidence: &mut Evidence| -> Checked<()> {
            let mut checked = evidence.slots[index].checked();
            // A mixed runtime pattern is still at its source in the journal.
            // Save its signature, not its value, before leaving that prefix.
            if checked.is_none()
                && header.has_modify
                && param.binder == ParameterBinder::Runtime
                && param.stage.binds
                && inputs.expression().is_some()
                && source + 1 < inputs.args().len()
                && structural_operand(pool, param.ty, this.fragment, arg.value)
            {
                checked = Some(this.infer_signature(|this| {
                    this.call_actual(inputs, source, arg, param.binder, ExpectedType::None)
                })?);
            }
            evidence.defer(index, DeferredKind::Provider(checked));
            Ok(())
        };
        // Even a fully annotated callback cannot substitute its own type
        // for an omitted Type argument. It can still bind other names once
        // this prerequisite is available.
        if names.iter().any(|&name| {
            header.type_parameter(name).is_some() && evidence.bindings.get(name).is_none()
        }) {
            return defer_provider(self, evidence);
        }
        if !evidence.deferred.is_empty()
            && names
                .iter()
                .any(|&name| evidence.pending_projection(header, name, index))
        {
            return defer_provider(self, evidence);
        }
        let contextual = matches!(inputs, CallInputs::Authored(..))
            && contextual_actual(self.fragment, arg.value);
        if contextual && matches!(evidence.slots[index], ArgumentSlot::Checked(_)) {
            // An expression which borrowed a provisional hint can introduce
            // names, not contribute its borrowed type back to inference.
            return Ok(());
        }
        // A context-dependent runtime actual is not a source of type
        // evidence. Only check it against the completed hook signature.
        if header.has_modify
            && contextual
            && param.binder == ParameterBinder::Runtime
            && !matches!(
                self.fragment.expr(arg.value),
                ExprView::Lambda { .. } | ExprView::Procedure { .. }
            )
        {
            if let TypeView::PolymorphicVar(name) = pool.type_view(param.ty) {
                evidence.hook_type_slots.push(name);
            }
            return Ok(());
        }
        if !param.stage.binds
            && inputs.expression().is_some()
            && let TypeView::PolymorphicVar(name) = pool.type_view(param.ty)
            && evidence.bindings.get(name).is_none()
            && self.reference_owner(call, index, *param)?.is_none()
            && let Some(DefaultType::Typed(TypeId::CODE)) =
                self.independent_default(call, name, &evidence.bindings)?
        {
            evidence.bindings.bind(name, PolyArg::Type(TypeId::CODE));
        }
        if index < header.params.len()
            && param.binder == ParameterBinder::AutoBake
            && self.observe_auto(call, evidence, index)?
        {
            return Ok(());
        }
        let literal = contextual && self.independent_callback(param, arg.value);
        // A projected argument cannot provide its own contextual type before
        // the complete instance header. Fully bound observers returned above.
        let hint = if param.stage.projects_slot
            || (literal && projection_check(header, param) == ProjectionCheck::AfterModify)
        {
            None
        } else {
            self.generic_hint(param.ty, &evidence.bindings, span)?
        };
        if hint.is_none() && !provider_inputs(pool, header, param.ty, &evidence.bindings).is_empty()
        {
            return defer_provider(self, evidence);
        }
        let expected = if hint.is_none() && contextual {
            if literal {
                Some(param.ty)
            } else {
                let kind = if matches!(
                    self.fragment.expr(arg.value),
                    ExprView::Lambda { .. } | ExprView::Procedure { .. }
                ) {
                    DeferredKind::Provider(None)
                } else if param.binder == ParameterBinder::Runtime
                    && !header.restrictions().is_empty()
                    && let TypeView::PolymorphicVar(name) = pool.type_view(param.ty)
                    && self.fragment.is_dotless_enum_mask(arg.value)
                {
                    DeferredKind::Mask(name)
                } else {
                    DeferredKind::Contextual
                };
                evidence.defer(index, kind);
                return Ok(());
            }
        } else {
            hint
        };
        let check = |this: &mut Self| {
            this.inference_actual(
                call,
                param,
                (source, arg),
                expected.map_or(ExpectedType::None, ExpectedType::Concrete),
            )
        };
        let result = if let ArgumentSlot::Checked(val) = evidence.slots[index] {
            Ok(val)
        } else if header.has_modify && param.binder == ParameterBinder::Runtime {
            if let Some(pending) = publications
                && source + 1 < inputs.args().len()
            {
                self.hook_operand(index, arg.value, pending, expected, check)
            } else {
                self.infer_signature(check)
            }
        } else {
            check(self)
        };
        let val = match result {
            Ok(val) => val,
            // Single-name lookup still lets an independent callback settle
            // a binder before literal fallback. Only a family at this exact
            // site must wait for the full signature. Never retry a call.
            Err(error)
                if expected.is_none()
                    && self.overload_needs_signature(param.ty, arg.value, &error) =>
            {
                if param.binder == ParameterBinder::Runtime {
                    evidence.slots[index] = ArgumentSlot::Observer {
                        prefix: 0,
                        checked: None,
                    };
                } else {
                    evidence.defer(index, DeferredKind::Contextual);
                }
                return Ok(());
            },
            Err(error) => return Err(error),
        };
        if hint.is_none() {
            // A named template, like a lambda, needs the other actuals'
            // evidence before it can supply a concrete signature.
            if pool.is_procedure_template(val.ty)
                && matches!(pool.type_view(param.ty), TypeView::Procedure(_))
            {
                evidence.defer(index, DeferredKind::Provider(None));
                return Ok(());
            }
            if matches!(val.ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
                && let Some(name) = crate::rules::generics::literal_binder(pool, param.ty)
            {
                evidence.late_literals.push(LateLiteral {
                    binder: name,
                    fallback: val.operand_type(pool),
                    slot: index,
                    source,
                });
            } else {
                match self.deduce_argument(
                    param,
                    val.ty.default_literal_type(),
                    projection_check(header, param),
                    header.restrictions(),
                    &mut evidence.bindings,
                    span,
                )? {
                    Deduction::Incompatible => {
                        return Err(self.pattern_error(decl, param, arg.value, val.ty));
                    },
                    Deduction::NeedsProjection => {
                        // Preserve the operand at its written prefix. Neither
                        // a lookup probe nor a structurally rejected candidate
                        // should instantiate the owner just to try a path.
                        evidence.defer(index, DeferredKind::Projection(val));
                        return Ok(());
                    },
                    Deduction::Matched => {},
                }
            }
        }
        evidence.slots[index] = ArgumentSlot::Checked(val);
        Ok(())
    }

    pub(super) fn specialize_call(
        &mut self,
        decl: DefId,
        header: &ProcedureHeader,
        site: &mut Arguments<'_>,
        mut score: Option<&mut MatchScore>,
    ) -> Checked<Candidate> {
        let mark = self.draft.checkpoint();
        let span = site.span;
        let inputs = site.inputs;
        let pool = self.pool();
        let sig = pool.proc_sig(header.signature);
        let parameters = header.call_parameters();
        let params = parameters.fixed;
        let mapped = site.fixed;
        let extra = site.extra;
        let has_modify = header.has_modify;
        let mut evidence = Evidence::default();
        let hook = if has_modify && inputs.expression().is_some() {
            self.project_hook(decl, header, site, &mut evidence)?
        } else {
            None
        };
        let call = TemplateCall {
            decl,
            header,
            site,
            hook: hook.as_deref(),
            signature: sig,
            peers: &OnceCell::new(),
        };
        self.collect_supplied(call, &mut evidence)?;
        // Walk formals once, binding each converted constant before probing
        // the next default. Contextual runtime arguments need no value here:
        // they can wait until all omitted arguments have supplied evidence.
        for (index, param) in params.iter().enumerate() {
            if matches!(
                evidence.slots[index],
                ArgumentSlot::Observer { .. } | ArgumentSlot::Converted { .. }
            ) {
                continue;
            }
            let ty = param.ty;
            {
                let omitted = mapped[index].is_none()
                    && matches!(param.default, Some(ParameterDefault::Value(_)));
                if (omitted || param.stage.projects_slot)
                    && param.binder != ParameterBinder::Runtime
                {
                    // Reject known mismatches before asking for the projected
                    // destination needed to convert a static argument.
                    self.check_observers(call, &mut evidence, index, inputs.args().len(), None)?;
                }
                let weak = matches!(pool.type_view(ty), TypeView::PolymorphicVar(name) if evidence.fallback(name));
                if omitted || param.binder != ParameterBinder::Runtime || weak {
                    let mut missing = type_binders(pool, ty);
                    missing.retain(|name| evidence.bindings.get(*name).is_none());
                    let binding = if omitted
                        && !missing.is_empty()
                        && !matches!(evidence.slots[index], ArgumentSlot::DefaultProbed(..))
                    {
                        self.default_binding(header, index, span)?
                    } else {
                        None
                    };
                    let callback = matches!(
                        binding,
                        Some(DefaultBinding::Evidence(DefaultProvider::Callback(_)))
                    );
                    if !missing.is_empty()
                        && (param.binder != ParameterBinder::Runtime || callback || weak)
                    {
                        let request = if callback {
                            ForwardRequest::Callback
                        } else {
                            ForwardRequest::Formal
                        };
                        self.forward_evidence(call, &mut evidence, index, &missing, request)?;
                    }
                    if matches!(evidence.slots[index], ArgumentSlot::Converted { .. }) {
                        continue;
                    }
                    if let Some(binding) = binding
                        && !matches!(evidence.slots[index], ArgumentSlot::DefaultProbed(..))
                        && missing
                            .iter()
                            .any(|&name| evidence.bindings.get(name).is_none())
                    {
                        match binding {
                            DefaultBinding::Hook(name) => evidence.hook_type_slots.push(name),
                            DefaultBinding::Evidence(provider) => {
                                let slot = self.resolve_recipe(
                                    call,
                                    &mut evidence,
                                    index,
                                    |this, evidence| {
                                        if missing
                                            .iter()
                                            .all(|&n| evidence.bindings.get(n).is_some())
                                        {
                                            return Ok(ArgumentSlot::DefaultProbed(
                                                None,
                                                evidence.slots[index].suspension(),
                                            ));
                                        }
                                        this.infer_default_binding(call, index, provider, evidence)
                                    },
                                )?;
                                evidence.slots[index] = slot;
                            },
                        }
                    }
                }
                if matches!(evidence.slots[index], ArgumentSlot::Deferred(_)) {
                    if param.binder == ParameterBinder::Runtime {
                        continue;
                    }
                    if !self.observe_auto(call, &mut evidence, index)? {
                        let (_, actual) = call.supplied(pool, index);
                        evidence.slots[index] = ArgumentSlot::Checked(self.deferred_actual(
                            call,
                            param,
                            actual,
                            evidence.slots[index].checked(),
                            &mut evidence.bindings,
                            &mut evidence.journal,
                        )?);
                        self.check_restrictions(header, &evidence.bindings, span)?;
                    }
                }
            }
            if param.binder == ParameterBinder::Runtime
                && mapped[index].is_some()
                && projection_check(header, param) != ProjectionCheck::Now
            {
                // The inference pass has extracted type evidence, if any.
                // Neither the incoming hint nor its conversion is authoritative.
                continue;
            }
            self.resolve_recipe(call, &mut evidence, index, |this, evidence| {
                this.bind_formal(call, evidence, index)
            })?;
        }
        if let Some(pack) = header.variadic
            && let TypeView::PolymorphicVar(name) = pool.type_view(pack.ty)
            && evidence.fallback(name)
            && evidence.bindings.get(name).is_none()
        {
            self.forward_evidence(
                call,
                &mut evidence,
                params.len(),
                &[name],
                ForwardRequest::Formal,
            )?;
        }
        if !evidence.deferred.is_empty() {
            self.finish_deferred(call, &mut evidence)?;
        }
        // Bind a typed `$` pack before #modify, including an empty pack. Its
        // post-hook binding is also the expansion's value; don't overwrite
        // it with the original actuals on the concrete pass.
        let pack_name = parameters
            .variadic
            .and_then(ParameterHeader::constant_pack_binder);
        let binder = parameters
            .variadic
            .map_or(ParameterBinder::Runtime, |p| p.binder);
        let extra = if call.is_output(params.len())
            || (binder == ParameterBinder::Runtime
                && (has_modify || header.variadic.is_some_and(|p| p.stage.projects_slot)))
        {
            &[][..]
        } else {
            extra
        };
        let item = match sig.varargs.element() {
            Some(element) if pack_name.is_some() || !extra.is_empty() => Some(
                self.generic_hint(element, &evidence.bindings, span)?
                    .ok_or_else(|| invalid(span, "variadic element has an unbound type"))?,
            ),
            item => item,
        };
        let mut constant_items = if let Some(name) = pack_name {
            let Some(element) = item.filter(|&ty| ty != TypeId::ANY) else {
                return Err(invalid(
                    span,
                    "compile-time pack requires a typed Jai variadic parameter other than Any",
                ));
            };
            Some((name, element, Vec::with_capacity(extra.len())))
        } else {
            None
        };
        for (offset, &actual) in extra.iter().enumerate() {
            let checked = evidence
                .slots
                .get(params.len() + offset)
                .copied()
                .and_then(ArgumentSlot::checked);
            self.pack_argument(
                site,
                actual,
                binder,
                item,
                ArgumentPass::inference(binder, checked),
                constant_items.as_mut().map(|(_, _, items)| items),
            )?;
        }
        if let Some((name, element, items)) = constant_items
            && !evidence.bindings.bind(
                name,
                PolyArg::Const(self.pool().intern_constant_pack(element, items)),
            )
        {
            return Err(invalid(span, "conflicting compile-time arguments"));
        }
        if has_modify {
            // A result type can be produced solely by the hook. Do not
            // mistake a missing input (such as an extent) for a Type slot.
            let param_binders = header.parameter_binders(pool);
            for &ty in &sig.returns {
                if let TypeView::PolymorphicVar(name) = pool.type_view(ty)
                    && !param_binders.contains(&name)
                {
                    evidence.hook_type_slots.push(name);
                }
            }
        }
        let names = header.binders(pool);
        // Close incoming quotes once before #modify, never against its outputs.
        let quotes = self.project_default_quotes(
            decl,
            header,
            &names,
            &evidence.bindings,
            &mut evidence.quotes,
            span,
        )?;
        let formals = names
            .iter()
            .map(|&name| (name, evidence.bindings.get(name)));
        let auto = params
            .iter()
            .zip(&evidence.slots)
            .filter(|(p, _)| p.binder == ParameterBinder::AutoBake)
            .map(|(_, slot)| slot.auto_binding().expect("converted $$ argument"));
        let missing = |name| invalid(span, format!("missing binding for ${name}"));
        let args = if has_modify {
            let mut inputs = formals
                .map(|(name, binding)| {
                    if binding.is_none() && !evidence.hook_type_slots.contains(&name) {
                        Err(missing(name))
                    } else {
                        Ok(binding)
                    }
                })
                .chain(auto.map(|arg| Ok(Some(arg))))
                .collect::<Checked<SmallVec<[_; 4]>>>()?;
            quotes.update(&mut inputs);
            self.modified_procedure_arguments(decl, header, &names, &inputs, span)?
        } else {
            let mut concrete = formals
                .map(|(name, binding)| binding.ok_or_else(|| missing(name)))
                .chain(auto.map(Ok))
                .collect::<Checked<SmallVec<[_; 4]>>>()?;
            quotes.complete(&mut concrete);
            pool.intern_poly_args(&concrete)
        };
        let (key, completed) = self.procedure_instance(
            ProcInstanceKey {
                decl,
                args,
                signature: header.signature,
            },
            &evidence.bindings,
            span,
        )?;
        self.discard_evidence(mark);
        let captures = if has_modify {
            IncomingCaptures {
                slots: &evidence.slots,
                pack: pack_name.and(item),
            }
        } else {
            IncomingCaptures::default()
        };
        self.supplied_arrows.begin_rematch();
        let mut concrete = self.concrete_call(
            completed.signature,
            completed.call_parameters(),
            Some((key, completed)),
            captures,
            site,
            score.as_deref_mut(),
        )?;
        // A mixed expression still needs its runtime recipe. Keep the
        // nominal identities it established and any already folded sites.
        for (index, origin) in evidence.activated {
            if let ArgSource::Default(ParameterDefault::Value(site)) =
                &mut concrete.args[index].source
            {
                *site = self.fact(span, self.world.resume_default(*site, origin))?;
            }
        }
        // Rematching supplies the actual conversions, not the reason for
        // the expected type. A hook can replace the fallback only for a
        // runtime operand. Compare the actual destination in either case.
        if let Some(score) = score {
            for literal in evidence.late_literals {
                // A still-pending summary lost to concrete provider evidence.
                if evidence
                    .forward
                    .get(&literal.binder)
                    .is_some_and(|row| row.pending.is_some())
                {
                    continue;
                }
                let rank = &mut score.arguments[literal.source];
                if rank.class == MatchClass::ExactOrContextualFit
                    && ((!has_modify
                        && !params
                            .get(literal.slot)
                            .or(header.variadic.as_ref())
                            .is_some_and(|p| {
                                matches!(pool.type_view(p.ty), TypeView::TemplateMember { .. })
                            }))
                        || evidence.bindings.get(literal.binder)
                            == Some(PolyArg::Type(concrete.args[literal.slot].conversion.to)))
                {
                    rank.class = MatchClass::LiteralDefaulting;
                }
            }
        }
        Ok(concrete)
    }

    /// An actual forwarded from a hook still has its incoming value before any
    /// potentially mutating operation. Use this fact for specialization only:
    /// the emitted argument and final hook outputs keep their mutable VM slots.
    fn forwarded_modify_type(&self, expr: LocalExprId, call: TextRange) -> Option<TypeId> {
        if self.kind != BodyKind::Modify {
            return None;
        }
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.fragment.expr(expr)
        else {
            return None;
        };
        let (_, local, _) = self.local_access(symbol, 0)?;
        let PolyArg::Type(ty) = self
            .world
            .modify_input(self.procedure?.proc, local.parameter?.index())?
        else {
            return None;
        };
        // A call, address escape, store, loop, defer or injected statement may
        // change a binder. Do not use the entry value across such a boundary,
        // including a nested operation while evaluating this call's arguments.
        for id in self.fragment.expr_ids() {
            let at = self.fragment.expr_span(id);
            if at.start >= call.end {
                continue;
            }
            match self.fragment.expr(id) {
                ExprView::Ident { .. }
                | ExprView::TypeValue { .. }
                | ExprView::Literal { .. }
                | ExprView::Member { .. } => (),
                ExprView::Call { .. } if at == call => (),
                _ => return None,
            }
        }
        for id in self.fragment.stmt_ids() {
            if self.fragment.stmt_span(id).start >= call.end {
                continue;
            }
            match self.fragment.stmt(id) {
                StmtView::Block { .. }
                | StmtView::Empty
                | StmtView::Expr { .. }
                | StmtView::If(_)
                | StmtView::Return { .. } => (),
                StmtView::Decl { decl }
                    if self
                        .fragment
                        .declaration(decl)
                        .targets
                        .iter()
                        .all(|target| matches!(target, jai_ir::DeclTarget::Bind { .. })) => {},
                _ => return None,
            }
        }
        Some(ty)
    }

    /// Test only the evidence available so far. A partial bake leaves
    /// constraints on its unbound names for the eventual call.
    pub(in crate::body) fn check_restrictions(
        &mut self,
        header: &ProcedureHeader,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<()> {
        for &(name, restriction) in header.restrictions() {
            if let Some(PolyArg::Type(bound)) = bindings.get(name) {
                self.check_restriction(name, restriction, bound, span)?;
            }
        }
        Ok(())
    }

    fn type_set_members(
        &self,
        set: ConstId,
        span: TextRange,
    ) -> Checked<impl Iterator<Item = TypeId> + Clone> {
        let pool = self.pool();
        let ConstView::Aggregate(allowed) = pool.const_view(set) else {
            return Err(invalid(span, "invalid generic type set"));
        };
        Ok(allowed
            .elements
            .iter()
            .filter_map(move |&value| match pool.const_view(value) {
                ConstView::Type(ty) => Some(ty),
                _ => None,
            }))
    }

    /// Only a whole runtime argument can use the intersection of T's sets
    /// as context. The concrete call still checks and ranks the actual.
    fn type_set_hint(
        &self,
        restrictions: &[(SymId, TypeRestriction)],
        name: SymId,
        input: TypeSetInput,
        span: TextRange,
    ) -> Checked<Option<TypeId>> {
        let mut sets = restrictions
            .iter()
            .filter_map(|&(binder, restriction)| match restriction {
                TypeRestriction::Set(set) if binder == name => Some(set),
                _ => None,
            });
        let Some(first) = sets.next() else {
            return Ok(None);
        };
        // A single set needs no allocation. For repeated restrictions,
        // intersect the others once rather than scanning them per candidate.
        let mut allowed: Option<FxHashSet<TypeId>> = None;
        for set in sets {
            let members = self.type_set_members(set, span)?;
            allowed = Some(
                members
                    .filter(|ty| allowed.as_ref().is_none_or(|prior| prior.contains(ty)))
                    .collect(),
            );
        }
        let pool = self.pool();
        let mut candidate = None;
        let mut ambiguous = false;
        for ty in self.type_set_members(first, span)? {
            if allowed.as_ref().is_some_and(|set| !set.contains(&ty)) {
                continue;
            }
            match input {
                TypeSetInput::Numeric(actual) => {
                    if ty == actual {
                        return Ok(Some(actual));
                    }
                    // No constant: widening must accept the whole source domain.
                    if !conversion(pool, actual, ty, None, ConversionMode::Implicit)
                        .is_some_and(|plan| plan.kind == Conversion::Numeric)
                    {
                        continue;
                    }
                },
                TypeSetInput::EnumMember => {
                    if !matches!(pool.type_view(ty), TypeView::Nominal(id)
                        if pool.nominal(id).kind == jai_intern::NominalKind::Enum)
                    {
                        continue;
                    }
                },
            }
            // Even after two widening targets, an exact match can still win.
            ambiguous |= *candidate.get_or_insert(ty) != ty;
        }
        if ambiguous {
            let error = match input {
                TypeSetInput::Numeric(_) => "ambiguous widening to the formal's type set",
                TypeSetInput::EnumMember => "ambiguous enum context in the formal's type set",
            };
            return Err(invalid(span, error));
        }
        Ok(candidate)
    }

    pub(super) fn check_restriction(
        &mut self,
        name: SymId,
        restriction: TypeRestriction,
        bound: TypeId,
        span: TextRange,
    ) -> Checked<()> {
        match restriction {
            TypeRestriction::Interface(required) => self.check_interface(required, bound, span),
            TypeRestriction::Set(set) => {
                if !self.type_set_members(set, span)?.any(|ty| ty == bound) {
                    return Err(CheckError::Invalid(
                        span,
                        CheckReason::OutsideSet { name, bound, set },
                        None,
                    ));
                }
                Ok(())
            },
        }
    }

    /// Only concrete slots constrain a callback template. Unifying the
    /// resulting signature back into the formal fills holes on this side.
    pub(in crate::body) fn partial_proc_hint(
        &mut self,
        header: &ProcedureHeader,
        param: &ParameterHeader,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<Option<TypeId>> {
        let TypeView::Procedure(sig_id) = self.pool().type_view(param.ty) else {
            return Ok(None);
        };
        let mut sig = self.pool().proc_sig(sig_id).clone();
        for slot in sig.params.iter_mut().chain(&mut sig.returns) {
            let (names, projects_slot) =
                crate::rules::generics::formal_binders(self.pool(), *slot, |_| {});
            if projects_slot {
                continue;
            }
            if names.is_empty() || names.iter().any(|&name| bindings.get(name).is_none()) {
                continue;
            }
            match self.projection_fact(span, |world, reader| {
                specialize_type(world, *slot, bindings, reader)
            })? {
                Ok(ty) => *slot = ty,
                // A runtime slot such as [n+1] may only become valid after
                // the hook. Keep the remaining signature symbolic rather
                // than demanding later applications on this invalid row.
                Err(SpecializationError::Invalid(_))
                    if projection_check(header, param) == ProjectionCheck::AfterModify =>
                {
                    break;
                },
                Err(why) => return Err(CheckError::Invalid(span, why.into(), None)),
            }
        }
        crate::header::normalize_source_returns(&mut sig);
        let pool = self.pool();
        Ok(Some(pool.intern_type(TypeView::Procedure(
            pool.intern_proc_sig(&sig),
        ))))
    }
}

/// A leaf or a detached body cannot publish a binding into this call.
fn may_publish(fragment: &Fragment, id: LocalExprId) -> bool {
    !matches!(
        fragment.expr(id),
        ExprView::Literal { .. }
            | ExprView::Ident { .. }
            | ExprView::Procedure { .. }
            | ExprView::Lambda { .. }
            | ExprView::Quoted { .. }
            | ExprView::Member { base: None, .. }
            | ExprView::Skipped
    )
}

/// Only non-quotable outer shapes with an independently typed operand.
/// In particular a callback name can still need overload context.
pub(in crate::body) fn structural_operand(
    pool: &InternPool,
    ty: TypeId,
    fragment: &Fragment,
    id: LocalExprId,
) -> bool {
    matches!(
        pool.type_view(ty),
        TypeView::Pointer { .. }
            | TypeView::FixedArray { .. }
            | TypeView::PolyFixedArray { .. }
            | TypeView::Slice { .. }
            | TypeView::DynArray { .. }
            | TypeView::PolyApplication {
                kind: ApplicationKind::Structural | ApplicationKind::Bare,
                ..
            }
    ) && independent_operand(fragment, id)
        && !matches!(
            fragment.expr(id),
            ExprView::Literal { .. } | ExprView::Quoted { .. }
        )
}

fn independent_operand(fragment: &Fragment, id: LocalExprId) -> bool {
    !contextual_actual(fragment, id)
        && !matches!(
            fragment.expr(id),
            ExprView::Uninitialized
                | ExprView::Directive { .. }
                | ExprView::If(_)
                | ExprView::Block { .. }
                | ExprView::Aggregate { ty: None, .. }
        )
}

fn aggregate_destination(pool: &InternPool, ty: TypeId) -> bool {
    matches!(destination_leaf(pool, ty), TypeView::PolyApplication { .. })
}

fn destination_leaf(pool: &InternPool, mut ty: TypeId) -> TypeView {
    loop {
        ty = match pool.type_view(ty) {
            TypeView::Pointer { pointee: elem }
            | TypeView::Slice { elem }
            | TypeView::DynArray { elem }
            | TypeView::FixedArray { elem, .. }
            | TypeView::PolyFixedArray { elem, .. } => elem,
            leaf => return leaf,
        };
    }
}

fn contextual_actual(fragment: &Fragment, id: LocalExprId) -> bool {
    fragment.contextual_result(id).is_some()
        || matches!(
            fragment.expr(id),
            ExprView::Lambda { .. } | ExprView::Procedure { .. }
        )
}

/// Dependencies needed before trying to deduce from this whole pattern.
fn provider_inputs(
    pool: &InternPool,
    header: &ProcedureHeader,
    ty: TypeId,
    bindings: &PolyBindings,
) -> SmallVec<[SymId; 4]> {
    if matches!(
        pool.type_view(ty),
        TypeView::PolymorphicVar(_) | TypeView::TemplateBinder { .. }
    ) {
        return SmallVec::new();
    }
    let mut needs = type_binders(pool, ty);
    needs.retain(|name| bindings.get(*name).is_none());
    if !needs.is_empty() {
        let supplies = deducible_binders(pool, ty);
        needs.retain(|name| header.type_parameter(*name).is_some() || !supplies.contains(name));
    }
    needs
}
