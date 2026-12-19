//! Structural matching of generic signature types to checked concrete types.

use jai_core::SymId;
use jai_intern::{
    ApplicationKind, ConstView, ExtentId, ExtentStep, InternPool, PolyArg, PolyArgsId, PolyExtent,
    TemplateId, TypeId, TypeView,
};
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use super::conversions::{Projection, projection};
use crate::body::project_member_type;
use crate::{
    CheckWorld, DefId, FacetKey, Fact, Header, HeaderKey, ModifyKey, ModifyOutcome,
    ProjectionReader,
};

/// Type and value matches share one binder namespace. Unification never
/// changes an existing binding, including on failure.
#[derive(Default, Debug)]
pub struct PolyBindings(FxHashMap<SymId, PolyArg>);

impl PolyBindings {
    /// A removed operand can fix a retained `$` formal even after substitution
    /// erased its last occurrence in the callable types. Other deductions
    /// belong to the baked declaration's lexical scope, not the next instance.
    pub(crate) fn from_bake(prior: Option<&crate::BakeRequest>, binders: &[SymId]) -> Self {
        let mut bindings = Self::default();
        if let Some(prior) = prior {
            for &(name, arg) in &prior.names {
                if binders.contains(&name) {
                    bindings.bind(name, arg);
                }
            }
        }
        bindings
    }

    pub fn get(&self, name: SymId) -> Option<PolyArg> {
        self.0.get(&name).copied()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Commit only the unique successful match staged against this row.
    pub(crate) fn commit(&mut self, staged: Self) {
        self.0.extend(staged.0);
    }

    pub fn bind(&mut self, name: SymId, value: PolyArg) -> bool {
        *self.0.entry(name).or_insert(value) == value
    }

    /// Supply all still-unbound names together, in binder priority order.
    /// A later literal can require a wider domain within the chosen category;
    /// ordinary argument conversion checks every value against the result.
    pub(crate) fn bind_literal_defaults(
        &mut self,
        literals: impl Iterator<Item = (SymId, TypeId)>,
    ) {
        for (name, ty) in literals {
            if let PolyArg::Type(current) = self.0.entry(name).or_insert(PolyArg::Type(ty)) {
                *current = Self::literal_default(*current, ty);
            }
        }
    }

    /// Join a later literal into a fallback, even when a provider can
    /// still supply an authoritative type before the group is bound.
    pub(crate) fn literal_default(current: TypeId, next: TypeId) -> TypeId {
        match (current, next) {
            (TypeId::S64, TypeId::U64)
            | (TypeId::S64 | TypeId::U64, TypeId::S128 | TypeId::U128)
            | (TypeId::S128, TypeId::U128)
            | (TypeId::F32, TypeId::F64) => next,
            _ => current,
        }
    }
}

fn application(pool: &InternPool, view: TypeView) -> Option<(TemplateId, PolyArgsId)> {
    match view {
        TypeView::Nominal(nominal) => pool.nominal(nominal).template,
        TypeView::PolyApplication { def, args, .. } => Some((def, args)),
        _ => None,
    }
}

/// A bare pattern may contain either type binders or unfilled value binders.
/// Captured values and concrete Type arguments are constraints, not holes.
pub(crate) fn open_template_slot(pool: &InternPool, slot: PolyArg) -> bool {
    matches!(slot, PolyArg::Type(ty) if matches!(
        pool.type_view(ty),
        TypeView::PolymorphicVar(_) | TypeView::ValueParameter { captured: None, .. }
    ))
}

/// `$T/Box` binds T to the actual, but `T.Item` selects a member of
/// the matching Box. Only an explicit #as edge may separate those owners.
fn template_arguments(
    world: &dyn CheckWorld,
    pattern: TypeId,
    actual: TypeId,
) -> Fact<Option<PolyArgsId>> {
    Ok(match template_projection(world, pattern, actual)? {
        Projection::Unique((_, args), _) => Some(args),
        Projection::Missing | Projection::Ambiguous(_) => None,
    })
}

pub(crate) fn template_projection(
    world: &dyn CheckWorld,
    pattern: TypeId,
    actual: TypeId,
) -> Fact<Projection<(TypeId, PolyArgsId)>> {
    let pool = world.pool();
    let TypeView::PolyApplication { def, args, .. } = pool.type_view(pattern) else {
        unreachable!()
    };
    // A partial alias fixes some slots. Open slots put no further evidence
    // into the caller's binder namespace.
    let fixed = pool.poly_args(args);
    let matched = |ty| {
        let (owner, args) = application(pool, pool.type_view(ty))?;
        if owner != def {
            return None;
        }
        let row = pool.poly_args(args);
        let compatible = fixed.is_empty()
            || (fixed.len() == row.len()
                && fixed
                    .iter()
                    .zip(row)
                    .all(|(&slot, &arg)| slot == arg || open_template_slot(pool, slot)));
        compatible.then_some((ty, args))
    };
    if let Some(direct) = matched(actual) {
        return Ok(Projection::Unique(direct, SmallVec::new()));
    }
    projection(
        pool,
        actual,
        None,
        |id| world.aggregate_shape(id),
        |ty| Ok(matched(ty)),
    )
}

// Only structural applications carry a solving slot. Never invert an
// arbitrary member or look at declarations before the owner is bound.
fn projection_pattern(pool: &InternPool, projection: TypeId, index: u32) -> Option<TypeId> {
    let TypeView::MemberType { owner, .. } = pool.type_view(projection) else {
        return None;
    };
    let TypeView::PolyApplication {
        kind: ApplicationKind::Structural,
        args,
        ..
    } = pool.type_view(owner)
    else {
        return None;
    };
    let &PolyArg::Type(pattern) = pool.poly_args(args).get(index as usize)? else {
        return None;
    };
    (pattern != TypeId::TEMPLATE_DEFAULT).then_some(pattern)
}

/// A bare variable proposed by a projected slot needs the same delayed
/// literal fallback (including rank and out-of-s64 magnitudes) as `$A`.
pub(crate) fn literal_binder(pool: &InternPool, ty: TypeId) -> Option<SymId> {
    let candidate = match pool.type_view(ty) {
        TypeView::TemplateMember { projection, index } => {
            projection_pattern(pool, projection, index)?
        },
        _ => ty,
    };
    if let TypeView::PolymorphicVar(name) = pool.type_view(candidate) {
        Some(name)
    } else {
        None
    }
}

/// Only structural evidence is available before a procedure hook.
/// Without a hook, defer just those projections needing an instance to
/// interpret a proposed slot. A complete bake checks all constraints.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProjectionCheck {
    Now,
    BeforeSignature,
    AfterModify,
}

/// Check compatibility before choosing the shortest path. A repeated or
/// previously bound variable is not an unrestricted wildcard. BeforeSignature
/// only screens for a possible path: neither its bindings nor its ambiguity
/// are final until qualified constraints have been checked.
pub(crate) fn stage_projected_type(
    world: &dyn CheckWorld,
    pattern: TypeId,
    source: TypeId,
    bindings: &PolyBindings,
    reader: &mut ProjectionReader<'_>,
    projections: ProjectionCheck,
) -> Fact<Projection<PolyBindings>> {
    let pool = world.pool();
    let TypeView::PolyApplication { def, .. } = pool.type_view(pattern) else {
        unreachable!()
    };
    projection(
        pool,
        source,
        None,
        |id| world.aggregate_shape(id),
        |ty| {
            if !matches!(application(pool, pool.type_view(ty)), Some((owner, _)) if owner == def) {
                return Ok(None);
            }
            let mut staged = PolyBindings::default();
            // A rejected #as path does not disqualify another embedding.
            let outcome = stage_unification(
                world,
                pattern,
                ty,
                bindings,
                &mut staged,
                reader,
                projections,
            )?;
            Ok((outcome == Unification::Complete).then_some(staged))
        },
    )
}

/// Match an actual representation against a formal pattern. An application
/// matches the exact template identity of a concrete nominal, not its name or
/// layout. A named value slot binds only a constant; an implicit bare slot
/// can still match either kind. A failed match leaves `bindings` unchanged.
pub fn unify_poly_type(
    world: &dyn CheckWorld,
    formal: TypeId,
    actual: TypeId,
    bindings: &mut PolyBindings,
    reader: &mut ProjectionReader<'_>,
) -> Fact<bool> {
    unify_argument(
        world,
        formal,
        actual,
        bindings,
        reader,
        ProjectionCheck::Now,
    )
    .map(|outcome| outcome == Unification::Complete)
}

pub(crate) fn unify_argument(
    world: &dyn CheckWorld,
    formal: TypeId,
    actual: TypeId,
    bindings: &mut PolyBindings,
    reader: &mut ProjectionReader<'_>,
    projections: ProjectionCheck,
) -> Fact<Unification> {
    let mut staged = PolyBindings::default();
    let outcome = stage_unification(
        world,
        formal,
        actual,
        bindings,
        &mut staged,
        reader,
        projections,
    )?;
    if outcome == Unification::Complete {
        bindings.commit(staged);
    }
    Ok(outcome)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unification {
    Complete,
    MissingOwner(SymId),
    Rejected(ModifyKey),
    Incompatible,
}

type Pairs = SmallVec<[(PolyArg, PolyArg); 8]>;

pub(crate) fn stage_unification(
    world: &dyn CheckWorld,
    formal: TypeId,
    actual: TypeId,
    bindings: &PolyBindings,
    staged: &mut PolyBindings,
    reader: &mut ProjectionReader<'_>,
    projections: ProjectionCheck,
) -> Fact<Unification> {
    let mut pending = Pairs::new();
    // Normalize outer conversions once. Callback components and nested
    // types (including pack elements) must then match exactly, or an
    // impossible #as path could make a valid projection ambiguous.
    let pool = world.pool();
    let deferred = |view| {
        projections == ProjectionCheck::AfterModify
            && matches!(view, TypeView::PolyApplication {
                kind: ApplicationKind::Computed,
                ..
            })
    };
    let pair = match (pool.type_view(formal), pool.type_view(actual)) {
        // A computed argument or receiver cannot deduce a binder. Its final
        // conversion (including #as) must wait for the procedure hook.
        (view, _) if deferred(view) => return Ok(Unification::Complete),
        (TypeView::Pointer { pointee: a }, TypeView::Pointer { pointee: b }) => {
            match (pool.type_view(a), pool.type_view(b)) {
                (view, _) if deferred(view) => return Ok(Unification::Complete),
                // Only a resizable array has a header a slice pointer can alias.
                (TypeView::Slice { elem: a }, TypeView::DynArray { elem: b }) => (a, b),
                _ => (a, b),
            }
        },
        (
            TypeView::Slice { elem: a },
            TypeView::DynArray { elem: b } | TypeView::FixedArray { elem: b, .. },
        ) => (a, b),
        _ => (formal, actual),
    };
    pending.push((PolyArg::Type(pair.0), PolyArg::Type(pair.1)));
    match_pairs(world, &mut pending, bindings, staged, reader, projections)
}

/// A missing result is not a deduction site. A single symbolic slot may
/// disappear if independent evidence proves it is `void`. Do not construct
/// an application or run its hook just to test an arity mismatch.
pub(crate) fn omitted_result(
    pool: &InternPool,
    formal: &[TypeId],
    actual: &[TypeId],
) -> Option<TypeId> {
    let ([slot], []) = (formal, actual) else {
        return None;
    };
    let mut root = *slot;
    while let TypeView::MemberType { owner, .. } = pool.type_view(root) {
        root = owner;
    }
    match pool.type_view(root) {
        TypeView::PolymorphicVar(_) => Some(*slot),
        TypeView::TemplateBinder { .. } if root != *slot => Some(*slot),
        _ => None,
    }
}

/// Match the concrete part of a callback as one pattern. An earlier slot
/// can refer to an owner deduced by a later one, even inside another type.
/// The caller checks the remaining slots before publishing a specialization.
pub(crate) fn match_callback(
    world: &dyn CheckWorld,
    pairs: impl DoubleEndedIterator<Item = (TypeId, TypeId)>,
    staged: &mut PolyBindings,
    reader: &mut ProjectionReader<'_>,
    projections: ProjectionCheck,
) -> Fact<Unification> {
    let mut pending = Pairs::new();
    for (formal, actual) in pairs.rev() {
        if type_binders(world.pool(), actual).is_empty() {
            pending.push((PolyArg::Type(formal), PolyArg::Type(actual)));
        }
    }
    match_pairs(
        world,
        &mut pending,
        &PolyBindings::default(),
        staged,
        reader,
        projections,
    )
}

fn match_pairs(
    world: &dyn CheckWorld,
    pending: &mut Pairs,
    bindings: &PolyBindings,
    staged: &mut PolyBindings,
    reader: &mut ProjectionReader<'_>,
    check: ProjectionCheck,
) -> Fact<Unification> {
    let pool = world.pool();
    let mut projections = SmallVec::<[_; 2]>::new();
    let mut lengths = SmallVec::<[_; 2]>::new();
    let mut hints = Pairs::new();
    loop {
        // Ordinary evidence, including later callback slots, wins over
        // proposals. Never turn a projected value back into a binder.
        if pending.is_empty() {
            // Decide all peers against the same snapshot. Conflicting
            // proposals must fail rather than privileging the last slot.
            for (pattern, actual) in hints.drain(..) {
                let PolyArg::Type(ty) = pattern else {
                    unreachable!()
                };
                if deducible_binders(pool, ty)
                    .iter()
                    .any(|&name| bindings.get(name).is_none() && staged.get(name).is_none())
                {
                    pending.push((pattern, actual));
                }
            }
        }
        let Some((formal, actual)) = pending.pop() else {
            break;
        };
        let PolyArg::Type(formal_ty) = formal else {
            if formal != actual {
                return Ok(Unification::Incompatible);
            }
            continue;
        };
        // An omitted argument supplies no evidence. Check it against the
        // actual after the rest of the application has been deduced.
        if formal_ty == TypeId::TEMPLATE_DEFAULT {
            continue;
        }
        let formal_view = pool.type_view(formal_ty);
        if let TypeView::TypePack(id) = formal_view {
            let types = pool.type_pack(id);
            let pair = |a, b| (PolyArg::Type(a), PolyArg::Type(b));
            match actual {
                PolyArg::Const(value) => {
                    let ConstView::Aggregate(pack) = pool.const_view(value) else {
                        return Ok(Unification::Incompatible);
                    };
                    if pack.elements.len() != types.len()
                        || !matches!(pool.type_view(pack.ty), TypeView::FixedArray { elem: TypeId::TYPE, len } if len == types.len() as u64)
                    {
                        return Ok(Unification::Incompatible);
                    }
                    for (&formal, &item) in types.iter().zip(&pack.elements).rev() {
                        let ConstView::Type(ty) = pool.const_view(item) else {
                            return Ok(Unification::Incompatible);
                        };
                        pending.push(pair(formal, ty));
                    }
                },
                PolyArg::Type(actual) => {
                    let TypeView::TypePack(id) = pool.type_view(actual) else {
                        return Ok(Unification::Incompatible);
                    };
                    let other = pool.type_pack(id);
                    if types.len() != other.len() {
                        return Ok(Unification::Incompatible);
                    }
                    pending.extend(types.iter().zip(other).rev().map(|(&a, &b)| pair(a, b)));
                },
            }
            continue;
        }
        if let TypeView::ValueParameter {
            captured: Some(value),
            ..
        } = formal_view
        {
            if actual != PolyArg::Const(value) {
                return Ok(Unification::Incompatible);
            }
            continue;
        }
        if let TypeView::PolymorphicVar(name)
        | TypeView::ValueParameter { name, .. }
        | TypeView::TemplateBinder { name, .. } = formal_view
        {
            if matches!(formal_view, TypeView::ValueParameter { .. })
                && !matches!(actual, PolyArg::Const(_))
            {
                return Ok(Unification::Incompatible);
            }
            if let TypeView::TemplateBinder { pattern, .. } = formal_view
                && !matches!(actual, PolyArg::Type(ty) if template_arguments(world, pattern, ty)?.is_some())
            {
                return Ok(Unification::Incompatible);
            }
            if let Some(old) = bindings.get(name) {
                if old != actual {
                    return Ok(Unification::Incompatible);
                }
            } else if !staged.bind(name, actual) {
                return Ok(Unification::Incompatible);
            }
            continue;
        }
        let PolyArg::Type(actual_ty) = actual else {
            return Ok(Unification::Incompatible);
        };
        if formal_ty == actual_ty {
            continue;
        }
        let actual_view = pool.type_view(actual_ty);
        let pair = |a, b| (PolyArg::Type(a), PolyArg::Type(b));
        match (formal_view, actual_view) {
            (TypeView::TemplateMember { projection, index }, _) => {
                if let Some(pattern) = projection_pattern(pool, projection, index) {
                    hints.push(pair(pattern, actual_ty));
                }
                // A proposed slot cannot activate an instance during
                // inference. Final comparison uses the selected signature.
                if check == ProjectionCheck::Now {
                    projections.push((formal_ty, actual_ty));
                }
            },
            (TypeView::MemberType { .. }, _)
            | (
                TypeView::PolyApplication {
                    kind: ApplicationKind::Computed,
                    ..
                },
                _,
            ) if check != ProjectionCheck::AfterModify => {
                // A projection checks a deduction, never supplies one. Its
                // owner can be bound anywhere else in the same pattern.
                projections.push((formal_ty, actual_ty));
            },
            (TypeView::MemberType { .. }, _) => {},
            (TypeView::Pointer { pointee: a }, TypeView::Pointer { pointee: b })
            | (TypeView::Slice { elem: a }, TypeView::Slice { elem: b })
            | (TypeView::DynArray { elem: a }, TypeView::DynArray { elem: b }) => {
                pending.push(pair(a, b))
            },
            (
                TypeView::FixedArray { elem: a, len: m },
                TypeView::FixedArray { elem: b, len: n },
            ) if m == n => pending.push(pair(a, b)),
            (
                TypeView::PolyFixedArray {
                    elem: a,
                    len: PolyExtent::Computed(len),
                },
                TypeView::FixedArray { elem: b, len: n },
            ) => {
                // The element can still introduce a binder. Do not solve
                // arithmetic backwards or specialize the element twice.
                pending.push(pair(a, b));
                if check != ProjectionCheck::AfterModify {
                    lengths.push((len, n));
                }
            },
            (
                TypeView::PolyFixedArray {
                    elem: a,
                    len: PolyExtent::Binder(name),
                },
                TypeView::FixedArray { elem: b, len: n },
            ) => {
                let Ok(len_i64) = i64::try_from(n) else {
                    return Ok(Unification::Incompatible);
                };
                let len_arg =
                    PolyArg::Const(pool.intern_const(jai_intern::ConstView::I64(len_i64)));
                if let Some(old) = bindings.get(name) {
                    if old != len_arg {
                        return Ok(Unification::Incompatible);
                    }
                } else if !staged.bind(name, len_arg) {
                    return Ok(Unification::Incompatible);
                }
                pending.push(pair(a, b));
            },
            (TypeView::Procedure(a), TypeView::Procedure(b)) => {
                let a = pool.proc_sig(a);
                let b = pool.proc_sig(b);
                if a.flags != b.flags
                    || a.required_results != b.required_results
                    || a.params.len() != b.params.len()
                {
                    return Ok(Unification::Incompatible);
                }
                if a.returns.len() != b.returns.len() {
                    let Some(slot) = omitted_result(pool, &a.returns, &b.returns) else {
                        return Ok(Unification::Incompatible);
                    };
                    // Check after all pairs, even for incoming hook arguments.
                    // An absent slot cannot justify trying a hook to make it fit.
                    projections.push((slot, TypeId::VOID));
                }
                match (a.varargs.element(), b.varargs.element()) {
                    (Some(a_elem), Some(b_elem))
                        if a.varargs.index(a.params.len()) == b.varargs.index(b.params.len()) =>
                    {
                        pending.push(pair(a_elem, b_elem))
                    },
                    _ if a.varargs == b.varargs => {},
                    _ => return Ok(Unification::Incompatible),
                }
                pending.extend(
                    a.params
                        .iter()
                        .zip(&b.params)
                        .chain(a.returns.iter().zip(&b.returns))
                        .rev()
                        .map(|(&a, &b)| pair(a, b)),
                );
            },
            (
                TypeView::PolyApplication {
                    kind: ApplicationKind::Partial,
                    ..
                },
                _,
            )
            | (
                _,
                TypeView::PolyApplication {
                    kind: ApplicationKind::Partial,
                    ..
                },
            ) => return Ok(Unification::Incompatible),
            (TypeView::PolyApplication { kind, def, args }, actual) => {
                let Some((actual_def, actual_args)) = application(pool, actual) else {
                    return Ok(Unification::Incompatible);
                };
                let formal = pool.poly_args(args);
                let actual = pool.poly_args(actual_args);
                if def != actual_def || formal.len() != actual.len() {
                    return Ok(Unification::Incompatible);
                }
                // Before #modify a nested computed application still fixes
                // its template, but the hook can rewrite its arguments.
                if kind != ApplicationKind::Computed {
                    if check != ProjectionCheck::AfterModify
                        && formal.contains(&PolyArg::Type(TypeId::TEMPLATE_DEFAULT))
                    {
                        projections.push((formal_ty, actual_ty));
                    }
                    pending.extend(formal.iter().copied().zip(actual.iter().copied()));
                }
            },
            _ => return Ok(Unification::Incompatible),
        }
    }
    let binding = |name| bindings.get(name).or_else(|| staged.get(name));
    let mut result = Unification::Complete;
    for (len, actual) in lengths {
        if let Some((name, _)) =
            extent_parameters(pool, len).find(|&(name, _)| binding(name).is_none())
        {
            if result == Unification::Complete {
                result = Unification::MissingOwner(name);
            }
        } else if evaluate_extent(pool, pool.extent(len), binding) != Ok(actual) {
            return Ok(Unification::Incompatible);
        }
    }
    for (projection, actual) in projections {
        // Missing owners can be supplied by another expected callback slot.
        // Still check every ready constraint before requesting more context.
        let (names, projects_slot) = formal_binders(pool, projection, |_| {});
        if check == ProjectionCheck::BeforeSignature && projects_slot {
            continue;
        }
        if let Some(name) = names.into_iter().find(|&n| binding(n).is_none()) {
            if result == Unification::Complete {
                result = Unification::MissingOwner(name);
            }
            continue;
        }
        let selected = match substitute::<false>(world, reader, projection, binding)? {
            Ok(ty) => Some(ty),
            Err(SpecializationError::Rejected(key)) => return Ok(Unification::Rejected(key)),
            Err(_) => None,
        };
        if selected != Some(actual) {
            return Ok(Unification::Incompatible);
        }
    }
    Ok(result)
}

/// Traverse binder occurrences in authored type order. De-duplication keeps
/// the first occurrence; callers use this same order for specialization keys.
pub fn type_binders(pool: &InternPool, ty: TypeId) -> SmallVec<[SymId; 4]> {
    formal_binders(pool, ty, |_| {}).0
}

/// The argument's declared type is attached to the occurrence, not inferred
/// later from constant bits (which cannot distinguish e.g. two typed nulls).
pub(crate) fn visit_binders(
    pool: &InternPool,
    ty: TypeId,
    visit: impl FnMut(SymId, Option<TypeId>),
) {
    walk_binders::<true>(pool, ty, visit, |_| {});
}

/// The subset that structural matching can establish. Exclude observers
/// before de-duplication: both `A.Item` and `A` can occur in one signature.
pub(crate) fn visit_deducible_binders(
    pool: &InternPool,
    ty: TypeId,
    visit: impl FnMut(SymId, Option<TypeId>),
) {
    walk_binders::<false>(pool, ty, visit, |_| {});
}

pub(crate) fn deducible_binders(pool: &InternPool, ty: TypeId) -> SmallVec<[SymId; 4]> {
    let mut names = SmallVec::new();
    visit_deducible_binders(pool, ty, |name, _| names.push(name));
    names
}

/// While staging a signature, distinguish a computed length's inputs
/// from the names introduced by the surrounding pattern.
pub(crate) fn formal_binders(
    pool: &InternPool,
    ty: TypeId,
    extent: impl FnMut(SymId),
) -> (SmallVec<[SymId; 4]>, bool) {
    let mut names = SmallVec::new();
    let projects_slot = walk_binders::<true>(pool, ty, |name, _| names.push(name), extent);
    (names, projects_slot)
}

fn walk_binders<const DEPENDENCIES: bool>(
    pool: &InternPool,
    ty: TypeId,
    mut visit: impl FnMut(SymId, Option<TypeId>),
    mut extent: impl FnMut(SymId),
) -> bool {
    if ty.is_primitive() {
        return false;
    }
    if let TypeView::PolymorphicVar(name) | TypeView::TemplateBinder { name, .. } =
        pool.type_view(ty)
    {
        visit(name, None);
        return false;
    }
    let mut work = SmallVec::<[TypeId; 8]>::new();
    work.push(ty);
    let mut projects_slot = false;
    let mut types = FxHashSet::default();
    let mut seen = FxHashSet::default();
    while let Some(ty) = work.pop() {
        if ty.is_primitive() || !types.insert(ty) {
            continue;
        }
        match pool.type_view(ty) {
            TypeView::TemplateMember { projection, index } => {
                projects_slot = true;
                if DEPENDENCIES {
                    work.push(projection);
                } else if let Some(pattern) = projection_pattern(pool, projection, index) {
                    work.push(pattern);
                }
            },
            TypeView::MemberType { owner, .. } if DEPENDENCIES => work.push(owner),
            TypeView::PolymorphicVar(name) | TypeView::TemplateBinder { name, .. } => {
                if seen.insert(name) {
                    visit(name, None);
                }
            },
            TypeView::ValueParameter {
                name,
                declared,
                expected,
                captured,
            } => {
                if captured.is_none() && seen.insert(name) {
                    visit(name, Some(declared));
                }
                // Both sides are dependencies for substitution. Matching the
                // constant itself never supplies evidence about those types.
                if DEPENDENCIES {
                    work.push(expected);
                    work.push(declared);
                }
            },
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Computed(len),
            } => {
                if DEPENDENCIES {
                    for (name, ty) in extent_parameters(pool, len) {
                        extent(name);
                        if seen.insert(name) {
                            visit(name, Some(ty));
                        }
                    }
                }
                work.push(elem);
            },
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Binder(len),
            } => {
                if seen.insert(len) {
                    visit(len, Some(TypeId::S64));
                }
                work.push(elem);
            },
            TypeView::Pointer { pointee: elem }
            | TypeView::FixedArray { elem, .. }
            | TypeView::Slice { elem }
            | TypeView::DynArray { elem } => work.push(elem),
            TypeView::Procedure(sig) => {
                let sig = pool.proc_sig(sig);
                work.extend(sig.returns.iter().rev().copied());
                work.extend(sig.varargs.element());
                work.extend(sig.params.iter().rev().copied());
            },
            TypeView::TypePack(id) => work.extend(pool.type_pack(id).iter().rev().copied()),
            TypeView::PolyApplication { kind, args, .. }
                if kind != ApplicationKind::Partial
                    && (DEPENDENCIES || kind != ApplicationKind::Computed) =>
            {
                work.extend(
                    pool.poly_args(args)
                        .iter()
                        .rev()
                        .filter_map(|arg| match *arg {
                            PolyArg::Type(ty) => Some(ty),
                            _ => None,
                        }),
                )
            },
            _ => {},
        }
    }
    projects_slot
}

/// A hook returning false rules out this particular candidate. Keep the
/// decision key so the caller can render its reason only if selection fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SpecializationError {
    Rejected(ModifyKey),
    Unbound,
    Invalid(String),
}

fn extent_parameters(
    pool: &InternPool,
    len: ExtentId,
) -> impl Iterator<Item = (SymId, TypeId)> + '_ {
    pool.extent(len).iter().filter_map(|&step| match step {
        ExtentStep::Parameter(name, ty) => Some((name, ty)),
        _ => None,
    })
}

/// Type and range are properties of the formal, not of the storage used
/// to intern a small constant (which can be shared by u8 and s64).
fn extent_constant(
    pool: &InternPool,
    id: jai_intern::ConstId,
    ty: TypeId,
) -> Result<jai_intern::ConstId, SpecializationError> {
    let repr = pool
        .type_view(ty)
        .int_repr()
        .expect("integer extent parameter");
    if !pool.const_view(id).fits_integer(repr) {
        return Err(SpecializationError::Invalid(
            "array extent argument does not fit its declared type".into(),
        ));
    }
    Ok(id)
}

fn evaluate_extent(
    pool: &InternPool,
    steps: &[ExtentStep],
    binding: impl Fn(SymId) -> Option<PolyArg>,
) -> Result<u64, SpecializationError> {
    use SpecializationError::{Invalid, Unbound};

    use super::const_eval;
    // A speculative match needs only the length, not permanent interned
    // constants for every intermediate value (including losing trials).
    let mut stack = SmallVec::<[jai_intern::ConstView<'_>; 4]>::new();
    let fault = |e| Invalid(format!("array extent: {e}"));
    for &step in steps {
        let value = match step {
            ExtentStep::Constant(id) => pool.const_view(id),
            ExtentStep::Parameter(name, ty) => {
                let Some(PolyArg::Const(id)) = binding(name) else {
                    return Err(Unbound);
                };
                pool.const_view(extent_constant(pool, id, ty)?)
            },
            ExtentStep::Negate(ty) => {
                let word = stack
                    .pop()
                    .expect("unary operand")
                    .integer_word()
                    .expect("integer extent");
                const_eval::negate_integer(word, pool.type_view(ty).int_repr()).map_err(fault)?
            },
            ExtentStep::Binary(op, repr) => {
                let b = stack
                    .pop()
                    .expect("right operand")
                    .integer_word()
                    .expect("integer extent");
                let a = stack
                    .pop()
                    .expect("left operand")
                    .integer_word()
                    .expect("integer extent");
                const_eval::fixed_integer_binary(op, a.1, b, repr).map_err(fault)?
            },
        };
        stack.push(value);
    }
    const_eval::as_integer(stack.pop().expect("extent result"))
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| Invalid("array extent must be a nonnegative integer fitting u64".into()))
}

fn specialize_extent<const SYMBOLIC: bool>(
    pool: &InternPool,
    elem: TypeId,
    len: ExtentId,
    binding: &impl Fn(SymId) -> Option<PolyArg>,
) -> Result<TypeView, SpecializationError> {
    use SpecializationError::Unbound;
    let mut steps = pool.extent(len);
    let mut mapped = SmallVec::<[_; 8]>::new();
    if SYMBOLIC {
        // A partial bake removes individual dependencies, not operations.
        let mut open = false;
        for &step in steps {
            let ExtentStep::Parameter(name, ty) = step else {
                mapped.push(step);
                continue;
            };
            let id = match binding(name) {
                Some(PolyArg::Const(id)) => id,
                Some(PolyArg::Type(alias)) => match pool.type_view(alias) {
                    TypeView::PolymorphicVar(name)
                    | TypeView::ValueParameter {
                        name,
                        captured: None,
                        ..
                    } => {
                        open = true;
                        mapped.push(ExtentStep::Parameter(name, ty));
                        continue;
                    },
                    TypeView::ValueParameter {
                        captured: Some(id), ..
                    } => id,
                    _ => return Err(Unbound),
                },
                None => return Err(Unbound),
            };
            mapped.push(ExtentStep::Constant(extent_constant(pool, id, ty)?));
        }
        if open {
            return Ok(TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Computed(pool.intern_extent(&mapped)),
            });
        }
        steps = &mapped;
    }
    Ok(TypeView::FixedArray {
        elem,
        len: evaluate_extent(pool, steps, binding)?,
    })
}

pub(crate) fn symbolic_type_pack(pool: &InternPool, elements: &[TypeId]) -> PolyArg {
    PolyArg::Type(pool.intern_type(TypeView::TypePack(pool.intern_type_pack(elements))))
}

pub(crate) fn concrete_type_pack(
    pool: &InternPool,
    elements: impl Iterator<Item = TypeId>,
) -> PolyArg {
    let items = elements
        .map(|ty| pool.intern_const(ConstView::Type(ty)))
        .collect();
    PolyArg::Const(pool.intern_constant_pack(TypeId::TYPE, items))
}

pub(crate) fn modify_arguments(
    world: &dyn CheckWorld,
    reader: &mut ProjectionReader<'_>,
    decl: DefId,
    inputs: &[Option<PolyArg>],
) -> Fact<Result<PolyArgsId, SpecializationError>> {
    let key = ModifyKey {
        decl,
        inputs: world.pool().intern_modify_inputs(inputs),
    };
    let decision = world.modify(key);
    // Validate before requesting admission, not on every read of a shared
    // decision. An invalid trial must not publish a hook dependency.
    if matches!(decision, Err(crate::WaitTarget::ModifyHook(_)))
        && let Some(reason) = modify_storage_error(world, reader, inputs)?
    {
        return Ok(Err(SpecializationError::Invalid(format!(
            "#modify requires a stored argument: {reason}"
        ))));
    }
    reader.reads.record(FacetKey::ModifyHook(key));
    Ok(match decision? {
        ModifyOutcome::Accepted(args) => Ok(args),
        ModifyOutcome::Rejected => Err(SpecializationError::Rejected(key)),
    })
}

fn modify_storage_error(
    world: &dyn CheckWorld,
    reader: &ProjectionReader<'_>,
    inputs: &[Option<PolyArg>],
) -> Fact<Option<&'static str>> {
    // Even an unused binder enters the VM as a mutable slot and returns
    // after defers. Reject an unstorable input in this trial, not as a
    // failed hook body shared by every caller waiting on its decision.
    let pool = world.pool();
    let observer = reader.type_query.then_some(reader.consumer);
    for input in inputs {
        let Some(PolyArg::Const(value)) = input else {
            continue;
        };
        let values = match pool.const_view(*value) {
            ConstView::Aggregate(pack)
                if let TypeView::FixedArray { elem, .. } = pool.type_view(pack.ty)
                    && matches!(pool.type_view(elem), TypeView::Procedure(_)) =>
            {
                &pack.elements[..]
            },
            ConstView::Proc(_) | ConstView::RetainedProc { .. } => std::slice::from_ref(value),
            _ => continue,
        };
        for &value in values {
            let (ConstView::Proc(proc) | ConstView::RetainedProc { proc, .. }) =
                pool.const_view(value)
            else {
                continue;
            };
            let Some((_, key)) = world.procedure_target(proc, observer) else {
                // Anonymous procedures cannot carry direct-only directives.
                continue;
            };
            let Header::Procedure(header) = world.header(key)? else {
                continue;
            };
            if let Some(reason) =
                super::procedure_address_error(world, header.callable_signature(), Some(proc))?
            {
                return Ok(Some(reason));
            }
        }
    }
    Ok(None)
}

/// Read a checked default at its declaration. Bind the inferred types from
/// the converted operand, never from the (possibly widthless) constant bits.
pub(crate) fn aggregate_default(
    world: &dyn CheckWorld,
    reader: &mut ProjectionReader<'_>,
    header: &crate::AggregateHeader,
    index: usize,
    prefix: PolyArgsId,
    bindings: &mut PolyBindings,
) -> Fact<Result<PolyArg, SpecializationError>> {
    let pool = world.pool();
    let def = DefId::from_u32(pool.template(header.template_id().unwrap()).def);
    // Each authored slot consumes a distinct token in a source with 32-bit byte offsets.
    let param = u32::try_from(index).expect("authored parameter index");
    let key = crate::TemplateDefaultKey::new(def, prefix, param);
    let Some((ty, value)) = world.template_default(key)? else {
        return Ok(Err(SpecializationError::Invalid(
            "template default is not constant".into(),
        )));
    };
    let expected = header.parameters()[index].ty;
    if expected == TypeId::TYPE
        && let ConstView::Type(bound) = pool.const_view(value)
    {
        return Ok(Ok(PolyArg::Type(bound)));
    }
    if !header.introduced_by(pool, index).1.is_empty()
        && !unify_poly_type(world, expected, ty, bindings, reader)?
    {
        return Ok(Err(SpecializationError::Invalid(
            "incompatible template default type".into(),
        )));
    }
    Ok(Ok(PolyArg::Const(value)))
}

fn complete_template_defaults(
    world: &dyn CheckWorld,
    reader: &mut ProjectionReader<'_>,
    def: DefId,
    row: &mut [PolyArg],
) -> Fact<Result<(), SpecializationError>> {
    let pool = world.pool();
    let Header::Aggregate(header) = world.header(HeaderKey::Decl(def))? else {
        unreachable!("template application requires an aggregate header")
    };
    let count = header.parameters().len();
    let mut bindings = PolyBindings::default();
    for (index, param) in header.parameters().iter().enumerate() {
        let (start, introduced) = header.introduced_by(pool, index);
        if row[index] == PolyArg::Type(TypeId::TEMPLATE_DEFAULT) {
            let mut prefix = SmallVec::<[PolyArg; 4]>::from_slice(&row[..index]);
            prefix.extend_from_slice(&row[count..start]);
            row[index] = match aggregate_default(
                world,
                reader,
                header,
                index,
                pool.intern_poly_args(&prefix),
                &mut bindings,
            )? {
                Ok(arg) => arg,
                Err(error) => return Ok(Err(error)),
            };
            for (offset, binder) in introduced.iter().enumerate() {
                let Some(arg) = bindings.get(binder.name) else {
                    return Ok(Err(SpecializationError::Unbound));
                };
                row[start + offset] = arg;
            }
        } else {
            for (offset, binder) in introduced.iter().enumerate() {
                bindings.bind(binder.name, row[start + offset]);
            }
        }
        bindings.bind(param.name, row[index]);
    }
    Ok(Ok(()))
}

/// Only a fresh application runs the hook. An already matched pattern
/// supplies the same final row, without another transformation.
pub(crate) fn apply_aggregate(
    world: &dyn CheckWorld,
    reader: &mut ProjectionReader<'_>,
    def: DefId,
    run_hook: bool,
    args: &[PolyArg],
) -> Fact<Result<TypeId, SpecializationError>> {
    let args = if run_hook {
        let inputs: SmallVec<[_; 4]> = args.iter().copied().map(Some).collect();
        match modify_arguments(world, reader, def, &inputs)? {
            Ok(post) => post,
            Err(error) => return Ok(Err(error)),
        }
    } else {
        world.pool().intern_poly_args(args)
    };
    Ok(world
        .specialized_struct(def, args)?
        .map(|nominal| world.pool().nominal(nominal).ty)
        .ok_or_else(|| {
            SpecializationError::Invalid("aggregate specialization has no nominal identity".into())
        }))
}

/// A required specialization needs the reason a bound type could not be
/// materialized. Keep an aggregate hook's rejection local to the candidate.
pub fn specialize_type(
    world: &dyn CheckWorld,
    root: TypeId,
    bindings: &PolyBindings,
    reader: &mut ProjectionReader<'_>,
) -> Fact<Result<TypeId, SpecializationError>> {
    substitute::<false>(world, reader, root, |name| bindings.get(name))
}

/// Translate the binder namespace without admitting concrete aggregate
/// instances. A concrete subtype constraint can still demand a shape.
pub fn remap_poly_pattern(
    world: &dyn CheckWorld,
    ty: TypeId,
    bindings: &PolyBindings,
    reader: &mut ProjectionReader<'_>,
) -> Fact<Option<TypeId>> {
    Ok(substitute::<true>(world, reader, ty, |name| bindings.get(name))?.ok())
}

fn substitute<const SYMBOLIC: bool>(
    world: &dyn CheckWorld,
    reader: &mut ProjectionReader<'_>,
    root: TypeId,
    binding: impl Fn(SymId) -> Option<PolyArg>,
) -> Fact<Result<TypeId, SpecializationError>> {
    use SpecializationError::{Invalid, Unbound};
    let pool = world.pool();
    enum Work {
        Enter(TypeId),
        Finish(TypeId),
    }
    let mut pending = SmallVec::<[Work; 12]>::new();
    pending.push(Work::Enter(root));
    let mut ready = FxHashMap::<TypeId, TypeId>::default();
    let mut arguments = FxHashMap::default();
    while let Some(work) = pending.pop() {
        let ty = match work {
            Work::Enter(ty) | Work::Finish(ty) => ty,
        };
        if ready.contains_key(&ty) {
            continue;
        }
        let ty_view = pool.type_view(ty);
        if matches!(work, Work::Enter(_)) {
            match ty_view {
                TypeView::PolymorphicVar(name) | TypeView::TemplateBinder { name, .. } => {
                    let Some(PolyArg::Type(mut bound)) = binding(name) else {
                        return Ok(Err(Unbound));
                    };
                    if let TypeView::TemplateBinder { pattern, .. } = ty_view {
                        if SYMBOLIC && let TypeView::PolymorphicVar(name) = pool.type_view(bound) {
                            bound = pool.intern_type(TypeView::TemplateBinder { name, pattern });
                        } else {
                            let Projection::Unique(matched, _) =
                                template_projection(world, pattern, bound)?
                            else {
                                return Ok(Err(Unbound));
                            };
                            arguments.insert(ty, matched);
                        }
                    }
                    ready.insert(ty, bound);
                },
                // Only a whole path is a type. Its prefixes may name modules;
                // never publish them into the TypeId substitution cache.
                TypeView::MemberType { mut owner, .. } => {
                    while let TypeView::MemberType { owner: base, .. } = pool.type_view(owner) {
                        owner = base;
                    }
                    pending.push(Work::Finish(ty));
                    pending.push(Work::Enter(owner));
                },
                TypeView::TemplateMember {
                    projection: elem, ..
                }
                | TypeView::Pointer { pointee: elem }
                | TypeView::Slice { elem }
                | TypeView::DynArray { elem }
                | TypeView::FixedArray { elem, .. }
                | TypeView::PolyFixedArray { elem, .. } => {
                    pending.push(Work::Finish(ty));
                    pending.push(Work::Enter(elem));
                },
                TypeView::Procedure(sig) => {
                    let sig = pool.proc_sig(sig);
                    pending.push(Work::Finish(ty));
                    pending.extend(
                        sig.params
                            .iter()
                            .chain(&sig.returns)
                            .copied()
                            .chain(sig.varargs.element())
                            .map(Work::Enter),
                    );
                },
                TypeView::PolyApplication {
                    kind: ApplicationKind::Partial,
                    ..
                } => {
                    ready.insert(ty, ty);
                },
                TypeView::PolyApplication { args, .. } => {
                    pending.push(Work::Finish(ty));
                    for arg in pool.poly_args(args) {
                        if let PolyArg::Type(ty) = *arg {
                            match pool.type_view(ty) {
                                TypeView::PolymorphicVar(_) => {},
                                TypeView::TypePack(id) => pending.extend(
                                    pool.type_pack(id).iter().rev().copied().map(Work::Enter),
                                ),
                                TypeView::ValueParameter {
                                    declared, expected, ..
                                } => {
                                    pending.push(Work::Enter(declared));
                                    pending.push(Work::Enter(expected));
                                },
                                _ => pending.push(Work::Enter(ty)),
                            }
                        }
                    }
                },
                _ => {
                    ready.insert(ty, ty);
                },
            }
            continue;
        }
        let substitute = |id| ready[&id];
        let view = match ty_view {
            TypeView::MemberType { .. } => {
                let mut path = SmallVec::<[_; 4]>::new();
                let mut owner = ty;
                while let TypeView::MemberType {
                    owner: base,
                    name,
                    allow_field,
                } = pool.type_view(owner)
                {
                    path.push((name, allow_field));
                    owner = base;
                }
                let bound = substitute(owner);
                let path = path.into_iter().rev();
                let selected = if SYMBOLIC
                    && matches!(
                        pool.type_view(bound),
                        TypeView::PolyApplication { .. }
                            | TypeView::TemplateBinder { .. }
                            | TypeView::TemplateMember { .. }
                            | TypeView::MemberType { .. }
                            | TypeView::PolymorphicVar(_)
                    ) {
                    path.fold(bound, |owner, (name, allow_field)| {
                        pool.intern_type(TypeView::MemberType {
                            owner,
                            name,
                            allow_field,
                        })
                    })
                } else {
                    // Restricted binders retain the actual type, but member
                    // lookup starts at the instance selected through #as.
                    let receiver = arguments.get(&owner).map_or(bound, |&(matched, _)| matched);
                    match project_member_type(world, reader, receiver, path)? {
                        Ok(selected) => selected,
                        Err(error) => return Ok(Err(error)),
                    }
                };
                ready.insert(ty, selected);
                continue;
            },
            TypeView::TemplateMember { projection, index } => {
                let projection = substitute(projection);
                if SYMBOLIC && matches!(pool.type_view(projection), TypeView::MemberType { .. }) {
                    TypeView::TemplateMember { projection, index }
                } else {
                    ready.insert(ty, projection);
                    continue;
                }
            },
            TypeView::Pointer { pointee } => TypeView::Pointer {
                pointee: substitute(pointee),
            },
            TypeView::Slice { elem } => TypeView::Slice {
                elem: substitute(elem),
            },
            TypeView::DynArray { elem } => TypeView::DynArray {
                elem: substitute(elem),
            },
            TypeView::FixedArray { elem, len } => TypeView::FixedArray {
                elem: substitute(elem),
                len,
            },
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Computed(len),
            } => match specialize_extent::<SYMBOLIC>(pool, substitute(elem), len, &binding) {
                Ok(array) => array,
                Err(error) => return Ok(Err(error)),
            },
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Binder(name),
            } => match binding(name) {
                Some(PolyArg::Const(value)) => {
                    let Some(len) = crate::rules::const_eval::as_integer(pool.const_view(value))
                        .and_then(|n| u64::try_from(n).ok())
                    else {
                        return Ok(Err(Invalid(format!(
                            "array extent ${name} must be a nonnegative integer"
                        ))));
                    };
                    TypeView::FixedArray {
                        elem: substitute(elem),
                        len,
                    }
                },
                Some(PolyArg::Type(ty)) if SYMBOLIC => {
                    let len = match pool.type_view(ty) {
                        TypeView::PolymorphicVar(name) | TypeView::ValueParameter { name, .. } => {
                            name
                        },
                        _ => return Ok(Err(Unbound)),
                    };
                    TypeView::PolyFixedArray {
                        elem: substitute(elem),
                        len: PolyExtent::Binder(len),
                    }
                },
                _ => return Ok(Err(Unbound)),
            },
            TypeView::Procedure(sig) => {
                use jai_intern::Varargs;
                let mut sig = pool.proc_sig(sig).clone();
                for ty in sig.params.iter_mut().chain(&mut sig.returns) {
                    *ty = substitute(*ty);
                }
                sig.varargs = match sig.varargs {
                    Varargs::Typed(elem) => Varargs::Typed(substitute(elem)),
                    Varargs::TypedAt { element, index } => Varargs::TypedAt {
                        element: substitute(element),
                        index,
                    },
                    other => other,
                };
                crate::header::normalize_source_returns(&mut sig);
                TypeView::Procedure(pool.intern_proc_sig(&sig))
            },
            TypeView::PolyApplication { kind, def, args } => {
                let mut concrete = SmallVec::<[PolyArg; 4]>::new();
                for &arg in pool.poly_args(args) {
                    concrete.push(match arg {
                        PolyArg::Type(ty) => match pool.type_view(ty) {
                            TypeView::TypePack(id) => {
                                let elements = pool.type_pack(id).iter().copied().map(substitute);
                                // Remapping preserves even binder-free nested applications;
                                // only concrete specialization admits nominal instances.
                                if SYMBOLIC {
                                    let row: SmallVec<[_; 4]> = elements.collect();
                                    symbolic_type_pack(pool, &row)
                                } else {
                                    concrete_type_pack(pool, elements)
                                }
                            },
                            TypeView::ValueParameter { name, declared, expected, captured } => {
                                let declared = substitute(declared);
                                let expected = substitute(expected);
                                match captured.map(PolyArg::Const).or_else(|| binding(name)) {
                                    Some(PolyArg::Const(value)) if SYMBOLIC && declared != expected => {
                                        PolyArg::Type(pool.intern_type(TypeView::ValueParameter {
                                            name, declared, expected, captured: Some(value),
                                        }))
                                    },
                                    Some(bound @ PolyArg::Const(_)) => {
                                        if declared != expected {
                                            return Ok(Err(Invalid(format!(
                                                "template argument ${name} has type `{}`, expected `{}`",
                                                pool.display_type(declared), pool.display_type(expected)
                                            ))));
                                        }
                                        bound
                                    },
                                    Some(PolyArg::Type(ty)) if SYMBOLIC => {
                                        let name = match pool.type_view(ty) {
                                            TypeView::PolymorphicVar(name)
                                            | TypeView::ValueParameter { name, .. } => name,
                                            _ => return Ok(Err(Unbound)),
                                        };
                                        PolyArg::Type(pool.intern_type(TypeView::ValueParameter { name, declared, expected, captured }))
                                    },
                                    _ => return Ok(Err(Unbound)),
                                }
                            },
                            TypeView::PolymorphicVar(name) => {
                                let Some(bound) = binding(name) else {
                                    return Ok(Err(Unbound));
                                };
                                bound
                            },
                            _ => PolyArg::Type(substitute(ty)),
                        },
                        PolyArg::Const(_) => arg,
                    });
                }
                if SYMBOLIC {
                    TypeView::PolyApplication {
                        kind,
                        def,
                        args: pool.intern_poly_args(&concrete),
                    }
                } else {
                    let def = DefId::from_u32(pool.template(def).def);
                    if concrete.contains(&PolyArg::Type(TypeId::TEMPLATE_DEFAULT))
                        && let Err(error) =
                            complete_template_defaults(world, reader, def, &mut concrete)?
                    {
                        return Ok(Err(error));
                    }
                    match apply_aggregate(
                        world,
                        reader,
                        def,
                        kind == ApplicationKind::Computed,
                        &concrete,
                    )? {
                        Ok(applied) => {
                            ready.insert(ty, applied);
                            continue;
                        },
                        Err(error) => return Ok(Err(error)),
                    }
                }
            },
            _ => unreachable!("only dependent types have a finish frame"),
        };
        ready.insert(ty, pool.intern_type(view));
    }
    Ok(Ok(ready[&root]))
}
