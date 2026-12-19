//! Conversion legality and the per-operand ranking facts retained for overloads.

use std::num::NonZeroU32;
use std::sync::Arc;

use jai_base::scalar::IntRepr;
use jai_intern::{ConstView, InternPool, NominalId, ProcFlags, ProcSig, TypeId, TypeView, Varargs};
use smallvec::SmallVec;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConversionMode {
    Implicit,
    Argument(jai_base::ArgumentConversionPolicy),
    Explicit,
    AutoCast,
    /// A cast,trunc or cast,no_check of an untyped integer. Apply the
    /// destination's integer representation, not a contextual fit test.
    UncheckedIntegerCast,
}

impl ConversionMode {
    pub(crate) fn is_explicit(self) -> bool {
        matches!(
            self,
            Self::Explicit | Self::AutoCast | Self::UncheckedIntegerCast
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Conversion {
    Identity,
    Numeric,
    /// Authored numeric cast subject to the selected runtime bounds policy.
    NumericChecked,
    NumericUnchecked,
    ToBool,
    BoolToNumeric,
    BoolToPointer,
    /// Requires a storage owner at the selected expression site.
    StringToCString,
    ByteLiteral(u8),
    Bitcast,
    Pointer,
    PointeeValue {
        /// One-based written argument ordinal, if selected by an authored call.
        argument: Option<NonZeroU32>,
    },
    IntToPointer,
    Slice,
    /// A slice or byte pointer borrowing storage selected at the literal site.
    StaticLiteral(jai_intern::ConstId),
    BoxAny,
    EnumRepr,
    VariantRepr,
    UsingAs {
        // Share the immutable path across plan clones without charging every
        // argument for its inline storage. The ordinal belongs to each call.
        path: Arc<SmallVec<[u32; 2]>>,
        /// As for `PointeeValue`; only a pointer-to-value projection loads the argument.
        argument: Option<NonZeroU32>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum MatchClass {
    ExactOrContextualFit,
    /// A numeric fallback is less specific than a contextual fit, but
    /// still keeps the literal's category instead of converting or boxing.
    LiteralDefaulting,
    ImplicitConversion,
    CrossCategoryOrNominalConversion,
    AnyLiteralCapture,
    ExplicitOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloatLiteralFit {
    Single32,
    Rounded32,
    Wide64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericFit {
    None,
    IntegerLiteral(IntRepr),
    FloatLiteral(FloatLiteralFit),
    ContextualFloat64Arithmetic,
    Widening(IntRepr, IntRepr),
}

impl NumericFit {
    pub(super) fn is_widening(self) -> bool {
        matches!(self, Self::Widening(..))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConversionRank {
    pub class: MatchClass,
    pub cost: u16,
    pub fit: NumericFit,
}

impl ConversionRank {
    const BYTE: Self = Self::new(MatchClass::CrossCategoryOrNominalConversion, 1);

    /// Rank if a missing constant establishes a conversion. A successful
    /// whole-domain conversion (identity, widening) always takes precedence.
    pub(crate) fn value_fit(from: TypeId, to: TypeId) -> Option<Self> {
        if from.is_integer() && to.is_integer() || from == TypeId::F64 && to == TypeId::F32 {
            Some(ConversionPlan::numeric_fit(to).rank)
        } else if from == TypeId::STRING && to == TypeId::U8 {
            Some(Self::BYTE)
        } else {
            None
        }
    }

    pub const fn new(class: MatchClass, cost: u16) -> Self {
        Self {
            class,
            cost,
            fit: NumericFit::None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConversionPlan {
    pub to: TypeId,
    pub kind: Conversion,
    pub rank: ConversionRank,
}

impl ConversionPlan {
    pub(crate) const fn box_any() -> Self {
        Self {
            to: TypeId::ANY,
            kind: Conversion::BoxAny,
            rank: ConversionRank::new(MatchClass::ImplicitConversion, 8),
        }
    }

    /// A typed number fits by value, not by its whole source domain.
    pub(crate) const fn numeric_fit(to: TypeId) -> Self {
        Self {
            to,
            kind: Conversion::Numeric,
            rank: ConversionRank::new(MatchClass::ImplicitConversion, 1),
        }
    }

    pub const fn identity(to: TypeId) -> Self {
        Self {
            to,
            kind: Conversion::Identity,
            rank: ConversionRank::new(MatchClass::ExactOrContextualFit, 0),
        }
    }
}

pub(crate) fn string_byte(value: ConstView<'_>) -> Option<u8> {
    let bytes = match value {
        ConstView::String(symbol) => symbol.as_str().as_bytes(),
        ConstView::Bytes(bytes) => bytes,
        _ => return None,
    };
    let &[byte] = bytes else { return None };
    Some(byte)
}

/// A literal and a typed constant can share the same interned bytes.
#[derive(Clone, Copy)]
pub struct ConversionConstant<'a> {
    pub value: ConstView<'a>,
    pub string_literal: bool,
}

pub(crate) fn borrows_as_slice(source: TypeView, target: TypeView) -> bool {
    matches!((source, target),
        (TypeView::FixedArray { elem: a, .. } | TypeView::DynArray { elem: a },
         TypeView::Slice { elem: b }) if a == b)
}

pub(crate) fn erases_data_pointer(pool: &InternPool, from: TypeId, to: TypeId) -> bool {
    to == TypeId::PTR_VOID && matches!(pool.type_view(from), TypeView::Pointer { .. })
}

/// A pointer can supply a record value, not an arbitrary scalar or enum.
/// The same restriction applies when the record is embedded via `#as`.
pub(crate) fn pointee_value_target(pool: &InternPool, id: NominalId, mode: ConversionMode) -> bool {
    !matches!(
        mode,
        ConversionMode::Argument(jai_base::ArgumentConversionPolicy::Disabled)
    ) && pool.nominal(id).kind != jai_intern::NominalKind::Enum
}

/// A callback cast can hide a pointee type, not adapt a call. In particular
/// the hidden context, argument slots and result convention must not change.
fn erases_callback_parameters(pool: &InternPool, from: &ProcSig, to: &ProcSig) -> bool {
    from.flags == to.flags
        && !from.flags.intersects(
            ProcFlags::C_CALL | ProcFlags::COMPILER | ProcFlags::EXPAND | ProcFlags::INTRINSIC,
        )
        && from.varargs == Varargs::None
        && to.varargs == Varargs::None
        && from.returns == to.returns
        && from.params.len() == to.params.len()
        && from
            .params
            .iter()
            .zip(&to.params)
            .all(|(&a, &b)| a == b || erases_data_pointer(pool, a, b))
}

/// The ordinary conversion table never looks up an aggregate or evaluates a
/// value. Use `enum_conversion`/`subtype_conversion` for checked nominal facts.
pub fn conversion(
    pool: &InternPool,
    from: TypeId,
    to: TypeId,
    constant: Option<ConversionConstant<'_>>,
    mode: ConversionMode,
) -> Option<ConversionPlan> {
    use Conversion as C;
    use MatchClass as R;
    use TypeView as T;
    let explicit = mode.is_explicit();
    let source = pool.type_view(from);
    let target = pool.type_view(to);
    let plain = |kind, class, cost| ConversionPlan {
        to,
        kind,
        rank: ConversionRank::new(class, cost),
    };
    if from == to || from == TypeId::ERROR || to == TypeId::ERROR {
        return Some(ConversionPlan::identity(to));
    }
    if let T::Variant {
        underlying, flags, ..
    } = source
        && (explicit || flags.contains(jai_intern::VariantFlags::ISA))
    {
        let mut repr = underlying;
        let mut distance = 1_u16;
        loop {
            if repr == to {
                return Some(plain(
                    C::VariantRepr,
                    R::CrossCategoryOrNominalConversion,
                    distance,
                ));
            }
            let T::Variant {
                underlying, flags, ..
            } = pool.type_view(repr)
            else {
                break;
            };
            if !explicit && !flags.contains(jai_intern::VariantFlags::ISA) {
                break;
            }
            repr = underlying;
            distance = distance.saturating_add(1);
        }
        // Only a pure isa path can end at a primitive integer here. Ask for
        // a whole-range widening, not a fit of this particular constant.
        if !explicit && repr.is_integer() && to.is_integer() {
            let mut plan = conversion(pool, repr, to, None, mode)?;
            plan.rank.class = R::CrossCategoryOrNominalConversion;
            plan.rank.cost = distance.saturating_add(1);
            return Some(plan);
        }
        if explicit && let Some(mut plan) = conversion(pool, repr, to, constant, mode) {
            plan.to = to;
            return Some(plan);
        }
    }
    if let T::Variant { underlying, .. } = target {
        // Only untyped null constructs a pointer variant implicitly. A typed
        // pointer constant remains nominally incompatible even if it is null.
        if matches!(source, T::Null)
            && matches!(
                pool.type_view(pool.representation(underlying)),
                T::Pointer { .. }
            )
        {
            return Some(plain(C::Pointer, R::CrossCategoryOrNominalConversion, 1));
        }
        let numeric_literal = matches!(source, T::UntypedInt | T::UntypedFloat);
        let string_literal =
            matches!(source, T::String) && constant.is_some_and(|c| c.string_literal);
        if explicit || numeric_literal || string_literal {
            let mut repr = underlying;
            loop {
                if from == repr {
                    return Some(plain(
                        C::VariantRepr,
                        R::CrossCategoryOrNominalConversion,
                        1,
                    ));
                }
                let T::Variant { underlying, .. } = pool.type_view(repr) else {
                    break;
                };
                repr = underlying;
            }
            // Quoted bytes can construct a string variant, not chain through
            // the separate byte or C-string conversions to other variants.
            if (explicit || numeric_literal)
                && let Some(mut plan) = conversion(pool, from, repr, constant, mode)
            {
                plan.to = to;
                plan.rank.class = R::CrossCategoryOrNominalConversion;
                return Some(plan);
            }
        }
    }
    let value = constant.map(|c| c.value);
    Some(match (source, target) {
        (T::Void, _) | (_, T::Void) => return None,
        (
            T::String,
            T::Int {
                bits: 8,
                signed: false,
            },
        ) => {
            let byte = string_byte(value?)?;
            ConversionPlan {
                to,
                kind: C::ByteLiteral(byte),
                rank: ConversionRank::BYTE,
            }
        },
        (T::UntypedInt, T::Int { .. }) if mode == ConversionMode::UncheckedIntegerCast => {
            plain(C::NumericUnchecked, R::ExplicitOnly, 0)
        },
        (T::UntypedInt, T::Int { .. }) => {
            let integer = target.int_repr()?;
            if !value?.fits_integer(integer) {
                return None;
            }
            let mut plan = plain(C::Numeric, R::ExactOrContextualFit, 0);
            plan.rank.fit = NumericFit::IntegerLiteral(integer);
            plan
        },
        (T::UntypedFloat | T::UntypedInt, T::Float { bits }) => {
            let integer = source == T::UntypedInt;
            if bits == 32 && (!integer || !explicit) && value.is_some_and(ConstView::overflows_f32)
            {
                return None;
            }
            let class = if integer {
                R::CrossCategoryOrNominalConversion
            } else {
                R::ExactOrContextualFit
            };
            let mut plan = plain(C::Numeric, class, u16::from(integer));
            // Compare the two direct roundings. A single-width context is
            // still viable even if a wider overload would preserve more.
            plan.rank.fit = NumericFit::FloatLiteral(if bits == 64 {
                FloatLiteralFit::Wide64
            } else if let Some(v) = value
                && let (Some(single), Some(double)) = (v.numeric_f32(), v.numeric_f64())
                && double.is_finite()
                && f64::from(single).to_bits() != double.to_bits()
            {
                FloatLiteralFit::Rounded32
            } else {
                FloatLiteralFit::Single32
            });
            plan
        },
        (T::Int { .. }, T::Int { .. }) => {
            let src = source.int_repr()?;
            let dst = target.int_repr()?;
            if !src.widens_to(dst) {
                if value.is_some_and(|v| v.fits_integer(dst)) {
                    ConversionPlan::numeric_fit(to)
                } else if explicit {
                    plain(C::Numeric, R::ExplicitOnly, 0)
                } else {
                    return None;
                }
            } else {
                let mut plan = plain(C::Numeric, R::ImplicitConversion, 1);
                plan.rank.fit = NumericFit::Widening(src, dst);
                plan
            }
        },
        (T::Float { bits: a }, T::Float { bits: b }) if a < b => {
            plain(C::Numeric, R::ImplicitConversion, 1)
        },
        (T::Float { bits: 64 }, T::Float { bits: 32 })
            if value
                .and_then(ConstView::as_f64)
                .is_some_and(|f| !f.is_nan() && f64::from(f as f32).to_bits() == f.to_bits()) =>
        {
            ConversionPlan::numeric_fit(to)
        },
        (T::Float { .. } | T::Int { .. }, T::Float { .. } | T::Int { .. }) if explicit => {
            plain(C::Numeric, R::ExplicitOnly, 0)
        },
        (T::UntypedFloat, T::Int { .. }) if explicit => plain(C::Numeric, R::ExplicitOnly, 0),
        (T::Bool, T::Int { .. } | T::Float { .. }) if explicit => {
            plain(C::BoolToNumeric, R::ExplicitOnly, 0)
        },
        (T::Bool, T::Pointer { .. }) if explicit => plain(C::BoolToPointer, R::ExplicitOnly, 0),
        (T::Null, T::Pointer { .. } | T::Procedure(_) | T::Code) => {
            plain(C::Pointer, R::ImplicitConversion, 1)
        },
        (T::Pointer { pointee }, T::Nominal(id))
            if pointee == to && pointee_value_target(pool, id, mode) =>
        {
            plain(
                C::PointeeValue { argument: None },
                R::CrossCategoryOrNominalConversion,
                1,
            )
        },
        // The view aliases the owner's count and data, not a temporary.
        // Borrowers may shorten it but must preserve the allocation base:
        // capacity and allocator lie outside the view. Fixed arrays have no header.
        (T::Pointer { pointee: a }, T::Pointer { pointee: b })
            if matches!((pool.type_view(a), pool.type_view(b)),
                (T::DynArray { elem: x }, T::Slice { elem: y }) if x == y) =>
        {
            plain(C::Pointer, R::ImplicitConversion, 1)
        },
        (T::Pointer { .. }, T::Pointer { .. })
            if from == TypeId::PTR_VOID || to == TypeId::PTR_VOID =>
        {
            plain(C::Pointer, R::ImplicitConversion, 1)
        },
        // A C dispatcher may be declared opaque or variadic. Retype its
        // address, not its declaration: calls use the destination prototype.
        (T::Procedure(a), T::Procedure(b))
            if explicit
                && pool.proc_sig(a).flags == ProcFlags::C_CALL
                && pool.proc_sig(b).flags == ProcFlags::C_CALL =>
        {
            plain(C::Bitcast, R::ExplicitOnly, 0)
        },
        (T::Procedure(a), T::Procedure(b))
            if explicit && erases_callback_parameters(pool, pool.proc_sig(a), pool.proc_sig(b)) =>
        {
            plain(C::Bitcast, R::ExplicitOnly, 0)
        },
        (
            T::Procedure(_),
            T::Pointer {
                pointee: TypeId::VOID,
            },
        ) if explicit => plain(C::Bitcast, R::ExplicitOnly, 0),
        // Restoring an erased callback is an address reinterpretation, not
        // a load through the pointer or a grant to invoke ordinary storage.
        (T::Pointer { .. }, T::Procedure(sig))
            if explicit && pool.proc_sig(sig).flags.contains(ProcFlags::C_CALL) =>
        {
            plain(C::Bitcast, R::ExplicitOnly, 0)
        },
        (_, T::Procedure(sig))
            if explicit
                && (from == TypeId::PTR_VOID
                    || (from == TypeId::U64 && pool.target().pointer_size == 8))
                && pool.proc_sig(sig).flags == ProcFlags::NO_CONTEXT
                && pool.proc_sig(sig).varargs == Varargs::None =>
        {
            plain(C::Bitcast, R::ExplicitOnly, 0)
        },
        (T::Type, T::Pointer { .. }) if explicit => plain(C::Pointer, R::ExplicitOnly, 0),
        (T::Pointer { .. }, T::Pointer { .. }) if explicit => plain(C::Pointer, R::ExplicitOnly, 0),
        (T::Pointer { .. }, T::Int { .. }) if explicit => plain(C::Pointer, R::ExplicitOnly, 0),
        (T::Int { .. } | T::UntypedInt, T::Pointer { .. }) if explicit => {
            plain(C::IntToPointer, R::ExplicitOnly, 0)
        },
        (
            T::String,
            T::Pointer {
                pointee: TypeId::U8 | TypeId::S8,
            },
        ) if matches!(value, Some(ConstView::Bytes(_) | ConstView::String(_))) => {
            plain(C::StringToCString, R::ImplicitConversion, 1)
        },
        (T::String, T::Slice { elem: TypeId::U8 }) | (T::Slice { elem: TypeId::U8 }, T::String)
            if explicit =>
        {
            // Both are borrowed views of the same counted bytes.
            plain(C::Bitcast, R::ExplicitOnly, 0)
        },
        _ if borrows_as_slice(source, target) => {
            plain(C::Slice, R::CrossCategoryOrNominalConversion, 1)
        },
        (T::UntypedInt, T::Any) => plain(C::BoxAny, R::AnyLiteralCapture, 0),
        (_, T::Any) => ConversionPlan::box_any(),
        _ => return None,
    })
}

pub fn enum_conversion(
    pool: &InternPool,
    from: TypeId,
    to: TypeId,
    representation: TypeId,
    enum_ty: TypeId,
    flags: bool,
    mode: ConversionMode,
) -> Option<ConversionPlan> {
    if from == enum_ty
        && mode.is_explicit()
        && to != representation
        && matches!(pool.type_view(to), TypeView::Int { .. })
    {
        return Some(ConversionPlan {
            to,
            // Both execution engines know the backing integer. Preserve the
            // authored cast policy for narrowing and signedness changes.
            kind: Conversion::Numeric,
            rank: ConversionRank::new(MatchClass::ExplicitOnly, 0),
        });
    }
    if to == enum_ty
        && mode.is_explicit()
        && from != representation
        && match pool.type_view(from) {
            TypeView::Int { .. } => true,
            TypeView::Nominal(id) => pool.nominal(id).kind == jai_intern::NominalKind::Enum,
            _ => false,
        }
    {
        // An enum source contributes its backing integer. The numeric cast
        // policy checks changes in width or signedness, unlike EnumRepr.
        return Some(ConversionPlan {
            to,
            kind: Conversion::Numeric,
            rank: ConversionRank::new(MatchClass::ExplicitOnly, 0),
        });
    }
    let extracting = from == enum_ty && to == representation;
    let constructing = from == representation && to == enum_ty;
    if !(extracting || constructing) || !(mode.is_explicit() || flags && extracting) {
        return None;
    }
    Some(ConversionPlan {
        to,
        kind: Conversion::EnumRepr,
        rank: ConversionRank::new(MatchClass::CrossCategoryOrNominalConversion, 1),
    })
}

/// A by-value record pattern may start with an implicit variant conversion.
/// Keep its cost for ranking, but only #as fields need a storage projection.
/// Never apply this to a pointee, an embedded field or a binder's identity.
pub(crate) fn record_source(pool: &InternPool, from: TypeId) -> (TypeId, u16) {
    let mut ty = from;
    let mut cost = 0_u16;
    loop {
        match pool.type_view(ty) {
            TypeView::Variant {
                underlying, flags, ..
            } if flags.contains(jai_intern::VariantFlags::ISA) => {
                ty = underlying;
                cost = cost.saturating_add(1);
            },
            TypeView::Nominal(_) => return (ty, cost),
            _ => return (from, 0),
        }
    }
}

pub(crate) enum Projection<T> {
    Missing,
    Ambiguous([SmallVec<[u32; 2]>; 2]),
    Unique(T, SmallVec<[u32; 2]>),
}

/// Search explicit #as edges in breadth-first order. A pointer conversion
/// may also end at an already pointer-typed `using` field. Deduction and
/// conversion must prefer the same shortest path, including in diamonds.
pub(crate) fn projection<'a, T, E>(
    pool: &InternPool,
    from: TypeId,
    pointer_target: Option<TypeId>,
    mut shape: impl FnMut(NominalId) -> Result<&'a crate::AggregateShape, E>,
    mut matched: impl FnMut(TypeId) -> Result<Option<T>, E>,
) -> Result<Projection<T>, E> {
    let TypeView::Nominal(root) = pool.type_view(from) else {
        return Ok(Projection::Missing);
    };
    // Retain a parent link rather than copying the whole path on each edge.
    // An equally short second route to any ancestor makes the result ambiguous.
    #[derive(Clone, Copy)]
    struct Step {
        id: NominalId,
        parent: usize,
        field: u32,
        alternate: Option<(usize, u32)>,
    }
    fn path(steps: &[Step], mut parent: usize, field: u32) -> SmallVec<[u32; 2]> {
        let mut path = smallvec::smallvec![field];
        while parent != 0 {
            path.push(steps[parent].field);
            parent = steps[parent].parent;
        }
        path.reverse();
        path
    }
    let mut steps: SmallVec<[Step; 4]> = smallvec::smallvec![Step {
        id: root,
        parent: 0,
        field: 0,
        alternate: None
    }];
    let mut seen = rustc_hash::FxHashMap::default();
    let mut start = 0;
    while start < steps.len() {
        let end = steps.len();
        let mut selected = None;
        for parent in start..end {
            let step = steps[parent];
            for (index, field) in shape(step.id)?.fields.iter().enumerate() {
                if !(field.as_conversion || (field.using && Some(field.ty) == pointer_target)) {
                    continue;
                }
                if let Some(value) = matched(field.ty)? {
                    if let Some((_, other, field)) = selected {
                        return Ok(Projection::Ambiguous([
                            path(&steps, other, field),
                            path(&steps, parent, index as u32),
                        ]));
                    }
                    selected = Some((value, parent, index as u32));
                } else if selected.is_none()
                    && let TypeView::Nominal(id) = pool.type_view(field.ty)
                    && id != root
                {
                    let child = *seen.entry(id).or_insert(steps.len());
                    if child == steps.len() {
                        steps.push(Step {
                            id,
                            parent,
                            field: index as u32,
                            alternate: None,
                        });
                    } else if child >= end {
                        steps[child].alternate = Some((parent, index as u32));
                    }
                }
            }
        }
        if let Some((value, mut parent, index)) = selected {
            let mut selected = smallvec::smallvec![index];
            while parent != 0 {
                // A diamond may have joined several steps before the match.
                if let Some((other, field)) = steps[parent].alternate {
                    let mut second = path(&steps, other, field);
                    second.extend(selected.iter().rev().copied());
                    let mut first = path(&steps, steps[parent].parent, steps[parent].field);
                    first.extend(selected.iter().rev().copied());
                    return Ok(Projection::Ambiguous([first, second]));
                }
                selected.push(steps[parent].field);
                parent = steps[parent].parent;
            }
            selected.reverse();
            return Ok(Projection::Unique(value, selected));
        }
        start = end;
    }
    Ok(Projection::Missing)
}

pub(crate) fn subtype_conversion(
    to: TypeId,
    path: SmallVec<[u32; 2]>,
    prefix_cost: u16,
) -> ConversionPlan {
    let cost = u16::try_from(path.len())
        .unwrap_or(u16::MAX)
        .saturating_add(prefix_cost);
    ConversionPlan {
        to,
        kind: Conversion::UsingAs {
            path: Arc::new(path),
            argument: None,
        },
        rank: ConversionRank::new(MatchClass::CrossCategoryOrNominalConversion, cost),
    }
}
