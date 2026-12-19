//! Pure constant folding. Layout/call effects must be resolved by the caller.

use jai_base::scalar::{IntBinaryOp, IntFault, IntRepr, eval_word};
use jai_intern::{ConstId, ConstView, InternPool, TypeId, TypeView};
use jai_ir::Operator;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConstError {
    InvalidOperand,
    Overflow,
    DivisionByZero,
    ShiftOutOfRange,
    ExplicitValueRequired,
}

impl std::fmt::Display for ConstError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidOperand => "invalid operand",
            Self::Overflow => "arithmetic overflow",
            Self::DivisionByZero => "division by zero",
            Self::ShiftOutOfRange => "shift count is out of range",
            Self::ExplicitValueRequired => "`#specified` requires an explicit value",
        })
    }
}

/// Bounded consumers such as extents and assembly immediates. A valid u128
/// constant need not fit; use integer_word for arithmetic and bit patterns.
pub fn as_integer(value: ConstView<'_>) -> Option<i128> {
    let (repr, bits) = value.integer_word()?;
    if repr.signed {
        Some(bits as i128)
    } else {
        i128::try_from(bits).ok()
    }
}

fn checked_word(repr: IntRepr, value: ConstView<'_>) -> Result<ConstView<'static>, ConstError> {
    let (source, bits) = value.integer_word().ok_or(ConstError::InvalidOperand)?;
    if !repr.fits_from(source, bits) {
        return Err(ConstError::Overflow);
    }
    Ok(ConstView::from_word(repr, bits))
}

// A mathematical integer has one more sign bit than a u128 bit pattern.
// Track the infinite sign extension for untyped operations. Reject a result
// outside [-2^127, 2^128) rather than silently wrapping it at either edge.
fn exact_bits(negative: bool, bits: u128) -> Result<ConstView<'static>, ConstError> {
    if !negative {
        Ok(ConstView::unsigned(bits))
    } else if (bits as i128) < 0 {
        Ok(ConstView::signed(bits as i128))
    } else {
        Err(ConstError::Overflow)
    }
}

fn exact_magnitude(negative: bool, magnitude: u128) -> Result<ConstView<'static>, ConstError> {
    if negative && magnitude != 0 {
        exact_bits(true, magnitude.wrapping_neg())
    } else {
        Ok(ConstView::unsigned(magnitude))
    }
}

fn negative((repr, bits): (IntRepr, u128)) -> bool {
    repr.signed && (bits as i128) < 0
}

pub fn unary(
    pool: &InternPool,
    op: Operator,
    operand: ConstId,
    ty: TypeId,
) -> Result<ConstId, ConstError> {
    use Operator as O;
    let value = pool.const_view(operand);
    let folded = match (op, value) {
        (O::Plus, v) if v.integer_word().is_some() || v.as_f64().is_some() => return Ok(operand),
        (O::Bang, ConstView::Bool(v)) => ConstView::Bool(!v),
        (O::Minus, ConstView::Decimal { single, double }) if ty == TypeId::UNTYPED_FLOAT => {
            ConstView::Decimal {
                single: -single,
                double: -double,
            }
        },
        (O::Minus, v) if ty == TypeId::F32 => {
            ConstView::F32(-v.numeric_f32().ok_or(ConstError::InvalidOperand)?)
        },
        (O::Minus, ConstView::F32(v)) => ConstView::F32(-v),
        (O::Minus, ConstView::F64(v) | ConstView::Decimal { double: v, .. }) => ConstView::F64(-v),
        (O::Minus | O::Tilde, v) => {
            let word = v.integer_word().ok_or(ConstError::InvalidOperand)?;
            let bits = word.1;
            let repr = pool.type_view(ty).int_repr();
            if op == O::Tilde {
                match repr {
                    Some(repr) => ConstView::from_word(repr, !bits),
                    None => exact_bits(!negative(word), !bits)?,
                }
            } else {
                negate_integer(word, repr)?
            }
        },
        _ => return Err(ConstError::InvalidOperand),
    };
    Ok(pool.intern_const(folded))
}

pub(super) fn negate_integer(
    word: (IntRepr, u128),
    repr: Option<IntRepr>,
) -> Result<ConstView<'static>, ConstError> {
    let result = if negative(word) {
        ConstView::unsigned(word.1.wrapping_neg())
    } else {
        exact_magnitude(true, word.1)?
    };
    match repr {
        Some(repr) => checked_word(repr, result),
        None => Ok(result),
    }
}

fn compare<T: PartialOrd>(op: Operator, a: T, b: T) -> Result<ConstView<'static>, ConstError> {
    use Operator as O;
    Ok(match op {
        O::Equal => ConstView::Bool(a == b),
        O::NotEqual => ConstView::Bool(a != b),
        O::Less => ConstView::Bool(a < b),
        O::Greater => ConstView::Bool(a > b),
        O::LessEqual => ConstView::Bool(a <= b),
        O::GreaterEqual => ConstView::Bool(a >= b),
        _ => return Err(ConstError::InvalidOperand),
    })
}

fn absolute_address(value: ConstView<'_>) -> Option<u64> {
    match value {
        ConstView::AbsolutePointer(_, address) => Some(address),
        ConstView::Null => Some(0),
        _ => None,
    }
}

macro_rules! float_op {
    ($width:ident, $op:expr, $a:expr, $b:expr) => {{
        let (a, b) = ($a, $b);
        use Operator as O;
        match $op {
            O::Plus => ConstView::$width(a + b),
            O::Minus => ConstView::$width(a - b),
            O::Star => ConstView::$width(a * b),
            O::Slash => ConstView::$width(a / b),
            O::Modulo => ConstView::$width(a % b),
            _ => compare($op, a, b)?,
        }
    }};
}

/// Also used when lowering an expression whose stage has just become known.
pub fn boolean_binary(op: Operator, a: bool, b: bool) -> Result<bool, ConstError> {
    use Operator as O;
    Ok(match op {
        O::LogicalAnd | O::Ampersand => a && b,
        O::LogicalOr | O::Pipe => a || b,
        O::Caret => a ^ b,
        O::Equal => a == b,
        O::NotEqual => a != b,
        _ => return Err(ConstError::InvalidOperand),
    })
}

/// Untyped arithmetic has no selected width. Compute in magnitudes so a
/// negative literal can cancel a positive one even above i128::MAX.
fn untyped_binary(
    op: Operator,
    lhs: (IntRepr, u128),
    rhs: (IntRepr, u128),
) -> Result<ConstView<'static>, ConstError> {
    use Operator as O;
    let (neg_a, neg_b) = (negative(lhs), negative(rhs));
    let (x, y) = (lhs.1, rhs.1);
    let a = if neg_a { x.wrapping_neg() } else { x };
    let b = if neg_b { y.wrapping_neg() } else { y };
    match op {
        O::Plus | O::Minus => {
            let subtract = neg_b ^ (op == O::Minus);
            if neg_a == subtract {
                exact_magnitude(neg_a, a.checked_add(b).ok_or(ConstError::Overflow)?)
            } else if a >= b {
                exact_magnitude(neg_a, a - b)
            } else {
                exact_magnitude(subtract, b - a)
            }
        },
        O::Star => exact_magnitude(neg_a ^ neg_b, a.checked_mul(b).ok_or(ConstError::Overflow)?),
        O::Slash | O::Modulo if b == 0 => Err(ConstError::DivisionByZero),
        O::Slash => exact_magnitude(neg_a ^ neg_b, a / b),
        O::Modulo => exact_magnitude(neg_a, a % b),
        O::Ampersand => exact_bits(neg_a & neg_b, x & y),
        O::Pipe => exact_bits(neg_a | neg_b, x | y),
        O::Caret => exact_bits(neg_a ^ neg_b, x ^ y),
        O::ShiftLeft | O::ShiftRight => {
            if neg_b || b >= u128::BITS.into() {
                return Err(ConstError::ShiftOutOfRange);
            }
            if op == O::ShiftRight {
                if neg_a {
                    Ok(ConstView::signed((x as i128) >> b))
                } else {
                    Ok(ConstView::unsigned(x >> b))
                }
            } else if b > a.leading_zeros().into() {
                Err(ConstError::Overflow)
            } else {
                exact_magnitude(neg_a, a << b)
            }
        },
        _ => Err(ConstError::InvalidOperand),
    }
}

pub(crate) fn integer_operation(op: Operator) -> Option<IntBinaryOp> {
    use IntBinaryOp as I;
    use Operator as O;
    Some(match op {
        O::Plus => I::Add,
        O::Minus => I::Sub,
        O::Star => I::Mul,
        O::Slash => I::Div,
        O::Modulo => I::Rem,
        O::Ampersand => I::BitAnd,
        O::Pipe => I::BitOr,
        O::Caret => I::BitXor,
        O::ShiftLeft => I::Shl,
        O::ShiftRight => I::Shr,
        O::RotateLeft => I::Rotl,
        O::RotateRight => I::Rotr,
        _ => return None,
    })
}

fn integer_binary(
    op: Operator,
    lhs: (IntRepr, u128),
    rhs: (IntRepr, u128),
    repr: Option<IntRepr>,
) -> Result<ConstView<'static>, ConstError> {
    use IntBinaryOp as I;
    let (x, y) = (lhs.1, rhs.1);
    let Some(operation) = integer_operation(op) else {
        // Negative values precede nonnegative ones; within either half the
        // extended bits already sort in mathematical order.
        return compare(op, (!negative(lhs), x), (!negative(rhs), y));
    };
    let repr = if matches!(operation, I::Rotl | I::Rotr) {
        let repr = repr.unwrap_or(IntRepr::S64);
        if !repr.fits_from(lhs.0, x) {
            return Err(ConstError::Overflow);
        }
        repr
    } else if let Some(repr) = repr {
        repr
    } else {
        return untyped_binary(op, lhs, rhs);
    };
    fixed_integer_binary(operation, x, rhs, repr)
}

pub(crate) fn fixed_integer_binary(
    operation: IntBinaryOp,
    x: u128,
    rhs: (IntRepr, u128),
    repr: IntRepr,
) -> Result<ConstView<'static>, ConstError> {
    use IntBinaryOp as I;
    let right = if matches!(operation, I::Shl | I::Shr | I::Rotl | I::Rotr) {
        rhs
    } else {
        (repr, rhs.1)
    };
    let result = eval_word(operation, (repr, x), right).map_err(|fault| match fault {
        IntFault::ZeroDivisor => ConstError::DivisionByZero,
        IntFault::NegativeShift => ConstError::ShiftOutOfRange,
    })?;
    if result.overflowed {
        return Err(ConstError::Overflow);
    }
    Ok(ConstView::from_word(repr, result.bits))
}

pub fn binary(
    pool: &InternPool,
    op: Operator,
    left: ConstId,
    right: ConstId,
    repr: TypeId,
) -> Result<ConstId, ConstError> {
    use Operator as O;
    let (a, b) = (pool.const_view(left), pool.const_view(right));
    let folded = if let (ConstView::Bool(a), ConstView::Bool(b)) = (a, b) {
        ConstView::Bool(boolean_binary(op, a, b)?)
    } else if repr == TypeId::F32 {
        float_op!(
            F32,
            op,
            a.numeric_f32().ok_or(ConstError::InvalidOperand)?,
            b.numeric_f32().ok_or(ConstError::InvalidOperand)?
        )
    } else if repr.is_float() || repr == TypeId::UNTYPED_FLOAT {
        let (a, b) = (
            a.numeric_f64().ok_or(ConstError::InvalidOperand)?,
            b.numeric_f64().ok_or(ConstError::InvalidOperand)?,
        );
        float_op!(F64, op, a, b)
    } else if let (Some(a), Some(b)) = (a.integer_word(), b.integer_word()) {
        integer_binary(op, a, b, pool.type_view(repr).int_repr())?
    } else if let (Some(a), Some(b)) = (absolute_address(a), absolute_address(b)) {
        compare(op, a, b)?
    } else if matches!(op, O::Equal | O::NotEqual) {
        let eq = match (a, b) {
            (ConstView::Type(a), ConstView::Type(b))
            | (ConstView::TypeInfo(a), ConstView::TypeInfo(b)) => a == b,
            (ConstView::CString(_), ConstView::CString(_)) if left == right => true,
            (ConstView::CString(_), ConstView::Null)
            | (ConstView::Null, ConstView::CString(_))
            | (ConstView::TypeInfo(_), ConstView::Null)
            | (ConstView::Null, ConstView::TypeInfo(_)) => false,
            (
                ConstView::Proc(_)
                | ConstView::RetainedProc { .. }
                | ConstView::ForeignProc(_)
                | ConstView::Initializer(_),
                ConstView::Null,
            )
            | (
                ConstView::Null,
                ConstView::Proc(_)
                | ConstView::RetainedProc { .. }
                | ConstView::ForeignProc(_)
                | ConstView::Initializer(_),
            ) => false,
            (ConstView::Nominal(a), ConstView::Nominal(b)) => a == b,
            (a, b) => string_bytes(a)
                .zip(string_bytes(b))
                .map(|(a, b)| a == b)
                .ok_or(ConstError::InvalidOperand)?,
        };
        ConstView::Bool(eq == (op == O::Equal))
    } else {
        return Err(ConstError::InvalidOperand);
    };
    Ok(pool.intern_const(folded))
}

/// Whether default construction needs more than zeroed storage. Reflection
/// and `initializer_of` must make the same choice about publishing a callable.
pub fn nonzero_default<'a, E>(
    pool: &InternPool,
    ty: TypeId,
    mut aggregate: impl FnMut(jai_intern::NominalId) -> Result<&'a crate::AggregateShape, E>,
) -> Result<bool, E> {
    use rustc_hash::FxHashSet;
    use smallvec::SmallVec;
    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    enum Work {
        Type(TypeId),
        Value(ConstId),
    }
    let field_default = |shape: &crate::AggregateShape, field: &crate::Field| {
        if let Some(value) = field.default {
            Some(Work::Value(value))
        } else if shape.kind != crate::AggregateKind::Union && field.has_implicit_default() {
            Some(Work::Type(field.ty))
        } else {
            None
        }
    };
    let mut pending = SmallVec::<[Work; 8]>::new();
    let mut seen = FxHashSet::default();
    pending.push(Work::Type(ty));
    while let Some(item) = pending.pop() {
        if !seen.insert(item) {
            continue;
        }
        match item {
            Work::Type(ty) => match pool.type_view(ty) {
                TypeView::FixedArray { elem, len } if len != 0 => pending.push(Work::Type(elem)),
                TypeView::Nominal(nominal)
                    if pool.nominal(nominal).kind != jai_intern::NominalKind::Enum =>
                {
                    let shape = aggregate(nominal)?;
                    pending.extend(
                        shape
                            .fields
                            .iter()
                            .filter_map(|field| field_default(shape, field)),
                    );
                },
                TypeView::Variant { underlying, .. } => pending.push(Work::Type(underlying)),
                _ => {},
            },
            Work::Value(value) => match pool.const_view(value) {
                ConstView::Default(ty) => pending.push(Work::Type(ty)),
                ConstView::Placed(value) => {
                    // A supplied base replaces the record default. Otherwise
                    // omit defaults that receive a complete explicit store.
                    if !value.paths.first().is_some_and(|path| path.is_empty())
                        && let TypeView::Nominal(nominal) =
                            pool.type_view(pool.representation(value.ty))
                    {
                        let shape = aggregate(nominal)?;
                        let mut written = jai_core::RawBitSet::default();
                        for path in &value.paths {
                            if let [index] = path.as_slice() {
                                written.insert(*index as usize);
                            }
                        }
                        pending.extend(shape.fields.iter().enumerate().filter_map(|(i, field)| {
                            (!written.contains(i))
                                .then(|| field_default(shape, field))
                                .flatten()
                        }));
                    }
                    pending.extend(value.values.iter().copied().map(Work::Value));
                },
                ConstView::Aggregate(value) => {
                    if value.elements.contains(&ConstId::VOID)
                        && let TypeView::Nominal(nominal) =
                            pool.type_view(pool.representation(value.ty))
                        && let shape = aggregate(nominal)?
                        && shape.has_placed_fields()
                    {
                        pending.extend(shape.fields.iter().zip(&value.elements).filter_map(
                            |(field, &id)| {
                                (id == ConstId::VOID)
                                    .then(|| field_default(shape, field))
                                    .flatten()
                            },
                        ));
                    }
                    pending.extend(value.elements.iter().copied().map(Work::Value));
                },
                ConstView::Null
                | ConstView::Void
                | ConstView::Bool(false)
                | ConstView::I64(0)
                | ConstView::U64(0) => {},
                ConstView::F32(bits) if bits.to_bits() == 0 => {},
                ConstView::F64(bits) if bits.to_bits() == 0 => {},
                ConstView::Bytes([]) => {},
                ConstView::String(symbol) if symbol.as_str().is_empty() => {},
                _ => return Ok(true),
            },
        }
    }
    Ok(false)
}

fn pointer_bits(pool: &InternPool, to: TypeId, bits: u64) -> ConstView<'static> {
    let width = pool.target().pointer_size * 8;
    let address = bits & (u64::MAX >> (64 - width));
    if address == 0 {
        ConstView::Null
    } else {
        ConstView::AbsolutePointer(to, address)
    }
}

/// Symbolic addresses have no bits to mask before execution.
pub(crate) fn map_address(
    pool: &InternPool,
    ty: TypeId,
    pointer: ConstId,
    map: impl FnOnce(u64) -> u64,
) -> Option<ConstId> {
    let address = absolute_address(pool.const_view(pointer))?;
    Some(pool.intern_const(pointer_bits(pool, ty, map(address))))
}

/// A Type's address is its symbolic descriptor, independent of the pointer
/// view. Only absolute target addresses can supply integer bits.
pub fn pointer_cast(pool: &InternPool, value: ConstId, to: TypeId) -> Option<ConstId> {
    let source = pool.const_view(value);
    // Inspect the representation, but retain the exact destination type
    // on an absolute address: JIR verifies it against the consuming slot.
    let repr = pool.representation(to);
    let destination = pool.type_view(repr);
    if matches!(destination, TypeView::Pointer { .. }) {
        match source {
            ConstView::Type(target) => return Some(pool.intern_const(ConstView::TypeInfo(target))),
            ConstView::TypeInfo(_)
            | ConstView::GlobalAddress(_)
            | ConstView::LiteralPointer(_)
            | ConstView::CString(_) => {
                return Some(value);
            },
            _ => {},
        }
    }
    let bits =
        absolute_address(source).or_else(|| source.integer_word().map(|(_, bits)| bits as u64))?;
    let folded = match destination {
        TypeView::Pointer { .. } | TypeView::Procedure(_) => pointer_bits(pool, to, bits),
        TypeView::Int { .. } => ConstView::from_word(destination.int_repr()?, bits.into()),
        _ => return None,
    };
    Some(pool.intern_const(folded))
}

#[derive(Clone, Copy)]
enum ScalarRepr {
    Int(IntRepr),
    F32,
    F64,
    Bool,
    Address,
}

impl ScalarRepr {
    fn of(view: TypeView) -> Option<Self> {
        Some(match view {
            TypeView::Int { .. } => Self::Int(view.int_repr()?),
            TypeView::Float { bits: 32 } => Self::F32,
            TypeView::Float { bits: 64 } => Self::F64,
            TypeView::Bool => Self::Bool,
            TypeView::Pointer { .. } | TypeView::Procedure(_) => Self::Address,
            _ => return None,
        })
    }
}

/// Reinterpret the representations of a checked equal-size force cast.
/// The checker resolves layout and enum backing before constructing this.
#[derive(Clone, Copy)]
pub(crate) struct ScalarBitcast {
    source: ScalarRepr,
    target: ScalarRepr,
    to: TypeId,
}

impl ScalarBitcast {
    pub(crate) fn new(
        pool: &InternPool,
        source: TypeId,
        target: TypeId,
        to: TypeId,
    ) -> Option<Self> {
        use ScalarRepr::{Address, Int};
        let source = ScalarRepr::of(pool.type_view(source))?;
        let target = ScalarRepr::of(pool.type_view(target))?;
        match (source, target) {
            (Address, Address | Int(_)) | (Int(_), Address) => {},
            (Address, _) | (_, Address) => return None,
            _ => {},
        }
        Some(Self { source, target, to })
    }

    /// Do not introduce a projected address demand for this fold. The
    /// immediate path can use a null or absolute address it already has.
    pub(crate) fn address_free(self) -> bool {
        !matches!(self.source, ScalarRepr::Address) && !matches!(self.target, ScalarRepr::Address)
    }

    pub(crate) fn fold(self, pool: &InternPool, value: ConstId) -> Option<ConstId> {
        use ScalarRepr::{Address, Bool, F32, F64, Int};
        let value = pool.const_view(value);
        let bits = match self.source {
            Int(repr) => repr.truncate(value.integer_word()?.1),
            F32 => u128::from(value.numeric_f32()?.to_bits()),
            F64 => u128::from(value.numeric_f64()?.to_bits()),
            Address => u128::from(absolute_address(value)?),
            Bool => match value {
                ConstView::Bool(flag) => u128::from(flag),
                _ => return None,
            },
        };
        let result = match self.target {
            Int(repr) => ConstView::from_word(repr, bits),
            F32 => ConstView::F32(f32::from_bits(bits as u32)),
            F64 => ConstView::F64(f64::from_bits(bits as u64)),
            // Preserve the exact destination, including a callback prototype
            // or pointer variant, for verification at the consuming slot.
            Address => pointer_bits(pool, self.to, bits as u64),
            Bool => ConstView::Bool(bits != 0),
        };
        Some(pool.intern_const(result))
    }
}

/// A checked cast from bool uses the same typed zero or one (null or
/// address 1 for a data pointer) in constant folding and lowering.
pub fn bool_to_scalar(pool: &InternPool, value: bool, to: TypeId) -> ConstId {
    pool.intern_const(match pool.type_view(pool.representation(to)) {
        TypeView::Int { .. } => ConstView::I64(i64::from(value)),
        TypeView::Float { bits: 32 } => ConstView::F32(f32::from(value)),
        TypeView::Float { bits: 64 } => ConstView::F64(f64::from(value)),
        TypeView::Pointer { .. } => pointer_bits(pool, to, u64::from(value)),
        _ => unreachable!("checked bool cast destination"),
    })
}

pub fn convert_numeric(
    pool: &InternPool,
    value: ConstId,
    to: TypeId,
) -> Result<ConstId, ConstError> {
    let mut to = to;
    while let TypeView::Variant { underlying, .. } = pool.type_view(to) {
        to = underlying;
    }
    let value = pool.const_view(value);
    let result = if to == TypeId::F32 {
        ConstView::F32(value.numeric_f32().ok_or(ConstError::InvalidOperand)?)
    } else if to == TypeId::UNTYPED_FLOAT {
        untyped_float(
            value.numeric_f32().ok_or(ConstError::InvalidOperand)?,
            value.numeric_f64().ok_or(ConstError::InvalidOperand)?,
        )
    } else if to.is_float() {
        ConstView::F64(value.numeric_f64().ok_or(ConstError::InvalidOperand)?)
    } else if let Some(repr) = pool.type_view(to).int_repr() {
        if let Some(f) = value.as_f64() {
            let bound = 2_f64.powi(repr.bits() as i32 - i32::from(repr.signed));
            let truncated = f.trunc();
            if !truncated.is_finite()
                || truncated < if repr.signed { -bound } else { 0.0 }
                || truncated >= bound
            {
                return Err(ConstError::Overflow);
            }
            if repr.signed {
                ConstView::signed(truncated as i128)
            } else {
                ConstView::unsigned(truncated as u128)
            }
        } else {
            checked_word(repr, value)?
        }
    } else {
        return Err(ConstError::InvalidOperand);
    };
    Ok(pool.intern_const(result))
}

pub fn string_bytes(value: ConstView<'_>) -> Option<&[u8]> {
    match value {
        ConstView::String(sym) => Some(sym.as_str().as_bytes()),
        ConstView::Bytes(bytes) => Some(bytes),
        _ => None,
    }
}

pub fn string_len(pool: &InternPool, string: ConstId) -> Result<ConstId, ConstError> {
    let bytes = string_bytes(pool.const_view(string)).ok_or(ConstError::InvalidOperand)?;
    Ok(pool.intern_const(ConstView::unsigned(bytes.len() as u128)))
}

pub fn character(pool: &InternPool, spelling: &[u8]) -> Result<ConstId, ConstError> {
    let mut chars = std::str::from_utf8(spelling)
        .map_err(|_| ConstError::InvalidOperand)?
        .chars();
    let ch = chars.next().ok_or(ConstError::InvalidOperand)?;
    if chars.next().is_some() {
        return Err(ConstError::InvalidOperand);
    }
    Ok(pool.intern_const(ConstView::I64(i64::from(u32::from(ch)))))
}

/// The descriptor count emitted by lowering, not the extent of an arbitrary
/// runtime slice. Empty literals keep their fixed backing without a view ID.
pub(crate) fn slice_count(pool: &InternPool, ty: TypeId, value: ConstView<'_>) -> Option<u64> {
    let TypeView::Slice { elem } = pool.type_view(ty) else {
        return None;
    };
    let backing = match value {
        ConstView::LiteralView(view) if view.ty == ty => pool.const_view(view.backing),
        ConstView::Default(default) if default == ty => return Some(0),
        ConstView::CompilerBytes(view) if elem == TypeId::U8 => return Some(view.count),
        other => other,
    };
    pool.literal_array(backing).map(|(_, len)| len)
}

/// Fold a checked value, not just its type. In particular a runtime fixed
/// array has a known width, but its expression can still have effects.
pub(crate) fn typed_truth(pool: &InternPool, ty: TypeId, value: ConstId) -> Option<bool> {
    let value = pool.const_view(value);
    match value {
        ConstView::Aggregate(_)
        | ConstView::Default(_)
        | ConstView::LiteralView(_)
        | ConstView::CompilerBytes(_) => {
            if let TypeView::FixedArray { len, .. } = pool.type_view(ty) {
                return match value {
                    ConstView::Aggregate(array) if array.ty == ty => Some(len != 0),
                    ConstView::Default(default) if default == ty => Some(len != 0),
                    _ => None,
                };
            }
            slice_count(pool, ty, value).map(|count| count != 0)
        },
        other => truthy(other),
    }
}

pub fn truthy(value: ConstView<'_>) -> Option<bool> {
    match value {
        ConstView::I64(n) => Some(n != 0),
        ConstView::U64(n) => Some(n != 0),
        ConstView::Wide(_) => Some(true),
        ConstView::F32(n) => Some(n != 0.0),
        ConstView::F64(n) | ConstView::Decimal { double: n, .. } => Some(n != 0.0),
        ConstView::Null => Some(false),
        ConstView::Proc(_)
        | ConstView::RetainedProc { .. }
        | ConstView::ForeignProc(_)
        | ConstView::Initializer(_) => Some(true),
        ConstView::CString(_) => Some(true),
        ConstView::AbsolutePointer(_, a) => Some(a != 0),
        ConstView::Bool(value) => Some(value),
        other => string_bytes(other).map(|bytes| !bytes.is_empty()),
    }
}

pub fn convert_unchecked_integer(
    pool: &InternPool,
    value: ConstId,
    ty: TypeId,
) -> Result<ConstId, ConstError> {
    let (_, bits) = pool
        .const_view(value)
        .integer_word()
        .ok_or(ConstError::InvalidOperand)?;
    let repr = pool
        .type_view(ty)
        .int_repr()
        .ok_or(ConstError::InvalidOperand)?;
    Ok(pool.intern_const(ConstView::from_word(repr, bits)))
}

pub fn condition(pool: &InternPool, value: ConstId) -> Result<bool, ConstError> {
    match pool.const_view(value) {
        ConstView::Bool(val) => Ok(val),
        _ => Err(ConstError::InvalidOperand),
    }
}

pub(crate) fn explicit_enum_member(
    pool: &InternPool,
    repr: TypeId,
    value: ConstId,
) -> Result<ConstId, ConstError> {
    let backing = pool
        .type_view(repr)
        .int_repr()
        .ok_or(ConstError::InvalidOperand)?;
    Ok(pool.intern_const(checked_word(backing, pool.const_view(value))?))
}

/// Advance a nonempty run of automatic slots. A forward demand can skip
/// straight to its predecessor; ordinary source order takes one step.
pub fn automatic_enum_member(
    pool: &InternPool,
    repr: TypeId,
    flags: bool,
    specified: bool,
    previous: Option<ConstId>,
    count: std::num::NonZeroU32,
) -> Result<ConstId, ConstError> {
    let backing = pool
        .type_view(repr)
        .int_repr()
        .ok_or(ConstError::InvalidOperand)?;
    if specified {
        return Err(ConstError::ExplicitValueRequired);
    }
    if !flags && let Some(previous) = previous {
        if count.get() == 1 {
            return binary(pool, Operator::Plus, previous, ConstId::ONE_I64, repr);
        }
        // The distance from a negative reset can exceed the signed maximum
        // even though every value in the sequence fits.
        let start = pool
            .const_view(previous)
            .integer_word()
            .ok_or(ConstError::InvalidOperand)?;
        let next = untyped_binary(
            Operator::Plus,
            start,
            (IntRepr::U64, u128::from(count.get())),
        )?;
        return Ok(pool.intern_const(checked_word(backing, next)?));
    }
    let next = if flags {
        let shift = if let Some(previous) = previous {
            let word = pool
                .const_view(previous)
                .integer_word()
                .ok_or(ConstError::InvalidOperand)?;
            if negative(word) {
                0
            } else {
                u128::BITS - word.1.leading_zeros()
            }
        } else {
            0
        };
        shift
            .checked_add(count.get() - 1)
            .and_then(|n| 1_u128.checked_shl(n))
            .ok_or(ConstError::Overflow)?
    } else {
        u128::from(count.get() - 1)
    };
    Ok(pool.intern_const(checked_word(backing, ConstView::unsigned(next))?))
}

pub(crate) fn parse_float(spelling: &[u8]) -> Result<(TypeId, ConstView<'static>), &'static str> {
    const INVALID: &str = "invalid floating-point literal";
    let normalized = jai_ir::normalize_number_literal(spelling);
    let text = std::str::from_utf8(normalized.as_ref()).map_err(|_| INVALID)?;
    if let Some(hex) = text.strip_prefix("0h").or_else(|| text.strip_prefix("0H")) {
        return match hex.len() {
            4 | 8 => Ok((
                TypeId::F32,
                ConstView::F32(f32::from_bits(
                    u32::from_str_radix(hex, 16).map_err(|_| INVALID)?,
                )),
            )),
            16 => Ok((
                TypeId::F64,
                ConstView::F64(f64::from_bits(
                    u64::from_str_radix(hex, 16).map_err(|_| INVALID)?,
                )),
            )),
            _ => Err(INVALID),
        };
    }
    let value = if text.starts_with("0x") || text.starts_with("0X") {
        ConstView::F64(hex_float(text).ok_or(INVALID)?)
    } else {
        let double = text.parse::<f64>().map_err(|_| INVALID)?;
        if !double.is_finite() {
            return Err("decimal floating-point literal exceeds float64 range");
        }
        // A decimal just off a binary32 midpoint may round to the exact
        // midpoint in binary64. Keep the direct rounding until context wins.
        let single = text.parse::<f32>().map_err(|_| INVALID)?;
        untyped_float(single, double)
    };
    Ok((TypeId::UNTYPED_FLOAT, value))
}

// Decimal text and integer arms of a mixed choice both have two direct
// roundings. Retain the single rounding only if it cannot be reconstructed.
fn untyped_float(single: f32, double: f64) -> ConstView<'static> {
    if single.to_bits() == (double as f32).to_bits() {
        ConstView::F64(double)
    } else {
        ConstView::Decimal { single, double }
    }
}

fn hex_float(text: &str) -> Option<f64> {
    let (mantissa, exponent) = text[2..].split_once(['p', 'P'])?;
    let exponent: i32 = exponent.parse().ok()?;
    let mut value = 0.0;
    let mut position = None;
    for c in mantissa.chars() {
        if c == '.' {
            if position.replace(0_i32).is_some() {
                return None;
            }
        } else {
            let digit = f64::from(c.to_digit(16)?);
            value = value * 16.0 + digit;
            if let Some(n) = position.as_mut() {
                *n = n.checked_add(4)?;
            }
        }
    }
    Some(value * 2_f64.powi(exponent.checked_sub(position.unwrap_or(0))?))
}

#[cfg(test)]
mod tests {
    use jai_intern::TargetLayoutSpec;

    use super::*;

    #[test]
    fn typed_shift_uses_the_full_count_and_the_left_representation() {
        let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
        let shift = |op, left, count, ty| {
            binary(
                &pool,
                op,
                pool.intern_const(ConstView::I64(left)),
                pool.intern_const(count),
                ty,
            )
            .map(|id| pool.const_view(id))
        };
        assert_eq!(
            shift(Operator::ShiftRight, -2, ConstView::U64(256), TypeId::S8),
            Ok(ConstView::I64(-1))
        );
        assert_eq!(
            shift(Operator::ShiftRight, 254, ConstView::U64(256), TypeId::U8),
            Ok(ConstView::I64(0))
        );
        assert_eq!(
            shift(Operator::ShiftLeft, -2, ConstView::U64(256), TypeId::S8),
            Ok(ConstView::I64(0))
        );
        assert_eq!(
            shift(Operator::ShiftLeft, 1, ConstView::I64(-1), TypeId::U8),
            Err(ConstError::ShiftOutOfRange)
        );
    }

    #[test]
    fn integer_to_binary32_rounds_once() {
        let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
        let n = (1 << 62) + (1 << 38) + 1;
        for value in [ConstView::I64(n), ConstView::U64(n as u64)] {
            let id = convert_numeric(&pool, pool.intern_const(value), TypeId::F32).unwrap();
            assert_eq!(
                pool.const_view(id),
                ConstView::F32(f32::from_bits(0x5E80_0001))
            );
        }
    }

    #[test]
    fn ieee_comparison_division_and_integer_overflow_have_distinct_rules() {
        let p = InternPool::new(TargetLayoutSpec::linux_x86_64());
        let f = |n| p.intern_const(ConstView::F64(n));
        assert_eq!(
            binary(&p, Operator::Equal, f(f64::NAN), f(f64::NAN), TypeId::F64),
            Ok(ConstId::FALSE)
        );
        assert_eq!(
            binary(&p, Operator::Slash, f(1.0), f(-0.0), TypeId::F64),
            Ok(f(f64::NEG_INFINITY))
        );
        let max = p.intern_const(ConstView::I64(127));
        assert_eq!(
            binary(&p, Operator::Plus, max, ConstId::ONE_I64, TypeId::S8),
            Err(ConstError::Overflow)
        );
        let composite = p.intern_const(ConstView::I64(3));
        let next = automatic_enum_member(
            &p,
            TypeId::U8,
            true,
            false,
            Some(composite),
            std::num::NonZeroU32::MIN,
        )
        .unwrap();
        assert_eq!(p.const_view(next), ConstView::I64(4));
        assert_eq!(
            p.const_view(unary(&p, Operator::Tilde, ConstId::ONE_I64, TypeId::U8).unwrap()),
            ConstView::I64(254)
        );
    }
}
