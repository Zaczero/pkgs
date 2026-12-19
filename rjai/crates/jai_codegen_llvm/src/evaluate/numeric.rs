//! Fold native scalar operations on low-width SSA bits (including i1 bools).
//! Leave faults, observable checks and target-dependent results to native code.

use Scalar::{Bool, F32, F64, Int};
use jai_base::RuntimeCheckMode;
use jai_base::scalar::{IntRepr, IntWidth};
use jai_jir::{BinaryOp, CastKind, CompareOp, OverflowMode, ScalarIntrinsic};
use jai_semantic_model::{FloatBits, IntegerRepresentation, TypeId, truncate_float_to_integer};

use crate::LlvmModuleEmitter;

#[derive(Clone, Copy)]
enum Scalar {
    Bool,
    Int(IntRepr),
    F32,
    F64,
}

fn scalar(e: &LlvmModuleEmitter<'_>, ty: TypeId) -> Option<Scalar> {
    match e.integer_bits(ty) {
        Some(1) => Some(Bool),
        Some(width) => Some(Int(IntRepr::new(
            IntWidth::from_bits(width.into())?,
            e.is_signed_integer(ty),
        ))),
        None => match e.float_bits(ty)? {
            32 => Some(F32),
            64 => Some(F64),
            _ => None,
        },
    }
}

pub(super) fn binary(
    e: &LlvmModuleEmitter<'_>,
    op: BinaryOp,
    overflow: OverflowMode,
    (lhs, a): (TypeId, u128),
    (rhs, b): (TypeId, u128),
) -> Option<u128> {
    let left = scalar(e, lhs)?;
    let right = if lhs == rhs { left } else { scalar(e, rhs)? };
    match (left, right) {
        // Evaluate each operation at its declared precision. Do not invent
        // payload bits for an arithmetic NaN that might later be reinterpreted.
        (F32, F32) => {
            let result = op.float(f32::from_bits(a as u32), f32::from_bits(b as u32))?;
            (!result.is_nan()).then_some(u128::from(result.to_bits()))
        },
        (F64, F64) => {
            let result = op.float(f64::from_bits(a as u64), f64::from_bits(b as u64))?;
            (!result.is_nan()).then_some(u128::from(result.to_bits()))
        },
        (Bool, Bool) => match op {
            BinaryOp::And => Some(a & b),
            BinaryOp::Or => Some(a | b),
            BinaryOp::Xor => Some(a ^ b),
            _ => None,
        },
        (Int(x), Int(y)) if x == y || op.has_independent_count() => {
            let result = op.integer((x, a), (y, b)).ok()?;
            let wraps = match overflow {
                OverflowMode::Undefined => false,
                OverflowMode::Checked => e.arithmetic_overflow_check == RuntimeCheckMode::OFF,
                OverflowMode::Wrapping => true,
            };
            (!result.overflowed || wraps).then_some(result.bits)
        },
        _ => None,
    }
}

pub(super) fn intrinsic(
    e: &LlvmModuleEmitter<'_>,
    op: ScalarIntrinsic,
    ty: TypeId,
    value: u128,
    funnel: Option<[u128; 2]>,
) -> Option<u128> {
    let input = match scalar(e, ty)? {
        Int(repr) => return op.integer(repr.width, value, funnel),
        F32 => FloatBits::F32(value as u32),
        F64 => FloatBits::F64(value as u64),
        Bool => return None,
    };
    // As with binary float arithmetic, leave NaNs to the target instead
    // of folding their host-specific payload bits into the program.
    match op.float(input)? {
        FloatBits::F32(bits) => (!f32::from_bits(bits).is_nan()).then_some(u128::from(bits)),
        FloatBits::F64(bits) => (!f64::from_bits(bits).is_nan()).then_some(u128::from(bits)),
    }
}

pub(super) fn compare(
    e: &LlvmModuleEmitter<'_>,
    op: CompareOp,
    ty: TypeId,
    a: u128,
    b: u128,
) -> Option<bool> {
    let order = match scalar(e, ty)? {
        F32 => f32::from_bits(a as u32).partial_cmp(&f32::from_bits(b as u32)),
        F64 => f64::from_bits(a as u64).partial_cmp(&f64::from_bits(b as u64)),
        Int(x) if x.signed => Some(x.sign_extend(a).cmp(&x.sign_extend(b))),
        Int(_) | Bool => Some(a.cmp(&b)),
    };
    Some(order.map_or(op == CompareOp::NotEqual, |ord| op.test(ord)))
}

pub(super) fn cast(
    e: &LlvmModuleEmitter<'_>,
    kind: CastKind,
    from: TypeId,
    to: TypeId,
    bits: u128,
) -> Option<u128> {
    match kind {
        CastKind::Pointer
        | CastKind::BoxAny(_)
        | CastKind::BorrowAny(_)
        | CastKind::Distinct
        | CastKind::Reinterpret => {
            return None;
        },
        CastKind::Explicit
        | CastKind::AutoCoerce
        | CastKind::Numeric
        | CastKind::LiteralFit
        | CastKind::Unchecked
        | CastKind::UncheckedFloatToInt
        | CastKind::Truncate => {},
    }
    match (scalar(e, from)?, scalar(e, to)?) {
        (Int(x), Int(y)) => {
            if matches!(kind, CastKind::Explicit | CastKind::AutoCoerce)
                && e.cast_bounds_check != RuntimeCheckMode::OFF
                && !y.fits_from(x, bits)
            {
                return None;
            }
            Some(y.truncate(if x.signed {
                x.sign_extend(bits) as u128
            } else {
                bits
            }))
        },
        (Bool, Bool | Int(_)) | (F32, F32) | (F64, F64) => Some(bits),
        // Integer truncation to i1 and a truth test need not agree.
        (Int(_), Bool) => (bits <= 1).then_some(bits),
        (F32, Bool) => Some(u128::from(f32::from_bits(bits as u32) != 0.0)),
        (F64, Bool) => Some(u128::from(f64::from_bits(bits as u64) != 0.0)),
        (F32, Int(y)) => float_to_integer(FloatBits::F32(bits as u32), y),
        (F64, Int(y)) => float_to_integer(FloatBits::F64(bits as u64), y),
        (Bool, F32) => Some(u128::from((bits as f32).to_bits())),
        (Bool, F64) => Some(u128::from((bits as f64).to_bits())),
        (Int(x), F32) => finite_f32_bits(x.to_f32(bits)),
        (Int(x), F64) => Some(u128::from(x.to_f64(bits).to_bits())),
        (F64, F32) => finite_f32_bits(f64::from_bits(bits as u64) as f32),
        (F32, F64) => {
            let value = f32::from_bits(bits as u32);
            (!value.is_nan()).then_some(u128::from(f64::from(value).to_bits()))
        },
    }
}

fn finite_f32_bits(value: f32) -> Option<u128> {
    value.is_finite().then_some(u128::from(value.to_bits()))
}

fn float_to_integer(value: FloatBits, target: IntRepr) -> Option<u128> {
    let result = truncate_float_to_integer(value, IntegerRepresentation {
        bits: target.bits() as u16,
        signed: target.signed,
    })
    .ok()?;
    // Even with checks off, an out-of-range fptosi/fptoui can be poison.
    result.fits.then_some(result.bits)
}

/// Preserve the original index for bounds checks; never truncate a wide offset.
pub(super) fn index(e: &LlvmModuleEmitter<'_>, ty: TypeId, bits: u128) -> Option<i64> {
    let Int(x) = scalar(e, ty)? else { return None };
    if x.signed {
        i64::try_from(x.sign_extend(bits)).ok()
    } else {
        i64::try_from(bits).ok()
    }
}
