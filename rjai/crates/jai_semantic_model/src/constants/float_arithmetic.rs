//! Floating arithmetic and selected numeric conversions over APFloat.

use jai_parse::NumberKind;
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use rustc_apfloat::ieee::{Double, Single};
use rustc_apfloat::{Float, Round};

use super::expression::{
    ConstantFloatPrecision, ConstantNumericCastMode, ConstantNumericTarget, ConstantNumericType,
};
use super::float_bits::{FloatBits, FloatLiteralError, FloatWidth};
use super::operations::ConstantBinaryOperation;
use super::values::{ConstantValue, FloatLiteral};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloatEvaluationError {
    InvalidValue,
    UnsupportedOperator,
    CastOutOfBounds,
    NonFiniteCast,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "The common successful cast stays inline instead of allocating for each constant conversion."
)]
pub enum NumericConstantCastResult {
    Value(ConstantValue),
    Pending,
}

pub(super) fn is_float_value(value: &ConstantValue) -> bool {
    matches!(value, ConstantValue::Float(_))
}

pub fn float_values_equal(left: &ConstantValue, right: &ConstantValue) -> Option<bool> {
    if !is_float_value(left) && !is_float_value(right) {
        return None;
    }
    float_compare_result(
        ConstantBinaryOperation::Equal,
        ConstantFloatPrecision::Untyped,
        left,
        right,
    )
    .ok()
    .flatten()
}

fn float_from_value<F: Float>(
    value: &ConstantValue,
    width: FloatWidth,
) -> Result<Option<F>, FloatEvaluationError> {
    let bits = match value {
        ConstantValue::Integer(integer) => {
            let parsed = F::from_str_r(&integer.to_string(), Round::NearestTiesToEven)
                .map_err(|_| FloatEvaluationError::InvalidValue)?;
            return Ok(Some(parsed.value));
        },
        ConstantValue::Float(literal) => literal
            .bits_at_width(width)
            .map_err(|_| FloatEvaluationError::InvalidValue)?,
        _ => return Ok(None),
    };
    let bits = match bits {
        FloatBits::F32(bits) => u128::from(bits),
        FloatBits::F64(bits) => u128::from(bits),
    };
    Ok(Some(F::from_bits(bits)))
}

fn float_literal_at_width<F: Float>(value: F, width: FloatWidth) -> FloatLiteral {
    let bits = value.to_bits();
    FloatLiteral::from_bit_pattern(match width {
        FloatWidth::F32 => FloatBits::F32(bits as u32),
        FloatWidth::F64 => FloatBits::F64(bits as u64),
    })
}

fn binary<F: Float>(
    operator: ConstantBinaryOperation,
    left: F,
    right: F,
) -> Result<F, FloatEvaluationError> {
    // Jai exposes raw IEEE results here; APFloat status flags are not observed.
    let result = match operator {
        ConstantBinaryOperation::Add => left.add_r(right, Round::NearestTiesToEven),
        ConstantBinaryOperation::Subtract => left.sub_r(right, Round::NearestTiesToEven),
        ConstantBinaryOperation::Multiply => left.mul_r(right, Round::NearestTiesToEven),
        ConstantBinaryOperation::Divide => left.div_r(right, Round::NearestTiesToEven),
        ConstantBinaryOperation::Remainder => left.c_fmod(right),
        _ => return Err(FloatEvaluationError::UnsupportedOperator),
    };
    Ok(result.value)
}

fn ordered<F: Float>(operator: ConstantBinaryOperation, left: F, right: F) -> Option<bool> {
    if left.is_nan() || right.is_nan() {
        return Some(false);
    }
    Some(match operator {
        ConstantBinaryOperation::Less => left < right,
        ConstantBinaryOperation::LessEqual => left <= right,
        ConstantBinaryOperation::Greater => left > right,
        ConstantBinaryOperation::GreaterEqual => left >= right,
        _ => return None,
    })
}

fn equal<F: Float>(operator: ConstantBinaryOperation, left: F, right: F) -> Option<bool> {
    let equal = !left.is_nan() && !right.is_nan() && left == right;
    match operator {
        ConstantBinaryOperation::Equal => Some(equal),
        ConstantBinaryOperation::NotEqual => Some(!equal),
        _ => None,
    }
}

fn float_operation<F: Float>(
    operator: ConstantBinaryOperation,
    left: &ConstantValue,
    right: &ConstantValue,
    width: FloatWidth,
    untyped: bool,
) -> Result<Option<ConstantValue>, FloatEvaluationError> {
    let left = float_from_value::<F>(left, width)?;
    let right = float_from_value::<F>(right, width)?;
    let (Some(left), Some(right)) = (left, right) else {
        return Ok(None);
    };
    if matches!(
        operator,
        ConstantBinaryOperation::Equal
            | ConstantBinaryOperation::NotEqual
            | ConstantBinaryOperation::Less
            | ConstantBinaryOperation::LessEqual
            | ConstantBinaryOperation::Greater
            | ConstantBinaryOperation::GreaterEqual
    ) {
        let value = equal(operator, left, right).or_else(|| ordered(operator, left, right));
        return Ok(value.map(ConstantValue::Bool));
    }
    let value = binary(operator, left, right)?;
    let literal = if untyped {
        FloatLiteral {
            lexeme: value.to_string(),
            kind: NumberKind::DecimalFloat,
        }
    } else {
        float_literal_at_width(value, width)
    };
    Ok(Some(ConstantValue::Float(literal)))
}

pub(super) fn float_binary_result(
    operator: ConstantBinaryOperation,
    precision: ConstantFloatPrecision,
    left: &ConstantValue,
    right: &ConstantValue,
) -> Result<Option<ConstantValue>, FloatEvaluationError> {
    match precision {
        ConstantFloatPrecision::Unresolved => Ok(None),
        ConstantFloatPrecision::Untyped => {
            float_operation::<Double>(operator, left, right, FloatWidth::F64, true)
        },
        ConstantFloatPrecision::Typed(FloatWidth::F32) => {
            float_operation::<Single>(operator, left, right, FloatWidth::F32, false)
        },
        ConstantFloatPrecision::Typed(FloatWidth::F64) => {
            float_operation::<Double>(operator, left, right, FloatWidth::F64, false)
        },
    }
}

pub fn float_compare_result(
    operator: ConstantBinaryOperation,
    precision: ConstantFloatPrecision,
    left: &ConstantValue,
    right: &ConstantValue,
) -> Result<Option<bool>, FloatEvaluationError> {
    let Some(ConstantValue::Bool(value)) = float_binary_result(operator, precision, left, right)?
    else {
        return Ok(None);
    };
    Ok(Some(value))
}

fn float_bits_for_source(
    value: &ConstantValue,
    source: ConstantNumericType,
) -> Result<Option<FloatBits>, FloatEvaluationError> {
    let ConstantValue::Float(literal) = value else {
        return Ok(None);
    };
    let result = match source {
        ConstantNumericType::UntypedFloat => {
            let width = literal
                .bit_pattern_width()
                .map_err(|_| FloatEvaluationError::InvalidValue)?
                .unwrap_or(FloatWidth::F64);
            literal.bits_at_width(width)
        },
        ConstantNumericType::Float(width) => {
            literal.converted_to_width(width, width).map(|literal| {
                literal
                    .bit_pattern()
                    .expect("a converted float literal is a valid bit pattern")
                    .expect("conversion materializes a float bit pattern")
            })
        },
        ConstantNumericType::UntypedInteger | ConstantNumericType::Integer(_) => return Ok(None),
    };
    result
        .map(Some)
        .map_err(|_| FloatEvaluationError::InvalidValue)
}

fn reinterpret_float_to_integer(
    value: &ConstantValue,
    source: ConstantNumericType,
    target: super::super::IntegerRepresentation,
) -> Result<Option<ConstantValue>, FloatEvaluationError> {
    let Some(bits) = float_bits_for_source(value, source)? else {
        return Ok(None);
    };
    let raw = match bits {
        FloatBits::F32(bits) if target.bits == 32 => BigInt::from(bits),
        FloatBits::F64(bits) if target.bits == 64 => BigInt::from(bits),
        _ => return Ok(None),
    };
    Ok(Some(ConstantValue::Integer(
        super::conversion::normalize_integer_to_type(&raw, target.bits, target.signed),
    )))
}

fn float_to_integer(
    value: FloatBits,
    target: super::super::IntegerRepresentation,
    mode: ConstantNumericCastMode,
) -> Result<NumericConstantCastResult, FloatEvaluationError> {
    let converted = super::float_integer_cast::truncate_float_to_integer(value, target)
        .map_err(|_| FloatEvaluationError::NonFiniteCast)?;
    if mode == ConstantNumericCastMode::Checked && !converted.fits {
        return Err(FloatEvaluationError::CastOutOfBounds);
    }
    Ok(NumericConstantCastResult::Value(ConstantValue::Integer(
        super::conversion::normalize_integer_to_type(
            &BigInt::from(converted.bits),
            target.bits,
            target.signed,
        ),
    )))
}

pub fn numeric_cast_result(
    value: &ConstantValue,
    source: ConstantNumericType,
    target: ConstantNumericTarget,
    mode: ConstantNumericCastMode,
) -> Result<NumericConstantCastResult, FloatEvaluationError> {
    use ConstantNumericCastMode::Reinterpret;
    match (source, target) {
        (
            ConstantNumericType::Integer(_) | ConstantNumericType::UntypedInteger,
            ConstantNumericTarget::Integer(target),
        ) if matches!(
            mode,
            ConstantNumericCastMode::Unchecked | ConstantNumericCastMode::Truncate
        ) =>
        {
            let ConstantValue::Integer(value) = value else {
                return Ok(NumericConstantCastResult::Pending);
            };
            Ok(NumericConstantCastResult::Value(ConstantValue::Integer(
                super::normalize_integer_to_type(value, target.bits, target.signed),
            )))
        },
        (
            source @ (ConstantNumericType::Float(_) | ConstantNumericType::UntypedFloat),
            ConstantNumericTarget::Integer(target),
        ) => {
            if mode == Reinterpret {
                return Ok(reinterpret_float_to_integer(value, source, target)?.map_or(
                    NumericConstantCastResult::Pending,
                    NumericConstantCastResult::Value,
                ));
            }
            let Some(bits) = float_bits_for_source(value, source)? else {
                return Ok(NumericConstantCastResult::Pending);
            };
            float_to_integer(bits, target, mode)
        },
        (
            source @ (ConstantNumericType::Integer(_) | ConstantNumericType::UntypedInteger),
            ConstantNumericTarget::Float(target),
        ) => {
            if mode == Reinterpret {
                let ConstantValue::Integer(value) = value else {
                    return Ok(NumericConstantCastResult::Pending);
                };
                let ConstantNumericType::Integer(source) = source else {
                    return Ok(NumericConstantCastResult::Pending);
                };
                if source.bits
                    != match target {
                        FloatWidth::F32 => 32,
                        FloatWidth::F64 => 64,
                    }
                {
                    return Ok(NumericConstantCastResult::Pending);
                }
                let bits = super::conversion::normalize_integer_to_type(value, source.bits, false)
                    .to_u128()
                    .expect("an admitted integer representation fits in 128 bits");
                let literal = match target {
                    FloatWidth::F32 => FloatLiteral::from_bit_pattern(FloatBits::F32(bits as u32)),
                    FloatWidth::F64 => FloatLiteral::from_bit_pattern(FloatBits::F64(bits as u64)),
                };
                return Ok(NumericConstantCastResult::Value(ConstantValue::Float(
                    literal,
                )));
            }
            let ConstantValue::Integer(value) = value else {
                return Ok(NumericConstantCastResult::Pending);
            };
            let bits = FloatBits::from_integer(value, target)
                .map_err(|_| FloatEvaluationError::InvalidValue)?;
            Ok(NumericConstantCastResult::Value(ConstantValue::Float(
                FloatLiteral::from_bit_pattern(bits),
            )))
        },
        (
            source @ (ConstantNumericType::Float(_) | ConstantNumericType::UntypedFloat),
            ConstantNumericTarget::Float(target),
        ) => {
            if mode == Reinterpret {
                let Some(bits) = float_bits_for_source(value, source)? else {
                    return Ok(NumericConstantCastResult::Pending);
                };
                let converted = match (bits, target) {
                    (bits @ FloatBits::F32(_), FloatWidth::F32)
                    | (bits @ FloatBits::F64(_), FloatWidth::F64) => bits,
                    _ => return Ok(NumericConstantCastResult::Pending),
                };
                return Ok(NumericConstantCastResult::Value(ConstantValue::Float(
                    FloatLiteral::from_bit_pattern(converted),
                )));
            }
            let ConstantValue::Float(literal) = value else {
                return Ok(NumericConstantCastResult::Pending);
            };
            let converted = match source {
                ConstantNumericType::Float(source) => literal.converted_to_width(source, target),
                ConstantNumericType::UntypedFloat => {
                    let bits = literal.bits_at_width(target)?;
                    Ok(FloatLiteral::from_bit_pattern(bits))
                },
                ConstantNumericType::UntypedInteger | ConstantNumericType::Integer(_) => {
                    return Ok(NumericConstantCastResult::Pending);
                },
            }
            .map_err(|_| FloatEvaluationError::InvalidValue)?;
            Ok(NumericConstantCastResult::Value(ConstantValue::Float(
                converted,
            )))
        },
        _ => Ok(NumericConstantCastResult::Pending),
    }
}

impl From<FloatLiteralError> for FloatEvaluationError {
    fn from(_: FloatLiteralError) -> Self {
        Self::InvalidValue
    }
}
