mod conversion;
mod diagnostic;
mod environment;
mod expression;

mod float_arithmetic;
mod float_bits;
mod float_integer_cast;
mod literals;
mod operations;

mod storage;
#[cfg(test)]
mod tests;
mod values;

pub use conversion::{
    ConstantFit, ConstantOrigin, IntegerPointerCast, absolute_pointer_address_is_canonical,
    constant_fit, constant_fit_for_primitive, constant_fit_for_primitive_image,
    constant_fit_with_records, integer_literal_fits, integer_pointer_cast,
    normalize_float_constant, normalize_float_constant_with_records, normalize_integer_to_pointer,
    normalize_integer_to_type, target_pointer_bits,
};
pub use diagnostic::UnplacedDiagnostic;
#[cfg(test)]
use diagnostic::source_buffer_diagnostic;
pub use environment::ConstantEnvironment;
pub use expression::{
    ConstantEvaluationFailure, ConstantExpression, ConstantExpressionKind, ConstantFloatPrecision,
    ConstantNumericCastMode, ConstantNumericTarget, ConstantNumericType, ConstantOperand,
};
pub use float_arithmetic::{
    FloatEvaluationError, NumericConstantCastResult, float_compare_result, float_values_equal,
    numeric_cast_result,
};
pub use float_bits::{
    FloatBitPatternError, FloatBits, FloatLiteralError, FloatWidth, IeeeBinaryFormat,
};
pub use float_integer_cast::{
    FloatIntegerConversion, FloatIntegerConversionError, truncate_float_to_integer,
};
pub use literals::{character_literal, parse_constant, single_scalar};
pub use operations::{ConstantBinaryOperation, ConstantUnaryOperation};
use rustc_apfloat::Float;
pub use storage::{
    ConstantStorage, ConstantStorageBuilder, ConstantStorageError, ConstantStoragePiece,
    aggregate_constant_storage_view, constant_scalar_bytes, constant_storage_view,
    normalize_aggregate_constant,
};
pub(crate) use values::procedure_references_from;
pub use values::{
    ArrayConstantFieldError, ByteAddend, ConstId, ConstantAppend, ConstantAppendTarget,
    ConstantInterner, ConstantReference, ConstantValue, FloatLiteral, MetadataOwnerId,
    ProcedureConstantReference, ProcedureConstantReferences, constant_requires_original_storage,
    fixed_array_constant_to_view, fixed_array_constant_to_view_with_construction,
    fixed_array_to_view_length_if_compatible,
    fixed_array_to_view_length_if_compatible_with_records, resolve_array_constant_fields,
};

impl FloatLiteral {
    /// Whether the represented IEEE value is zero.
    pub fn is_zero(&self) -> Option<bool> {
        match self.bit_pattern() {
            Ok(Some(FloatBits::F32(bits))) => {
                Some(rustc_apfloat::ieee::Single::from_bits(u128::from(bits)).is_zero())
            },
            Ok(Some(FloatBits::F64(bits))) => {
                Some(rustc_apfloat::ieee::Double::from_bits(u128::from(bits)).is_zero())
            },
            Ok(None) => self
                .bits_at_width(FloatWidth::F64)
                .ok()
                .map(|bits| match bits {
                    FloatBits::F64(bits) => {
                        rustc_apfloat::ieee::Double::from_bits(u128::from(bits)).is_zero()
                    },
                    FloatBits::F32(_) => false,
                }),
            Err(_) => None,
        }
    }
}
