//! LLVM constant spelling for float literals.

/// Emit an LLVM float/double constant that the LLVM IR parser accepts.
/// Decimal forms like `float 4.2` are rejected; bitcast from integer bits is exact.
pub(super) fn float_literal_bits(
    literal: &jai_semantic_model::FloatLiteral,
    width: jai_semantic_model::FloatWidth,
) -> Result<u64, jai_semantic_model::FloatLiteralError> {
    Ok(match literal.bits_at_width(width)? {
        jai_semantic_model::FloatBits::F32(bits) => u64::from(bits),
        jai_semantic_model::FloatBits::F64(bits) => bits,
    })
}
