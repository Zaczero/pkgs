use super::float_bits::FloatBits;
use crate::IntegerRepresentation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloatIntegerConversion {
    pub bits: u128,
    pub fits: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloatIntegerConversionError {
    NonFinite,
}

/// Truncate the represented finite value toward zero,
/// then retain its destination-width two's-complement residue. Checked casts
/// additionally require `fits`; nonfinite numeric inputs have no integer value.
pub fn truncate_float_to_integer(
    source: FloatBits,
    destination: IntegerRepresentation,
) -> Result<FloatIntegerConversion, FloatIntegerConversionError> {
    debug_assert!(matches!(destination.bits, 8 | 16 | 32 | 64 | 128));
    let format = source.width().ieee_format();
    let raw = match source {
        FloatBits::F32(bits) => u64::from(bits),
        FloatBits::F64(bits) => bits,
    };
    let negative = raw >> (format.total_bits - 1) != 0;
    let exponent = (raw >> format.fraction_bits) & format.exponent_mask();
    if exponent == format.exponent_mask() {
        return Err(FloatIntegerConversionError::NonFinite);
    }
    let fraction = raw & format.fraction_mask();
    let (significand, shift) = if exponent == 0 {
        (
            fraction,
            1 - format.bias() - i32::from(format.fraction_bits),
        )
    } else {
        (
            fraction | (1u64 << format.fraction_bits),
            exponent as i32 - format.bias() - i32::from(format.fraction_bits),
        )
    };
    let (magnitude, length, power_of_two) = if shift < 0 {
        let right = shift.unsigned_abs();
        let truncated = if right >= 64 { 0 } else { significand >> right };
        (
            u128::from(truncated),
            64 - truncated.leading_zeros(),
            truncated.is_power_of_two(),
        )
    } else {
        let shift = shift as u32;
        let residue = if shift >= u32::from(destination.bits) {
            0
        } else {
            u128::from(significand) << shift
        };
        (
            residue,
            64 - significand.leading_zeros() + shift,
            significand.is_power_of_two(),
        )
    };
    let bits = u32::from(destination.bits);
    let fits = if length == 0 {
        true
    } else if destination.signed {
        length < bits || (negative && length == bits && power_of_two)
    } else {
        !negative && length <= bits
    };
    let mask = if bits == 128 {
        u128::MAX
    } else {
        (1u128 << bits) - 1
    };
    let residue = if negative {
        magnitude.wrapping_neg()
    } else {
        magnitude
    };
    Ok(FloatIntegerConversion {
        bits: residue & mask,
        fits,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(bits: u16, signed: bool) -> IntegerRepresentation {
        IntegerRepresentation { bits, signed }
    }

    #[test]
    fn finite_truncation_retains_exact_residues_and_fit() {
        for (source, destination, bits, fits) in [
            (
                FloatBits::F64(0x4070_0C00_0000_0000),
                target(8, false),
                0,
                false,
            ),
            (
                FloatBits::F64(0xBFFC_0000_0000_0000),
                target(8, false),
                255,
                false,
            ),
            (
                FloatBits::F64(0x4070_1C00_0000_0000),
                target(8, true),
                1,
                false,
            ),
            (
                FloatBits::F64(0x43F0_0000_0000_0000),
                target(64, false),
                0,
                false,
            ),
            (
                FloatBits::F64(0x47F0_0000_0000_0001),
                target(128, false),
                1u128 << 76,
                false,
            ),
            (
                FloatBits::F64(0x47E0_0000_0000_0000),
                target(128, true),
                1u128 << 127,
                false,
            ),
            (
                FloatBits::F32(0x7F7F_FFFF),
                target(128, false),
                u128::MAX - ((1u128 << 104) - 1),
                true,
            ),
            (
                FloatBits::F64(0xBFE0_0000_0000_0000),
                target(8, false),
                0,
                true,
            ),
            (
                FloatBits::F64(0xC060_1000_0000_0000),
                target(8, true),
                128,
                true,
            ),
            (
                FloatBits::F64(0xC060_2000_0000_0000),
                target(8, true),
                127,
                false,
            ),
            (
                FloatBits::F64(0xC7E0_0000_0000_0000),
                target(128, true),
                1u128 << 127,
                true,
            ),
        ] {
            assert_eq!(
                truncate_float_to_integer(source, destination),
                Ok(FloatIntegerConversion { bits, fits }),
                "{source:?} -> {destination:?}",
            );
        }
    }

    #[test]
    fn zeros_subnormals_and_large_exponents_do_not_mask_shift_counts() {
        for source in [
            FloatBits::F32(0),
            FloatBits::F32(0x8000_0000),
            FloatBits::F32(1),
            FloatBits::F32(0x807F_FFFF),
            FloatBits::F64(0),
            FloatBits::F64(0x8000_0000_0000_0000),
            FloatBits::F64(1),
            FloatBits::F64(0x800F_FFFF_FFFF_FFFF),
        ] {
            for width in [8, 16, 32, 64, 128] {
                for signed in [false, true] {
                    assert_eq!(
                        truncate_float_to_integer(source, target(width, signed)),
                        Ok(FloatIntegerConversion {
                            bits: 0,
                            fits: true
                        }),
                    );
                }
            }
        }
        for source in [
            FloatBits::F64(0x7FEF_FFFF_FFFF_FFFF),
            FloatBits::F64(0xFFEF_FFFF_FFFF_FFFF),
        ] {
            for width in [8, 16, 32, 64, 128] {
                assert_eq!(
                    truncate_float_to_integer(source, target(width, false)),
                    Ok(FloatIntegerConversion {
                        bits: 0,
                        fits: false
                    }),
                );
            }
        }
    }

    #[test]
    fn nonfinite_values_have_no_numeric_integer_completion() {
        for source in [
            FloatBits::F32(0x7F80_0000),
            FloatBits::F32(0xFF80_0000),
            FloatBits::F32(0x7F80_0001),
            FloatBits::F32(0xFFC1_2345),
            FloatBits::F64(0x7FF0_0000_0000_0000),
            FloatBits::F64(0xFFF0_0000_0000_0000),
            FloatBits::F64(0x7FF0_0000_0000_0001),
            FloatBits::F64(0xFFF8_0000_1234_5678),
        ] {
            for width in [8, 16, 32, 64, 128] {
                for signed in [false, true] {
                    assert_eq!(
                        truncate_float_to_integer(source, target(width, signed)),
                        Err(FloatIntegerConversionError::NonFinite),
                    );
                }
            }
        }
    }
}
