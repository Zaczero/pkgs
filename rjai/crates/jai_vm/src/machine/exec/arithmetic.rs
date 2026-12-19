//! VM integer arithmetic checks, width conversions, and address calculations.

use jai_base::scalar::IntFault;
use jai_engine::RuntimeCheckMode;
use jai_jir::{BinaryOp, OverflowMode};
use num_bigint::{BigInt, Sign};

use crate::machine::decode::Width;
use crate::machine::{Fault, ProgramBehaviorKind};

/// Raw address bits follow the target word, including for wide Jai integers.
pub(in crate::machine) fn offset_address(
    base: u64,
    index: u64,
    stride: u64,
    subtract: bool,
) -> u64 {
    let delta = index.wrapping_mul(stride);
    if subtract {
        base.wrapping_sub(delta)
    } else {
        base.wrapping_add(delta)
    }
}

/// Tracked places retain the mathematical displacement for allocation checks.
/// `read_int` returns a bit pattern for unsigned 128-bit values, not a sign.
pub(in crate::machine) fn displacement(
    index: i128,
    width: Width,
    stride: u64,
    subtract: bool,
) -> Result<i128, Fault> {
    let delta = if !width.signed && index < 0 {
        // Above i128::MAX only 0 and -2^127 can fit, but the unsigned
        // operations handle both without an out-of-range signed cast.
        (index as u128)
            .checked_mul(u128::from(stride))
            .and_then(|bytes| {
                if subtract {
                    0i128.checked_sub_unsigned(bytes)
                } else {
                    i128::try_from(bytes).ok()
                }
            })
    } else {
        let stride = i128::from(stride);
        index.checked_mul(if subtract { -stride } else { stride })
    };
    delta.ok_or_else(|| Fault::new("a pointer byte displacement overflows"))
}

/// A displaced, aligned or tagged address is still local to this
/// execution. Integer operations never confer the original pointer's authority.
/// This tracks whole words, not dependencies of arbitrary numeric computations.
pub(super) fn carries_address(
    op: BinaryOp,
    (lhs, left_address): (i128, bool),
    (rhs, right_address): (i128, bool),
) -> bool {
    match op {
        BinaryOp::Add | BinaryOp::Or | BinaryOp::Xor => left_address || right_address,
        // The difference between two addresses is a number, not an address.
        BinaryOp::Sub => left_address && !right_address,
        BinaryOp::And => {
            // Clearing the low bits aligns an address. Extracting those same
            // bits, as in padding calculations, produces a numeric residue.
            let alignment_mask = |mask: i128| (mask as u64).wrapping_neg().is_power_of_two();
            (left_address && alignment_mask(rhs)) || (right_address && alignment_mask(lhs))
        },
        BinaryOp::Mul => (left_address && rhs == 1) || (right_address && lhs == 1),
        BinaryOp::Div => left_address && rhs == 1,
        BinaryOp::Shl | BinaryOp::Shr => left_address && rhs == 0,
        BinaryOp::Rotl | BinaryOp::Rotr => left_address && rhs % 64 == 0,
        BinaryOp::Rem => false,
    }
}

pub(super) fn integer(
    op: BinaryOp,
    width: Width,
    rhs_width: Width,
    overflow: OverflowMode,
    overflow_check: RuntimeCheckMode,
    (lhs, rhs): (i128, i128),
    warn: impl FnOnce(String),
) -> Result<i128, Fault> {
    let repr = width.repr();
    let result = op
        .integer((repr, lhs as u128), (rhs_width.repr(), rhs as u128))
        .map_err(|fault| {
            Fault::program_behavior(ProgramBehaviorKind::Arithmetic, match fault {
                IntFault::ZeroDivisor if op == BinaryOp::Div => "integer division by zero",
                IntFault::ZeroDivisor => "integer remainder by zero",
                IntFault::NegativeShift if matches!(op, BinaryOp::Rotl | BinaryOp::Rotr) => {
                    "negative rotation count"
                },
                IntFault::NegativeShift => "negative shift amount",
            })
        })?;
    if result.overflowed
        && overflow == OverflowMode::Checked
        && overflow_check != RuntimeCheckMode::OFF
    {
        if overflow_check == RuntimeCheckMode::FATAL {
            return Err(Fault::program_behavior(
                ProgramBehaviorKind::Overflow,
                overflow_message(op, width, lhs, rhs, None),
            ));
        }
        warn(overflow_message(
            op,
            width,
            lhs,
            rhs,
            Some(wrap(result.bits as i128, width)),
        ));
    }
    Ok(wrap(result.bits as i128, width))
}

fn overflow_message(
    op: BinaryOp,
    width: Width,
    lhs: i128,
    rhs: i128,
    wrapped: Option<i128>,
) -> String {
    let operator = arithmetic_operator_token(op);
    let operand = |value: i128| {
        if width.signed {
            value.to_string()
        } else {
            ((value as u128) & mask128(u32::from(width.bits))).to_string()
        }
    };
    let lhs = operand(lhs);
    let rhs = operand(rhs);
    let ty = width_name(width);
    match wrapped {
        Some(result) => format!(
            "arithmetic overflow: {lhs} {operator} {rhs} wraps to {} (`{ty}`)",
            operand(result),
        ),
        None => format!("arithmetic overflow: {lhs} {operator} {rhs} does not fit in `{ty}`"),
    }
}

fn arithmetic_operator_token(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        BinaryOp::Mul => "*",
        BinaryOp::Div => "/",
        BinaryOp::Rem => "%",
        BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Xor
        | BinaryOp::Shl
        | BinaryOp::Shr
        | BinaryOp::Rotl
        | BinaryOp::Rotr => unreachable!("bitvector operations do not report arithmetic overflow"),
    }
}

pub(super) fn width_name(width: Width) -> String {
    format!("{}{}", if width.signed { 's' } else { 'u' }, width.bits)
}

pub(super) fn fits(value: i128, width: Width) -> bool {
    match (width.signed, width.bits) {
        (true, 128) => true,
        (false, 128) => value >= 0,
        (true, bits) => value >= -(1i128 << (bits - 1)) && value < (1i128 << (bits - 1)),
        (false, bits) => value >= 0 && value < (1i128 << bits),
    }
}

/// Whether the source integer's mathematical value fits the target width.
/// Unsigned 128-bit values use the full bit carrier rather than its i128 view.
pub(super) fn fits_cast(value: i128, from: Width, to: Width) -> bool {
    let value = wrap(value, from);
    if from.signed {
        return fits(value, to);
    }
    let value = value as u128;
    if to.signed {
        let maximum = if to.bits == 128 {
            i128::MAX as u128
        } else {
            (1u128 << (u32::from(to.bits) - 1)) - 1
        };
        value <= maximum
    } else if to.bits == 128 {
        true
    } else {
        value < (1u128 << u32::from(to.bits))
    }
}

/// Interpret an integer constant as its 128-bit two's-complement bit pattern.
pub(in crate::machine) fn integer_constant_bits(value: &BigInt) -> Result<i128, Fault> {
    let bits = match value.sign() {
        Sign::Minus => i128::try_from(value).ok(),
        Sign::NoSign | Sign::Plus => u128::try_from(value).ok().map(|value| value as i128),
    };
    bits.ok_or_else(|| Fault::new("integer constant exceeds 128 bits"))
}

/// Reduce `value` to `width` bits and extend it back per the width's sign.
pub(in crate::machine) fn wrap(value: i128, width: Width) -> i128 {
    let bits = u32::from(width.bits);
    if bits >= 128 {
        return value;
    }
    let masked = (value as u128) & mask128(bits);
    if width.signed && masked >> (bits - 1) & 1 == 1 {
        (masked | !mask128(bits)) as i128
    } else {
        masked as i128
    }
}

fn mask128(bits: u32) -> u128 {
    if bits >= 128 {
        u128::MAX
    } else {
        (1u128 << bits) - 1
    }
}

#[cfg(test)]
mod tests {
    use jai_jir::{BinaryOp, OverflowMode};
    use num_bigint::BigInt;

    use super::{integer, integer_constant_bits};
    use crate::machine::Fault;

    #[test]
    fn integer_constants_convert_across_the_signed_and_unsigned_128_bit_range() {
        let one = BigInt::from(1u8);
        let cases = [
            ("i128 minimum", BigInt::from(i128::MIN), Ok(i128::MIN)),
            ("negative one", BigInt::from(-1), Ok(-1)),
            ("i128 maximum", BigInt::from(i128::MAX), Ok(i128::MAX)),
            (
                "i128 maximum plus one",
                BigInt::from(i128::MAX) + &one,
                Ok(i128::MIN),
            ),
            ("u128 maximum", BigInt::from(u128::MAX), Ok(-1)),
            (
                "u128 maximum plus one",
                BigInt::from(u128::MAX) + &one,
                Err(Fault::new("integer constant exceeds 128 bits")),
            ),
            (
                "i128 minimum minus one",
                BigInt::from(i128::MIN) - &one,
                Err(Fault::new("integer constant exceeds 128 bits")),
            ),
        ];
        for (name, value, expected) in cases {
            assert_eq!(integer_constant_bits(&value), expected, "{name}: {value}");
        }
    }

    #[test]
    fn unsigned_128_checked_overflow_wraps_or_faults_by_mode() {
        let width = super::Width {
            bits: 128,
            signed: false,
        };
        let max_as_bits = -1i128;
        let nonfatal = integer(
            BinaryOp::Add,
            width,
            width,
            OverflowMode::Checked,
            jai_engine::RuntimeCheckMode::NONFATAL,
            (max_as_bits, 1),
            |_| {},
        );
        assert_eq!(nonfatal, Ok(0));

        let fatal = integer(
            BinaryOp::Add,
            width,
            width,
            OverflowMode::Checked,
            jai_engine::RuntimeCheckMode::FATAL,
            (max_as_bits, 1),
            |_| {},
        )
        .unwrap_err();
        assert_eq!(
            fatal.message,
            "arithmetic overflow: 340282366920938463463374607431768211455 + 1 does not fit in `u128`"
        );

        assert_eq!(
            integer(
                BinaryOp::Add,
                width,
                width,
                OverflowMode::Checked,
                jai_engine::RuntimeCheckMode::OFF,
                (max_as_bits, 1),
                |_| {},
            ),
            Ok(0)
        );
        assert_eq!(
            integer(
                BinaryOp::Div,
                width,
                width,
                OverflowMode::Wrapping,
                jai_engine::RuntimeCheckMode::NONFATAL,
                (max_as_bits, 2),
                |_| {},
            ),
            Ok(i128::MAX)
        );
        assert_eq!(
            integer(
                BinaryOp::Shr,
                width,
                width,
                OverflowMode::Wrapping,
                jai_engine::RuntimeCheckMode::NONFATAL,
                (max_as_bits, 1),
                |_| {},
            ),
            Ok(i128::MAX)
        );
    }
}
