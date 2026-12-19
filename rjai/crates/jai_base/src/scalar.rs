//! Single source of truth for fixed-width integer representation and evaluation.
//!
//! - Signed `MIN / -1` wraps to `MIN` and reports overflow.
//! - Signed `MIN % -1` produces `0` with **no** overflow report.
//! - Shifts interpret the count in its own integer type before shifting:
//!   negative counts are invalid (`IntFault::NegativeShift`), while `count >= W`
//!   produces `0` for left/unsigned-right shifts and `-1`/`0` for signed right shift.
//! - Rotations reject negative counts like shifts but reduce valid counts modulo W.
//! - Integer-to-float conversions convert directly at destination precision without
//!   intermediate `f64` double rounding.

/// Fixed integer storage widths supported by the language.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IntWidth {
    W8,
    W16,
    W32,
    W64,
    W128,
}

impl IntWidth {
    #[inline]
    pub const fn bits(self) -> u32 {
        match self {
            Self::W8 => 8,
            Self::W16 => 16,
            Self::W32 => 32,
            Self::W64 => 64,
            Self::W128 => 128,
        }
    }

    #[inline]
    pub const fn bytes(self) -> u32 {
        self.bits() / 8
    }

    #[inline]
    pub const fn from_bits(bits: u32) -> Option<Self> {
        match bits {
            8 => Some(Self::W8),
            16 => Some(Self::W16),
            32 => Some(Self::W32),
            64 => Some(Self::W64),
            128 => Some(Self::W128),
            _ => None,
        }
    }

    #[inline]
    pub const fn mask_u128(self) -> u128 {
        match self {
            Self::W8 => 0xFF,
            Self::W16 => 0xFFFF,
            Self::W32 => 0xFFFF_FFFF,
            Self::W64 => 0xFFFF_FFFF_FFFF_FFFF,
            Self::W128 => u128::MAX,
        }
    }

    #[inline]
    pub const fn sign_bit_u128(self) -> u128 {
        1u128 << (self.bits() - 1)
    }

    #[inline]
    pub const fn min_signed_i128(self) -> i128 {
        match self {
            Self::W8 => i8::MIN as i128,
            Self::W16 => i16::MIN as i128,
            Self::W32 => i32::MIN as i128,
            Self::W64 => i64::MIN as i128,
            Self::W128 => i128::MIN,
        }
    }

    #[inline]
    pub const fn max_signed_i128(self) -> i128 {
        match self {
            Self::W8 => i8::MAX as i128,
            Self::W16 => i16::MAX as i128,
            Self::W32 => i32::MAX as i128,
            Self::W64 => i64::MAX as i128,
            Self::W128 => i128::MAX,
        }
    }
}

/// Fixed-width integer representation (width + signedness).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IntRepr {
    pub width: IntWidth,
    pub signed: bool,
}

impl IntRepr {
    pub const U8: Self = Self::new(IntWidth::W8, false);
    pub const U16: Self = Self::new(IntWidth::W16, false);
    pub const U32: Self = Self::new(IntWidth::W32, false);
    pub const U64: Self = Self::new(IntWidth::W64, false);
    pub const U128: Self = Self::new(IntWidth::W128, false);
    pub const S8: Self = Self::new(IntWidth::W8, true);
    pub const S16: Self = Self::new(IntWidth::W16, true);
    pub const S32: Self = Self::new(IntWidth::W32, true);
    pub const S64: Self = Self::new(IntWidth::W64, true);
    pub const S128: Self = Self::new(IntWidth::W128, true);

    #[inline]
    pub const fn new(width: IntWidth, signed: bool) -> Self {
        Self { width, signed }
    }

    #[inline]
    pub const fn bits(self) -> u32 {
        self.width.bits()
    }

    #[inline]
    pub const fn bytes(self) -> u32 {
        self.width.bytes()
    }

    /// Mask raw bits to this representation's low `W` bits.
    #[inline]
    pub const fn truncate(self, raw: u128) -> u128 {
        raw & self.width.mask_u128()
    }

    /// Interpret the low `W` bits of `raw` as a signed `i128`.
    #[inline]
    pub const fn sign_extend(self, raw: u128) -> i128 {
        let shift = 128 - self.bits();
        ((raw << shift) as i128) >> shift
    }

    /// Whether every value of `self` is losslessly representable in `target`.
    #[inline]
    pub const fn widens_to(self, target: Self) -> bool {
        if self.signed == target.signed {
            self.bits() <= target.bits()
        } else if !self.signed && target.signed {
            self.bits() < target.bits()
        } else {
            false
        }
    }

    /// Whether `raw` (interpreted as `source`) fits losslessly in `self`.
    #[inline]
    pub const fn fits_from(self, source: Self, raw: u128) -> bool {
        let bits = source.truncate(raw);
        if source.signed {
            let value = source.sign_extend(bits);
            if self.signed {
                value >= self.width.min_signed_i128() && value <= self.width.max_signed_i128()
            } else {
                value >= 0 && (value as u128) <= self.width.mask_u128()
            }
        } else if self.signed {
            bits < self.width.sign_bit_u128()
        } else {
            bits <= self.width.mask_u128()
        }
    }

    /// Convert directly to IEEE binary32 without intermediate `f64` double rounding.
    #[inline]
    pub fn to_f32(self, raw: u128) -> f32 {
        let bits = self.truncate(raw);
        if self.signed {
            match self.width {
                IntWidth::W8 => (bits as i8) as f32,
                IntWidth::W16 => (bits as i16) as f32,
                IntWidth::W32 => (bits as i32) as f32,
                IntWidth::W64 => (bits as i64) as f32,
                IntWidth::W128 => (bits as i128) as f32,
            }
        } else {
            match self.width {
                IntWidth::W8 => (bits as u8) as f32,
                IntWidth::W16 => (bits as u16) as f32,
                IntWidth::W32 => (bits as u32) as f32,
                IntWidth::W64 => (bits as u64) as f32,
                IntWidth::W128 => bits as f32,
            }
        }
    }

    /// Convert directly to IEEE binary64.
    #[inline]
    pub fn to_f64(self, raw: u128) -> f64 {
        let bits = self.truncate(raw);
        if self.signed {
            match self.width {
                IntWidth::W8 => (bits as i8) as f64,
                IntWidth::W16 => (bits as i16) as f64,
                IntWidth::W32 => (bits as i32) as f64,
                IntWidth::W64 => (bits as i64) as f64,
                IntWidth::W128 => (bits as i128) as f64,
            }
        } else {
            match self.width {
                IntWidth::W8 => (bits as u8) as f64,
                IntWidth::W16 => (bits as u16) as f64,
                IntWidth::W32 => (bits as u32) as f64,
                IntWidth::W64 => (bits as u64) as f64,
                IntWidth::W128 => bits as f64,
            }
        }
    }
}

/// Division vs remainder distinction for shared signed `MIN / -1` and `MIN % -1` policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DivRem {
    Div,
    Rem,
}

/// Language rule for signed `MIN <op> -1`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SignedMinNegOne {
    /// True for remainder (`0`), false for division (wrapped `MIN`).
    pub wrapped_is_zero: bool,
    /// True for division (unrepresentable quotient), false for remainder.
    pub reports_overflow: bool,
}

/// Authoritative operation-level rule for signed `MIN / -1` vs `MIN % -1`,
/// shared between constant evaluation, VM execution, and LLVM lowering.
#[inline]
pub const fn signed_min_neg_one(op: DivRem) -> SignedMinNegOne {
    match op {
        DivRem::Div => SignedMinNegOne {
            wrapped_is_zero: false,
            reports_overflow: true,
        },
        DivRem::Rem => SignedMinNegOne {
            wrapped_is_zero: true,
            reports_overflow: false,
        },
    }
}

/// Fixed-width binary integer operations evaluated by [`eval_word`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IntBinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
    BitAnd,
    BitOr,
    BitXor,
    Shl,
    Shr,
    Rotl,
    Rotr,
}

/// Precondition failure in fixed-width integer evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IntFault {
    ZeroDivisor,
    NegativeShift,
}

/// Wrapped fixed-width result plus whether signed/unsigned arithmetic overflowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IntResult<W> {
    pub bits: W,
    pub overflowed: bool,
}

mod private {
    pub trait Sealed {}
    impl Sealed for u64 {}
    impl Sealed for u128 {}
}

/// Machine word carrier (`u64` for up to 64-bit fast paths, `u128` for all widths).
pub trait Word: Copy + Eq + private::Sealed {
    const MAX_BITS: u32;
    fn to_u128(self) -> u128;
    fn from_u128(value: u128) -> Self;
}

impl Word for u64 {
    const MAX_BITS: u32 = 64;
    #[inline]
    fn to_u128(self) -> u128 {
        u128::from(self)
    }
    #[inline]
    fn from_u128(value: u128) -> Self {
        value as u64
    }
}

impl Word for u128 {
    const MAX_BITS: u32 = 128;
    #[inline]
    fn to_u128(self) -> u128 {
        self
    }
    #[inline]
    fn from_u128(value: u128) -> Self {
        value
    }
}

/// Evaluate a fixed-width integer binary operation in the carrier `W`.
///
/// For shifts and rotations, `rhs` carries its own integer representation (`rhs.0`), and the
/// result has `lhs.0`'s representation. For all other operations, both operands
/// must share the same representation.
#[inline]
pub fn eval_word<W: Word>(
    op: IntBinaryOp,
    lhs: (IntRepr, W),
    rhs: (IntRepr, W),
) -> Result<IntResult<W>, IntFault> {
    let (lhs_repr, lhs_raw) = lhs;
    let (rhs_repr, rhs_raw) = rhs;
    debug_assert!(lhs_repr.bits() <= W::MAX_BITS);
    debug_assert!(rhs_repr.bits() <= W::MAX_BITS);

    let a_u = lhs_repr.truncate(lhs_raw.to_u128());
    let b_u = rhs_repr.truncate(rhs_raw.to_u128());

    let (bits, overflowed) = match op {
        IntBinaryOp::BitAnd => (a_u & b_u, false),
        IntBinaryOp::BitOr => (a_u | b_u, false),
        IntBinaryOp::BitXor => (a_u ^ b_u, false),
        IntBinaryOp::Shl | IntBinaryOp::Shr | IntBinaryOp::Rotl | IntBinaryOp::Rotr => {
            if rhs_repr.signed && rhs_repr.sign_extend(b_u) < 0 {
                return Err(IntFault::NegativeShift);
            }
            let width = lhs_repr.bits();
            if matches!(op, IntBinaryOp::Rotl | IntBinaryOp::Rotr) {
                // All supported widths divide 2^32. The native rotate masks
                // the count, including a negated count for right rotation.
                let mut count = b_u as u32;
                if op == IntBinaryOp::Rotr {
                    count = count.wrapping_neg();
                }
                let value = match lhs_repr.width {
                    IntWidth::W8 => u128::from((a_u as u8).rotate_left(count)),
                    IntWidth::W16 => u128::from((a_u as u16).rotate_left(count)),
                    IntWidth::W32 => u128::from((a_u as u32).rotate_left(count)),
                    IntWidth::W64 => u128::from((a_u as u64).rotate_left(count)),
                    IntWidth::W128 => a_u.rotate_left(count),
                };
                (value, false)
            } else if b_u >= u128::from(width) {
                let fill = if matches!(op, IntBinaryOp::Shr)
                    && lhs_repr.signed
                    && (a_u & lhs_repr.width.sign_bit_u128()) != 0
                {
                    lhs_repr.width.mask_u128()
                } else {
                    0
                };
                (fill, false)
            } else {
                let shift = b_u as u32;
                let value = match op {
                    IntBinaryOp::Shl => lhs_repr.truncate(a_u.wrapping_shl(shift)),
                    IntBinaryOp::Shr if lhs_repr.signed => {
                        lhs_repr.truncate((lhs_repr.sign_extend(a_u) >> shift) as u128)
                    },
                    IntBinaryOp::Shr => a_u >> shift,
                    _ => unreachable!(),
                };
                (value, false)
            }
        },
        IntBinaryOp::Add => {
            if lhs_repr.signed {
                let a = lhs_repr.sign_extend(a_u);
                let b = lhs_repr.sign_extend(b_u);
                let (sum, ovf_128) = a.overflowing_add(b);
                let wrapped = lhs_repr.truncate(sum as u128);
                let overflowed = ovf_128 || lhs_repr.sign_extend(wrapped) != sum;
                (wrapped, overflowed)
            } else {
                let (sum, ovf_128) = a_u.overflowing_add(b_u);
                let wrapped = lhs_repr.truncate(sum);
                let overflowed = ovf_128 || wrapped != sum;
                (wrapped, overflowed)
            }
        },
        IntBinaryOp::Sub => {
            if lhs_repr.signed {
                let a = lhs_repr.sign_extend(a_u);
                let b = lhs_repr.sign_extend(b_u);
                let (diff, ovf_128) = a.overflowing_sub(b);
                let wrapped = lhs_repr.truncate(diff as u128);
                let overflowed = ovf_128 || lhs_repr.sign_extend(wrapped) != diff;
                (wrapped, overflowed)
            } else {
                let (diff, ovf_128) = a_u.overflowing_sub(b_u);
                let wrapped = lhs_repr.truncate(diff);
                (wrapped, ovf_128)
            }
        },
        IntBinaryOp::Mul => {
            if lhs_repr.signed {
                let a = lhs_repr.sign_extend(a_u);
                let b = lhs_repr.sign_extend(b_u);
                let (prod, ovf_128) = a.overflowing_mul(b);
                let wrapped = lhs_repr.truncate(prod as u128);
                let overflowed = ovf_128 || lhs_repr.sign_extend(wrapped) != prod;
                (wrapped, overflowed)
            } else {
                let (prod, ovf_128) = a_u.overflowing_mul(b_u);
                let wrapped = lhs_repr.truncate(prod);
                let overflowed = ovf_128 || wrapped != prod;
                (wrapped, overflowed)
            }
        },
        IntBinaryOp::Div | IntBinaryOp::Rem => {
            if b_u == 0 {
                return Err(IntFault::ZeroDivisor);
            }
            let div_rem = if matches!(op, IntBinaryOp::Div) {
                DivRem::Div
            } else {
                DivRem::Rem
            };
            if lhs_repr.signed {
                let a = lhs_repr.sign_extend(a_u);
                let b = lhs_repr.sign_extend(b_u);
                let min = lhs_repr.width.min_signed_i128();
                if a == min && b == -1 {
                    let rule = signed_min_neg_one(div_rem);
                    let value = if rule.wrapped_is_zero {
                        0
                    } else {
                        lhs_repr.width.sign_bit_u128()
                    };
                    (value, rule.reports_overflow)
                } else {
                    let value = match div_rem {
                        DivRem::Div => a.wrapping_div(b),
                        DivRem::Rem => a.wrapping_rem(b),
                    };
                    (lhs_repr.truncate(value as u128), false)
                }
            } else {
                let value = match div_rem {
                    DivRem::Div => a_u / b_u,
                    DivRem::Rem => a_u % b_u,
                };
                (lhs_repr.truncate(value), false)
            }
        },
    };

    Ok(IntResult {
        bits: W::from_u128(bits),
        overflowed,
    })
}

/// Evaluate unary two's-complement negation at `repr`'s width.
#[inline]
pub fn eval_neg<W: Word>(repr: IntRepr, operand: W) -> IntResult<W> {
    debug_assert!(repr.bits() <= W::MAX_BITS);
    let raw = repr.truncate(operand.to_u128());
    let wrapped = repr.truncate(0u128.wrapping_sub(raw));
    let overflowed = if repr.signed {
        raw == repr.width.sign_bit_u128()
    } else {
        raw != 0
    };
    IntResult {
        bits: W::from_u128(wrapped),
        overflowed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_min_div_and_rem_match_spec() {
        for repr in [
            IntRepr::S8,
            IntRepr::S16,
            IntRepr::S32,
            IntRepr::S64,
            IntRepr::S128,
        ] {
            let min = repr.width.sign_bit_u128();
            let neg_one = repr.width.mask_u128();
            let div = eval_word::<u128>(IntBinaryOp::Div, (repr, min), (repr, neg_one)).unwrap();
            assert_eq!(div.bits, min);
            assert!(div.overflowed);

            let rem = eval_word::<u128>(IntBinaryOp::Rem, (repr, min), (repr, neg_one)).unwrap();
            assert_eq!(rem.bits, 0);
            assert!(!rem.overflowed);
        }
    }

    #[test]
    fn overshift_and_negative_shift_match_spec() {
        let neg_two_s8 = (-2i8 as u8) as u64;
        let res = eval_word::<u64>(
            IntBinaryOp::Shr,
            (IntRepr::S8, neg_two_s8),
            (IntRepr::U64, 256),
        )
        .unwrap();
        assert_eq!(res.bits, 0xFF);
        assert!(!res.overflowed);

        let pos_two_s8 = 2u64;
        let res = eval_word::<u64>(
            IntBinaryOp::Shr,
            (IntRepr::S8, pos_two_s8),
            (IntRepr::U64, 256),
        )
        .unwrap();
        assert_eq!(res.bits, 0);

        let shl = eval_word::<u64>(IntBinaryOp::Shl, (IntRepr::U8, 1), (IntRepr::U64, 8)).unwrap();
        assert_eq!(shl.bits, 0);

        let neg_count = (-1i8 as u8) as u64;
        assert_eq!(
            eval_word::<u64>(IntBinaryOp::Shl, (IntRepr::U8, 1), (IntRepr::S8, neg_count)),
            Err(IntFault::NegativeShift)
        );
        // Unsigned u8(255) is nonnegative even when shifting s8.
        let u8_255 = eval_word::<u64>(
            IntBinaryOp::Shr,
            (IntRepr::S8, neg_two_s8),
            (IntRepr::U8, 255),
        )
        .unwrap();
        assert_eq!(u8_255.bits, 0xFF);
    }

    #[test]
    fn int_to_f32_avoids_double_rounding() {
        let value: u128 = (1u128 << 62) + (1u128 << 38) + 1;
        assert_eq!(IntRepr::U64.to_f32(value).to_bits(), 0x5E80_0001);
        assert_eq!(IntRepr::S64.to_f32(value).to_bits(), 0x5E80_0001);
    }

    #[test]
    fn u128_and_s128_overflow_boundaries() {
        let add = eval_word::<u128>(
            IntBinaryOp::Add,
            (IntRepr::U128, u128::MAX),
            (IntRepr::U128, 1),
        )
        .unwrap();
        assert_eq!(add.bits, 0);
        assert!(add.overflowed);

        let neg = eval_neg::<u128>(IntRepr::S128, i128::MIN as u128);
        assert_eq!(neg.bits, i128::MIN as u128);
        assert!(neg.overflowed);
    }
}
