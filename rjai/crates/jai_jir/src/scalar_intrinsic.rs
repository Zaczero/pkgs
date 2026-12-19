//! Scalar backend operations and their value semantics for execution and folding.

use jai_base::scalar::IntWidth;
use jai_semantic_model::FloatBits;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScalarIntrinsic {
    Popcount,
    LeadingZeros,
    TrailingZeros,
    ByteSwap,
    Sqrt,
    FunnelLeft,
    FunnelRight,
}

impl ScalarIntrinsic {
    pub const fn llvm_base(self) -> &'static str {
        match self {
            Self::Popcount => "llvm.ctpop",
            Self::LeadingZeros => "llvm.ctlz",
            Self::TrailingZeros => "llvm.cttz",
            Self::ByteSwap => "llvm.bswap",
            Self::Sqrt => "llvm.sqrt",
            Self::FunnelLeft => "llvm.fshl",
            Self::FunnelRight => "llvm.fshr",
        }
    }
    pub fn from_symbol(symbol: &str) -> Option<(Self, Option<&str>)> {
        [
            Self::Popcount,
            Self::LeadingZeros,
            Self::TrailingZeros,
            Self::ByteSwap,
            Self::Sqrt,
            Self::FunnelLeft,
            Self::FunnelRight,
        ]
        .into_iter()
        .find_map(|op| {
            let tail = symbol.strip_prefix(op.llvm_base())?;
            if tail.is_empty() {
                Some((op, None))
            } else {
                Some((op, Some(tail.strip_prefix('.')?)))
            }
        })
    }
    pub const fn zero_flag(self) -> bool {
        matches!(self, Self::LeadingZeros | Self::TrailingZeros)
    }
    pub const fn funnel(self) -> bool {
        matches!(self, Self::FunnelLeft | Self::FunnelRight)
    }

    /// The funnel operand returned unchanged at this count: 0 for the first
    /// operand of a left funnel, 1 for the second operand of a right funnel,
    /// when the count is a multiple of the width. Rotations funnel one word
    /// with itself.
    pub fn identity_operand(self, width: IntWidth, count: u128) -> Option<usize> {
        match (self, count as u32 % width.bits()) {
            (Self::FunnelLeft, 0) => Some(0),
            (Self::FunnelRight, 0) => Some(1),
            _ => None,
        }
    }

    /// Evaluate on the low `width` bits; signedness does not affect these
    /// operations. A zero input to either zero count returns the width.
    /// Funnel shifts take `[second_operand, unsigned_count]` with the count
    /// reduced modulo the width. Return `None` for an invalid operation or
    /// operand shape at this width.
    pub fn integer(self, width: IntWidth, value: u128, funnel: Option<[u128; 2]>) -> Option<u128> {
        if self.funnel() != funnel.is_some() {
            return None;
        }
        let bits = width.bits();
        let mask = width.mask_u128();
        let a = value & mask;
        let result = match self {
            Self::Popcount => u128::from(a.count_ones()),
            Self::LeadingZeros => u128::from(a.leading_zeros() - (128 - bits)),
            Self::TrailingZeros => u128::from(a.trailing_zeros().min(bits)),
            Self::ByteSwap if width != IntWidth::W8 => a.swap_bytes() >> (128 - bits),
            Self::FunnelLeft | Self::FunnelRight => {
                let [b, count] = funnel?;
                let b = b & mask;
                // Every supported width divides 2^32.
                let n = count as u32 % bits;
                match (self.identity_operand(width, count), self) {
                    (Some(0), _) => a,
                    (Some(_), _) => b,
                    (None, Self::FunnelLeft) => (a << n) | (b >> (bits - n)),
                    (None, _) => (a << (bits - n)) | (b >> n),
                }
            },
            Self::Sqrt | Self::ByteSwap => return None,
        };
        Some(result & mask)
    }

    /// Evaluate at the input's IEEE precision. Arithmetic NaN payload bits
    /// are not portable; folding callers must not publish such a result.
    pub fn float(self, value: FloatBits) -> Option<FloatBits> {
        if self != Self::Sqrt {
            return None;
        }
        Some(match value {
            FloatBits::F32(bits) => FloatBits::F32(f32::from_bits(bits).sqrt().to_bits()),
            FloatBits::F64(bits) => FloatBits::F64(f64::from_bits(bits).sqrt().to_bits()),
        })
    }
}

#[cfg(test)]
mod tests {
    use IntWidth::{W16, W128};
    use ScalarIntrinsic::{ByteSwap, FunnelRight, LeadingZeros, Popcount, Sqrt, TrailingZeros};

    use super::*;

    #[test]
    fn bit_intrinsics_use_operand_width() {
        assert_eq!(Popcount.integer(W16, u128::MAX, None), Some(16));
        assert_eq!(TrailingZeros.integer(W128, 0, None), Some(128));
        assert_eq!(LeadingZeros.integer(W16, 0x0114, None), Some(7));
        assert_eq!(TrailingZeros.integer(W16, 0x0114, None), Some(2));
        assert_eq!(ByteSwap.integer(W16, 0xABCD_1234, None), Some(0x3412));
        assert_eq!(
            FunnelRight.integer(W128, u128::MAX, Some([0, (1 << 127) | 127])),
            Some(u128::MAX - 1),
        );
    }

    #[test]
    fn sqrt_preserves_width_and_signed_zero_without_fixing_nan_payloads() {
        assert_eq!(
            Sqrt.float(FloatBits::F32(0x8000_0000)),
            Some(FloatBits::F32(0x8000_0000)),
        );
        assert_eq!(
            Sqrt.float(FloatBits::F32(1)),
            Some(FloatBits::F32(0x1A35_04F3)),
        );
        assert_eq!(
            Sqrt.float(FloatBits::F64(f64::INFINITY.to_bits())),
            Some(FloatBits::F64(f64::INFINITY.to_bits())),
        );
        let Some(FloatBits::F64(bits)) = Sqrt.float(FloatBits::F64((-1.0_f64).to_bits())) else {
            panic!("sqrt must return a binary64 result");
        };
        assert!(f64::from_bits(bits).is_nan());
    }
}
