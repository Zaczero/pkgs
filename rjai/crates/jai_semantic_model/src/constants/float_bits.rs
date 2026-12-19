//! Semantic IEEE representations of Jai floating-point literals.

use jai_parse::NumberKind;
use num_bigint::{BigInt, BigUint};
use num_traits::Zero;
use rustc_apfloat::ieee::{Double, Single};
use rustc_apfloat::{Float, FloatConvert, Round};

use super::values::FloatLiteral;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FloatWidth {
    F32,
    F64,
}

impl FloatWidth {
    pub const fn ieee_format(self) -> IeeeBinaryFormat {
        match self {
            Self::F32 => IeeeBinaryFormat {
                total_bits: 32,
                fraction_bits: 23,
            },
            Self::F64 => IeeeBinaryFormat {
                total_bits: 64,
                fraction_bits: 52,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IeeeBinaryFormat {
    pub total_bits: u8,
    pub fraction_bits: u8,
}

impl IeeeBinaryFormat {
    pub const fn exponent_bits(self) -> u8 {
        self.total_bits - self.fraction_bits - 1
    }

    pub const fn bias(self) -> i32 {
        (1i32 << (self.exponent_bits() - 1)) - 1
    }

    pub const fn exponent_mask(self) -> u64 {
        (1u64 << self.exponent_bits()) - 1
    }

    pub const fn fraction_mask(self) -> u64 {
        (1u64 << self.fraction_bits) - 1
    }
}

/// The IEEE encoding selected by a `0h` literal's source width.
///
/// Four digits zero-extend into binary32, eight digits encode binary32, and
/// sixteen digits encode binary64. Four-digit literals are not binary16.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FloatBits {
    F32(u32),
    F64(u64),
}

impl FloatBits {
    pub(crate) const fn width(self) -> FloatWidth {
        match self {
            Self::F32(_) => FloatWidth::F32,
            Self::F64(_) => FloatWidth::F64,
        }
    }

    pub(crate) fn to_f32_bits(self) -> u32 {
        match self {
            Self::F32(bits) => bits,
            Self::F64(bits) => {
                let mut loses_info = false;
                let value: Single = Double::from_bits(u128::from(bits))
                    .convert(&mut loses_info)
                    .value;
                value.to_bits() as u32
            },
        }
    }

    pub(crate) fn to_f64_bits(self) -> u64 {
        match self {
            Self::F64(bits) => bits,
            Self::F32(bits) => {
                let mut loses_info = false;
                let value: Double = Single::from_bits(u128::from(bits))
                    .convert(&mut loses_info)
                    .value;
                value.to_bits() as u64
            },
        }
    }

    /// Convert the represented numeric value to another IEEE width.
    ///
    /// The same-width path is an integer identity and preserves every payload
    /// bit. Cross-width conversion follows APFloat's round-to-nearest-even
    /// conversion semantics.
    pub(crate) fn convert_to(self, width: FloatWidth) -> Self {
        match (self, width) {
            (Self::F32(bits), FloatWidth::F32) => Self::F32(bits),
            (Self::F64(bits), FloatWidth::F64) => Self::F64(bits),
            (bits @ Self::F32(_), FloatWidth::F64) => Self::F64(bits.to_f64_bits()),
            (bits @ Self::F64(_), FloatWidth::F32) => Self::F32(bits.to_f32_bits()),
        }
    }

    /// Convert an integer's mathematical value to IEEE bits with APFloat.
    pub fn from_integer(value: &BigInt, width: FloatWidth) -> Result<Self, FloatLiteralError> {
        let spelling = value.to_string();
        match width {
            FloatWidth::F32 => Single::from_str_r(&spelling, Round::NearestTiesToEven)
                .map(|value| Self::F32(value.value.to_bits() as u32))
                .map_err(|error| FloatLiteralError::InvalidNumber(error.0)),
            FloatWidth::F64 => Double::from_str_r(&spelling, Round::NearestTiesToEven)
                .map(|value| Self::F64(value.value.to_bits() as u64))
                .map_err(|error| FloatLiteralError::InvalidNumber(error.0)),
        }
    }

    /// Negate by toggling only the encoding's sign bit.
    pub const fn negated(self) -> Self {
        match self {
            Self::F32(bits) => Self::F32(bits ^ (1 << 31)),
            Self::F64(bits) => Self::F64(bits ^ (1 << 63)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FloatBitPatternError {
    #[error("0h bit pattern has no hexadecimal digits")]
    Empty,
    #[error("0h bit pattern has a non-hexadecimal digit at byte {offset}")]
    InvalidDigit { offset: usize },
    #[error("0h bit pattern has {digits} digits; expected 4, 8, or 16")]
    InvalidWidth { digits: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FloatLiteralError {
    #[error("{0}")]
    BitPattern(FloatBitPatternError),
    #[error("invalid floating-point literal: {0}")]
    InvalidNumber(&'static str),
    #[error("0h literal width {literal:?} does not match its actual type width {actual:?}")]
    SourceWidthMismatch {
        literal: FloatWidth,
        actual: FloatWidth,
    },
}

impl From<FloatBitPatternError> for FloatLiteralError {
    fn from(error: FloatBitPatternError) -> Self {
        Self::BitPattern(error)
    }
}

impl FloatLiteral {
    /// Exact untyped numeric identity or an explicitly sized IEEE bit pattern.
    /// Typed values must be converted to their selected width before identity
    /// is computed; the retained lexeme remains available for diagnostics.
    pub(crate) fn value_identity(&self) -> Option<Vec<u8>> {
        if let Some(bits) = self.bit_pattern().ok()? {
            return Some(match bits {
                FloatBits::F32(bits) => [b"f32".as_slice(), &bits.to_le_bytes()].concat(),
                FloatBits::F64(bits) => [b"f64".as_slice(), &bits.to_le_bytes()].concat(),
            });
        }
        let spelling = self.lexeme.replace('_', "");
        let (negative, spelling) = spelling
            .strip_prefix('-')
            .map_or((false, spelling.as_str()), |s| (true, s));
        let spelling = spelling.strip_prefix('+').unwrap_or(spelling);
        if spelling.eq_ignore_ascii_case("nan") {
            return Some(vec![b's', u8::from(negative), b'n']);
        }
        if spelling.eq_ignore_ascii_case("inf") || spelling.eq_ignore_ascii_case("infinity") {
            return Some(vec![b's', u8::from(negative), b'i']);
        }
        let hex = spelling.starts_with("0x") || spelling.starts_with("0X");
        let spelling = if hex {
            &spelling[2..]
        } else if self.kind == NumberKind::DecimalFloat {
            spelling.trim_end_matches(['f', 'F'])
        } else {
            spelling
        };
        let exponent_marker = if hex { ['p', 'P'] } else { ['e', 'E'] };
        let (mantissa, exponent) = match spelling.split_once(exponent_marker) {
            Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
            None => (spelling, 0),
        };
        let (whole, fractional) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = format!("{whole}{fractional}");
        let radix = if hex { 16 } else { 10 };
        let mut value = BigUint::parse_bytes(digits.as_bytes(), radix)?;
        let fractional_len = i64::try_from(fractional.len()).ok()?;
        let (mut twos, mut fives) = if hex {
            (exponent.checked_sub(fractional_len.checked_mul(4)?)?, 0)
        } else {
            let exponent = exponent.checked_sub(fractional_len)?;
            (exponent, exponent)
        };
        if !value.is_zero() {
            while (&value % 2u8).is_zero() {
                value /= 2u8;
                twos = twos.checked_add(1)?;
            }
            while (&value % 5u8).is_zero() {
                value /= 5u8;
                fives = fives.checked_add(1)?;
            }
        } else {
            twos = 0;
            fives = 0;
        }
        let mut identity = vec![b'n', u8::from(negative)];
        identity.extend_from_slice(&twos.to_le_bytes());
        identity.extend_from_slice(&fives.to_le_bytes());
        identity.extend_from_slice(&value.to_bytes_le());
        Some(identity)
    }

    /// Decode a 0h spelling into its source-width IEEE representation.
    ///
    /// `Ok(None)` identifies ordinary decimal or hexadecimal-mantissa floats.
    /// A malformed 0h value is an error rather than a guessed width.
    pub fn bit_pattern(&self) -> Result<Option<FloatBits>, FloatBitPatternError> {
        let (negative, spelling) = self
            .lexeme
            .strip_prefix('-')
            .map_or((false, self.lexeme.as_str()), |spelling| (true, spelling));
        let Some(digits) = spelling
            .strip_prefix("0h")
            .or_else(|| spelling.strip_prefix("0H"))
        else {
            return Ok(None);
        };

        let mut value = 0u64;
        let mut digit_count = 0usize;
        for (offset, byte) in digits.bytes().enumerate() {
            if byte == b'_' {
                continue;
            }
            let digit = match byte {
                b'0'..=b'9' => byte - b'0',
                b'a'..=b'f' => byte - b'a' + 10,
                b'A'..=b'F' => byte - b'A' + 10,
                _ => {
                    return Err(FloatBitPatternError::InvalidDigit {
                        offset: offset + 2 + if negative { 1 } else { 0 },
                    });
                },
            };
            digit_count += 1;
            if digit_count <= 16 {
                value = (value << 4) | u64::from(digit);
            }
        }

        let bits = match digit_count {
            0 => return Err(FloatBitPatternError::Empty),
            4 | 8 => FloatBits::F32(value as u32),
            16 => FloatBits::F64(value),
            digits => return Err(FloatBitPatternError::InvalidWidth { digits }),
        };
        Ok(Some(if negative { bits.negated() } else { bits }))
    }

    /// Decode any numeric float spelling at the requested target width.
    ///
    /// The `0x...p...` form follows C99 hexadecimal
    /// floating syntax and rounds directly to the destination IEEE width.
    /// `0h` forms retain their separate source-bit interpretation.
    pub fn bits_at_width(&self, width: FloatWidth) -> Result<FloatBits, FloatLiteralError> {
        if let Some(bits) = self.bit_pattern()? {
            return Ok(bits.convert_to(width));
        }
        let spelling = if self.kind == NumberKind::DecimalFloat {
            self.lexeme.trim_end_matches(['f', 'F'])
        } else {
            &self.lexeme
        };
        match width {
            FloatWidth::F32 => Single::from_str_r(spelling, Round::NearestTiesToEven)
                .map(|value| FloatBits::F32(value.value.to_bits() as u32))
                .map_err(|error| FloatLiteralError::InvalidNumber(error.0)),
            FloatWidth::F64 => Double::from_str_r(spelling, Round::NearestTiesToEven)
                .map(|value| FloatBits::F64(value.value.to_bits() as u64))
                .map_err(|error| FloatLiteralError::InvalidNumber(error.0)),
        }
    }

    /// Normalize a literal after type checking selected its actual and target
    /// widths. A `0h` source must agree with the actual type; other spellings
    /// are first rounded to the selected actual width.
    pub fn converted_to_width(
        &self,
        actual: FloatWidth,
        target: FloatWidth,
    ) -> Result<Self, FloatLiteralError> {
        let source = if let Some(bits) = self.bit_pattern()? {
            if bits.width() != actual {
                return Err(FloatLiteralError::SourceWidthMismatch {
                    literal: bits.width(),
                    actual,
                });
            }
            bits
        } else {
            self.bits_at_width(actual)?
        };
        Ok(Self::from_bit_pattern(source.convert_to(target)))
    }

    /// Apply unary minus without arithmetic or loss of the source's numeric
    /// spelling. `0h` flips the encoded sign bit; numeric literals toggle a
    /// leading sign before they are rounded to their eventual destination.
    pub fn negated(&self) -> Result<Self, FloatLiteralError> {
        if let Some(bits) = self.bit_pattern()? {
            return Ok(Self::from_bit_pattern(bits.negated()));
        }
        self.bits_at_width(FloatWidth::F64)?;
        let lexeme = self
            .lexeme
            .strip_prefix('-')
            .map_or_else(|| format!("-{}", self.lexeme), str::to_owned);
        Ok(Self {
            lexeme,
            kind: self.kind,
        })
    }

    /// The inferred materialized type of a bit-pattern literal, if this is 0h.
    pub fn bit_pattern_width(&self) -> Result<Option<FloatWidth>, FloatBitPatternError> {
        Ok(self.bit_pattern()?.map(FloatBits::width))
    }

    /// Construct the canonical spelling used when a bit pattern is published.
    pub fn from_bit_pattern(bits: FloatBits) -> Self {
        let lexeme = match bits {
            FloatBits::F32(bits) => format!("0h{bits:08x}"),
            FloatBits::F64(bits) => format!("0h{bits:016x}"),
        };
        Self {
            lexeme,
            kind: NumberKind::HexFloat,
        }
    }
}
