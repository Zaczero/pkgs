//! Scalar assembly widths, their register views, and immediate encodings.

use jai_parse::TokenKind;
use jai_parse::literal::decode_integer_literal;
use rustc_apfloat::ieee::{Double, Single};
use rustc_apfloat::{Float, FloatConvert};

use super::*;

#[derive(Clone, Copy)]
pub(super) enum ScalarAsmWidth {
    Byte,
    Word,
    Dword,
    Qword,
}

impl ScalarAsmWidth {
    pub(super) fn parse(width: &str) -> Option<Self> {
        match width {
            "b" | "8" => Some(Self::Byte),
            "w" | "16" => Some(Self::Word),
            "d" | "32" => Some(Self::Dword),
            "q" | "64" => Some(Self::Qword),
            _ => None,
        }
    }

    pub(super) fn iced_register(self, register: Register) -> Result<IcedRegister, EncodingError> {
        match self {
            Self::Byte => iced_byte_register(register),
            Self::Word => iced_word_register(register),
            Self::Dword => iced_dword_register(register),
            Self::Qword => iced_register(register),
        }
    }

    pub(super) fn move_code(self) -> Code {
        self.select([
            Code::Mov_r8_imm8,
            Code::Mov_r16_imm16,
            Code::Mov_r32_imm32,
            Code::Mov_r64_imm64,
        ])
    }

    pub(super) fn immediate(
        self,
        text: &str,
    ) -> Result<Option<ScalarMoveImmediate>, EncodingError> {
        if !starts_numeric_literal(text) {
            return Ok(None);
        }
        let text = text.trim();
        let negative = text.starts_with('-');
        let text = text.strip_prefix('-').unwrap_or(text);
        let lexed = jai_parse::lex(jai_base::FileId(0), text.as_bytes());
        let mut tokens = lexed.tokens().ids();
        let token = tokens.next().expect("lexer includes EOF");
        let kind = lexed.tokens().kind(token);
        let raw = lexed.text(token);
        // Preserve the operand-specific diagnostic for a malformed 0h width.
        let normalized = jai_parse::normalize_number(raw);
        let spelling = std::str::from_utf8(&normalized).expect("token is a slice of UTF-8 input");
        let pattern = spelling
            .strip_prefix("0h")
            .or_else(|| spelling.strip_prefix("0H"));
        if let Some(hex) = pattern {
            if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(invalid_immediate("invalid hexadecimal float bit pattern"));
            }
            if !matches!(hex.len(), 4 | 8 | 16) {
                return Err(invalid_immediate(
                    "hexadecimal float bit pattern must contain exactly 4, 8, or 16 digits",
                ));
            }
        }
        if let Some(diag) = lexed.diagnostics().first() {
            return Err(invalid_immediate(&diag.message));
        }
        if tokens.len() != 1 {
            return Err(invalid_immediate("expected one constant literal"));
        }
        if kind == TokenKind::DecFloat
            && let Some(i) = raw.iter().position(|b| matches!(b, b'e' | b'E'))
            && raw.get(i + 1) == Some(&b'_')
        {
            return Err(invalid_immediate(
                "exponent marker must be followed immediately by a digit or sign",
            ));
        }
        if matches!(kind, TokenKind::DecFloat | TokenKind::HexFloat) {
            if spelling.starts_with("0x.") || spelling.starts_with("0X.") {
                return Err(invalid_immediate(
                    "hexadecimal integer literal requires at least one digit",
                ));
            }
            return self.float_bits(spelling, pattern, negative).map(Some);
        }
        let range =
            || invalid_immediate("integer immediate is outside the MOV encoder's 64-bit range");
        let magnitude = decode_integer_literal(raw, kind).map_err(|_| range())?;
        let bits = if negative {
            i64::try_from(-i128::from(magnitude)).map_err(|_| range())?
        } else {
            if magnitude > i64::MAX as u64 && !matches!(self, Self::Qword) {
                return Err(invalid_immediate(format!(
                    "unsigned integer immediate does not fit a MOV operand of {} bits",
                    self.bits()
                )));
            }
            magnitude as i64
        };
        Ok(Some(ScalarMoveImmediate::Integer(bits)))
    }

    fn float_bits(
        self,
        spelling: &str,
        pattern: Option<&str>,
        negative: bool,
    ) -> Result<ScalarMoveImmediate, EncodingError> {
        // 0h supplies source-width IEEE bits. Preserve payloads at the same
        // width; only a cross-width MOV calls for an IEEE conversion.
        let bits = pattern.map(|hex| {
            (
                hex.len(),
                u64::from_str_radix(hex, 16).expect("validated bit pattern"),
            )
        });
        let invalid = |e: rustc_apfloat::ParseError| {
            invalid_immediate(format!("invalid floating-point literal: {}", e.0))
        };
        Ok(match self {
            Self::Dword => {
                let bits = match bits {
                    Some((16, bits)) => {
                        let single: Single =
                            Double::from_bits(bits.into()).convert(&mut false).value;
                        single.to_bits() as u32
                    },
                    Some((_, bits)) => bits as u32,
                    None => spelling.parse::<Single>().map_err(invalid)?.to_bits() as u32,
                };
                ScalarMoveImmediate::Float32(bits ^ (u32::from(negative) << 31))
            },
            Self::Qword => {
                let bits = match bits {
                    Some((16, bits)) => bits,
                    Some((_, bits)) => {
                        let double: Double =
                            Single::from_bits(bits.into()).convert(&mut false).value;
                        double.to_bits() as u64
                    },
                    None => spelling.parse::<Double>().map_err(invalid)?.to_bits() as u64,
                };
                ScalarMoveImmediate::Float64(bits ^ (u64::from(negative) << 63))
            },
            _ => {
                return Err(invalid_immediate(
                    "floating-point immediates require a 32- or 64-bit MOV form",
                ));
            },
        })
    }

    const fn bits(self) -> u8 {
        match self {
            Self::Byte => 8,
            Self::Word => 16,
            Self::Dword => 32,
            Self::Qword => 64,
        }
    }

    /// The entry for this width in `forms`, ordered byte, word, dword, qword.
    pub(super) fn select<T>(self, [byte, word, dword, qword]: [T; 4]) -> T {
        match self {
            Self::Byte => byte,
            Self::Word => word,
            Self::Dword => dword,
            Self::Qword => qword,
        }
    }

    /// The entry for this width in `forms`, ordered word, dword, qword; a byte
    /// has none.
    pub(super) fn select_from_word<T>(self, [word, dword, qword]: [T; 3]) -> Option<T> {
        match self {
            Self::Byte => None,
            Self::Word => Some(word),
            Self::Dword => Some(dword),
            Self::Qword => Some(qword),
        }
    }

    /// The entry for this width in `forms`, ordered dword, qword.
    pub(super) fn select_from_dword<T>(self, [dword, qword]: [T; 2]) -> Option<T> {
        match self {
            Self::Byte | Self::Word => None,
            Self::Dword => Some(dword),
            Self::Qword => Some(qword),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ScalarMoveImmediate {
    Integer(i64),
    Float32(u32),
    Float64(u64),
}

fn starts_numeric_literal(text: &str) -> bool {
    // Skip register and memory spellings cheaply; only numeric operands go
    // through the literal lexer.
    let bytes = text.trim_start().as_bytes();
    match bytes {
        [first, ..] if first.is_ascii_digit() => true,
        [b'-', next, ..] => next.is_ascii_digit() || *next == b'.',
        [b'.', next, ..] => next.is_ascii_digit(),
        _ => false,
    }
}

fn invalid_immediate(message: impl Into<String>) -> EncodingError {
    EncodingError::InvalidImmediate {
        operand_index: 1,
        message: message.into(),
    }
}

/// How a shift takes its count: implicitly one, as an immediate, or in CL.
pub(super) enum ShiftAsmCode {
    One(Code),
    Immediate(Code),
    Cl(Code),
}
