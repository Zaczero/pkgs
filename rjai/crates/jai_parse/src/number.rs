//! Shared numeric token boundaries and spelling diagnostics.

use jai_base::TextRange;

use super::NumberKind;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberLiteralErrorKind {
    MissingDigits { radix: NumberRadix },
    InvalidDigits { radix: NumberRadix },
    InvalidExponentEntry,
    MissingExponentDigits,
    InvalidHexBitPattern,
    HexBitPatternLength,
}

impl NumberLiteralErrorKind {
    /// Radix category and missing-vs-invalid distinction for digit diagnostics.
    pub fn digit_error(self) -> Option<(&'static str, bool)> {
        Some(match self {
            Self::MissingDigits { radix } => (radix.name(), true),
            Self::InvalidDigits { radix } => (radix.name(), false),
            Self::MissingExponentDigits => ("decimal float", true),
            Self::InvalidExponentEntry => ("decimal float", false),
            Self::HexBitPatternLength | Self::InvalidHexBitPattern => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NumberPrefix {
    pub(crate) marker: u8,
    pub(crate) end: usize,
}

/// A single leading zero may be separated from `x`, `b`, or `h` by
/// ignored underscores. A second leading zero keeps the decimal token shape.
pub(crate) fn number_prefix(text: &[u8]) -> Option<NumberPrefix> {
    if text.first() != Some(&b'0') {
        return None;
    }
    let mut marker = 1;
    while text.get(marker) == Some(&b'_') {
        marker += 1;
    }
    let byte = *text.get(marker)?;
    Some(match byte {
        b'x' | b'X' | b'b' | b'B' | b'h' | b'H' => NumberPrefix {
            marker: byte,
            end: marker + 1,
        },
        // Octal prefixes remain contiguous; separators are accepted
        // within their digit run.
        b'o' | b'O' if marker == 1 => NumberPrefix {
            marker: byte,
            end: marker + 1,
        },
        _ => return None,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberRadix {
    Binary,
    Octal,
    Hexadecimal,
}

impl NumberRadix {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Binary => "binary integer",
            Self::Octal => "octal integer",
            Self::Hexadecimal => "hexadecimal integer",
        }
    }

    const fn accepts(self, byte: u8) -> bool {
        match self {
            Self::Binary => matches!(byte, b'0' | b'1'),
            Self::Octal => matches!(byte, b'0'..=b'7'),
            Self::Hexadecimal => byte.is_ascii_hexdigit(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NumberLiteralError {
    pub kind: NumberLiteralErrorKind,
    /// Byte offset in the complete token spelling.
    pub offset: usize,
}

impl std::fmt::Display for NumberLiteralError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            NumberLiteralErrorKind::MissingDigits { radix } => {
                write!(
                    formatter,
                    "{} literal requires at least one digit",
                    radix.name()
                )
            },
            NumberLiteralErrorKind::InvalidDigits { radix } => {
                write!(formatter, "invalid {} literal", radix.name())
            },
            NumberLiteralErrorKind::InvalidExponentEntry => formatter
                .write_str("exponent marker must be followed immediately by a digit or sign"),
            NumberLiteralErrorKind::MissingExponentDigits => {
                formatter.write_str("exponent requires at least one digit after its optional sign")
            },
            NumberLiteralErrorKind::InvalidHexBitPattern => {
                formatter.write_str("invalid hexadecimal float bit pattern")
            },
            NumberLiteralErrorKind::HexBitPatternLength => formatter
                .write_str("hexadecimal float bit pattern must contain exactly 4, 8, or 16 digits"),
        }
    }
}

impl std::error::Error for NumberLiteralError {}

/// Validate a number spelling without constructing its value.
///
/// Separators are insignificant throughout decimal, based-integer,
/// `0h`, and the `0x` hexadecimal-mantissa forms. Based literals
/// require an actual digit. Decimal exponents retain the publisher-attributed
/// raw-entry boundary described by `validate_decimal_exponent`.
pub(crate) fn validate_number_literal(
    text: &[u8],
    kind: NumberKind,
    following: Option<u8>,
) -> Result<(), NumberLiteralError> {
    if kind == NumberKind::DecimalFloat
        && let Some(exponent) = text.iter().position(|byte| matches!(*byte, b'e' | b'E'))
    {
        validate_decimal_exponent(text, exponent, following)?;
    }

    let prefix = number_prefix(text);
    if kind == NumberKind::HexFloat
        && let Some(prefix) = prefix
        && matches!(prefix.marker, b'h' | b'H')
    {
        let start = prefix.end;
        let digits = text.get(start..).unwrap_or_default();
        if !digits
            .iter()
            .all(|byte| *byte == b'_' || byte.is_ascii_hexdigit())
        {
            let offset = digits
                .iter()
                .position(|byte| *byte != b'_' && !byte.is_ascii_hexdigit())
                .map_or(start, |offset| offset + start);
            return Err(NumberLiteralError {
                kind: NumberLiteralErrorKind::InvalidHexBitPattern,
                offset,
            });
        }
        let digit_count = digits.iter().filter(|byte| **byte != b'_').count();
        if digit_count == 0 {
            return Err(NumberLiteralError {
                kind: NumberLiteralErrorKind::InvalidHexBitPattern,
                offset: start,
            });
        }
        // Four hex digits are a 16-bit pattern zero-extended into
        // binary32. This layer admits the spelling; value decoding owns the
        // bit-level interpretation and does not imply a float16 type.
        if !matches!(digit_count, 4 | 8 | 16) {
            return Err(NumberLiteralError {
                kind: NumberLiteralErrorKind::HexBitPatternLength,
                offset: 0,
            });
        }
        return Ok(());
    }

    if let Some(prefix) = prefix {
        match prefix.marker {
            b'b' | b'B' if kind == NumberKind::BinaryInteger => {
                validate_based_digits(text, prefix.end, text.len(), NumberRadix::Binary)?;
            },
            b'o' | b'O' if kind == NumberKind::OctalInteger => {
                validate_based_digits(text, prefix.end, text.len(), NumberRadix::Octal)?;
            },
            b'x' | b'X' if kind == NumberKind::HexInteger => {
                validate_based_digits(text, prefix.end, text.len(), NumberRadix::Hexadecimal)?;
            },
            b'x' | b'X' if kind == NumberKind::HexFloat => {
                let mantissa_end = text
                    .iter()
                    .position(|byte| matches!(*byte, b'p' | b'P'))
                    .unwrap_or(text.len());
                let dot = text[prefix.end..mantissa_end]
                    .iter()
                    .position(|byte| *byte == b'.')
                    .map(|offset| prefix.end + offset);
                let integer_end = dot.unwrap_or(mantissa_end);
                validate_based_digits(text, prefix.end, integer_end, NumberRadix::Hexadecimal)?;
                // Separators in the `0x` float form
                // are ignored on both sides of its hexadecimal point.
                if let Some(dot) = dot
                    && let Some(invalid) = text[dot + 1..mantissa_end]
                        .iter()
                        .position(|byte| *byte != b'_' && !byte.is_ascii_hexdigit())
                {
                    return Err(NumberLiteralError {
                        kind: NumberLiteralErrorKind::InvalidDigits {
                            radix: NumberRadix::Hexadecimal,
                        },
                        offset: dot + 1 + invalid,
                    });
                }
            },
            _ => {},
        }
    }
    Ok(())
}

// Preserve the raw decimal e/E entry rule: the byte immediately
// after the marker is a digit or sign, but separators may follow that sign.
fn validate_decimal_exponent(
    text: &[u8],
    exponent: usize,
    following: Option<u8>,
) -> Result<(), NumberLiteralError> {
    let entry = text.get(exponent + 1).copied().or(following);
    let digits_start = match entry {
        Some(b'+' | b'-') => exponent + 2,
        Some(byte) if byte.is_ascii_digit() => exponent + 1,
        Some(_) => {
            return Err(NumberLiteralError {
                kind: NumberLiteralErrorKind::InvalidExponentEntry,
                offset: if exponent + 1 < text.len() {
                    exponent + 1
                } else {
                    exponent
                },
            });
        },
        None => {
            return Err(NumberLiteralError {
                kind: NumberLiteralErrorKind::MissingExponentDigits,
                offset: exponent,
            });
        },
    };
    if text
        .get(digits_start..)
        .unwrap_or_default()
        .iter()
        .any(u8::is_ascii_digit)
    {
        Ok(())
    } else {
        Err(NumberLiteralError {
            kind: NumberLiteralErrorKind::MissingExponentDigits,
            offset: exponent,
        })
    }
}

fn validate_based_digits(
    text: &[u8],
    start: usize,
    end: usize,
    radix: NumberRadix,
) -> Result<(), NumberLiteralError> {
    let digits = text.get(start..end).unwrap_or_default();
    if let Some(offset) = digits
        .iter()
        .position(|byte| *byte != b'_' && !radix.accepts(*byte))
    {
        return Err(NumberLiteralError {
            kind: NumberLiteralErrorKind::InvalidDigits { radix },
            offset: start + offset,
        });
    }
    // Separators alone do not complete an empty based literal.
    if !digits.iter().any(|byte| radix.accepts(*byte)) {
        return Err(NumberLiteralError {
            kind: NumberLiteralErrorKind::MissingDigits { radix },
            offset: start,
        });
    }
    Ok(())
}

/// Scan a number starting at a digit or at a dot followed by a digit. The
/// extent excludes punctuation (notably `..`) and includes malformed based
/// digit runs so no caller reparses a rejected suffix as an identifier.
pub fn scan_number(source: &[u8]) -> (usize, NumberKind, Result<(), NumberLiteralError>) {
    use NumberKind::*;
    let prefix = number_prefix(source);
    let (mut at, mut kind) = prefix.map_or((0, DecimalInteger), |p| {
        (p.end, match p.marker.to_ascii_lowercase() {
            b'b' => BinaryInteger,
            b'o' => OctalInteger,
            b'x' => HexInteger,
            b'h' => HexFloat,
            _ => unreachable!(),
        })
    });
    let integer_kind = kind;
    let digits = |at: &mut usize, decimal: bool| {
        while source.get(*at).is_some_and(|b| {
            *b == b'_'
                || if decimal {
                    b.is_ascii_digit()
                } else {
                    b.is_ascii_hexdigit()
                }
        }) {
            *at += 1;
        }
    };
    if prefix.is_some() {
        while source
            .get(at)
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
        {
            if kind == HexInteger && matches!(source[at], b'p' | b'P') {
                break;
            }
            at += 1;
        }
    } else {
        digits(&mut at, true);
    }
    if matches!(kind, DecimalInteger | HexInteger) {
        let decimal = kind == DecimalInteger;
        let float = if decimal { DecimalFloat } else { HexFloat };
        if source.get(at) == Some(&b'.') && source.get(at + 1) != Some(&b'.') {
            kind = float;
            at += 1;
            digits(&mut at, decimal);
        }
        if source.get(at).is_some_and(|b| {
            if decimal {
                matches!(b, b'e' | b'E')
            } else {
                matches!(b, b'p' | b'P')
            }
        }) {
            kind = float;
            at += 1;
            if source.get(at).is_some_and(|b| matches!(b, b'+' | b'-')) {
                at += 1;
            }
            let start = at;
            digits(&mut at, true);
            if !decimal && !source[start..at].iter().any(u8::is_ascii_digit) {
                return (
                    at,
                    kind,
                    Err(NumberLiteralError {
                        kind: NumberLiteralErrorKind::MissingExponentDigits,
                        offset: start,
                    }),
                );
            }
        }
    }
    let result = if integer_kind == DecimalInteger && kind == DecimalInteger {
        Ok(())
    } else {
        validate_number_literal(&source[..at], kind, source.get(at).copied())
    };
    (at, kind, result)
}

impl NumberLiteralError {
    pub fn range(self, token: TextRange) -> TextRange {
        match self.kind {
            NumberLiteralErrorKind::InvalidDigits { .. }
            | NumberLiteralErrorKind::InvalidExponentEntry => {
                let start = token.start + self.offset as u32;
                TextRange {
                    start,
                    end: (start + 1).min(token.end),
                }
            },
            _ => token,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::normalize_number_literal;

    #[test]
    fn numeric_validation_owns_separators_prefix_digits_and_bit_pattern_width() {
        for (source, kind) in [
            (b"1_000".as_slice(), NumberKind::DecimalInteger),
            (b"1__000", NumberKind::DecimalInteger),
            (b"1_", NumberKind::DecimalInteger),
            (b"1.25e+2", NumberKind::DecimalFloat),
            (b"1_.25", NumberKind::DecimalFloat),
            (b"1._25", NumberKind::DecimalFloat),
            (b"1.2__5", NumberKind::DecimalFloat),
            (b"1.25_", NumberKind::DecimalFloat),
            (b"1.25_e2", NumberKind::DecimalFloat),
            (b"1.25e+_2", NumberKind::DecimalFloat),
            (b"1e+_2", NumberKind::DecimalFloat),
            (b"1e2_", NumberKind::DecimalFloat),
            (b"0b00_01", NumberKind::BinaryInteger),
            (b"0b__10", NumberKind::BinaryInteger),
            (b"0b10__01_", NumberKind::BinaryInteger),
            (b"0o7_77", NumberKind::OctalInteger),
            (b"0o_7__7_", NumberKind::OctalInteger),
            (b"0x_FF", NumberKind::HexInteger),
            (b"0__x__F_F_", NumberKind::HexInteger),
            (b"0x1.fp+2", NumberKind::HexFloat),
            (b"0x1_.f_p+2", NumberKind::HexFloat),
            (b"0x1._f_p+2", NumberKind::HexFloat),
            (b"0h_3c00", NumberKind::HexFloat),
            (b"0h7fbf_ffff", NumberKind::HexFloat),
            (b"0__h3f80__0000_", NumberKind::HexFloat),
            (b"0h3ff0000000000000", NumberKind::HexFloat),
        ] {
            assert_eq!(
                validate_number_literal(source, kind, None),
                Ok(()),
                "{source:?}"
            );
        }

        for (source, kind, following, expected, offset) in [
            (
                b"0b102".as_slice(),
                NumberKind::BinaryInteger,
                None,
                NumberLiteralErrorKind::InvalidDigits {
                    radix: NumberRadix::Binary,
                },
                4,
            ),
            (
                b"0B2",
                NumberKind::BinaryInteger,
                None,
                NumberLiteralErrorKind::InvalidDigits {
                    radix: NumberRadix::Binary,
                },
                2,
            ),
            (
                b"0o8",
                NumberKind::OctalInteger,
                None,
                NumberLiteralErrorKind::InvalidDigits {
                    radix: NumberRadix::Octal,
                },
                2,
            ),
            (
                b"0b___",
                NumberKind::BinaryInteger,
                None,
                NumberLiteralErrorKind::MissingDigits {
                    radix: NumberRadix::Binary,
                },
                2,
            ),
            (
                b"0x___",
                NumberKind::HexInteger,
                None,
                NumberLiteralErrorKind::MissingDigits {
                    radix: NumberRadix::Hexadecimal,
                },
                2,
            ),
            (
                b"1e_2",
                NumberKind::DecimalFloat,
                None,
                NumberLiteralErrorKind::InvalidExponentEntry,
                2,
            ),
            (
                b"1.25e_2",
                NumberKind::DecimalFloat,
                None,
                NumberLiteralErrorKind::InvalidExponentEntry,
                5,
            ),
            (
                b"1e+_",
                NumberKind::DecimalFloat,
                None,
                NumberLiteralErrorKind::MissingExponentDigits,
                1,
            ),
            (
                b"1e",
                NumberKind::DecimalFloat,
                Some(b','),
                NumberLiteralErrorKind::InvalidExponentEntry,
                1,
            ),
            (
                b"0h____",
                NumberKind::HexFloat,
                None,
                NumberLiteralErrorKind::InvalidHexBitPattern,
                2,
            ),
            (
                b"0h12345",
                NumberKind::HexFloat,
                None,
                NumberLiteralErrorKind::HexBitPatternLength,
                0,
            ),
            (
                b"0h1234567G",
                NumberKind::HexFloat,
                None,
                NumberLiteralErrorKind::InvalidHexBitPattern,
                9,
            ),
        ] {
            assert_eq!(
                validate_number_literal(source, kind, following),
                Err(NumberLiteralError {
                    kind: expected,
                    offset,
                }),
                "{source:?}"
            );
        }

        assert_eq!(normalize_number_literal(b"0___x__F_F_").as_slice(), b"0xFF");
    }
}
