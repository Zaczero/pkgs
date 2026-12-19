//! Decoding one literal token into a constant value: numbers, quoted strings
//! and characters with their escapes, and `#string` here-strings.

use jai_base::TextRange;
use jai_parse::{Literal, NumberKind, TokenId, TokenKind as K, TokenStream};
use num_bigint::BigInt;

use super::diagnostic::UnplacedDiagnostic;
use super::values::{ConstId, ConstantAppendTarget, ConstantValue, FloatLiteral};

pub fn parse_constant(
    source: &[u8],
    constants: &mut impl ConstantAppendTarget,
) -> (ConstId, Vec<UnplacedDiagnostic>) {
    let (value, diagnostics) = parse_constant_value(source);
    (
        constants
            .append_constants()
            .intern(value.unwrap_or(ConstantValue::Error)),
        diagnostics,
    )
}

/// The Unicode scalar a one-character string holds, as `#char` reads it.
pub fn single_scalar(bytes: &[u8]) -> Option<u32> {
    let mut characters = std::str::from_utf8(bytes).ok()?.chars();
    let character = characters.next()?;
    characters.next().is_none().then_some(character.into())
}

/// A one-character string literal (`"a"`, `"\n"`) is that character's value
/// where an integer is expected, as if written `#char "a"`.
pub fn character_literal(source: &[u8]) -> Option<u32> {
    let (tokens, _) = jai_parse::lex_relative(source);
    if tokens.kinds() != [K::String, K::Eof] {
        return None;
    }
    let Literal::Bytes(bytes) = tokens.literal(source, TokenId::from_u32(0)).ok()? else {
        return None;
    };
    single_scalar(&bytes)
}

fn parse_constant_value(source: &[u8]) -> (Option<ConstantValue>, Vec<UnplacedDiagnostic>) {
    let (tokens, issues) = jai_parse::lex_relative(source);
    let mut diagnostics = issues
        .into_iter()
        .map(UnplacedDiagnostic::from_relative_diagnostic)
        .collect::<Vec<_>>();
    let value = match tokens.kinds() {
        [_, K::Eof] => literal_value(source, &tokens, 0),
        [K::Minus, _, K::Eof] => match literal_value(source, &tokens, 1) {
            Some(ConstantValue::Integer(value)) => Some(ConstantValue::Integer(-value)),
            Some(ConstantValue::Float(mut value)) => {
                value.lexeme.insert(0, '-');
                Some(ConstantValue::Float(value))
            },
            _ => None,
        },
        _ => {
            diagnostics.push(
                UnplacedDiagnostic::new(
                    None,
                    jai_base::Severity::Error,
                    TextRange::new(0, source.len()),
                    "expected one constant literal",
                )
                .with_identity(jai_base::DiagnosticIdentity::from_kind(
                    jai_base::DiagnosticIdentityKind::ConstantExpectedLiteral,
                )),
            );
            None
        },
    };
    (value, diagnostics)
}

fn literal_value(source: &[u8], tokens: &TokenStream, index: u32) -> Option<ConstantValue> {
    Some(
        match tokens.literal(source, TokenId::from_u32(index)).ok()? {
            Literal::Number { spelling, kind } => {
                return parse_number(spelling, NumberKind::from_token(kind)?);
            },
            Literal::Bytes(bytes) => ConstantValue::String(bytes.into_owned()),
            Literal::Character(ch) => ConstantValue::Character(ch.into()),
            Literal::Bool(value) => ConstantValue::Bool(value),
            Literal::Null => ConstantValue::Null,
        },
    )
}

fn parse_number(text: &[u8], kind: NumberKind) -> Option<ConstantValue> {
    let raw = String::from_utf8(jai_parse::normalize_number_literal(text)).ok()?;
    let (digits, radix) = match kind {
        NumberKind::BinaryInteger => (&raw[2..], 2),
        NumberKind::OctalInteger => (&raw[2..], 8),
        NumberKind::HexInteger => (&raw[2..], 16),
        NumberKind::DecimalInteger => (raw.as_str(), 10),
        NumberKind::DecimalFloat | NumberKind::HexFloat => {
            return Some(ConstantValue::Float(FloatLiteral { lexeme: raw, kind }));
        },
    };
    BigInt::parse_bytes(digits.as_bytes(), radix).map(ConstantValue::Integer)
}
