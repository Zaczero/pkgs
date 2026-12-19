//! Literal payloads carried by Code nodes and their source spelling.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeLiteralValue {
    Number {
        text: String,
        kind: jai_parse::NumberKind,
        s64: Option<i64>,
    },
    String(Vec<u8>),
    Character(Vec<u8>),
    StructLiteral,
    ArrayLiteral,
    Other(String),
    Null,
}

impl CodeLiteralValue {
    /// Source spelling for a scalar payload. Aggregate payloads are rendered
    /// from their structured children instead.
    pub fn spelling(&self) -> Option<String> {
        match self {
            Self::Number { text, .. } | Self::Other(text) => Some(text.clone()),
            Self::String(bytes) => Some(jai_parse::quote_string_literal(bytes)),
            Self::Character(bytes) => {
                let quoted = jai_parse::quote_string_literal(bytes);
                Some(format!(
                    "'{}'",
                    quoted[1..quoted.len() - 1].replace('\'', "\\'")
                ))
            },
            Self::Null => Some("null".into()),
            Self::StructLiteral | Self::ArrayLiteral => None,
        }
    }
}

pub(crate) fn number_literal(raw: &str, kind: jai_parse::NumberKind) -> CodeLiteralValue {
    CodeLiteralValue::Number {
        text: raw.into(),
        kind,
        s64: jai_parse::decode_integer_literal(raw.as_bytes(), kind)
            .ok()
            .and_then(|value| i64::try_from(value).ok()),
    }
}

pub(crate) fn parse_literal(text: &[u8], kind: Option<jai_parse::TokenKind>) -> CodeLiteralValue {
    use jai_parse::{NumberKind as N, TokenKind as K};
    let bytes = text.trim_ascii();
    let raw = String::from_utf8_lossy(bytes);
    let raw = raw.as_ref();
    let kind = kind.or_else(|| {
        let lexed = jai_parse::lex(jai_base::FileId(0), bytes);
        match lexed.tokens().kinds() {
            [kind, K::Eof] => Some(*kind),
            _ => None,
        }
    });
    match kind {
        Some(K::Null) => CodeLiteralValue::Null,
        Some(K::DotBrace) => CodeLiteralValue::StructLiteral,
        Some(K::DotBracket) => CodeLiteralValue::ArrayLiteral,
        Some(K::DecInt) => number_literal(raw, N::DecimalInteger),
        Some(K::DecFloat) => number_literal(raw, N::DecimalFloat),
        Some(K::BinInt) => number_literal(raw, N::BinaryInteger),
        Some(K::HexInt) => number_literal(raw, N::HexInteger),
        Some(K::OctInt) => number_literal(raw, N::OctalInteger),
        Some(K::HexFloat) => number_literal(raw, N::HexFloat),
        Some(K::HereString) => jai_parse::literal::decode_here_string_literal(bytes)
            .map(CodeLiteralValue::String)
            .unwrap_or_else(|| CodeLiteralValue::Other(raw.into())),
        _ => match jai_parse::decode_string_literal(bytes) {
            Ok(value) if raw.starts_with('\'') => CodeLiteralValue::Character(value),
            Ok(value) => CodeLiteralValue::String(value),
            Err(_) => CodeLiteralValue::Other(raw.into()),
        },
    }
}
