//! Demand-time values for consumer-owned type inference and source tooling.
//! Unescaped bytes, here strings and numeric lexemes borrow the source.

use std::borrow::Cow;

use crate::{Lexed, TokenFlags, TokenId, TokenKind as K};

#[derive(Debug, PartialEq, Eq)]
pub enum Literal<'a> {
    Number { spelling: &'a [u8], kind: K },
    Bytes(Cow<'a, [u8]>),
    Character(char),
    Bool(bool),
    Null,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiteralError {
    NotLiteral,
    /// A reported lexical failure, or delimiters missing from this token.
    Malformed,
    /// Byte offset from the beginning of the token, including delimiters.
    Escape {
        offset: u32,
    },
    CharacterScalar,
}

impl Lexed<'_> {
    /// Decode one literal selected by a syntax view. Adjacent string tokens
    /// are decoded separately from the tree's `StringSequence` segments.
    /// Numeric value conversion and width selection remain semantic decisions.
    pub fn literal(&self, token: TokenId) -> Result<Literal<'_>, LiteralError> {
        self.tokens().literal(self.source(), token)
    }

    /// Decode the note head, excluding any parenthesized or comma payload.
    /// `NodeView::Note::payload` starts at the first suffix token. Decode
    /// the full node span with `decode_note_text` for reflected metadata.
    pub fn note_text(&self, token: TokenId) -> Result<Cow<'_, [u8]>, LiteralError> {
        if self.tokens().kind(token) != K::Note {
            return Err(LiteralError::NotLiteral);
        }
        let flags = self.tokens().flags(token);
        if flags.contains(TokenFlags::INVALID) {
            return Err(LiteralError::Malformed);
        }
        let spelling = self
            .text(token)
            .strip_prefix(b"@")
            .ok_or(LiteralError::Malformed)?;
        if spelling.starts_with(b"\"") {
            quoted(spelling, b'"', flags).map_err(|error| match error {
                LiteralError::Escape { offset } => LiteralError::Escape { offset: offset + 1 },
                _ => error,
            })
        } else {
            Ok(Cow::Borrowed(spelling))
        }
    }
}

impl crate::TokenStream {
    /// Decode a token using the exact source that issued this stream.
    pub fn literal<'s>(
        &self,
        source: &'s [u8],
        token: TokenId,
    ) -> Result<Literal<'s>, LiteralError> {
        let kind = self.kind(token);
        let flags = self.flags(token);
        let range = self.span(token);
        let spelling = source
            .get(range.start as usize..range.end as usize)
            .ok_or(LiteralError::Malformed)?;
        if flags.contains(TokenFlags::INVALID) {
            return Err(LiteralError::Malformed);
        }
        Ok(match kind {
            K::DecInt | K::DecFloat | K::BinInt | K::OctInt | K::HexInt | K::HexFloat => {
                Literal::Number { spelling, kind }
            },
            K::True => Literal::Bool(true),
            K::False => Literal::Bool(false),
            K::Null => Literal::Null,
            K::String => Literal::Bytes(quoted(spelling, b'"', flags)?),
            K::Char => {
                let bytes = quoted(spelling, b'\'', flags)?;
                let text =
                    std::str::from_utf8(&bytes).map_err(|_| LiteralError::CharacterScalar)?;
                let mut chars = text.chars();
                let character = chars.next().ok_or(LiteralError::CharacterScalar)?;
                if chars.next().is_some() {
                    return Err(LiteralError::CharacterScalar);
                }
                Literal::Character(character)
            },
            K::HereString => Literal::Bytes(here_string(spelling, flags)?),
            _ => return Err(LiteralError::NotLiteral),
        })
    }
}

/// Ignore separator bytes, borrowing the original when no conversion is needed.
pub fn normalize_number(spelling: &[u8]) -> Cow<'_, [u8]> {
    if spelling.contains(&b'_') {
        Cow::Owned(spelling.iter().copied().filter(|&b| b != b'_').collect())
    } else {
        Cow::Borrowed(spelling)
    }
}

fn quoted(spelling: &[u8], quote: u8, flags: TokenFlags) -> Result<Cow<'_, [u8]>, LiteralError> {
    let body = spelling
        .strip_prefix(&[quote])
        .and_then(|bytes| bytes.strip_suffix(&[quote]))
        .ok_or(LiteralError::Malformed)?;
    if !flags.contains(TokenFlags::HAS_ESCAPE) {
        return Ok(Cow::Borrowed(body));
    }
    decode_string_literal(spelling).map(Cow::Owned)
}

fn here_string(spelling: &[u8], flags: TokenFlags) -> Result<Cow<'_, [u8]>, LiteralError> {
    let header = spelling
        .iter()
        .position(|&b| matches!(b, b'\n' | b'\r'))
        .ok_or(LiteralError::Malformed)?;
    let terminator = spelling
        .iter()
        .rposition(|&b| matches!(b, b'\n' | b'\r'))
        .ok_or(LiteralError::Malformed)?
        + 1;
    let mut body_start = header + 1;
    if spelling[header] == b'\r' && spelling.get(body_start) == Some(&b'\n') {
        body_start += 1;
    }
    let body = spelling
        .get(body_start..terminator)
        .ok_or(LiteralError::Malformed)?;
    Ok(normalize_lines(
        body,
        flags.contains(TokenFlags::HEREDOC_CR),
    ))
}

fn normalize_lines(body: &[u8], crlf: bool) -> Cow<'_, [u8]> {
    if !crlf {
        return Cow::Borrowed(body);
    }
    let mut out = Vec::with_capacity(body.len());
    let mut bytes = body.iter().copied().peekable();
    while let Some(byte) = bytes.next() {
        match byte {
            b'\r' => {
                if bytes.peek() == Some(&b'\n') {
                    bytes.next();
                }
                out.extend_from_slice(b"\r\n");
            },
            b'\n' => out.extend_from_slice(b"\r\n"),
            _ => out.push(byte),
        }
    }
    Cow::Owned(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StringLiteralErrorKind {
    Unterminated,
    TrailingBackslash,
    EscapeDigits { escape: u8 },
    DecimalByteRange,
    UnicodeScalar,
    CharacterScalar,
    UnsupportedEscape { escape: u8 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StringLiteralError {
    pub kind: StringLiteralErrorKind,
    /// Byte offset in the complete literal, at the escape's backslash.
    pub offset: usize,
}

impl std::fmt::Display for StringLiteralError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            StringLiteralErrorKind::Unterminated => {
                formatter.write_str("unterminated quoted literal")
            },
            StringLiteralErrorKind::TrailingBackslash => {
                formatter.write_str("trailing backslash in quoted literal")
            },
            StringLiteralErrorKind::EscapeDigits { escape: b'x' } => {
                formatter.write_str("\\x escape requires exactly two hexadecimal digits")
            },
            StringLiteralErrorKind::EscapeDigits { escape: b'd' } => {
                formatter.write_str("\\d escape requires exactly three decimal digits")
            },
            StringLiteralErrorKind::EscapeDigits { escape } => write!(
                formatter,
                "\\{} escape requires exactly {} hexadecimal digits",
                char::from(escape),
                if escape == b'u' { 4 } else { 8 },
            ),
            StringLiteralErrorKind::DecimalByteRange => {
                formatter.write_str("\\d escape is outside the byte range")
            },
            StringLiteralErrorKind::UnicodeScalar => {
                formatter.write_str("Unicode escape is not a valid Unicode scalar")
            },
            StringLiteralErrorKind::CharacterScalar => {
                formatter.write_str("character literal must contain one Unicode scalar")
            },
            StringLiteralErrorKind::UnsupportedEscape { escape } => {
                write!(formatter, "unsupported escape \\{}", char::from(escape))
            },
        }
    }
}

impl std::error::Error for StringLiteralError {}

/// Check a quoted literal with the same decoder used to produce its byte value.
pub fn validate_string_literal(text: &[u8]) -> Result<(), StringLiteralError> {
    decode_string_literal_with(text, |_| {})
}

pub fn validate_character_literal(text: &[u8]) -> Result<(), StringLiteralError> {
    let bytes = decode_quoted_bytes(text)?;
    let mut characters = std::str::from_utf8(&bytes)
        .ok()
        .map(str::chars)
        .into_iter()
        .flatten();
    if characters.next().is_some() && characters.next().is_none() {
        Ok(())
    } else {
        Err(StringLiteralError {
            kind: StringLiteralErrorKind::CharacterScalar,
            offset: 0,
        })
    }
}

/// Decode a token for the flat syntax API. Consumers needing diagnostic kinds
/// and exact escape positions use [`crate::decode_string_literal`].
pub fn decode_string_literal(text: &[u8]) -> Result<Vec<u8>, LiteralError> {
    decode_quoted_bytes(text).map_err(|error| match error.kind {
        StringLiteralErrorKind::Unterminated => LiteralError::Malformed,
        _ => LiteralError::Escape {
            offset: error.offset as u32,
        },
    })
}

/// Decode a double-quoted string or single-quoted character spelling.
/// Values are bytes; Unicode escapes encode their scalar as UTF-8.
pub fn decode_quoted_bytes(text: &[u8]) -> Result<Vec<u8>, StringLiteralError> {
    let mut result = Vec::with_capacity(text.len().saturating_sub(2));
    decode_string_literal_with(text, |byte| result.push(byte))?;
    Ok(result)
}

/// Quote byte-valued string data as an ordinary Jai string literal.
pub fn quote_string_literal(bytes: &[u8]) -> String {
    let utf8 = std::str::from_utf8(bytes).is_ok();
    let mut result = Vec::with_capacity(bytes.len() + 2);
    result.push(b'"');
    for &byte in bytes {
        match byte {
            b'\n' => result.extend_from_slice(b"\\n"),
            b'\r' => result.extend_from_slice(b"\\r"),
            b'\t' => result.extend_from_slice(b"\\t"),
            b'\\' => result.extend_from_slice(b"\\\\"),
            b'"' => result.extend_from_slice(b"\\\""),
            byte if byte < 0x20 || byte >= 0x80 && !utf8 => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                result.extend_from_slice(&[
                    b'\\',
                    b'x',
                    HEX[usize::from(byte >> 4)],
                    HEX[usize::from(byte & 15)],
                ]);
            },
            byte => result.push(byte),
        }
    }
    result.push(b'"');
    String::from_utf8(result).expect("invalid UTF-8 bytes were escaped")
}

fn decode_string_literal_with(
    text: &[u8],
    mut emit: impl FnMut(u8),
) -> Result<(), StringLiteralError> {
    if text.len() < 2 || !matches!(text[0], b'"' | b'\'') || text.last() != text.first() {
        return Err(StringLiteralError {
            kind: StringLiteralErrorKind::Unterminated,
            offset: 0,
        });
    }
    let end = text.len() - 1;
    let mut index = 1;
    while index < end {
        if text[index] != b'\\' {
            emit(text[index]);
            index += 1;
            continue;
        }
        let offset = index;
        let error = |kind| StringLiteralError { kind, offset };
        index += 1;
        let escaped = *text
            .get(index)
            .filter(|_| index < end)
            .ok_or_else(|| error(StringLiteralErrorKind::TrailingBackslash))?;
        match escaped {
            b'a' | b'b' | b'e' | b'f' | b'n' | b'r' | b't' | b'v' | b'0' | b'\\' | b'"' | b'\'' => {
                emit(match escaped {
                    b'a' => 0x07,
                    b'b' => 0x08,
                    b'e' => 0x1B,
                    b'f' => 0x0C,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'v' => 0x0B,
                    b'0' => 0,
                    other => other,
                });
                index += 1;
            },
            // The formatter must still distinguish a literal percent from a slot.
            b'%' => {
                emit(b'\\');
                emit(b'%');
                index += 1;
            },
            b'x' | b'd' | b'u' | b'U' => {
                let (count, radix) = match escaped {
                    b'x' => (2, 16),
                    b'd' => (3, 10),
                    b'u' => (4, 16),
                    _ => (8, 16),
                };
                let value =
                    parse_fixed_digits(&text[index + 1..end], count, radix).ok_or_else(|| {
                        error(StringLiteralErrorKind::EscapeDigits { escape: escaped })
                    })?;
                match escaped {
                    b'x' => emit(value as u8),
                    b'd' => emit(
                        u8::try_from(value)
                            .map_err(|_| error(StringLiteralErrorKind::DecimalByteRange))?,
                    ),
                    _ => {
                        let character = char::from_u32(value)
                            .ok_or_else(|| error(StringLiteralErrorKind::UnicodeScalar))?;
                        let mut encoded = [0; 4];
                        for byte in character.encode_utf8(&mut encoded).bytes() {
                            emit(byte);
                        }
                    },
                }
                index += count + 1;
            },
            escape => return Err(error(StringLiteralErrorKind::UnsupportedEscape { escape })),
        }
    }
    Ok(())
}

fn parse_fixed_digits(bytes: &[u8], count: usize, radix: u32) -> Option<u32> {
    let mut value = 0u32;
    for &byte in bytes.get(..count)? {
        let digit = match byte {
            b'0'..=b'9' => u32::from(byte - b'0'),
            b'a'..=b'f' => u32::from(byte - b'a' + 10),
            b'A'..=b'F' => u32::from(byte - b'A' + 10),
            _ => return None,
        };
        if digit >= radix {
            return None;
        }
        value = value.checked_mul(radix)?.checked_add(digit)?;
    }
    Some(value)
}

/// Decode a complete note spelling, including the leading `@` in error offsets.
pub fn decode_note_text(spelling: &[u8]) -> Result<Vec<u8>, StringLiteralError> {
    let content = spelling.strip_prefix(b"@").ok_or(StringLiteralError {
        kind: StringLiteralErrorKind::Unterminated,
        offset: 0,
    })?;
    if content.starts_with(b"\"") {
        // Quoted notes use ordinary string escapes and multiline content.
        decode_quoted_bytes(content).map_err(|mut error| {
            error.offset += 1;
            error
        })
    } else {
        Ok(content.to_vec())
    }
}

/// Decode an exact lexer-issued `#string` token. Its closing delimiter and
/// indentation are not in the value; `,cr` normalizes line endings to CRLF.
pub fn decode_here_string_literal(text: &[u8]) -> Option<Vec<u8>> {
    let literal = crate::here_string::parse_here_string_literal(text).ok()?;
    (literal.token_end == text.len())
        .then(|| normalize_lines(&text[literal.body], literal.normalize_crlf).into_owned())
}

pub(crate) fn here_string_cr(header: &[u8]) -> bool {
    header.split(|&byte| byte == b',').any(|option| {
        option
            .trim_ascii_start()
            .split(u8::is_ascii_whitespace)
            .next()
            == Some(b"cr")
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IntegerLiteralError {
    NotInteger,
    Invalid,
    OutOfRange,
}

/// Decode a lexer-classified unsigned integer spelling to `u64`. This is for
/// consumers needing a bounded quantity, e.g. an array dimension. The token's
/// exact numeric spelling still supports wider semantic conversions.
pub fn decode_integer_literal(text: &[u8], kind: impl Into<K>) -> Result<u64, IntegerLiteralError> {
    integer_digits(text, kind.into(), |number: u64, radix, digit| {
        number
            .checked_mul(u64::from(radix))?
            .checked_add(u64::from(digit))
    })
}

/// The checker's full integer range. Keep the ordinary path in u64, with
/// one retry only for syntactically valid literals outside that range.
pub fn decode_wide_integer_literal(
    text: &[u8],
    kind: impl Into<K>,
) -> Result<u128, IntegerLiteralError> {
    let kind = kind.into();
    match decode_integer_literal(text, kind) {
        Err(IntegerLiteralError::OutOfRange) => {
            integer_digits(text, kind, |number: u128, radix, digit| {
                number
                    .checked_mul(u128::from(radix))?
                    .checked_add(u128::from(digit))
            })
        },
        result => result.map(u128::from),
    }
}

fn integer_digits<T: Default>(
    text: &[u8],
    kind: K,
    append: impl Fn(T, u32, u32) -> Option<T>,
) -> Result<T, IntegerLiteralError> {
    let (radix, marker) = match kind {
        K::DecInt => (10, None),
        K::BinInt => (2, Some(b'b')),
        K::OctInt => (8, Some(b'o')),
        K::HexInt => (16, Some(b'x')),
        _ => return Err(IntegerLiteralError::NotInteger),
    };
    let digits = if let Some(marker) = marker {
        let prefix = text
            .strip_prefix(b"0")
            .ok_or(IntegerLiteralError::Invalid)?;
        let skip = if marker == b'o' {
            0
        } else {
            prefix.iter().take_while(|&&byte| byte == b'_').count()
        };
        let Some((&spelling, digits)) = prefix.get(skip..).and_then(|tail| tail.split_first())
        else {
            return Err(IntegerLiteralError::Invalid);
        };
        if !spelling.eq_ignore_ascii_case(&marker) {
            return Err(IntegerLiteralError::Invalid);
        }
        digits
    } else {
        text
    };
    let mut value = Some(T::default());
    let mut has_digit = false;
    for &byte in digits.iter().filter(|&&byte| byte != b'_') {
        let digit = char::from(byte)
            .to_digit(radix)
            .ok_or(IntegerLiteralError::Invalid)?;
        has_digit = true;
        value = value.and_then(|number| append(number, radix, digit));
    }
    if !has_digit {
        return Err(IntegerLiteralError::Invalid);
    }
    value.ok_or(IntegerLiteralError::OutOfRange)
}

/// Owned numeric spelling for consumers needing a movable buffer.
pub fn normalize_number_literal(text: &[u8]) -> Vec<u8> {
    normalize_number(text).into_owned()
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum NumberKind {
    DecimalInteger,
    DecimalFloat,
    BinaryInteger,
    OctalInteger,
    HexInteger,
    HexFloat,
}

impl NumberKind {
    pub const fn from_token(kind: K) -> Option<Self> {
        Some(match kind {
            K::DecInt => Self::DecimalInteger,
            K::DecFloat => Self::DecimalFloat,
            K::BinInt => Self::BinaryInteger,
            K::OctInt => Self::OctalInteger,
            K::HexInt => Self::HexInteger,
            K::HexFloat => Self::HexFloat,
            _ => return None,
        })
    }
}

impl From<NumberKind> for K {
    fn from(kind: NumberKind) -> Self {
        match kind {
            NumberKind::DecimalInteger => K::DecInt,
            NumberKind::DecimalFloat => K::DecFloat,
            NumberKind::BinaryInteger => K::BinInt,
            NumberKind::OctalInteger => K::OctInt,
            NumberKind::HexInteger => K::HexInt,
            NumberKind::HexFloat => K::HexFloat,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        StringLiteralError, StringLiteralErrorKind, decode_quoted_bytes as decode_string_literal,
        quote_string_literal, validate_string_literal,
    };
    #[test]
    fn quoted_literals_preserve_bytes_and_all_ordinary_escapes() {
        for (source, expected) in [
            (
                br#""\x41\d065\u0041\U00000041\xFF""#.as_slice(),
                b"AAAA\xff".as_slice(),
            ),
            (
                br#""\d255\uFFFF\U0010FFFF""#,
                b"\xff\xef\xbf\xbf\xf4\x8f\xbf\xbf",
            ),
            (
                br#""\a\b\e\f\n\r\t\v\0\\\"\'\%""#,
                b"\x07\x08\x1b\x0c\n\r\t\x0b\0\\\"'\\%",
            ),
            (b"\"first\nsecond\"", b"first\nsecond"),
            ("\"é\"".as_bytes(), "é".as_bytes()),
            (b"\"a\xffb\"", b"a\xffb"),
            (br#"'\x41'"#, b"A"),
        ] {
            assert_eq!(
                decode_string_literal(source).unwrap(),
                expected,
                "{source:?}"
            );
        }
    }

    #[test]
    fn quoted_string_renderer_roundtrips_source_bytes() {
        for bytes in [
            b"plain text".as_slice(),
            "Jai \"defaults\" \\\nπ".as_bytes(),
            b"control:\0\x07\x1b",
            b"invalid utf8:\xff\x80",
        ] {
            assert_eq!(
                decode_string_literal(quote_string_literal(bytes).as_bytes()).unwrap(),
                bytes
            );
        }
    }

    #[test]
    fn decoding_errors_retain_escape_kind_and_source_byte_offset() {
        for (source, kind, offset) in [
            (
                br#""ok\xZ1""#.as_slice(),
                StringLiteralErrorKind::EscapeDigits { escape: b'x' },
                3,
            ),
            (
                br#""\d25""#,
                StringLiteralErrorKind::EscapeDigits { escape: b'd' },
                1,
            ),
            (
                br#""\uXYZ0""#,
                StringLiteralErrorKind::EscapeDigits { escape: b'u' },
                1,
            ),
            (
                br#""\U0000000G""#,
                StringLiteralErrorKind::EscapeDigits { escape: b'U' },
                1,
            ),
            (br#""\d256""#, StringLiteralErrorKind::DecimalByteRange, 1),
            (br#""\uD800""#, StringLiteralErrorKind::UnicodeScalar, 1),
            (br#""\U00110000""#, StringLiteralErrorKind::UnicodeScalar, 1),
            (
                br#""\q""#,
                StringLiteralErrorKind::UnsupportedEscape { escape: b'q' },
                1,
            ),
            (b"\"end\\\"", StringLiteralErrorKind::TrailingBackslash, 4),
            (b"not quoted", StringLiteralErrorKind::Unterminated, 0),
        ] {
            assert_eq!(
                decode_string_literal(source),
                Err(StringLiteralError { kind, offset })
            );
        }
    }

    #[test]
    fn validation_and_decoding_share_quoted_literal_rules() {
        for source in [
            br#""\x41\d255\u03c0\U0001F600""#.as_slice(),
            b"\"arbitrary \xff bytes\"",
            b"\"multi\nline\"",
            br#"'\x41'"#,
        ] {
            assert_eq!(
                validate_string_literal(source),
                decode_string_literal(source).map(|_| ())
            );
        }
    }
}
