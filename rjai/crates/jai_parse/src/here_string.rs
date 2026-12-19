//! Delimiter scanning and recovery for Jai here strings.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HereStringLiteralErrorKind {
    MissingDelimiter,
    InvalidDelimiter,
    Unterminated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HereStringLiteralError {
    pub kind: HereStringLiteralErrorKind,
    pub token_end: usize,
    pub range: std::ops::Range<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedHereStringLiteral {
    pub token_end: usize,
    pub(crate) body: std::ops::Range<usize>,
    pub(crate) normalize_crlf: bool,
}

/// `#string` accepts the same horizontal spacing after `#` as other
/// directives; `,cr` requests CRLF normalization and the final header word is
/// the delimiter identifier.
pub fn parse_here_string_literal(
    source: &[u8],
) -> Result<ParsedHereStringLiteral, HereStringLiteralError> {
    let mut marker_end = 1;
    while source
        .get(marker_end)
        .is_some_and(|byte| matches!(byte, b' ' | b'\t'))
    {
        marker_end += 1;
    }
    if !source
        .get(marker_end..)
        .is_some_and(|suffix| suffix.starts_with(b"string"))
    {
        return Err(HereStringLiteralError {
            kind: HereStringLiteralErrorKind::MissingDelimiter,
            token_end: source.len(),
            range: 0..source.len(),
        });
    }
    marker_end += b"string".len();

    let header_end = source
        .iter()
        .position(|byte| matches!(byte, b'\n' | b'\r'))
        .unwrap_or(source.len());
    let header = &source[marker_end..header_end];
    let normalize_crlf = crate::literal::here_string_cr(header);
    let delimiter_end = header
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(header.len(), |index| index + 1);
    let delimiter_start = header[..delimiter_end]
        .iter()
        .rposition(u8::is_ascii_whitespace)
        .map_or(0, |index| index + 1);
    let delimiter = &header[delimiter_start..delimiter_end];
    let scan_delimiter = header
        .split(|byte| byte.is_ascii_whitespace() || matches!(*byte, b',' | b'\\' | b'%'))
        .rfind(|part| !part.is_empty())
        .unwrap_or_default();
    if scan_delimiter.is_empty() {
        return Err(HereStringLiteralError {
            kind: HereStringLiteralErrorKind::MissingDelimiter,
            token_end: header_end,
            range: 0..marker_end,
        });
    }
    let invalid_delimiter = delimiter.is_empty()
        || delimiter
            .iter()
            .any(|byte| matches!(*byte, b',' | b'\\' | b'%'));

    let mut body_start = header_end;
    if source.get(body_start) == Some(&b'\r') {
        body_start += 1;
        if source.get(body_start) == Some(&b'\n') {
            body_start += 1;
        }
    } else if source.get(body_start) == Some(&b'\n') {
        body_start += 1;
    }

    let mut cursor = body_start;
    while cursor < source.len() {
        let line_start = cursor;
        while cursor < source.len() && !matches!(source[cursor], b'\n' | b'\r') {
            cursor += 1;
        }
        let line = &source[line_start..cursor];
        let indentation = line
            .iter()
            .position(|byte| !byte.is_ascii_whitespace())
            .unwrap_or(line.len());
        let remainder = &line[indentation..];
        let suffix = remainder.get(scan_delimiter.len()..).unwrap_or_default();
        if remainder.starts_with(scan_delimiter)
            && (suffix.iter().all(u8::is_ascii_whitespace)
                || [b"==".as_slice(), b"!=", b"<=", b">=", b"<", b">"]
                    .iter()
                    .any(|op| suffix.trim_ascii_start().starts_with(op))
                || suffix
                    .first()
                    .is_some_and(|byte| matches!(*byte, b';' | b',' | b')' | b']' | b'}')))
        {
            let token_end = line_start + indentation + scan_delimiter.len();
            if invalid_delimiter {
                return Err(HereStringLiteralError {
                    kind: HereStringLiteralErrorKind::InvalidDelimiter,
                    token_end,
                    range: 0..token_end,
                });
            }
            return Ok(ParsedHereStringLiteral {
                token_end,
                body: body_start..line_start,
                normalize_crlf,
            });
        }
        if cursor == source.len() {
            break;
        }
        if source[cursor] == b'\r' {
            cursor += 1;
            if source.get(cursor) == Some(&b'\n') {
                cursor += 1;
            }
        } else {
            cursor += 1;
        }
    }
    Err(HereStringLiteralError {
        kind: HereStringLiteralErrorKind::Unterminated,
        token_end: source.len(),
        range: marker_end + delimiter_start..marker_end + delimiter_end,
    })
}
