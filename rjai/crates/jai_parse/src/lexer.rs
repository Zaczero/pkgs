//! ASCII-first tokenization and single-pass delimiter pairing. Comments and
//! here strings consume their delimiters in the lexer, so their contents never
//! enter the parser's bracket stack.

use std::borrow::Cow;

use jai_base::{FileId, TextRange};
use jai_core::{Diag, DiagSeverity};
use smallvec::SmallVec;

use crate::token::{
    OpenerId, TokenFlags, TokenId, TokenKind as K, TokenStream, directive, keyword, punctuation,
};

/// Can this decoded spelling appear as a name without quotes or escapes?
/// This is stricter than the payload of an escaped or backticked identifier.
pub fn is_plain_identifier(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|c| c == '_' || unicode_ident::is_xid_start(c))
        && chars.all(unicode_ident::is_xid_continue)
        && keyword(text.as_bytes()).is_name()
}

/// Tokens paired with their source bytes. Use `parse_outline_owned` when the
/// syntax product needs to own an allocation.
pub struct Lexed<'a> {
    file: FileId,
    source: &'a [u8],
    tokens: TokenStream,
}

impl Lexed<'_> {
    pub fn file(&self) -> FileId {
        self.file
    }
    pub fn source(&self) -> &[u8] {
        self.source
    }
    pub(crate) fn into_tokens(self) -> TokenStream {
        self.tokens
    }
    /// A zero-copy byte window. Returns `None` for reversed or out-of-bounds ranges.
    pub fn span_text(&self, span: TextRange) -> Option<&[u8]> {
        self.source().get(span.start as usize..span.end as usize)
    }
    pub fn tokens(&self) -> &TokenStream {
        &self.tokens
    }
    pub fn diagnostics(&self) -> &[Diag] {
        &self.tokens.lexical
    }
    pub fn text(&self, id: TokenId) -> &[u8] {
        self.span_text(self.tokens.span(id))
            .expect("lexer-issued span")
    }

    /// The spelling of a name with lexical continuations and caller-escape
    /// marks removed. Ordinary names borrow the original allocation.
    pub fn identifier_text(&self, id: TokenId) -> Option<Cow<'_, str>> {
        self.tokens.identifier_text(self.source, id)
    }
}

impl TokenStream {
    /// Resolve a name in its original source, removing caller marks and lexical
    /// continuations. Ordinary names borrow directly from the source bytes.
    pub fn identifier_text<'a>(&self, source: &'a [u8], id: TokenId) -> Option<Cow<'a, str>> {
        let kind = self.kind(id);
        if !kind.is_name() && kind != K::Remove {
            return None;
        }
        let range = self.span(id);
        let raw = source.get(range.start as usize..range.end as usize)?;
        let spelling = &raw[raw.iter().take_while(|&&byte| byte == b'`').count()..];
        let flags = self.flags(id);
        if flags.contains(TokenFlags::INVALID) {
            return None;
        }
        if flags.contains(TokenFlags::HAS_ESCAPE) {
            identifier_continuation_text(spelling)
        } else {
            std::str::from_utf8(spelling).ok().map(Cow::Borrowed)
        }
    }
}

/// The source is borrowed; no I/O, trivia nodes or per-token allocations.
/// Source larger than the `u32` byte coordinate domain is diagnosed rather
/// than silently truncated.
pub fn lex(file: FileId, source: &[u8]) -> Lexed<'_> {
    let mut diagnostics = Vec::new();
    let mut tokens = tokenize(source, &mut |issue: LexIssue| {
        diagnostics.push(issue.in_file(file))
    });
    if !diagnostics.is_empty() {
        diagnostics.sort_by_key(|diag| diag.location);
        tokens.lexical = diagnostics.into_boxed_slice();
    }
    Lexed {
        file,
        source,
        tokens,
    }
}

/// Tokenize a source buffer before it has a file owner. Relative diagnostics
/// retain the syntax identity and structured arguments for later placement.
pub fn lex_relative(source: &[u8]) -> (TokenStream, Vec<jai_base::Diagnostic>) {
    let mut diagnostics = Vec::new();
    let tokens = tokenize(source, &mut |issue| diagnostics.push(issue.relative()));
    (tokens, diagnostics)
}

struct LexIssue {
    range: TextRange,
    code: &'static str,
    message: String,
    number: Option<crate::number::NumberLiteralErrorKind>,
    relative: Option<(TextRange, &'static str)>,
}

impl LexIssue {
    fn in_file(self, file: FileId) -> Diag {
        Diag {
            location: Some((file, self.range)),
            severity: DiagSeverity::Error,
            code: self.code,
            message: self.message,
            label: None,
            notes: Vec::new(),
        }
    }
    fn relative(self) -> jai_base::Diagnostic {
        use jai_base::{
            Diagnostic, DiagnosticCode as Code, DiagnosticIdentity as Identity,
            DiagnosticIdentityKind as Kind, Severity,
        };
        let (range, message) = self
            .relative
            .map_or((self.range, self.message), |(range, msg)| {
                (range, msg.into())
            });
        let mut d = Diagnostic::new(Severity::Error, range, message);
        let (kind, code) = match self.code {
            "NUMBER" => (Kind::SyntaxInvalidNumber, None),
            "INVALID_UTF8" => (Kind::SyntaxInvalidUtf8, Some(Code::SYNTAX_INVALID_UTF8)),
            "STRING" | "STRING_ESCAPE" | "HERE_STRING" | "COMMENT" => {
                (Kind::SyntaxInvalidString, Some(Code::SYNTAX_INVALID_STRING))
            },
            _ => return d,
        };
        d.code = code;
        d = d.with_identity(Identity::from_kind(kind));
        if let Some((radix, missing)) = self.number.and_then(|k| k.digit_error()) {
            use jai_base::DiagnosticArgument as A;
            d = d.with_arguments([
                A::name(radix),
                A::operation(if missing {
                    "missing-digits"
                } else {
                    "invalid-digits"
                }),
            ]);
        }
        d
    }
}

fn tokenize(source: &[u8], report: &mut dyn FnMut(LexIssue)) -> TokenStream {
    // Leave one token ID for EOF even if every byte is one token.
    let representable = source.len() < u32::MAX as usize;
    let mut lexer = Lexer {
        report,
        source,
        tokens: TokenStream::with_capacity(if representable {
            source.len() / 5 + 1
        } else {
            1
        }),
        at: 0,
        pending: TokenFlags::empty(),
        brackets: SmallVec::new(),
    };
    if !representable {
        lexer.issue(
            0,
            0,
            "SOURCE_SIZE",
            "Jai source exceeds the 32-bit byte-coordinate domain",
        );
    } else {
        while lexer.at < source.len() {
            lexer.step();
        }
    }
    lexer.emit(K::Eof, lexer.at, TokenFlags::empty());
    lexer.tokens
}

struct Lexer<'a> {
    report: &'a mut dyn FnMut(LexIssue),
    source: &'a [u8],
    tokens: TokenStream,
    at: usize,
    pending: TokenFlags,
    brackets: SmallVec<[(K, OpenerId); 16]>,
}

const SPACE: u8 = 1;
const HEAD: u8 = 2;
const DIGIT: u8 = 4;
const BYTE_CLASS: [u8; 256] = {
    let mut t = [0; 256];
    let mut n = 0;
    while n < 128 {
        let b = n as u8;
        t[n] = if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0B | 0x0C) {
            SPACE
        } else if b.is_ascii_alphabetic() || b == b'_' {
            HEAD
        } else if b.is_ascii_digit() {
            DIGIT
        } else {
            0
        };
        n += 1;
    }
    t
};

impl<'a> Lexer<'a> {
    fn source(&self) -> &'a [u8] {
        self.source
    }
    fn byte(&self) -> Option<u8> {
        self.source().get(self.at).copied()
    }
    fn issue(&mut self, start: usize, end: usize, code: &'static str, message: impl Into<String>) {
        (self.report)(LexIssue {
            range: TextRange::new(start, end),
            code,
            message: message.into(),
            number: None,
            relative: None,
        });
    }
    fn emit(&mut self, kind: K, start: usize, flags: TokenFlags) {
        let id = self
            .tokens
            .push(kind, TextRange::new(start, self.at), flags | self.pending);
        self.pending = TokenFlags::empty();
        if let Some(close) = kind.expected_close() {
            self.brackets.push((close, self.tokens.open(id)));
        } else if self
            .brackets
            .last()
            .is_some_and(|(close, _)| *close == kind)
        {
            let (_, open) = self.brackets.pop().expect("matching opener");
            self.tokens.link(open, id);
        }
    }
    fn step(&mut self) {
        let source = self.source();
        let start = self.at;
        let bytes = &source[start..];
        let b = bytes[0];
        let class = BYTE_CLASS[b as usize];
        if class == SPACE {
            self.space();
            return;
        }
        if class == HEAD
            || (b >= 128 && scalar(bytes).is_some_and(|(ch, _)| unicode_ident::is_xid_start(ch)))
        {
            let flags = self.identifier();
            let text = &source[start..self.at];
            let kind = if flags.contains(TokenFlags::HAS_ESCAPE) {
                escaped_keyword(text)
            } else {
                keyword(text)
            };
            self.emit(kind, start, flags);
            return;
        }
        if class == DIGIT || (b == b'.' && bytes.get(1).is_some_and(u8::is_ascii_digit)) {
            let (kind, flags) = self.number();
            self.emit(kind, start, flags);
            return;
        }
        let mut flags = TokenFlags::empty();
        let kind = match b {
            b'/' | b'#' if bytes.starts_with(b"//") || (start == 0 && bytes.starts_with(b"#!")) => {
                self.at += 2 + until(&bytes[2..], *b"\n\r");
                return;
            },
            b'/' if bytes.starts_with(b"/*") => {
                self.block_comment();
                return;
            },
            b'"' | b'\'' => {
                flags = self.quoted(b);
                if b == b'"' { K::String } else { K::Char }
            },
            b'`' => {
                self.at += 1;
                while self.byte() == Some(b'`') {
                    self.at += 1;
                }
                let head = self.at;
                flags = self.identifier();
                if self.at == head {
                    flags |= TokenFlags::INVALID;
                    self.issue(
                        start,
                        self.at,
                        "IDENTIFIER",
                        "backtick requires an identifier",
                    );
                }
                match &source[head..self.at] {
                    b"return" => K::BacktickReturn,
                    b"defer" => K::BacktickDefer,
                    b"break" => K::BacktickBreak,
                    b"continue" => K::BacktickContinue,
                    b"remove" => K::BacktickRemove,
                    b"push_context" => K::BacktickPushContext,
                    _ => K::BacktickIdent,
                }
            },
            b'#' => {
                let mut head = self.at + 1;
                while source.get(head).is_some_and(|b| matches!(b, b' ' | b'\t')) {
                    head += 1;
                }
                if !source
                    .get(head)
                    .is_some_and(|&b| BYTE_CLASS[b as usize] == HEAD)
                    && !scalar(&source[head..])
                        .is_some_and(|(ch, _)| unicode_ident::is_xid_start(ch))
                {
                    self.at += 1;
                    self.emit(K::DirUnknown, start, flags);
                    return;
                }
                self.at = head;
                flags = self.identifier();
                let kind = directive(&source[head..self.at]);
                if kind == K::DirString {
                    flags |= self.here_string(start);
                    K::HereString
                } else {
                    kind
                }
            },
            b'.' if bytes.starts_with(b".*=") => {
                // The star belongs to the postfix dereference, not `*=`.
                self.at += 1;
                self.emit(K::Dot, start, flags);
                let star = self.at;
                self.at += 1;
                self.emit(K::Star, star, flags);
                return;
            },
            b'@' => {
                self.at += 1;
                if self.byte() == Some(b'"') {
                    flags = self.quoted(b'"');
                } else {
                    loop {
                        flags |= self.identifier();
                        if self.byte() != Some(b':') {
                            break;
                        }
                        self.at += 1;
                    }
                }
                K::Note
            },
            0 => return self.invalid_character(start, 1),
            128.. => match scalar(bytes) {
                Some((ch, width)) if ch.is_whitespace() => {
                    self.at += width;
                    return;
                },
                Some(('\u{feff}' | '\u{200b}', width)) => {
                    return self.invalid_character(start, width);
                },
                Some((_, width)) => {
                    self.at += width;
                    K::Punctuation
                },
                None => return self.invalid_character(start, 1),
            },
            _ => {
                let (kind, width) = punctuation(bytes);
                self.at += width;
                kind
            },
        };
        self.emit(kind, start, flags);
    }

    fn invalid_character(&mut self, start: usize, width: usize) {
        self.at += width;
        let (code, message) = invalid_character(&self.source[start..self.at]);
        self.issue(start, self.at, code, message);
        self.emit(K::Invalid, start, TokenFlags::INVALID);
    }

    fn space(&mut self) {
        let source = self.source();
        // Common short gaps stay scalar. Wide reads skip indentation without
        // aliasing or alignment assumptions; newline is checked on each batch.
        for _ in 0..3 {
            let Some(b) = self.byte().filter(|&b| BYTE_CLASS[b as usize] == SPACE) else {
                return;
            };
            self.pending.set(
                TokenFlags::NEWLINE_BEFORE,
                self.pending.contains(TokenFlags::NEWLINE_BEFORE) || matches!(b, b'\n' | b'\r'),
            );
            self.at += 1;
        }
        while let Some(bytes) = source.get(self.at..self.at + 8) {
            let word = u64::from_le_bytes(bytes.try_into().expect("eight lanes"));
            if word == repeated(b' ') || word == repeated(b'\t') {
                self.at += 8;
            } else {
                break;
            }
        }
        while let Some(b) = self.byte().filter(|&b| BYTE_CLASS[b as usize] == SPACE) {
            self.pending |= if matches!(b, b'\n' | b'\r') {
                TokenFlags::NEWLINE_BEFORE
            } else {
                TokenFlags::empty()
            };
            self.at += 1;
        }
    }

    fn identifier(&mut self) -> TokenFlags {
        let source = self.source();
        let mut at = self.at;
        let mut flags = TokenFlags::empty();
        while let Some(b) = source.get(at).copied() {
            match BYTE_CLASS[b as usize] {
                class if class & (HEAD | DIGIT) != 0 => at += 1,
                _ if b == b'\\' => {
                    flags |= TokenFlags::HAS_ESCAPE;
                    at += 1;
                    while matches!(source.get(at), Some(b' ' | b'\t')) {
                        at += 1;
                    }
                },
                _ if b >= 128 => {
                    let Some((ch, width)) = scalar(&source[at..]) else {
                        break;
                    };
                    if !unicode_ident::is_xid_continue(ch) {
                        break;
                    }
                    at += width;
                },
                _ => break,
            }
        }
        self.at = at;
        flags
    }

    fn block_comment(&mut self) {
        let source = self.source();
        let start = self.at;
        self.at += 2;
        let mut depth = 1;
        while self.at < source.len() {
            let step = until(&source[self.at..], *b"/*\n\r");
            self.at += step;
            let rest = &source[self.at..];
            if rest.starts_with(b"/*") {
                depth += 1;
                self.at += 2;
            } else if rest.starts_with(b"*/") {
                depth -= 1;
                self.at += 2;
                if depth == 0 {
                    return;
                }
            } else if let Some(&next) = rest.first() {
                if matches!(next, b'\r' | b'\n') {
                    self.pending |= TokenFlags::NEWLINE_BEFORE;
                }
                self.at += 1;
            }
        }
        self.pending |= TokenFlags::UNTERMINATED;
        (self.report)(LexIssue {
            range: TextRange::new(start, start + 2),
            code: "COMMENT",
            message: "unterminated block comment; expected `*/`".into(),
            number: None,
            relative: None,
        });
    }

    fn quoted(&mut self, quote: u8) -> TokenFlags {
        let source = self.source();
        let start = self.at;
        self.at += 1;
        let mut flags = TokenFlags::empty();
        while self.at < source.len() {
            self.at += if quote == b'\'' {
                until(&source[self.at..], [quote, b'\\', b'\n', b'\r'])
            } else {
                until(&source[self.at..], [quote, b'\\'])
            };
            match self.byte() {
                Some(b) if b == quote => {
                    self.at += 1;
                    let spelling = &source[start..self.at];
                    let validation = if quote == b'\'' {
                        crate::literal::validate_character_literal(spelling)
                    } else if flags.contains(TokenFlags::HAS_ESCAPE) {
                        crate::literal::validate_string_literal(spelling)
                    } else {
                        Ok(())
                    };
                    if let Err(error) = validation {
                        let (lo, hi, code) =
                            if error.kind == crate::StringLiteralErrorKind::CharacterScalar {
                                (start, self.at, "STRING")
                            } else {
                                (
                                    start + error.offset,
                                    escape_end(source, start + error.offset, self.at - 1),
                                    "STRING_ESCAPE",
                                )
                            };
                        self.issue(lo, hi, code, error.to_string());
                        flags |= TokenFlags::INVALID;
                    }
                    return flags;
                },
                Some(b'\\') => {
                    flags |= TokenFlags::HAS_ESCAPE;
                    self.at = (self.at + 2).min(source.len());
                },
                _ => break,
            }
        }
        (self.report)(LexIssue {
            range: TextRange::new(start, start + 1),
            code: "STRING",
            message: if quote == b'"' {
                "unterminated string literal; expected `\"`"
            } else {
                "unterminated character literal; expected `'`"
            }
            .into(),
            number: None,
            relative: Some((TextRange::new(start, start + 1), "unterminated literal")),
        });
        flags | TokenFlags::INVALID | TokenFlags::UNTERMINATED
    }

    fn here_string(&mut self, start: usize) -> TokenFlags {
        use crate::here_string::{HereStringLiteralErrorKind as E, parse_here_string_literal};
        let source = &self.source[start..];
        match parse_here_string_literal(source) {
            Ok(lit) => {
                self.at = start + lit.token_end;
                if lit.normalize_crlf {
                    TokenFlags::HEREDOC_CR
                } else {
                    TokenFlags::empty()
                }
            },
            Err(e) => {
                self.at = start + e.token_end;
                let range = TextRange::new(start + e.range.start, start + e.range.end);
                let msg = match e.kind {
                    E::MissingDelimiter => "#string requires a delimiter",
                    E::InvalidDelimiter => "#string requires a delimiter identifier",
                    E::Unterminated => "unterminated #string literal",
                };
                let message = if e.kind == E::Unterminated {
                    let delimiter = &source[e.range];
                    format!(
                        "{msg}; expected closing delimiter `{}`",
                        String::from_utf8_lossy(delimiter)
                    )
                } else {
                    msg.into()
                };
                (self.report)(LexIssue {
                    range,
                    code: "HERE_STRING",
                    message,
                    number: None,
                    relative: Some((range, msg)),
                });
                if e.kind == E::Unterminated {
                    TokenFlags::INVALID | TokenFlags::UNTERMINATED
                } else {
                    TokenFlags::INVALID
                }
            },
        }
    }

    fn number(&mut self) -> (K, TokenFlags) {
        let start = self.at;
        let (len, kind, validation) = crate::number::scan_number(&self.source[self.at..]);
        self.at += len;
        if let Err(error) = validation {
            let range = error.range(TextRange::new(start, self.at));
            (self.report)(LexIssue {
                range,
                code: "NUMBER",
                message: error.to_string(),
                number: Some(error.kind),
                relative: None,
            });
            (kind.into(), TokenFlags::INVALID)
        } else {
            (kind.into(), TokenFlags::empty())
        }
    }
}

pub(crate) fn invalid_character(bytes: &[u8]) -> (&'static str, String) {
    match bytes {
        [0] => ("INVALID_UTF8", "NUL outside a literal".into()),
        b"\xef\xbb\xbf" => (
            "CHARACTER",
            "unexpected UTF-8 byte order mark (U+FEFF); save as UTF-8 without a BOM".into(),
        ),
        b"\xe2\x80\x8b" => (
            "CHARACTER",
            "unexpected zero-width space (U+200B); remove it".into(),
        ),
        _ => (
            "INVALID_UTF8",
            format!("invalid UTF-8 byte 0x{:02X}", bytes[0]),
        ),
    }
}

fn scalar(bytes: &[u8]) -> Option<(char, usize)> {
    let width = match *bytes.first()? {
        0..=127 => 1,
        0xC2..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF4 => 4,
        _ => return None,
    };
    Some((
        std::str::from_utf8(bytes.get(..width)?)
            .ok()?
            .chars()
            .next()?,
        width,
    ))
}

fn escaped_keyword(text: &[u8]) -> K {
    let mut out = [0; 16];
    let mut len = 0;
    for (index, byte) in canonical_name_bytes(text).enumerate() {
        let Some(slot) = out.get_mut(index) else {
            return K::EscapedIdent;
        };
        *slot = byte;
        len = index + 1;
    }
    match keyword(&out[..len]) {
        K::Ident => K::EscapedIdent,
        kind => kind,
    }
}

/// Remove continuations from an already recognized identifier spelling.
/// Unlike token lookup, this preserves leading caller escape marks.
pub fn identifier_continuation_text(spelling: &[u8]) -> Option<Cow<'_, str>> {
    if spelling.contains(&b'\\') {
        String::from_utf8(canonical_name_bytes(spelling).collect())
            .ok()
            .map(Cow::Owned)
    } else {
        std::str::from_utf8(spelling).ok().map(Cow::Borrowed)
    }
}

fn canonical_name_bytes(text: &[u8]) -> impl Iterator<Item = u8> + '_ {
    let mut bytes = text.iter().copied().peekable();
    std::iter::from_fn(move || {
        loop {
            let byte = bytes.next()?;
            if byte != b'\\' {
                return Some(byte);
            }
            while bytes.next_if(|&b| matches!(b, b' ' | b'\t')).is_some() {}
        }
    })
}

const fn repeated(byte: u8) -> u64 {
    u64::from_le_bytes([byte; 8])
}

/// Finds one of a small compile-time set of ASCII bytes. The SWAR test is
/// only used as an existence test; scalar refinement returns the exact lane.
fn until<const N: usize>(bytes: &[u8], needles: [u8; N]) -> usize {
    let mut at = 0;
    let (chunks, tail) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        if needles.iter().any(|&needle| {
            let diff = word ^ repeated(needle);
            diff.wrapping_sub(repeated(1)) & !diff & repeated(0x80) != 0
        }) {
            return at
                + chunk
                    .iter()
                    .position(|b| needles.contains(b))
                    .expect("detected lane");
        }
        at += 8;
    }
    at + tail
        .iter()
        .position(|b| needles.contains(b))
        .unwrap_or(tail.len())
}

// Include the first invalid digit, but not a following character or closing quote.
fn escape_end(source: &[u8], start: usize, end: usize) -> usize {
    let mut at = (start + 1).min(end);
    let Some((ch, width)) = scalar(&source[at..end]) else {
        return (at + 1).min(end);
    };
    at += width;
    let (digits, radix) = match ch {
        'x' => (2, 16),
        'd' => (3, 10),
        'u' => (4, 16),
        'U' => (8, 16),
        _ => return at,
    };
    for _ in 0..digits {
        let Some((digit, width)) = scalar(&source[at..end]) else {
            return (at + 1).min(end);
        };
        at += width;
        if !digit.is_digit(radix) {
            break;
        }
    }
    at
}
