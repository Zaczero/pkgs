//! Token vocabulary and zero-copy ranges. Trivia is not materialized; byte
//! gaps remain available from the source for tools that need it.

use jai_base::TextRange;
use jai_core::{Diag, IndexVec, define_index};

define_index!(pub struct TokenId, unordered);

macro_rules! vocabulary {
    ($($kw:ident = $word:literal),+; $($punct:ident = $mark:literal),+;
     $($token:ident: $dir:ident = $head:literal $(| $alias:literal)?),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[repr(u8)]
        pub enum TokenKind {
            Eof, Invalid, Ident, EscapedIdent, BacktickIdent, BacktickDefer,
            BacktickReturn, BacktickPushContext, BacktickBreak, BacktickContinue, BacktickRemove, Note, DecInt, DecFloat, BinInt,
            OctInt, HexInt, HexFloat, String, HereString, Char, Punctuation,
            DirUnknown, $($kw),+, $($punct),+, $($token),+
        }
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
        pub enum DirectiveKind { $($dir),+, Unknown }

        #[test]
        fn editor_keywords_match_lexer() {
            // An array of string literals is both JSON for the editor and a Rust expression.
            assert_eq!(include!("keywords.json"), [$($word),+]);
        }

        impl DirectiveKind {
            /// Resolve a directive head including `#`, excluding any whitespace or payload.
            pub fn from_spelling(head: &[u8]) -> Self {
                head.strip_prefix(b"#").map_or(Self::Unknown, |name| directive(name).directive_kind())
            }
            /// Canonical source spelling, even if the token used an alias.
            pub const fn canonical_name(self) -> Option<&'static str> {
                match self { $(Self::$dir => Some(concat!("#", $head)),)+ Self::Unknown => None }
            }
        }
        impl TokenKind {
            pub const fn is_directive(self) -> bool {
                matches!(self, Self::DirUnknown $(| Self::$token)+)
            }
            pub const fn directive_kind(self) -> DirectiveKind {
                match self { $(Self::$token => DirectiveKind::$dir,)+ _ => DirectiveKind::Unknown }
            }
            pub const fn spelling(self) -> Option<&'static str> {
                match self { $(Self::$kw => Some($word),)+ $(Self::$punct => Some($mark),)+ _ => self.directive_kind().canonical_name() }
            }
        }
        #[allow(non_upper_case_globals, reason = "byte-pattern constants reuse token variant names")]
        pub(super) fn keyword(text: &[u8]) -> TokenKind {
            $(const $kw: &[u8] = $word.as_bytes();)+
            match text { $($kw => TokenKind::$kw,)+ _ => TokenKind::Ident }
        }
        #[allow(non_upper_case_globals, reason = "byte-pattern constants reuse token variant names")]
        pub(super) fn directive(text: &[u8]) -> TokenKind {
            $(const $token: &[u8] = $head.as_bytes();)+
            match text {
                $($token => TokenKind::$token, $(alias if alias == $alias.as_bytes() => TokenKind::$token,)?)+
                _ => TokenKind::DirUnknown
            }
        }
    }
}

vocabulary! {
    Struct = "struct",
    Union = "union",
    Enum = "enum",
    EnumFlags = "enum_flags",
    Interface = "interface",
    Operator = "operator",
    Using = "using",
    For = "for",
    While = "while",
    If = "if",
    Ifx = "ifx",
    Then = "then",
    Else = "else",
    Case = "case",
    Return = "return",
    Defer = "defer",
    Break = "break",
    Continue = "continue",
    Remove = "remove",
    Cast = "cast",
    PushContext = "push_context",
    True = "true",
    False = "false",
    Null = "null";
    LParen = "(",
    RParen = ")",
    LBracket = "[",
    RBracket = "]",
    LBrace = "{",
    RBrace = "}",
    Semi = ";",
    Comma = ",",
    Question = "?",
    Colon = ":",
    RotLAssign = "<<<=",
    RotRAssign = ">>>=",
    TripleEq = "===",
    RotL = "<<<",
    RotR = ">>>",
    LogicalAndAssign = "&&=",
    LogicalOrAssign = "||=",
    DotDot = "..",
    ColonColon = "::",
    ColonEq = ":=",
    EqEq = "==",
    NotEq = "!=",
    LessEq = "<=",
    GreaterEq = ">=",
    Arrow = "->",
    FatArrow = "=>",
    Uninit = "---",
    Increment = "++",
    Decrement = "--",
    DollarDollar = "$$",
    Dollar = "$",
    CommaComma = ",,",
    AddAssign = "+=",
    SubAssign = "-=",
    MulAssign = "*=",
    DivAssign = "/=",
    ModAssign = "%=",
    AndAssign = "&=",
    OrAssign = "|=",
    XorAssign = "^=",
    ShlAssign = "<<=",
    ShrAssign = ">>=",
    LogicalAnd = "&&",
    LogicalOr = "||",
    Shl = "<<",
    Shr = ">>",
    DotBrace = ".{",
    DotBracket = ".[",
    Plus = "+",
    Minus = "-",
    Star = "*",
    Slash = "/",
    Percent = "%",
    Less = "<",
    Greater = ">",
    Eq = "=",
    Amp = "&",
    Pipe = "|",
    Caret = "^",
    Tilde = "~",
    Bang = "!",
    Dot = ".";
    // Variant order is the serialized Compiler directive vocabulary. Append; do not reorder.
    DirImport: Import = "import",
    DirLoad: Load = "load",
    DirIf: If = "if",
    DirIfx: Ifx = "ifx",
    DirComplete: Complete = "complete",
    DirMust: Must = "must",
    DirSymmetric: Symmetric = "symmetric",
    DirRun: Run = "run",
    DirRunAndInsert: RunAndInsert = "run_and_insert",
    DirCode: Code = "code",
    DirCallerCode: CallerCode = "caller_code",
    DirAsm: Asm = "asm",
    DirInsert: Insert = "insert",
    DirExpand: Expand = "expand",
    DirModify: Modify = "modify",
    DirBakeArguments: BakeArguments = "bake_arguments",
    DirBakeConstants: BakeConstants = "bake_constants",
    DirDynamicSpecialize: DynamicSpecialize = "dynamic_specialize",
    DirForeign: Foreign = "foreign",
    DirForeignLibrary: ForeignLibrary = "foreign_library",
    DirForeignSystemLibrary: ForeignSystemLibrary = "foreign_system_library" | "system_library",
    DirElsewhere: Elsewhere = "elsewhere",
    DirType: Type = "type",
    DirChar: Char = "char",
    DirString: String = "string",
    DirBytes: Bytes = "bytes",
    DirAssert: Assert = "assert",
    DirCompileTime: CompileTime = "compile_time",
    DirFile: File = "file",
    DirLine: Line = "line",
    DirFilepath: Filepath = "filepath",
    DirProcedureName: ProcedureName = "procedure_name",
    DirThis: This = "this",
    DirProcedureOfCall: ProcedureOfCall = "procedure_of_call",
    DirPokeName: PokeName = "poke_name",
    DirAlign: Align = "align",
    DirPlace: Place = "place",
    DirOverlay: Overlay = "overlay",
    DirNoContext: NoContext = "no_context",
    DirNoCall: NoCall = "no_call",
    DirNoPadding: NoPadding = "no_padding",
    DirCCall: CCall = "c_call",
    DirCPPMethod: CPPMethod = "cpp_method",
    DirScopeFile: ScopeFile = "scope_file",
    DirScopeModule: ScopeModule = "scope_module",
    DirScopeExport: ScopeExport = "scope_export",
    DirModuleParameters: ModuleParameters = "module_parameters",
    DirCompiler: Compiler = "compiler",
    DirCompilerDispatch: CompilerDispatch = "compiler_dispatch",
    DirIntrinsic: Intrinsic = "intrinsic",
    DirNoDebug: NoDebug = "no_debug",
    DirDeprecated: Deprecated = "deprecated",
    DirDump: Dump = "dump",
    DirNoArrayBoundsCheck: NoArrayBoundsCheck = "no_abc",
    DirNoArithmeticOverflowCheck: NoArithmeticOverflowCheck = "no_aoc",
    DirNoReset: NoReset = "no_reset",
    DirEntryPoint: EntryPoint = "entry_point",
    DirProgramExport: ProgramExport = "program_export",
    DirRuntimeSupport: RuntimeSupport = "runtime_support",
    DirLibrary: Library = "library",
    DirAddContext: AddContext = "add_context",
    DirThrough: Through = "through",
    DirLocation: Location = "location",
    DirCallerLocation: CallerLocation = "caller_location",
    DirTypeInfoNoSizeComplaint: TypeInfoNoSizeComplaint = "type_info_no_size_complaint",
    DirTypeInfoNone: TypeInfoNone = "type_info_none",
    DirTypeInfoProceduresAreVoidPointers: TypeInfoProceduresAreVoidPointers = "type_info_procedures_are_void_pointers",
    DirV2: V2 = "v2",
    DirAs: As = "as",
    DirContext: Context = "Context",
    DirCppReturnTypeIsNonPod: CppReturnTypeIsNonPod = "cpp_return_type_is_non_pod",
    DirDiscard: Discard = "discard",
    DirExists: Exists = "exists",
    DirIsConstant: IsConstant = "is_constant",
    DirSpecified: Specified = "specified",
    DirPlaceholder: Placeholder = "placeholder",
}

pub(super) fn punctuation(bytes: &[u8]) -> (TokenKind, usize) {
    match bytes[0] {
        b'<' => {
            if bytes.starts_with(b"<<<=") {
                return (TokenKind::RotLAssign, 4);
            }
            if bytes.starts_with(b"<<<") {
                return (TokenKind::RotL, 3);
            }
            if bytes.starts_with(b"<<=") {
                return (TokenKind::ShlAssign, 3);
            }
            if bytes.starts_with(b"<=") {
                return (TokenKind::LessEq, 2);
            }
            if bytes.starts_with(b"<<") {
                return (TokenKind::Shl, 2);
            }
            (TokenKind::Less, 1)
        },
        b'>' => {
            if bytes.starts_with(b">>>=") {
                return (TokenKind::RotRAssign, 4);
            }
            if bytes.starts_with(b">>>") {
                return (TokenKind::RotR, 3);
            }
            if bytes.starts_with(b">>=") {
                return (TokenKind::ShrAssign, 3);
            }
            if bytes.starts_with(b">=") {
                return (TokenKind::GreaterEq, 2);
            }
            if bytes.starts_with(b">>") {
                return (TokenKind::Shr, 2);
            }
            (TokenKind::Greater, 1)
        },
        b'=' => {
            if bytes.starts_with(b"===") {
                return (TokenKind::TripleEq, 3);
            }
            if bytes.starts_with(b"==") {
                return (TokenKind::EqEq, 2);
            }
            if bytes.starts_with(b"=>") {
                return (TokenKind::FatArrow, 2);
            }
            (TokenKind::Eq, 1)
        },
        b'&' => {
            if bytes.starts_with(b"&&=") {
                return (TokenKind::LogicalAndAssign, 3);
            }
            if bytes.starts_with(b"&=") {
                return (TokenKind::AndAssign, 2);
            }
            if bytes.starts_with(b"&&") {
                return (TokenKind::LogicalAnd, 2);
            }
            (TokenKind::Amp, 1)
        },
        b'|' => {
            if bytes.starts_with(b"||=") {
                return (TokenKind::LogicalOrAssign, 3);
            }
            if bytes.starts_with(b"|=") {
                return (TokenKind::OrAssign, 2);
            }
            if bytes.starts_with(b"||") {
                return (TokenKind::LogicalOr, 2);
            }
            (TokenKind::Pipe, 1)
        },
        b'.' => {
            if bytes.starts_with(b"..") {
                return (TokenKind::DotDot, 2);
            }
            if bytes.starts_with(b".{") {
                return (TokenKind::DotBrace, 2);
            }
            if bytes.starts_with(b".[") {
                return (TokenKind::DotBracket, 2);
            }
            (TokenKind::Dot, 1)
        },
        b':' => {
            if bytes.starts_with(b"::") {
                return (TokenKind::ColonColon, 2);
            }
            if bytes.starts_with(b":=") {
                return (TokenKind::ColonEq, 2);
            }
            (TokenKind::Colon, 1)
        },
        b'!' => {
            if bytes.starts_with(b"!=") {
                return (TokenKind::NotEq, 2);
            }
            (TokenKind::Bang, 1)
        },
        b'-' => {
            if bytes.starts_with(b"---") {
                return (TokenKind::Uninit, 3);
            }
            if bytes.starts_with(b"->") {
                return (TokenKind::Arrow, 2);
            }
            if bytes.starts_with(b"--") {
                return (TokenKind::Decrement, 2);
            }
            if bytes.starts_with(b"-=") {
                return (TokenKind::SubAssign, 2);
            }
            (TokenKind::Minus, 1)
        },
        b'+' => {
            if bytes.starts_with(b"++") {
                return (TokenKind::Increment, 2);
            }
            if bytes.starts_with(b"+=") {
                return (TokenKind::AddAssign, 2);
            }
            (TokenKind::Plus, 1)
        },
        b'$' => {
            if bytes.starts_with(b"$$") {
                return (TokenKind::DollarDollar, 2);
            }
            (TokenKind::Dollar, 1)
        },
        b',' => {
            if bytes.starts_with(b",,") {
                return (TokenKind::CommaComma, 2);
            }
            (TokenKind::Comma, 1)
        },
        b'*' => {
            if bytes.starts_with(b"*=") {
                return (TokenKind::MulAssign, 2);
            }
            (TokenKind::Star, 1)
        },
        b'/' => {
            if bytes.starts_with(b"/=") {
                return (TokenKind::DivAssign, 2);
            }
            (TokenKind::Slash, 1)
        },
        b'%' => {
            if bytes.starts_with(b"%=") {
                return (TokenKind::ModAssign, 2);
            }
            (TokenKind::Percent, 1)
        },
        b'^' => {
            if bytes.starts_with(b"^=") {
                return (TokenKind::XorAssign, 2);
            }
            (TokenKind::Caret, 1)
        },
        b'~' => (TokenKind::Tilde, 1),
        b'(' => (TokenKind::LParen, 1),
        b')' => (TokenKind::RParen, 1),
        b'[' => (TokenKind::LBracket, 1),
        b']' => (TokenKind::RBracket, 1),
        b'{' => (TokenKind::LBrace, 1),
        b'}' => (TokenKind::RBrace, 1),
        b';' => (TokenKind::Semi, 1),
        b'?' => (TokenKind::Question, 1),
        _ => (TokenKind::Punctuation, 1),
    }
}

impl TokenKind {
    pub const fn is_literal(self) -> bool {
        matches!(
            self,
            Self::DecInt
                | Self::DecFloat
                | Self::BinInt
                | Self::OctInt
                | Self::HexInt
                | Self::HexFloat
                | Self::String
                | Self::HereString
                | Self::Char
                | Self::True
                | Self::False
                | Self::Null
        )
    }

    pub const fn is_name(self) -> bool {
        matches!(self, Self::Ident | Self::EscapedIdent | Self::BacktickIdent)
    }

    pub(super) const fn expected_close(self) -> Option<Self> {
        match self {
            Self::LParen => Some(Self::RParen),
            Self::LBrace | Self::DotBrace => Some(Self::RBrace),
            Self::LBracket | Self::DotBracket => Some(Self::RBracket),
            _ => None,
        }
    }
}

bitflags::bitflags! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
    pub struct TokenFlags: u8 {
        const NEWLINE_BEFORE = 1 << 0;
        const HAS_ESCAPE = 1 << 1;
        const INVALID = 1 << 2;
        const HEREDOC_CR = 1 << 3;
        /// This token (or a comment preceding EOF) consumed the rest of the file.
        const UNTERMINATED = 1 << 4;
        /// The incoming structured syntax selected a name, not a modifier.
        const PRESERVED_NAME = 1 << 5;
        /// The inlining modifier and opener belong to a group, not a call.
        const MODIFIED_GROUP = 1 << 6;
    }
}

const _: () = assert!(size_of::<TokenKind>() == 1);
const _: () = assert!(size_of::<TokenFlags>() == 1);

define_index!(pub(super) struct OpenerId, unordered);

/// The mask selects opening delimiters in a block of 32 consecutive tokens.
/// Their links are contiguous, in token order, starting at `first`.
#[derive(Clone, Copy)]
struct OpenerBlock {
    first: OpenerId,
    mask: u32,
}

impl OpenerBlock {
    fn position(token: TokenId) -> (usize, u32) {
        let index = token.to_u32();
        ((index / u32::BITS) as usize, 1 << (index % u32::BITS))
    }
}

/// Three source columns (10 bytes/token) and O(1) forward links. Only
/// `kinds` is read by ordinary parser lookahead. Each opener adds one
/// four-byte link; the index costs eight bytes per 32 tokens through the
/// final opener.
pub struct TokenStream {
    kinds: IndexVec<TokenId, TokenKind>,
    spans: IndexVec<TokenId, TextRange>,
    flags: IndexVec<TokenId, TokenFlags>,
    openers: Vec<OpenerBlock>,
    close_of: IndexVec<OpenerId, Option<TokenId>>,
    // File-bound errors travel with the tokens into every body replay.
    pub(super) lexical: Box<[Diag]>,
}

impl TokenStream {
    // Mark the issued token, not just this parser. A deferred procedure body
    // or a quote can be replayed after the renderer's ranges are gone.
    pub(super) fn preserve(&mut self, role: crate::GeneratedRole) {
        use crate::GeneratedRole;
        match role {
            GeneratedRole::Identifier(range) => {
                if let Some(id) = self.token_at_byte(range.start)
                    && self.kind(id) == TokenKind::Ident
                    && self.span(id) == range
                {
                    self.flags[id].insert(TokenFlags::PRESERVED_NAME);
                }
            },
            GeneratedRole::PostfixPrefix(gap) => {
                // Skip any outer parentheses. The opener has to be in this
                // very gap: in `inline (fp)(x)` it belongs to the child.
                let mut ids = self.ids_in(gap);
                if let Some(id) = ids.find(|&id| self.kind(id) != TokenKind::LParen)
                    && self.kind(id) == TokenKind::Ident
                    && ids
                        .next()
                        .is_some_and(|open| self.kind(open) == TokenKind::LParen)
                {
                    self.flags[id].insert(TokenFlags::MODIFIED_GROUP);
                }
            },
        }
    }

    pub(super) fn first_issue(&self, span: TextRange) -> Option<(usize, u32)> {
        let at = self
            .lexical
            .partition_point(|diag| diag.location.is_none_or(|(_, r)| r.start < span.start));
        let byte = self.lexical.get(at)?.location?.1.start;
        (byte < span.end).then_some((at, byte))
    }

    /// Original lexical rejection, independent of the body owning this token.
    pub fn rejection(&self, id: TokenId) -> Option<&Diag> {
        if !self.flags(id).contains(TokenFlags::INVALID) {
            return None;
        }
        let (at, _) = self.first_issue(self.span(id))?;
        Some(&self.lexical[at])
    }

    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            kinds: IndexVec::with_capacity(capacity),
            spans: IndexVec::with_capacity(capacity),
            flags: IndexVec::with_capacity(capacity),
            // Reserve a little above the standard library's 7% opener rate.
            openers: Vec::with_capacity(capacity / u32::BITS as usize),
            close_of: IndexVec::with_capacity(capacity / 12),
            lexical: Box::default(),
        }
    }

    pub(super) fn push(&mut self, kind: TokenKind, span: TextRange, flags: TokenFlags) -> TokenId {
        let id = self.kinds.push(kind);
        self.spans.push(span);
        self.flags.push(flags);
        id
    }

    /// Register openers in emission order, including unmatched ones. The
    /// lexer holds the link slot so closing a pair needs no rank lookup.
    pub(super) fn open(&mut self, token: TokenId) -> OpenerId {
        let (block, bit) = OpenerBlock::position(token);
        let slot = self.close_of.push(None);
        if block >= self.openers.len() {
            self.openers.resize(block + 1, OpenerBlock {
                first: slot,
                mask: 0,
            });
        }
        let entry = &mut self.openers[block];
        debug_assert!(entry.mask < bit);
        entry.mask |= bit;
        slot
    }

    pub(super) fn link(&mut self, open: OpenerId, close: TokenId) {
        self.close_of[open] = Some(close);
    }
    pub fn len(&self) -> usize {
        self.kinds.len()
    }
    pub fn is_empty(&self) -> bool {
        self.kinds.is_empty()
    }
    pub fn kinds(&self) -> &[TokenKind] {
        self.kinds.as_slice()
    }
    pub fn kind(&self, id: TokenId) -> TokenKind {
        self.kinds[id]
    }
    pub fn flags(&self, id: TokenId) -> TokenFlags {
        self.flags[id]
    }
    pub fn span(&self, id: TokenId) -> TextRange {
        self.spans[id]
    }
    pub fn closing(&self, open: TokenId) -> Option<TokenId> {
        let (block, bit) = OpenerBlock::position(open);
        let entry = self.openers.get(block)?;
        if entry.mask & bit == 0 {
            return None;
        }
        // Every set bit owns a slot, so the sum is an existing OpenerId.
        let preceding = (entry.mask & (bit - 1)).count_ones();
        self.close_of[OpenerId::from_u32(entry.first.to_u32() + preceding)]
    }
    /// Return a validated brace-delimited `BodyRange` starting at `open`.
    pub fn body_range(&self, open: TokenId) -> Option<crate::BodyRange> {
        if self.kinds.get(open) != Some(&TokenKind::LBrace) {
            return None;
        }
        let close = self.closing(open)?;
        Some(crate::BodyRange { open, close })
    }
    /// Find a significant token covering this byte. Trivia gaps and EOF do not
    /// own bytes and therefore return `None`.
    pub fn token_at_byte(&self, offset: u32) -> Option<TokenId> {
        let index = self
            .spans
            .as_slice()
            .partition_point(|token| token.start <= offset)
            .checked_sub(1)?;
        let id = TokenId::from_u32(index as u32);
        (offset < self.spans[id].end).then_some(id)
    }

    /// Significant tokens wholly contained in this byte window, excluding EOF.
    /// Uses two binary searches rather than scanning source or preceding tokens.
    pub fn ids_in(
        &self,
        span: TextRange,
    ) -> impl ExactSizeIterator<Item = TokenId> + DoubleEndedIterator + use<> {
        self.slots_in(span)
            .map(|slot| TokenId::from_u32(slot as u32))
    }

    /// Nonempty file-token window whose edges may cut trivia but not tokens.
    pub(super) fn replay_slots(&self, span: TextRange) -> Option<std::ops::Range<usize>> {
        let slots = self.slots_in(span);
        // Only the immediate neighbors can straddle an edge. EOF always
        // follows the last significant token, so the right neighbor exists.
        if slots.is_empty()
            || (slots.start > 0 && self.spans.as_slice()[slots.start - 1].end > span.start)
            || self.spans.as_slice()[slots.end].start < span.end
        {
            return None;
        }
        Some(slots)
    }

    fn slots_in(&self, span: TextRange) -> std::ops::Range<usize> {
        let first = self
            .spans
            .as_slice()
            .partition_point(|token| token.start < span.start);
        let end = self
            .spans
            .as_slice()
            .partition_point(|token| token.end <= span.end)
            .min(self.len().saturating_sub(1))
            .max(first);
        first..end
    }

    pub fn ids(&self) -> impl ExactSizeIterator<Item = TokenId> + DoubleEndedIterator + use<> {
        (0..self.len()).map(|slot| TokenId::from_u32(slot as u32))
    }
}
