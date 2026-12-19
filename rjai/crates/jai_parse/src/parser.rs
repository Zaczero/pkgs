//! Single-pass item and statement grammar. Branch anchors and body skips are
//! parser-issued, not inferred later from ranges or recursive tree scans.

use std::sync::Arc;

use jai_base::{FileId, Inlining, TextRange};
use jai_core::{Diag, DiagNote, DiagSeverity};

use crate::{
    ArrayForm, AsmSyntax, BodyRange, BraceForm, CastMode, DeclForm, DeclSyntax, ForSyntax,
    IfSyntax, Lexed, NodeId, NodeView as V, Nodes, OperatorName, ProcForm, ProcSyntax, SyntaxTree,
    TargetMode, TokenFlags, TokenId, TokenKind as K, TokenStream, UnionSyntax, WhileSyntax, lex,
};

mod expression;
mod termination;
use termination::Simple;

pub struct Parsed<'a> {
    pub lexed: Lexed<'a>,
    pub tree: SyntaxTree,
}
impl Parsed<'_> {
    pub fn diagnostics(&self) -> impl Iterator<Item = &Diag> {
        self.lexed
            .diagnostics()
            .iter()
            .chain(self.tree.diagnostics())
    }
}

pub fn parse(file: FileId, source: &[u8]) -> Parsed<'_> {
    parse_full(file, source)
}
pub fn parse_full(file: FileId, source: &[u8]) -> Parsed<'_> {
    let lexed = lex(file, source);
    let tree = parse_tokens(&lexed);
    Parsed { lexed, tree }
}
pub fn parse_outline(file: FileId, source: &[u8]) -> Parsed<'_> {
    let lexed = lex(file, source);
    let tree = parse_tokens_outline(&lexed);
    Parsed { lexed, tree }
}
/// A file and its stable tokens. `tree` node IDs are local to the outline;
/// body ranges refer to the file token product and survive dropping any replay.
pub struct OwnedParsed {
    pub file: FileId,
    pub source: Arc<[u8]>,
    pub tokens: TokenStream,
    pub tree: SyntaxTree,
}

impl OwnedParsed {
    /// All lexical issues, including those in deferred procedure bodies.
    pub fn lex_diagnostics(&self) -> &[Diag] {
        &self.tokens.lexical
    }

    /// A recovered declaration may publish its names but not an executable
    /// interpretation of a broken initializer. Return its own cause only.
    pub fn declaration_error(&self, id: NodeId) -> Option<&Diag> {
        self.tree.declaration_error(id, self.lex_diagnostics())
    }

    /// First invalid token in this product, excluding nested deferred bodies.
    pub fn lexical_error(&self, tree: &SyntaxTree, span: TextRange) -> Option<&Diag> {
        let issues = self.lex_diagnostics();
        if issues.is_empty() {
            return None;
        }
        let at = tree.lexical_error(&self.tokens, span)?;
        Some(&issues[at])
    }
}

/// Only ambiguous occurrences need a prior syntax decision. An identifier
/// names its exact token. A postfix expression's leading gap can own a
/// modifier and its opening parenthesis, but never the callee identifier.
pub enum GeneratedRole {
    Identifier(TextRange),
    PostfixPrefix(TextRange),
}

/// Structured edits keep the roles of the surviving occurrences. Text
/// insertions have no prior syntax, even with byte-identical spellings.
pub struct GeneratedSource {
    pub bytes: Arc<[u8]>,
    pub roles: Vec<GeneratedRole>,
}

impl From<Arc<[u8]>> for GeneratedSource {
    fn from(bytes: Arc<[u8]>) -> Self {
        Self {
            bytes,
            roles: Vec::new(),
        }
    }
}

impl From<&[u8]> for GeneratedSource {
    fn from(bytes: &[u8]) -> Self {
        Arc::<[u8]>::from(bytes).into()
    }
}

/// These unreserved names have a second interpretation at operand heads.
pub fn inlining_modifier(text: &[u8]) -> Option<Inlining> {
    match text {
        b"inline" => Some(Inlining::Always),
        b"no_inline" => Some(Inlining::Never),
        _ => None,
    }
}

/// Parse complete source without copying its backing allocation.
pub fn parse_full_owned(file: FileId, source: Arc<[u8]>) -> OwnedParsed {
    parse_owned(file, source.into(), file_tree::<false>)
}

/// Parse a file's outline without copying its source allocation.
pub fn parse_outline_owned(file: FileId, source: Arc<[u8]>) -> OwnedParsed {
    parse_owned(file, source.into(), file_tree::<true>)
}

/// Parse a statement sequence without surrounding braces. The root is a block
/// in procedure scope, and nested procedures keep stable body ranges.
pub fn parse_statements_owned(file: FileId, source: GeneratedSource) -> OwnedParsed {
    parse_owned(file, source, |input| {
        jai_base::run_on_compiler_stack(|| {
            let mut parser = Parser::<true>::new(input);
            let items = parser.sequence(SequenceEnd::File, Scope::Procedure);
            parser.tree.root = parser.node(0, V::Block { items });
            parser.tree
        })
    })
}

/// Parse one generated expression. A single optional `;` terminates the
/// payload, not the expression node. Other trailing tokens are errors.
pub fn parse_expression_owned(file: FileId, source: GeneratedSource) -> OwnedParsed {
    parse_owned(file, source, expression_tree::<true>)
}

fn parse_owned(
    file: FileId,
    input: GeneratedSource,
    parse: impl FnOnce(TokenInput<'_>) -> SyntaxTree,
) -> OwnedParsed {
    let source = input.bytes;
    let mut tokens = lex(file, &source).into_tokens();
    for role in input.roles {
        tokens.preserve(role);
    }
    let tree = parse(TokenInput::full(file, &source, &tokens));
    OwnedParsed {
        file,
        source,
        tokens,
        tree,
    }
}

pub fn parse_tokens(lexed: &Lexed<'_>) -> SyntaxTree {
    file_tree::<false>(TokenInput::borrowed(lexed))
}
pub fn parse_tokens_outline(lexed: &Lexed<'_>) -> SyntaxTree {
    file_tree::<true>(TokenInput::borrowed(lexed))
}
fn file_tree<const SKIP: bool>(input: TokenInput<'_>) -> SyntaxTree {
    jai_base::run_on_compiler_stack(|| {
        let mut parser = Parser::<SKIP>::new(input);
        let items = parser.sequence(SequenceEnd::File, Scope::File);
        parser.tree.root = parser.node(0, V::File { items });
        parser.tree
    })
}

/// Replay a deferred body of the same lexer product without re-lexing.
pub fn parse_body_range(lexed: &Lexed<'_>, range: BodyRange) -> Option<SyntaxTree> {
    parse_body_range_from(lexed.file(), lexed.source(), lexed.tokens(), range)
}

/// Replay the outer block without retaining any nested procedure nodes as
/// anchors. `source`, `tokens`, and `range` belong to one file product.
pub fn parse_body_range_from(
    file: FileId,
    source: &[u8],
    tokens: &TokenStream,
    range: BodyRange,
) -> Option<SyntaxTree> {
    parse_scoped_body_range_from(file, source, tokens, range, Scope::Procedure)
}

/// Replay a brace-delimited aggregate or enumeration body from the same file
/// product without re-lexing or retaining nested procedure body nodes.
pub fn parse_aggregate_body_range_from(
    file: FileId,
    source: &[u8],
    tokens: &TokenStream,
    range: BodyRange,
    enumeration: bool,
) -> Option<SyntaxTree> {
    let scope = if enumeration {
        Scope::Enumeration
    } else {
        Scope::Aggregate
    };
    parse_scoped_body_range_from(file, source, tokens, range, scope)
}

fn parse_scoped_body_range_from(
    file: FileId,
    source: &[u8],
    tokens: &TokenStream,
    range: BodyRange,
    scope: Scope,
) -> Option<SyntaxTree> {
    if tokens.closing(range.open()) != Some(range.close()) || tokens.kind(range.open()) != K::LBrace
    {
        return None;
    }
    let end = tokens.span(range.close()).end as usize;
    let input = TokenInput {
        file,
        source: source.get(..end)?,
        tokens,
        kinds: &tokens.kinds()[..=range.close().index()],
        start: range.open().index(),
    };
    Some(jai_base::run_on_compiler_stack(|| {
        let mut parser = Parser::<true>::new(input);
        parser.tree.root = parser.block(scope);
        parser.tree
    }))
}

/// Replay one expression selected by a byte range in the original file.
/// Nested procedures retain file-token body anchors, not replay-local IDs.
/// Whitespace surrounding the expression is permitted; trailing significant
/// tokens produce a located diagnostic. EOF is at `range.end`, including
/// trailing trivia. Returns `None` if the window contains no significant
/// tokens, splits a significant token, or extends past the source.
pub fn parse_expression_range(
    file: FileId,
    source: &[u8],
    tokens: &TokenStream,
    range: TextRange,
) -> Option<SyntaxTree> {
    let input = TokenInput::selected(file, source, tokens, range)?;
    Some(expression_tree::<false>(input))
}

fn expression_tree<const ALLOW_TERMINATOR: bool>(input: TokenInput<'_>) -> SyntaxTree {
    jai_base::run_on_compiler_stack(|| {
        let mut parser = Parser::<true>::new(input);
        parser.tree.root = parser.expression(1, true);
        if ALLOW_TERMINATOR {
            parser.take(K::Semi);
        }
        if parser.kind() != K::Eof {
            parser.issue("EXPRESSION", "trailing tokens after expression");
        }
        parser.tree
    })
}

/// Replay one declaration or statement item selected by a byte range in the
/// original file. Nested procedure bodies remain file-token `BodyRange`s.
/// EOF is at `range.end`. Returns `None` if the window contains no significant
/// tokens, splits a significant token, or extends past the source.
pub fn parse_item_range_from(
    file: FileId,
    source: &[u8],
    tokens: &TokenStream,
    range: TextRange,
) -> Option<SyntaxTree> {
    item_range_from(file, source, tokens, range, Scope::Aggregate)
}

/// Replay a statement range, including a quoted control statement, in
/// procedure scope. Nested statement heads must use their original grammar.
pub fn parse_statement_range_from(
    file: FileId,
    source: &[u8],
    tokens: &TokenStream,
    range: TextRange,
) -> Option<SyntaxTree> {
    item_range_from(file, source, tokens, range, Scope::Procedure)
}

fn item_range_from(
    file: FileId,
    source: &[u8],
    tokens: &TokenStream,
    range: TextRange,
    scope: Scope,
) -> Option<SyntaxTree> {
    let input = TokenInput::selected(file, source, tokens, range)?;
    Some(jai_base::run_on_compiler_stack(|| {
        let mut parser = Parser::<true>::new(input);
        parser.tree.root = parser.standalone_item(scope);
        parser.tree
    }))
}

/// Keep file-relative IDs during replay. The kind and byte prefixes end at
/// the same logical EOF, even if the window ends in trivia before another token.
#[derive(Clone, Copy)]
struct TokenInput<'a> {
    file: FileId,
    source: &'a [u8],
    tokens: &'a TokenStream,
    kinds: &'a [K],
    start: usize,
}

impl<'a> TokenInput<'a> {
    fn full(file: FileId, source: &'a [u8], tokens: &'a TokenStream) -> Self {
        Self {
            file,
            source,
            tokens,
            kinds: tokens.kinds(),
            start: 0,
        }
    }
    fn borrowed(lexed: &'a Lexed<'_>) -> Self {
        Self::full(lexed.file(), lexed.source(), lexed.tokens())
    }
    fn selected(
        file: FileId,
        source: &'a [u8],
        tokens: &'a TokenStream,
        range: TextRange,
    ) -> Option<Self> {
        let source = source.get(..range.end as usize)?;
        let slots = tokens.replay_slots(range)?;
        Some(Self {
            file,
            source,
            tokens,
            kinds: &tokens.kinds()[..slots.end],
            start: slots.start,
        })
    }
    fn span(&self, pos: usize) -> TextRange {
        if pos < self.kinds.len() {
            self.tokens.span(TokenId::from_u32(pos as u32))
        } else {
            TextRange::new(self.source.len(), self.source.len())
        }
    }
    fn text(&self, pos: usize) -> &'a [u8] {
        let span = self.span(pos);
        &self.source[span.start as usize..span.end as usize]
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    File,
    Procedure,
    BraceExpression,
    Aggregate,
    Enumeration,
}

#[derive(Clone, Copy)]
enum SequenceEnd {
    File,
    Brace(usize),
    QuotedCase,
}

const MAX_NESTING: u16 = 1024;

struct Parser<'s, const SKIP: bool> {
    lexed: TokenInput<'s>,
    at: usize,
    depth: u16,
    tree: SyntaxTree,
    list: Vec<NodeId>,
    infix: Vec<(NodeId, K, u8)>,
    prefixes: Vec<(usize, K)>,
    pending_ifs: Vec<(usize, IfSyntax)>,
}

impl<'s, const SKIP: bool> Parser<'s, SKIP> {
    fn new(lexed: TokenInput<'s>) -> Self {
        Self {
            lexed,
            at: lexed.start,
            depth: 0,
            tree: SyntaxTree::new(),
            list: Vec::new(),
            infix: Vec::new(),
            prefixes: Vec::new(),
            pending_ifs: Vec::new(),
        }
    }
    fn id(&self, n: usize) -> TokenId {
        TokenId::from_u32(n as u32)
    }
    fn kind(&self) -> K {
        self.peek(0)
    }
    fn peek(&self, n: usize) -> K {
        self.kind_at(self.at + n)
    }
    fn kind_at(&self, pos: usize) -> K {
        self.lexed.kinds.get(pos).copied().unwrap_or(K::Eof)
    }
    fn text(&self) -> &'s [u8] {
        self.lexed.text(self.at)
    }
    fn flag(&self, flag: TokenFlags) -> bool {
        self.at < self.lexed.kinds.len() && self.lexed.tokens.flags(self.id(self.at)).contains(flag)
    }
    fn take(&mut self, kind: K) -> bool {
        if self.kind() == kind && kind != K::Eof {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn bump(&mut self) -> TokenId {
        if self.kind() == K::Eof {
            // No replay-local token exists for EOF. Never return the next item's ID.
            return self.id(self.lexed.tokens.len() - 1);
        }
        let id = self.id(self.at);
        self.at += 1;
        id
    }
    fn close(&self, open: usize) -> Option<usize> {
        let close = self.lexed.tokens.closing(self.id(open))?.index();
        (close < self.lexed.kinds.len()).then_some(close)
    }
    fn require(&mut self, kind: K, msg: &'static str) -> bool {
        if self.take(kind) {
            true
        } else {
            self.issue("EXPECTED", msg);
            false
        }
    }
    fn issue(&mut self, code: &'static str, message: &'static str) {
        self.issue_at(self.at, code, message);
    }
    fn issue_at(&mut self, at: usize, code: &'static str, message: impl Into<String>) {
        self.issue_range(self.lexed.span(at), code, message);
    }
    fn issue_range(
        &mut self,
        range: TextRange,
        code: &'static str,
        message: impl Into<String>,
    ) -> &mut Diag {
        self.tree.report(Diag {
            location: Some((self.lexed.file, range)),
            severity: DiagSeverity::Error,
            code,
            message: message.into(),
            label: None,
            notes: Vec::new(),
        })
    }
    // The caller has already tried the expected close. Leave a wrong closer
    // for the enclosing construct unless our own paired close is next.
    fn missing_closer(&mut self, open: usize, message: &'static str) {
        if self.unterminated_token() {
            return;
        }
        let at = self.lexed.span(self.at);
        let kind = self.kind();
        let message = if matches!(kind, K::RParen | K::RBracket | K::RBrace)
            && self.close(open) == Some(self.at + 1)
        {
            let found = kind.spelling().expect("closing delimiter spelling");
            self.at += 2;
            format!("unexpected closing delimiter `{found}`")
        } else {
            message.to_owned()
        };
        let opener = (self.lexed.file, self.lexed.span(open));
        self.issue_range(at, "EXPECTED", message)
            .notes
            .push(DiagNote::note(Some(opener), "opening delimiter is here"));
    }
    fn span(&self, start: usize) -> TextRange {
        if self.at <= start {
            let start = self.lexed.span(start).start;
            return TextRange { start, end: start };
        }
        let tokens = self.lexed.tokens;
        TextRange {
            start: tokens.span(self.id(start)).start,
            end: tokens.span(self.id(self.at - 1)).end,
        }
    }
    fn node(&mut self, start: usize, view: V) -> NodeId {
        self.tree.push(view, self.span(start))
    }
    fn extend_node(&mut self, left: NodeId, view: V) -> NodeId {
        let start = self.tree.span(left).start;
        let end = self.span(self.at.saturating_sub(1)).end;
        self.tree.push(view, TextRange {
            start,
            end: end.max(start),
        })
    }
    fn mark(&self) -> usize {
        self.list.len()
    }
    fn list(&mut self, since: usize) -> Nodes {
        let list = self.tree.push_list(&self.list[since..]);
        self.list.truncate(since);
        list
    }
    fn one(&mut self, node: NodeId) -> Nodes {
        self.tree.push_list(&[node])
    }

    // A missing `)` or `]` prevents the lexer pairing otherwise balanced
    // braces. Look for the stranded close only on an unpaired block. Skip
    // balanced subtrees and stop before another unpaired block: never scan
    // the same suffix once per level of nesting.
    fn stranded_brace(&self) -> bool {
        let mut pos = self.at;
        loop {
            match self.kind_at(pos) {
                K::RBrace => return true,
                K::Eof => return false,
                K::LBrace | K::DotBrace => match self.close(pos) {
                    Some(end) => pos = end + 1,
                    None => return false,
                },
                _ => pos += 1,
            }
        }
    }

    fn sequence(&mut self, end: SequenceEnd, scope: Scope) -> Nodes {
        let mark = self.mark();
        let unclosed = matches!(end, SequenceEnd::Brace(start) if self.close(start).is_none() && !self.stranded_brace());
        while self.kind() != K::Eof {
            if matches!(end, SequenceEnd::QuotedCase)
                && matches!(
                    self.kind(),
                    K::Case | K::RParen | K::RBracket | K::Comma | K::Else
                )
            {
                break;
            }
            let kind = self.kind();
            if matches!(kind, K::RBrace | K::RBracket | K::RParen) {
                if kind == K::RBrace && !matches!(end, SequenceEnd::File) {
                    break;
                }
                // A failed inner construct can leave a closer for its parent.
                // At the sequence boundary only report it if not yet diagnosed.
                if self.tree.diagnostics().last().and_then(|d| d.location)
                    != Some((self.lexed.file, self.lexed.span(self.at)))
                {
                    let found = kind.spelling().expect("closing delimiter spelling");
                    self.issue_at(
                        self.at,
                        "UNEXPECTED_CLOSE",
                        format!("unexpected closing delimiter `{found}`"),
                    );
                }
                self.bump();
                continue;
            }
            // In an unpaired block an indented declaration is still likely a
            // local. Resume at a fresh, flush-left definition, not at `x :=`.
            if unclosed
                && self.peek(1) == K::ColonColon
                && self.kind().is_name()
                && self.lexed.source[..self.lexed.span(self.at).start as usize].ends_with(b"\n")
            {
                break;
            }
            if self.take(K::Semi) {
                continue;
            }
            let start = self.at;
            let item = self.item(scope);
            self.list.push(item);
            if self.at == start {
                // A missing item/operand already owns the diagnostic. Skip
                // the unexpected delimiter rather than reporting it twice.
                self.bump();
            }
        }
        self.list(mark)
    }
    fn block(&mut self, scope: Scope) -> NodeId {
        let start = self.at;
        if !self.require(K::LBrace, "expected a block") {
            return self.node(start, V::Missing);
        }
        let items = self.sequence(SequenceEnd::Brace(start), scope);
        if !self.take(K::RBrace) && !self.unterminated_token() {
            self.issue_at(start, "EXPECTED", "missing `}`");
        }
        self.node(start, V::Block { items })
    }
    // A failed comment marks EOF itself; a failed literal owns the final token.
    fn unterminated_token(&self) -> bool {
        self.kind() == K::Eof
            && (self.flag(TokenFlags::UNTERMINATED)
                || (self.at > self.lexed.start
                    && self
                        .lexed
                        .tokens
                        .flags(self.id(self.at - 1))
                        .contains(TokenFlags::UNTERMINATED)))
    }
    fn procedure_body(&mut self) -> NodeId {
        if SKIP
            && self.kind() == K::LBrace
            && let Some(close) = self.close(self.at)
        {
            let start = self.at;
            self.at = close + 1;
            if !self.lexed.tokens.lexical.is_empty() {
                self.tree.defer_lexical(self.span(start), self.lexed.tokens);
            }
            return self.node(start, V::DeferredBody {
                range: BodyRange {
                    open: self.id(start),
                    close: self.id(close),
                },
            });
        }
        self.block(Scope::Procedure)
    }

    fn nesting_exhausted(&self) -> bool {
        self.depth >= MAX_NESTING
            || (self.depth.is_multiple_of(64) && jai_base::stack_exhausted_with_reserve(96 * 1024))
    }

    fn item(&mut self, scope: Scope) -> NodeId {
        let start = self.at;
        if self.nesting_exhausted() {
            self.issue("DEPTH", "syntax nesting exceeds the parser limit");
            self.recover_item();
            return self.node(start, V::Error);
        }
        let first_issue = self.tree.diagnostics().len();
        self.depth += 1;
        let node = self.item_inner(scope);
        self.depth -= 1;
        if self.tree.diagnostics().len() != first_issue || !self.lexed.tokens.lexical.is_empty() {
            self.tree.finish_item(node, first_issue, self.lexed.tokens);
        }
        node
    }
    fn item_inner(&mut self, scope: Scope) -> NodeId {
        let declaration_scope = scope;
        let scope = if scope == Scope::BraceExpression {
            Scope::Procedure
        } else {
            scope
        };
        let start = self.at;
        let keyword = self.kind();
        match keyword {
            K::LBrace if declaration_scope != Scope::BraceExpression => self.block(scope),
            K::If | K::DirIf => self.conditional_statement(scope),
            K::For => self.for_loop(scope),
            K::While => self.while_loop(scope),
            K::Return
            | K::BacktickReturn
            | K::Break
            | K::BacktickBreak
            | K::Continue
            | K::BacktickContinue
            | K::Remove
            | K::BacktickRemove => {
                self.bump();
                let arguments = if matches!(self.kind(), K::Semi | K::RBrace | K::Eof) {
                    Nodes::EMPTY
                } else {
                    self.values(1, true)
                };
                if !self.take(K::Semi) {
                    self.unterminated(scope, start, Simple::Statement);
                }
                self.node(start, V::Control {
                    keyword,
                    arguments,
                    body: None,
                })
            },
            K::Case => self.case_statement(scope, false),
            K::DirNoArrayBoundsCheck | K::DirNoArithmeticOverflowCheck
                if scope == Scope::Procedure && self.peek(1) == K::LBrace =>
            {
                self.bump();
                let body = self.block(scope);
                self.node(start, V::Control {
                    keyword,
                    arguments: Nodes::EMPTY,
                    body: Some(body),
                })
            },
            K::Defer | K::BacktickDefer => {
                self.bump();
                let body = Some(self.item(scope));
                self.node(start, V::Control {
                    keyword,
                    arguments: Nodes::EMPTY,
                    body,
                })
            },
            K::PushContext | K::BacktickPushContext => {
                self.bump();
                let mark = self.mark();
                if self.take(K::Comma) && self.kind().is_name() {
                    let mode = self.name();
                    self.list.push(mode);
                }
                if !matches!(self.kind(), K::LBrace | K::Semi | K::RBrace | K::Eof) {
                    let value = self.expression(1, false);
                    self.list.push(value);
                }
                let arguments = self.list(mark);
                let body = (self.kind() == K::LBrace).then(|| self.block(scope));
                self.take(K::Semi);
                self.node(start, V::Control {
                    keyword,
                    arguments,
                    body,
                })
            },
            K::Using => self.using_item(scope, self.at, self.mark()),
            K::DirAs if self.peek(1) == K::Using => self.using_item(scope, self.at, self.mark()),
            K::DirAsm => self.assembly(),
            kind if is_declaration_prefix(kind) => self.prefixed_item(scope),
            K::Note => self.note(),
            kind if kind.is_directive()
                && declaration_scope != Scope::BraceExpression
                && !matches!(kind, K::DirIfx | K::DirContext | K::DirThis) =>
            {
                let node = if kind == K::DirUnknown {
                    self.unknown_directive(Some(scope))
                } else {
                    self.directive(scope)
                };
                self.take(K::Semi);
                node
            },
            K::Else => {
                self.issue("MISSING_BODY", "`else` without a matching `if`");
                self.bump();
                self.node(start, V::Error)
            },
            K::Eof | K::RBrace => {
                self.issue("MISSING_BODY", "expected a statement or item");
                self.node(start, V::Missing)
            },
            _ => self.declaration(declaration_scope, self.at, self.mark()),
        }
    }

    // A standalone case (including replay of its exact range) owns the arm.
    // Inside a switch the enclosing block owns the flat sequence instead.
    fn standalone_item(&mut self, scope: Scope) -> NodeId {
        if self.kind() == K::Case {
            self.case_statement(Scope::Procedure, true)
        } else {
            self.item(scope)
        }
    }

    fn case_statement(&mut self, scope: Scope, standalone: bool) -> NodeId {
        let start = self.at;
        self.bump();
        let arguments = if matches!(self.kind(), K::Colon | K::Semi | K::RBrace | K::Eof) {
            Nodes::EMPTY
        } else {
            self.values(1, true)
        };
        let body = if self.take(K::Colon) {
            Some(self.item(scope))
        } else if standalone {
            self.require(K::Semi, "expected `;` after quoted case label");
            let arm = self.span(start).end;
            let items = self.sequence(SequenceEnd::QuotedCase, scope);
            let range = TextRange {
                start: arm,
                end: self.span(start).end,
            };
            Some(self.tree.push(V::Block { items }, range))
        } else {
            self.take(K::Semi);
            None
        };
        self.node(start, V::Control {
            keyword: K::Case,
            arguments,
            body,
        })
    }

    fn conditional_statement(&mut self, scope: Scope) -> NodeId {
        // Only a direct `else if` continues this chain. Parsing the yes arm
        // as an item lets a nested if claim its own else before we look.
        let mark = self.pending_ifs.len();
        let (mut start, mut branches) = self.conditional_arm(scope);
        // Switches have a default `case;` and leave any else for an outer if.
        while !branches.is_switch && self.take(K::Else) {
            if !matches!(self.kind(), K::If | K::DirIf) {
                branches.no = Some(self.item(scope));
                break;
            }
            self.pending_ifs.push((start, branches));
            (start, branches) = self.conditional_arm(scope);
        }
        // All arms end at the same token. Emit children before parents.
        loop {
            let keyword = self.kind_at(start);
            let node = self.node(start, V::Conditional { keyword, branches });
            if self.pending_ifs.len() == mark {
                return node;
            }
            (start, branches) = self.pending_ifs.pop().expect("pending else-if");
            branches.no = Some(node);
        }
    }

    fn conditional_arm(&mut self, scope: Scope) -> (usize, IfSyntax) {
        let start = self.at;
        self.bump();
        let exhaustive = self.take(K::DirComplete);
        let condition = self.condition(start);
        let is_switch = self.take(K::EqEq); // free `==` adjacent to a case block
        self.take(K::Then);
        let yes = Some(if self.take(K::Semi) {
            self.node(self.at - 1, V::Block {
                items: Nodes::EMPTY,
            })
        } else {
            self.item(scope)
        });
        (start, IfSyntax {
            condition,
            yes,
            no: None,
            exhaustive,
            is_switch,
        })
    }

    fn condition(&mut self, start: usize) -> NodeId {
        if self.kind() != K::LBrace {
            return self.expression(1, false);
        }
        self.issue_at(
            self.at,
            "EXPRESSION",
            format!(
                "expected a condition after `{}`",
                String::from_utf8_lossy(self.lexed.text(start))
            ),
        );
        self.node(self.at, V::Missing)
    }

    fn while_loop(&mut self, scope: Scope) -> NodeId {
        let start = self.at;
        self.bump();
        let label = if self.kind().is_name() && self.peek(1) == K::ColonEq {
            let label = self.name();
            self.bump();
            Some(label)
        } else {
            None
        };
        let condition = self.condition(start);
        let body = self.item(scope);
        self.node(start, V::WhileLoop {
            parts: WhileSyntax {
                label,
                condition,
                body,
            },
        })
    }

    fn for_loop(&mut self, scope: Scope) -> NodeId {
        let start = self.at;
        self.bump();
        let mark = self.mark();
        if self.kind() == K::DirV2 {
            let attr = self.directive(scope);
            self.list.push(attr);
        }
        let mut reverse = false;
        let mut pointer = false;
        let mut pointer_when = None;
        let mut reverse_when = None;
        let mut selector = None;
        while matches!(
            self.kind(),
            K::Less | K::Star | K::LessEq | K::MulAssign | K::Colon
        ) {
            let flag = self.kind();
            self.bump();
            match flag {
                K::Less => reverse = true,
                K::Star => pointer = true,
                K::Colon => {
                    if self.kind().is_name() {
                        selector = Some(self.name());
                    } else {
                        self.issue("FOR_SELECTOR", "expected an iterator selector name");
                    }
                },
                K::LessEq | K::MulAssign => {
                    let value = Some(self.expression(13, false));
                    if flag == K::LessEq {
                        reverse_when = value;
                    } else {
                        pointer_when = value;
                    }
                    self.take(K::Comma);
                },
                _ => unreachable!("for modifiers are filtered before dispatch"),
            }
        }
        let modifiers = self.list(mark);
        let mark = self.mark();
        // `in` is a legal identifier, including the name of a procedure
        // called as the loop body. Diagnose only a foreign range binding.
        if self.kind().is_name()
            && self.peek(1) == K::Ident
            && self.lexed.text(self.at + 1) == b"in"
            && (self.peek(2).is_literal()
                || (self.peek(2).is_name() && matches!(self.peek(3), K::DotDot | K::LBrace)))
        {
            self.issue_at(
                self.at + 1,
                "EXPECTED",
                "expected `:` instead of `in` after loop variable",
            );
            self.at += 2;
        }
        if self.kind() == K::LParen
            && self.peek(1).is_name()
            && matches!(self.peek(2), K::ColonEq | K::Eq)
            && let Some(close) = self.close(self.at)
            && self.lexed.kinds[self.at + 3..close].contains(&K::Semi)
        {
            self.issue(
                "EXPECTED",
                "Jai has no three-part `for` header; use a range or `while`",
            );
            self.at = close + 1;
            if self.kind() == K::LBrace {
                self.block(scope);
            }
            return self.node(start, V::Error);
        }
        let bound = self.kind().is_name()
            && (self.peek(1) == K::Colon
                || (self.peek(1) == K::Comma
                    && self.peek(2).is_name()
                    && self.peek(3) == K::Colon));
        if bound {
            let value = self.name();
            self.list.push(value);
            if self.take(K::Comma) {
                let index = self.name();
                self.list.push(index);
            }
            self.bump(); // bindings' colon
        }
        let bindings = self.list(mark);
        let iteration = if self.kind() == K::LBrace {
            self.issue(
                "EXPRESSION",
                "expected a range or iterable before the loop body",
            );
            self.node(self.at, V::Missing)
        } else {
            self.expression(1, false)
        };
        let body = self.item(scope);
        self.node(start, V::ForLoop {
            parts: ForSyntax {
                bindings,
                iteration,
                body,
                pointer,
                reverse,
                pointer_when,
                reverse_when,
                selector,
                modifiers,
            },
        })
    }

    fn prefixed_item(&mut self, scope: Scope) -> NodeId {
        let start = self.at;
        let mark = self.mark();
        while is_declaration_prefix(self.kind()) {
            let modifier = self.directive(scope);
            self.list.push(modifier);
        }
        if scope == Scope::Aggregate
            && self.kind_at(start) == K::DirOverlay
            && self.kind() == K::Using
        {
            // Placement modifies the physical declaration, not the using filters.
            self.using_item(scope, start, mark)
        } else if self.starts_declaration() || self.starts_grouped_declaration() {
            self.declaration(scope, start, mark)
        } else {
            self.take(K::Semi);
            if self.list.len() == mark + 1 {
                self.list.pop().expect("one prefix modifier")
            } else {
                let items = self.list(mark);
                self.node(start, V::Block { items })
            }
        }
    }

    fn declaration(&mut self, scope: Scope, start: usize, modifier_mark: usize) -> NodeId {
        let mark = self.mark();
        let mut declares_target = false;
        loop {
            let target_start = self.at;
            let place =
                if scope == Scope::Procedure && target_start == start && self.kind() == K::Ifx {
                    let (place, switch) = self.ifx_item_operand();
                    // Keep postfix, infix, tuple and target continuations in
                    // value syntax. Only a complete item can own its cases.
                    let next = self.kind();
                    if switch
                        && !matches!(
                            next,
                            K::Comma | K::CommaComma | K::Colon | K::ColonColon | K::ColonEq
                        )
                        && !matches!(expression::binding(next), Some((1, 1)))
                    {
                        return place;
                    }
                    place
                } else {
                    self.expression(2, true)
                };
            let mode = match (self.kind(), self.peek(1)) {
                (K::Colon, K::Comma) => Some(TargetMode::Declare),
                (K::Eq, K::Comma | K::ColonEq | K::ColonColon | K::Colon) => {
                    Some(TargetMode::Assign)
                },
                _ => None,
            };
            let target = if let Some(mode) = mode {
                self.bump();
                declares_target |= mode == TargetMode::Declare;
                self.node(target_start, V::Target {
                    mode,
                    place,
                    ty: None,
                })
            } else {
                place
            };
            self.list.push(target);
            if self.kind() != K::Comma
                || (scope != Scope::BraceExpression && self.flag(TokenFlags::NEWLINE_BEFORE))
            {
                break;
            }
            self.bump();
            if scope == Scope::BraceExpression && self.kind() == K::RBrace {
                break;
            }
        }
        let first = self.list[mark];
        let targets = self.list(mark);
        if matches!(scope, Scope::Aggregate) && self.take(K::CommaComma) {
            self.list.truncate(modifier_mark);
            let field = self.item(scope);
            return self.node(start, V::TaggedField { tag: first, field });
        }
        let kind = self.kind();
        if matches!(kind, K::Colon | K::ColonColon | K::ColonEq)
            || (kind == K::Eq && declares_target)
        {
            self.declaration_tail::<false>(scope, start, modifier_mark, targets)
        } else {
            self.list.truncate(modifier_mark);
            if matches!(expression::binding(kind), Some((1, 1))) {
                if scope == Scope::Enumeration && kind == K::Eq {
                    self.issue(
                        "EXPECTED",
                        "expected `::` before the value of an enum member",
                    );
                }
                self.bump();
                let first = self.full_operand(self.at - 1);
                let values = self.values_after(first, 1, true);
                if !self.take(K::Semi) {
                    self.unterminated(scope, start, Simple::Statement);
                }
                return self.node(start, V::Assignment {
                    op: kind,
                    targets,
                    values,
                });
            }
            if !self.take(K::Semi) {
                self.unterminated(scope, start, Simple::Expression);
            }
            self.node(start, V::ExprStatement { values: targets })
        }
    }

    fn declaration_tail<const QUOTED: bool>(
        &mut self,
        scope: Scope,
        start: usize,
        modifier_mark: usize,
        mut targets: Nodes,
    ) -> NodeId {
        let kind = self.kind();
        self.bump();
        let kind = if kind == K::Colon && self.take(K::Colon) {
            K::ColonColon
        } else if kind == K::Colon && self.take(K::Eq) {
            K::ColonEq
        } else {
            kind
        };
        let mut ty = None;
        let mut values = Nodes::EMPTY;
        let form = match kind {
            K::ColonColon => {
                let single_target = self.tree.list(targets).len() == 1;
                values = self.initializers::<QUOTED>(single_target);
                DeclForm::Constant
            },
            K::ColonEq => {
                values = self.initializers::<QUOTED>(false);
                DeclForm::Inferred
            },
            K::Eq => {
                values = self.initializers::<QUOTED>(false);
                DeclForm::Mixed
            },
            _ => {
                ty = self.declaration_type::<QUOTED>(&mut targets);
                // A field alignment is a declaration attribute, not a
                // standalone directive or part of the type.
                while matches!(self.kind(), K::DirAlign | K::DirElsewhere) {
                    let modifier = self.directive(scope);
                    self.list.push(modifier);
                }
                if self.take(K::Colon) {
                    values = self.initializers::<QUOTED>(false);
                    DeclForm::TypedConstant
                } else if self.take(K::Eq) {
                    values = self.initializers::<QUOTED>(false);
                    DeclForm::TypedInitialized
                } else {
                    DeclForm::Typed
                }
            },
        };
        // A trailing alignment belongs to the initialized binding. Check
        // before consuming the semicolon: on its far side #align prefixes
        // the next declaration. Trivia alone does not end a statement.
        if matches!(form, DeclForm::TypedInitialized | DeclForm::Inferred)
            && self.kind() == K::DirAlign
        {
            let modifier = self.directive(scope);
            self.list.push(modifier);
        }
        let mark = self.mark();
        while self.kind() == K::Note {
            let note = self.note();
            self.list.push(note);
        }
        // An annotation can also follow the declaration's terminator on
        // the same line (`value := 1; @note`). A later line is a separate item.
        if self.take(K::Semi) {
            while self.kind() == K::Note && !self.flag(TokenFlags::NEWLINE_BEFORE) {
                let note = self.note();
                self.list.push(note);
            }
        } else if !QUOTED
            && self.at > start
            && self.kind_at(self.at - 1) != K::RBrace
            && self.mark() == mark
        {
            self.unterminated(scope, start, Simple::Declaration);
        }
        let notes = self.list(mark);
        let modifiers = self.list(modifier_mark);
        self.node(start, V::Declaration {
            form,
            declaration: DeclSyntax {
                targets,
                ty,
                values,
                notes,
                modifiers,
            },
        })
    }

    fn declaration_type<const QUOTED: bool>(&mut self, targets: &mut Nodes) -> Option<NodeId> {
        let grouped = self.tree.list(*targets).len() > 1;
        let start = self.at;
        let first = self.type_expression_with_returns(!grouped);
        // Only a comma left by the complete type can introduce
        // another annotated name. Bare #code owns just one operand.
        if !QUOTED
            && !grouped
            && self.next_annotated_target()
            && let Some(place) = { self.tree.list(*targets).next() }
            && matches!(self.tree.node(place), V::Name { .. })
        {
            let mark = self.mark();
            let mut place = place;
            let mut ty = first;
            loop {
                let target = self.extend_node(place, V::Target {
                    mode: TargetMode::Declare,
                    place,
                    ty: Some(ty),
                });
                self.list.push(target);
                if !self.next_annotated_target() {
                    break;
                }
                self.bump(); // comma
                place = self.name();
                self.bump(); // colon
                ty = self.type_expression_with_returns(true);
            }
            *targets = self.list(mark);
            return None;
        }
        if !grouped || !self.take(K::Comma) {
            return Some(first);
        }
        // For multiple targets, ungrouped commas belong to the declaration.
        // A procedure's own result list can still be parenthesized.
        let mark = self.mark();
        self.list.push(first);
        loop {
            let ty = self.type_expression();
            self.list.push(ty);
            if !self.take(K::Comma) {
                break;
            }
        }
        let types = self.list(mark);
        Some(self.node(start, V::TypeList { types }))
    }

    fn next_annotated_target(&self) -> bool {
        self.kind() == K::Comma
            && !self.flag(TokenFlags::NEWLINE_BEFORE)
            && self.peek(1).is_name()
            && self.peek(2) == K::Colon
    }

    fn initializers<const QUOTED: bool>(&mut self, type_alias: bool) -> Nodes {
        // An ordinary call to a procedure named `proc` remains legal. Only
        // skip the extra keyword in front of an actual procedure body.
        if type_alias
            && self.peek(1) == K::LParen
            && self.text() == b"proc"
            && let Some(close) = self.close(self.at + 1)
            && self.kind_at(close + 1) == K::LBrace
        {
            self.issue("EXPECTED", "remove `proc` before the parameter list");
            self.bump();
        }
        let first = if type_alias && self.kind() == K::DirType {
            self.type_alias_value()
        } else if type_alias
            && !QUOTED
            && let Some(error) = self.invalid_return_separator()
        {
            error
        } else {
            self.expression(1, true)
        };
        if QUOTED {
            // A bare quoted declaration is one caller operand. Group the
            // declaration in `{}` to quote a whole initializer list.
            self.one(first)
        } else {
            self.values_after(first, 1, true)
        }
    }

    fn invalid_return_separator(&mut self) -> Option<NodeId> {
        // A single constant initializer starting with `()` or `(name: Type)`
        // cannot be a grouped value. Don't classify other expression sites.
        let start = self.at;
        if self.kind() != K::LParen {
            return None;
        }
        let params_end = if self.peek(1) == K::RParen {
            start + 1
        } else if self.peek(1).is_name()
            && self.peek(2) == K::Colon
            && self.peek(3).is_name()
            && self.peek(4) == K::RParen
        {
            start + 4
        } else {
            return None;
        };
        let colon = params_end + 1;
        let body = colon + 2;
        if self.kind_at(colon) != K::Colon
            || !self.kind_at(colon + 1).is_name()
            || self.kind_at(body) != K::LBrace
        {
            return None;
        }
        let end = self.close(body)?;
        self.issue_at(
            colon,
            "EXPECTED",
            "expected `->` instead of `:` before the return type",
        );
        self.at = end + 1;
        Some(self.node(start, V::Error))
    }

    fn values(&mut self, floor: u8, bare: bool) -> Nodes {
        let first = self.expression(floor, bare);
        self.values_after(first, floor, bare)
    }
    fn values_after(&mut self, first: NodeId, floor: u8, bare: bool) -> Nodes {
        let mark = self.mark();
        self.list.push(first);
        while self.take(K::Comma) {
            if matches!(
                self.kind(),
                K::RParen | K::RBracket | K::RBrace | K::Semi | K::Eof
            ) {
                break;
            }
            let value = self.expression(floor, bare);
            self.list.push(value);
        }
        self.list(mark)
    }
    // A declaration prefix may precede a list of field names. Do not
    // absorb a comma list without a declaration operator into the prefix.
    fn starts_grouped_declaration(&self) -> bool {
        let mut offset = 0;
        while self.peek(offset).is_name() && self.peek(offset + 1) == K::Comma {
            offset += 2;
        }
        offset != 0
            && self.peek(offset).is_name()
            && matches!(self.peek(offset + 1), K::Colon | K::ColonEq | K::ColonColon)
    }
    fn starts_declaration(&self) -> bool {
        self.kind().is_name() && matches!(self.peek(1), K::Colon | K::ColonColon | K::ColonEq)
    }
    fn name(&mut self) -> NodeId {
        let start = self.at;
        let count = self.text().iter().take_while(|&&b| b == b'`').count();
        let token = self.bump();
        self.node(start, V::Name {
            token,
            backticks: u8::try_from(count).unwrap_or(u8::MAX),
        })
    }
    fn note(&mut self) -> NodeId {
        let start = self.at;
        let token = self.bump();
        let suffix = self.at;
        if !self.lexed.text(token.index()).starts_with(b"@\"") {
            // Metadata is text, not an expression list. A selector may even
            // end in `:`. The paired close leaves an outer formal list intact.
            if self.kind() == K::LParen && !self.flag(TokenFlags::NEWLINE_BEFORE) {
                if let Some(close) = self.close(self.at) {
                    self.at = close + 1;
                } else {
                    self.issue("EXPECTED", "unclosed note payload");
                    self.bump();
                }
            } else {
                // Compact decimal fields (`@Range,-7,8,0.5`) are part of
                // the note. Don't take a parameter separator or cross trivia.
                let tokens = self.lexed.tokens;
                // In `@1.5..7.5`, the head token ends after `@1`. Keep
                // the rest of the range in the note, not a new expression
                // that could absorb a following parenthesized directive.
                if matches!(self.kind(), K::DecFloat | K::DotDot)
                    && self
                        .lexed
                        .text(start)
                        .get(1)
                        .is_some_and(u8::is_ascii_digit)
                {
                    if self.kind() == K::DecFloat
                        && tokens.span(token).end == self.lexed.span(self.at).start
                    {
                        self.bump();
                    }
                    self.note_number(K::DotDot);
                }
                while self.note_number(K::Comma) {}
            }
        }
        let payload = (self.at > suffix).then(|| self.id(suffix));
        self.node(start, V::Note { token, payload })
    }
    fn note_number(&mut self, separator: K) -> bool {
        if self.kind() != separator {
            return false;
        }
        let number = self.at + 1 + usize::from(self.peek(1) == K::Minus);
        if !matches!(self.kind_at(number), K::DecInt | K::DecFloat)
            || (self.at..=number).any(|i| self.lexed.span(i - 1).end != self.lexed.span(i).start)
        {
            return false;
        }
        self.at = number + 1;
        true
    }
    fn using_item(&mut self, scope: Scope, start: usize, modifier_mark: usize) -> NodeId {
        let mark = self.mark();
        if self.kind() == K::DirAs {
            let attr = self.directive(scope);
            self.list.push(attr);
        }
        self.bump(); // using
        while self.take(K::Comma) {
            // `except(a)` lists spellings; `except a` evaluates a constant
            // and still needs the following operand of the using statement.
            let start = self.at;
            let value = if matches!(self.text(), b"only" | b"except") && self.peek(1) != K::LParen {
                let modifier = self.name();
                let value = self.expression(2, false);
                self.node(start, V::UsingConstant { modifier, value })
            } else {
                self.expression(2, false)
            };
            self.list.push(value);
        }
        if self.kind() == K::DirAs {
            let attr = self.directive(scope);
            self.list.push(attr);
        }
        let filters = self.list(mark);
        let target = if modifier_mark != mark {
            if !self.kind().is_name() || self.peek(1) != K::Colon {
                self.issue(
                    "OVERLAY",
                    "expected a field declaration after #overlay using",
                );
                self.list.truncate(modifier_mark);
                self.recover_item();
                self.node(start, V::Missing)
            } else {
                self.declaration(scope, start, modifier_mark)
            }
        } else if scope == Scope::Aggregate && self.kind() == K::Colon {
            self.declaration_tail::<false>(scope, self.at, self.mark(), Nodes::EMPTY)
        } else if self.starts_declaration() {
            self.declaration(scope, self.at, self.mark())
        } else {
            self.expression(1, true)
        };
        self.take(K::Semi);
        self.node(start, V::Using { filters, target })
    }
    fn directive(&mut self, scope: Scope) -> NodeId {
        self.directive_with_type_results(scope, false)
    }

    fn unknown_directive(&mut self, item_scope: Option<Scope>) -> NodeId {
        let start = self.at;
        let token = self.bump();
        let spelling = String::from_utf8_lossy(self.lexed.text(start));
        let message = if spelling.trim_end() == "#" {
            "expected a directive name after `#`".into()
        } else {
            format!("unknown directive `{spelling}`")
        };
        self.issue_at(start, "DIRECTIVE", message);
        // A directive item can own its immediately following block. A
        // modifier cannot: the braces still belong to its enclosing item.
        let values = if let Some(scope) = item_scope
            && self.kind() == K::LBrace
        {
            let body = self.block(scope);
            self.one(body)
        } else {
            Nodes::EMPTY
        };
        self.node(start, V::Directive { token, values })
    }

    fn directive_with_type_results(&mut self, scope: Scope, allow_multiple: bool) -> NodeId {
        if self.kind() == K::DirUnknown {
            return self.unknown_directive(None);
        }
        let start = self.at;
        let kind = self.kind();
        let token = self.bump();
        // Only #code,null has no payload. Stop at null: a following comma,
        // comparison or member access belongs to the enclosing expression.
        if kind == K::DirCode && self.take(K::Comma) {
            if !self.require(K::Null, "expected `null` after `#code,`") {
                return self.node(start, V::Error);
            }
            return self.node(start, V::Directive {
                token,
                values: Nodes::EMPTY,
            });
        }
        let mark = self.mark();
        if matches!(
            kind,
            K::DirImport
                | K::DirLibrary
                | K::DirForeignLibrary
                | K::DirForeignSystemLibrary
                | K::DirRun
                | K::DirInsert
                | K::DirRunAndInsert
                | K::DirType
                | K::DirLoad
                | K::DirAssert
        ) {
            while self.take(K::Comma) {
                if !self.kind().is_name() {
                    break;
                }
                let spelling = self.text();
                let value = self.name();
                let value = if self.kind() == K::LParen
                    && crate::identifier_continuation_text(spelling).as_deref() == Some("scope")
                {
                    self.call(value)
                } else {
                    value
                };
                self.list.push(value);
            }
        }
        if matches!(kind, K::DirInsert | K::DirRunAndInsert) && self.insertion_controls_start() {
            self.insertion_controls();
        }
        match kind {
            K::DirAssert if self.kind() == K::LParen && !self.assertion_continues() => {
                self.bump();
                self.consume_delimited_values(K::RParen, true, false);
            },
            K::DirExists if self.take(K::LParen) => {
                let queried = self.expression(1, true);
                self.list.push(queried);
                if self.take(K::Comma) {
                    let wait_for = self.expression(1, true);
                    self.list.push(wait_for);
                }
                self.require(K::RParen, "expected `)` after #exists operands");
            },
            K::DirScopeFile
            | K::DirScopeModule
            | K::DirScopeExport
            | K::DirThrough
            | K::DirComplete
            | K::DirNoDebug
            | K::DirDump
            | K::DirNoReset
            | K::DirAs
            | K::DirSpecified
            | K::DirNoPadding
            | K::DirV2
            | K::DirSymmetric
            | K::DirNoContext
            | K::DirNoCall
            | K::DirRuntimeSupport
            | K::DirCompiler
            | K::DirCompilerDispatch
            | K::DirCCall
            | K::DirCPPMethod
            | K::DirCppReturnTypeIsNonPod
            | K::DirMust
            | K::DirExpand
            | K::DirNoArrayBoundsCheck
            | K::DirNoArithmeticOverflowCheck
            | K::DirEntryPoint
            | K::DirContext
            | K::DirFile
            | K::DirLine
            | K::DirFilepath
            | K::DirThis
            | K::DirCallerLocation
            | K::DirLocation
            | K::DirCallerCode
            | K::DirCompileTime
            | K::DirProcedureName
            | K::DirTypeInfoNone
            | K::DirTypeInfoNoSizeComplaint
            | K::DirTypeInfoProceduresAreVoidPointers => {},
            K::DirCode
            | K::DirRun
            | K::DirRunAndInsert
            | K::DirInsert
            | K::DirModify
            | K::DirAssert
                if self.kind() == K::LBrace =>
            {
                let body = self.block(scope);
                self.list.push(body);
            },
            K::DirRun | K::DirRunAndInsert | K::DirInsert if self.take(K::Arrow) => {
                let results = self.procedure_results(true, true);
                let body = self.procedure_body();
                let procedure = self.node(start, V::Procedure {
                    inlining: Inlining::Automatic,
                    form: ProcForm::DirectiveBody,
                    signature: ProcSyntax {
                        params: Nodes::EMPTY,
                        results,
                        modifiers: Nodes::EMPTY,
                        body: Some(body),
                        explicit_results: true,
                    },
                });
                self.list.push(procedure);
            },
            K::DirCode if self.starts_declaration() => {
                let binding = self.at;
                let name = self.name();
                let targets = self.one(name);
                let declaration =
                    self.declaration_tail::<true>(scope, binding, self.mark(), targets);
                self.list.push(declaration);
            },
            // A quoted control statement owns its complete body and else chain.
            // `ifx` and grouped conditionals still take the expression path.
            K::DirCode if let Some(transfer) = self.delimited_transfer() => {
                self.list.push(transfer);
            },
            K::DirCode
                if matches!(
                    self.kind(),
                    K::Using
                        | K::Return
                        | K::BacktickReturn
                        | K::If
                        | K::While
                        | K::For
                        | K::Defer
                        | K::BacktickDefer
                        | K::Case
                ) =>
            {
                let statement = self.standalone_item(scope);
                self.list.push(statement);
            },
            K::DirAddContext if self.kind() == K::Using => {
                let value = self.using_item(Scope::Aggregate, self.at, self.mark());
                self.list.push(value);
            },
            K::DirAddContext if self.starts_declaration() => {
                let value = self.declaration(scope, self.at, self.mark());
                self.list.push(value);
            },
            K::DirModuleParameters => {
                while self.take(K::LParen) {
                    let params = self.parameters(K::RParen, DeclForm::Parameter);
                    let group = self.node(start, V::ExprStatement { values: params });
                    self.list.push(group);
                }
                if self.kind() == K::LBrace {
                    let common = self.block(scope);
                    self.list.push(common);
                }
            },
            K::DirType => {
                let value = self.type_expression_with_returns(allow_multiple);
                self.list.push(value);
            },
            K::DirBytes => {
                // The legacy bare bracket form also denotes one array operand.
                let value = if self.kind() == K::LBracket {
                    self.brace(None)
                } else {
                    self.expression(2, true)
                };
                self.list.push(value);
            },
            K::DirProgramExport | K::DirDeprecated => {
                // The optional quoted operand belongs to this modifier;
                // the following declarator is not the modifier's value.
                if self.kind() == K::String {
                    let operand = self.at;
                    let token = self.bump();
                    let value = self.node(operand, V::Literal { token });
                    self.list.push(value);
                }
            },
            K::DirForeign | K::DirIntrinsic | K::DirElsewhere
                if self.kind().is_directive() || self.flag(TokenFlags::NEWLINE_BEFORE) => {},
            _ if !matches!(
                self.kind(),
                K::Eof
                    | K::Semi
                    | K::RBrace
                    | K::RBracket
                    | K::RParen
                    | K::Comma
                    | K::Else
                    | K::LBrace
            ) =>
            {
                let first_operand = self.kind();
                let value = self.expression(
                    if kind == K::DirChar {
                        13
                    } else if matches!(
                        kind,
                        K::DirDiscard
                            | K::DirRun
                            | K::DirAssert
                            | K::DirInsert
                            | K::DirRunAndInsert
                            | K::DirCode
                    ) {
                        1
                    } else {
                        2
                    },
                    true,
                );
                self.list.push(value);
                if matches!(kind, K::DirForeign | K::DirElsewhere | K::DirIntrinsic)
                    && first_operand != K::String
                    && self.kind() == K::String
                {
                    let symbol = self.string_literal();
                    self.list.push(symbol);
                }
                if (matches!(kind, K::DirAssert | K::DirPokeName) && self.take(K::Comma))
                    || (kind == K::DirPokeName
                        && (self.kind().is_name() || self.kind() == K::Operator))
                {
                    let value = self.expression(1, true);
                    self.list.push(value);
                } else if kind == K::DirAssert && self.kind() == K::String {
                    let message_start = self.at;
                    let token = self.bump();
                    let message = self.node(message_start, V::Literal { token });
                    self.list.push(message);
                }
            },
            K::DirCode => {
                self.issue_at(start, "EXPRESSION", "expected a quotation after `#code`");
                return self.node(start, V::Error);
            },
            K::DirRun => self.issue_at(
                start,
                "EXPRESSION",
                "`#run` requires an expression or block payload",
            ),
            _ => {},
        }
        let values = self.list(mark);
        self.node(start, V::Directive { token, values })
    }
    fn assertion_continues(&self) -> bool {
        self.close(self.at).is_some_and(|close| {
            let next = self.kind_at(close + 1);
            matches!(
                next,
                K::Dot | K::DotBrace | K::DotBracket | K::LParen | K::LBracket | K::String
            ) || matches!(expression::binding(next), Some((precedence, _)) if precedence >= 2)
        })
    }

    fn insertion_controls_start(&self) -> bool {
        self.kind() == K::LParen && insertion_control_name(self.peek(1)) && self.peek(2) == K::Eq
    }

    // `,` and `)` belong to the enclosing call or insertion option list,
    // not to the transfer. A return with results uses the full item grammar.
    fn delimited_transfer(&mut self) -> Option<NodeId> {
        let start = self.at;
        let keyword = self.kind();
        match keyword {
            K::Break
            | K::BacktickBreak
            | K::Continue
            | K::BacktickContinue
            | K::Remove
            | K::BacktickRemove => {},
            K::Return | K::BacktickReturn
                if matches!(self.peek(1), K::Comma | K::RParen | K::Semi) => {},
            _ => return None,
        }
        self.bump();
        let arguments = if self.kind().is_name() {
            let label = self.name();
            self.one(label)
        } else {
            Nodes::EMPTY
        };
        self.take(K::Semi);
        Some(self.node(start, V::Control {
            keyword,
            arguments,
            body: None,
        }))
    }

    fn insertion_controls(&mut self) {
        self.bump(); // `(`
        loop {
            let start = self.at;
            if !insertion_control_name(self.kind()) {
                break;
            }
            let token = self.bump();
            if !self.require(K::Eq, "insertion control requires `=`") {
                break;
            }
            let value = if let Some(transfer) = self.delimited_transfer() {
                transfer
            } else if self.kind() == K::LBrace {
                self.block(Scope::Procedure)
            } else {
                self.expression(1, true)
            };
            let control = self.node(start, V::InsertControl { token, value });
            self.list.push(control);
            if !self.take(K::Comma) {
                break;
            }
        }
        self.require(K::RParen, "missing `)` after insertion controls");
    }
    fn assembly(&mut self) -> NodeId {
        let start = self.at;
        let head = self.bump();
        let features = if self.take(K::LBracket) {
            self.delimited_values(K::RBracket, false, false)
        } else {
            let mark = self.mark();
            while self.kind().is_name() {
                let isa = self.name();
                self.list.push(isa);
                if !self.take(K::Comma) {
                    break;
                }
            }
            self.list(mark)
        };
        let body = if self.kind() == K::LBrace {
            let open = self.id(self.at);
            if let Some(close) = self.close(self.at) {
                self.at = close + 1;
                Some(open)
            } else {
                self.issue("ASSEMBLY", "unclosed assembly body");
                self.recover_item();
                None
            }
        } else {
            self.issue("ASSEMBLY", "expected assembly body");
            None
        };
        self.node(start, V::Asm {
            parts: AsmSyntax {
                head,
                features,
                body,
            },
        })
    }
    fn recover_item(&mut self) {
        while !matches!(self.kind(), K::Eof | K::RBrace | K::Semi) {
            if self.starts_declaration() && self.flag(TokenFlags::NEWLINE_BEFORE) {
                break;
            }
            self.at = self.close(self.at).map_or(self.at + 1, |close| close + 1);
        }
        self.take(K::Semi);
    }
}

fn insertion_control_name(kind: K) -> bool {
    kind.is_name() || matches!(kind, K::Break | K::Continue | K::Remove)
}

fn is_declaration_prefix(kind: K) -> bool {
    matches!(
        kind,
        K::DirAs
            | K::DirCCall
            | K::DirNoContext
            | K::DirOverlay
            | K::DirNoReset
            | K::DirAlign
            | K::DirNoDebug
            | K::DirProgramExport
            | K::DirRuntimeSupport
            | K::DirDeprecated
            | K::DirEntryPoint
    )
}
