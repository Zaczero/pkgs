//! Stable file coordinates at the boundary with the existing IR vocabulary.

use std::sync::{Mutex, Weak};

use super::*;
use crate::syntax::Anchor;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum BodyKey {
    Braced(TokenId),
    Arrow(SyntaxExpressionRef),
}

// Only live views own an arena. Neither the Source nor a sibling expansion
// should keep the last view's context, edits or lowered buffers alive.
struct BodyView {
    root: FragmentRoot,
    span: TextRange,
    data: Weak<FragmentData>,
}

type BodySlot = Arc<Mutex<Option<BodyView>>>;

pub(crate) struct Source {
    pub(super) input: OwnedParsed,
    bodies: Mutex<rustc_hash::FxHashMap<BodyKey, BodySlot>>,
}

impl Source {
    pub(super) fn new(input: OwnedParsed) -> Self {
        Self {
            input,
            bodies: Mutex::default(),
        }
    }

    pub(super) fn outline_node(&self, at: SyntaxAnchor) -> Option<(&SyntaxTree, NodeId)> {
        let tree = &self.input.tree;
        let Anchor::Outline(id) = at.0 else {
            return None;
        };
        (id.index() < tree.node_count()).then_some((tree, id))
    }

    pub(crate) fn lower_procedure_continuation<const SHARE: bool>(
        self: &Arc<Self>,
        body: &ProcedureBody,
    ) -> Option<Fragment> {
        match body {
            ProcedureBody::Braced(range) => self.lower_braced::<SHARE>(*range),
            ProcedureBody::Arrow { expression, .. } if SHARE => self
                .body(BodyKey::Arrow(*expression), || {
                    self.lower_syntax_expression(expression)
                }),
            ProcedureBody::Arrow { expression, .. } => self.lower_syntax_expression(expression),
            ProcedureBody::Absent | ProcedureBody::Invalid(_) => None,
        }
    }

    pub(super) fn lower_braced<const SHARE: bool>(
        self: &Arc<Self>,
        range: jai_parse::BodyRange,
    ) -> Option<Fragment> {
        let input = &self.input;
        if input.tokens.body_range(range.open()) != Some(range) {
            return None;
        }
        let lower = || {
            let tree =
                jai_parse::parse_body_range_from(input.file, &input.source, &input.tokens, range)?;
            lower_fragment(self, &tree, tree.root(), Need::Stmt)
        };
        if SHARE {
            self.body(BodyKey::Braced(range.open()), lower)
        } else {
            lower()
        }
    }

    fn body(
        self: &Arc<Self>,
        key: BodyKey,
        lower: impl FnOnce() -> Option<Fragment>,
    ) -> Option<Fragment> {
        let slot = self
            .bodies
            .lock()
            .expect("body table poisoned")
            .entry(key)
            .or_default()
            .clone();
        // Lowering records nested bodies as continuations and never opens
        // another slot. Unrelated bodies in this file can lower concurrently.
        let mut current = slot.lock().expect("body lowering poisoned");
        if let Some(view) = current.as_ref()
            && let Some(data) = view.data.upgrade()
        {
            return Some(Fragment::new(
                Arc::clone(self),
                self.input.file,
                view.root,
                view.span,
                data,
            ));
        }
        let body = lower()?;
        *current = Some(BodyView {
            root: body.root(),
            span: body.span(),
            data: Arc::downgrade(&body.data),
        });
        Some(body)
    }

    pub(crate) fn lower_syntax_body(self: &Arc<Self>, at: SyntaxAnchor) -> Option<Fragment> {
        let input = &self.input;
        if let Some(range) = anchor_range(at) {
            let start = input.tokens.token_at_byte(range.start)?;
            if let Some(body) = input.tokens.body_range(start) {
                return self.lower_braced::<true>(body);
            }
            let tree =
                jai_parse::parse_item_range_from(input.file, &input.source, &input.tokens, range)?;
            return lower_fragment(self, &tree, tree.root(), Need::Stmt);
        }
        let (tree, id) = self.outline_node(at)?;
        lower_fragment(self, tree, id, Need::Stmt)
    }

    pub(crate) fn lower_syntax_expression(
        self: &Arc<Self>,
        at: &SyntaxExpressionRef,
    ) -> Option<Fragment> {
        let input = &self.input;
        let range = at.0;
        let tree =
            jai_parse::parse_expression_range(input.file, &input.source, &input.tokens, range)?;
        lower_fragment(self, &tree, tree.root(), Need::Expr)
    }

    pub(crate) fn anchor_span(&self, anchor: SyntaxAnchor) -> Option<TextRange> {
        match anchor.0 {
            Anchor::Outline(id) if id.index() < self.input.tree.node_count() => {
                Some(self.input.tree.span(id))
            },
            Anchor::Replay(range) => Some(range),
            _ => None,
        }
    }

    pub(crate) fn with_capture_syntax<R>(
        &self,
        root: FragmentRoot,
        span: TextRange,
        project: impl FnOnce(&jai_parse::TokenStream, &SyntaxTree) -> R,
    ) -> Option<R> {
        let need = match root {
            FragmentRoot::Expression(_) => Need::Expr,
            FragmentRoot::Statement(_) => Need::Stmt,
            FragmentRoot::File | FragmentRoot::Declaration(_) => return None,
        };
        let tree = self.capture_tree(need, span)?;
        Some(project(&self.input.tokens, &tree))
    }

    pub(super) fn with_declaration_syntax_at<R>(
        &self,
        anchor: SyntaxAnchor,
        project: impl FnOnce(&jai_parse::TokenStream, &SyntaxTree, NodeId) -> R,
    ) -> Option<R> {
        let input = &self.input;
        if let Some(range) = anchor_range(anchor) {
            let tree =
                jai_parse::parse_item_range_from(input.file, &input.source, &input.tokens, range)?;
            return Some(project(&input.tokens, &tree, tree.root()));
        }
        let (tree, id) = self.outline_node(anchor)?;
        Some(project(&input.tokens, tree, id))
    }

    pub(crate) fn lower_definition(
        self: &Arc<Self>,
        anchor: SyntaxAnchor,
        parent: &Fragment,
    ) -> Option<Fragment> {
        self.with_declaration_syntax_at(anchor, |_, tree, id| {
            let V::Declaration { declaration, .. } = tree.node(id) else {
                return None;
            };
            let mut values = tree.list(declaration.values);
            let value = values.next()?;
            if values.len() != 0 {
                return None;
            }
            // Prefix ABI directives belong to the callable. Keep their actual
            // ranges; only rendering an anonymous expression moves their spelling.
            let body = lower_with_prefix(self, tree, value, Need::Expr, declaration.modifiers)?;
            Some(parent.replayed(body))
        })?
    }

    pub(crate) fn lower_quote(self: &Arc<Self>, quote: QuoteSyntax) -> Option<Fragment> {
        let (at, need) = match quote {
            QuoteSyntax::Null => return None,
            QuoteSyntax::Statement(at) => (at, Need::Stmt),
            QuoteSyntax::Expression(at) => (at, Need::Expr),
        };
        match at.0 {
            Anchor::Outline(id) => lower_fragment(self, &self.input.tree, id, need),
            Anchor::Replay(span) => {
                let tree = self.capture_tree(need, span)?;
                lower_fragment(self, &tree, tree.root(), need)
            },
        }
    }

    pub(super) fn capture_tree(&self, need: Need, span: TextRange) -> Option<SyntaxTree> {
        let OwnedParsed {
            file,
            source,
            tokens,
            ..
        } = &self.input;
        let tree = match need {
            Need::Expr => jai_parse::parse_expression_range(*file, source, tokens, span)?,
            Need::Stmt => {
                let first = tokens.token_at_byte(span.start)?;
                if let Some(body) = tokens.body_range(first) {
                    if tokens.span(body.close()).end != span.end {
                        return None;
                    }
                    jai_parse::parse_body_range_from(*file, source, tokens, body)?
                } else {
                    jai_parse::parse_statement_range_from(*file, source, tokens, span)?
                }
            },
            _ => return None,
        };
        (tree.span(tree.root()) == span).then_some(tree)
    }

    pub(crate) fn lower_aggregate_body(
        self: &Arc<Self>,
        aggregate: &Aggregate,
    ) -> Option<Fragment> {
        let input = &self.input;
        let open = input.tokens.token_at_byte(aggregate.body_range.start)?;
        let range = input.tokens.body_range(open)?;
        let enumeration = matches!(
            aggregate.kind,
            TypeSyntaxAggregateKind::Enum | TypeSyntaxAggregateKind::EnumFlags
        );
        let tree = jai_parse::parse_aggregate_body_range_from(
            input.file,
            &input.source,
            &input.tokens,
            range,
            enumeration,
        )?;
        lower_fragment(self, &tree, tree.root(), Need::Stmt)
    }

    pub(crate) fn lexical_inputs(
        &self,
        span: TextRange,
    ) -> impl Iterator<Item = Option<SymId>> + '_ {
        self.lexical_names(span).map(|name| name.map(|n| n.symbol))
    }

    pub(crate) fn lexical_names(&self, span: TextRange) -> impl Iterator<Item = Option<Name>> + '_ {
        let tokens = &self.input.tokens;
        tokens.ids_in(span).filter_map(|id| {
            if matches!(tokens.kind(id), K::DirInsert | K::DirRunAndInsert) {
                return Some(None);
            }
            tokens.identifier_text(self.bytes(), id).map(|name| {
                let count = self.text(id).iter().take_while(|&&b| b == b'`').count();
                Some(Name {
                    symbol: SymId::intern(&name),
                    backticks: u8::try_from(count).unwrap_or(u8::MAX),
                })
            })
        })
    }

    pub(crate) fn token_spans(
        &self,
        span: TextRange,
    ) -> impl DoubleEndedIterator<Item = TextRange> + '_ {
        let tokens = &self.input.tokens;
        tokens.ids_in(span).map(|id| tokens.span(id))
    }

    pub(crate) fn name_spans(
        &self,
        span: TextRange,
        name: SymId,
        backticks: Option<u8>,
    ) -> impl DoubleEndedIterator<Item = TextRange> + '_ {
        let tokens = &self.input.tokens;
        tokens.ids_in(span).filter_map(move |id| {
            let spelling = tokens.identifier_text(self.bytes(), id)?;
            if spelling.as_ref() != name.as_str() {
                return None;
            }
            let range = tokens.span(id);
            if backticks.is_some_and(|count| {
                self.slice(range)
                    .iter()
                    .take_while(|&&byte| byte == b'`')
                    .count()
                    != usize::from(count)
            }) {
                return None;
            }
            Some(range)
        })
    }

    pub(crate) fn assembly_lines(
        &self,
        body: TextRange,
    ) -> Result<Vec<jai_parse::AsmLine>, TextRange> {
        self.input.tokens.assembly_lines(self.bytes(), body)
    }

    /// Replay reuses tokens rather than lexing again. Carry a lexical cause
    /// even if the damaged token parsed as an otherwise valid literal.
    pub(super) fn replay_diagnostics(&self, tree: &SyntaxTree, span: TextRange) -> Box<[Diag]> {
        if tree.diagnostics().is_empty()
            && let Some(cause) = self.input.lexical_error(tree, span)
        {
            return Box::new([cause.clone()]);
        }
        tree.diagnostics().into()
    }

    pub(crate) fn shared_bytes(&self) -> Arc<[u8]> {
        Arc::clone(&self.input.source)
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.input.source
    }

    pub(super) fn text(&self, token: TokenId) -> &[u8] {
        self.slice(self.input.tokens.span(token))
    }

    pub(super) fn slice(&self, span: TextRange) -> &[u8] {
        &self.bytes()[span.start as usize..span.end as usize]
    }

    pub(super) fn token(&self, tree: &SyntaxTree, id: NodeId) -> Option<TokenId> {
        self.input.tokens.token_at_byte(tree.span(id).start)
    }

    pub(super) fn name(&self, token: TokenId, backticks: u8) -> Name {
        let tokens = &self.input.tokens;
        if tokens
            .flags(token)
            .contains(jai_parse::TokenFlags::HAS_ESCAPE)
            && let Some(spelling) = tokens.identifier_text(self.bytes(), token)
        {
            return Name {
                symbol: SymId::intern(&spelling),
                backticks,
            };
        }
        let text = self.text(token);
        let text = text.get(usize::from(backticks)..).unwrap_or_default();
        let text = text.strip_prefix(b"@").unwrap_or(text);
        let text = text
            .strip_prefix(b"\"")
            .and_then(|text| text.strip_suffix(b"\""))
            .unwrap_or(text);
        Name {
            symbol: SymId::intern(&String::from_utf8_lossy(text)),
            backticks,
        }
    }

    pub(super) fn node_name(&self, tree: &SyntaxTree, id: NodeId) -> Option<Name> {
        self.view_name(tree.node(id))
    }

    pub(super) fn view_name(&self, view: V) -> Option<Name> {
        match view {
            V::Name { token, backticks } => Some(self.name(token, backticks)),
            V::OperatorName { operator } => {
                // Canonical names do not depend on trivia between tokens.
                let spelling = match operator {
                    jai_parse::OperatorName::Token(kind) => kind.spelling()?,
                    jai_parse::OperatorName::Index => "[]",
                    jai_parse::OperatorName::IndexAssign => "[]=",
                    jai_parse::OperatorName::PointerIndex => "*[]",
                };
                Some(Name {
                    symbol: SymId::intern(&format!("operator{spelling}")),
                    backticks: 0,
                })
            },
            _ => None,
        }
    }

    pub(super) fn anchor(&self, tree: &SyntaxTree, id: NodeId) -> SyntaxAnchor {
        if std::ptr::eq(tree, &self.input.tree) {
            outline_anchor(id)
        } else {
            range_anchor(tree.span(id))
        }
    }
}

pub(super) fn outline_anchor(id: NodeId) -> SyntaxAnchor {
    SyntaxAnchor(Anchor::Outline(id))
}

pub(super) fn range_anchor(range: TextRange) -> SyntaxAnchor {
    SyntaxAnchor(Anchor::Replay(range))
}

pub(super) fn anchor_range(at: SyntaxAnchor) -> Option<TextRange> {
    match at.0 {
        Anchor::Replay(range) => Some(range),
        Anchor::Outline(_) => None,
    }
}

pub(super) fn expr_anchor(range: TextRange) -> SyntaxExpressionRef {
    SyntaxExpressionRef(range)
}

pub(super) fn local_token(token: TokenId) -> LocalTokenId {
    LocalTokenId::from_u32(token.to_u32())
}

pub(super) fn literal_kind(kind: K) -> Option<LiteralKind> {
    Some(match kind {
        K::String => LiteralKind::String,
        K::Char => LiteralKind::Character,
        K::HereString => LiteralKind::HereString,
        K::True => LiteralKind::Bool(true),
        K::False => LiteralKind::Bool(false),
        K::Null => LiteralKind::Null,
        kind => LiteralKind::Number(NumberKind::from_token(kind)?),
    })
}

pub(super) fn cast_mode(mode: jai_parse::CastMode) -> CastMode {
    match mode {
        jai_parse::CastMode::Checked => CastMode::Checked,
        jai_parse::CastMode::Unchecked => CastMode::Unchecked,
        jai_parse::CastMode::Truncate => CastMode::Truncate,
        jai_parse::CastMode::Force => CastMode::Force,
    }
}

pub(super) fn aggregate_kind(kind: K) -> Option<TypeSyntaxAggregateKind> {
    Some(match kind {
        K::Struct => TypeSyntaxAggregateKind::Struct,
        K::Union => TypeSyntaxAggregateKind::Union,
        K::Enum => TypeSyntaxAggregateKind::Enum,
        K::EnumFlags => TypeSyntaxAggregateKind::EnumFlags,
        K::Interface => TypeSyntaxAggregateKind::Interface,
        _ => return None,
    })
}

impl Source {
    pub(crate) fn literal_bytes(&self, first: LocalTokenId, last: LocalTokenId) -> &[u8] {
        let first = self.input.tokens.span(TokenId::from_u32(first.to_u32()));
        let last = self.input.tokens.span(TokenId::from_u32(last.to_u32()));
        self.slice(TextRange::new(first.start as usize, last.end as usize))
    }

    pub(crate) fn decode(
        &self,
        token: LocalTokenId,
        kind: LiteralKind,
        segments: Option<&[LocalTokenId]>,
    ) -> Result<DecodedLiteral<'_>, LiteralError<'_>> {
        use jai_parse::literal::{decode_here_string_literal, decode_string_literal};
        let admitted = |token: LocalTokenId| {
            let id = TokenId::from_u32(token.to_u32());
            if let Some(diag) = self.input.tokens.rejection(id) {
                return Err(LiteralError::Rejected(diag));
            }
            Ok(self.text(id))
        };
        let spelling = admitted(token)?;
        let decode = |bytes: &[u8]| decode_string_literal(bytes).map_err(LiteralError::Quoted);
        Ok(match kind {
            LiteralKind::String => {
                let bytes = if let Some(segments) = segments {
                    let mut out = Vec::new();
                    for &segment in segments {
                        out.extend(decode(admitted(segment)?)?);
                    }
                    out
                } else {
                    decode(spelling)?
                };
                DecodedLiteral::Bytes(bytes)
            },
            LiteralKind::Character => DecodedLiteral::Character(decode(spelling)?),
            LiteralKind::HereString => DecodedLiteral::Bytes(
                decode_here_string_literal(spelling).ok_or(LiteralError::MalformedHereString)?,
            ),
            LiteralKind::Number(kind) => DecodedLiteral::Number { spelling, kind },
            LiteralKind::Bool(value) => DecodedLiteral::Bool(value),
            LiteralKind::Null => DecodedLiteral::Null,
        })
    }
}
