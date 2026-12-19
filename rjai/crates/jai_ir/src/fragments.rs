//! Immutable fragment data and stable publication by the serial coordinator.

use std::sync::Arc;

use jai_base::{FileId, TextRange};
use jai_core::{ChunkedOnceTable, Diag, ExtraBuf, ExtraRecord, IndexVec, PodU32, SymId};
use jai_intern::SyntaxContextId;

use crate::lower_parse::DirectSource;
use crate::nodes::*;
use crate::{DirectiveKind, LocalNode, NodeCtxOverrides, NumberKind, QuoteSyntax, SyntaxAnchor};

#[derive(Clone, Copy, Debug)]
pub enum FragmentOrigin {
    Authored,
    InsertText { site: NodeRef },
    InsertCode { site: NodeRef, capture: NodeRef },
    Expand { call_site: NodeRef },
    BodyRevision { previous: FragmentId, site: NodeRef },
}

#[derive(Clone, Copy, Debug)]
pub enum FragmentRoot {
    /// File-scope bindings and effects live in `IrFile::outline`.
    File,
    /// The whole authored declaration. Selection of one binding belongs to the checker.
    Declaration(LocalDeclId),
    Statement(LocalStmtId),
    Expression(LocalExprId),
}

/// Authored linkage before library lookup. An explicit symbol is nonempty,
/// UTF-8 and free of embedded NULs.
#[derive(Debug)]
pub struct ForeignOperands {
    pub library: Option<LocalExprId>,
    pub symbol: Option<String>,
}

#[derive(Debug)]
pub struct ForeignOperandError {
    pub span: TextRange,
    pub message: String,
}

// A rendered identifier may belong to a continuation, not this arena. Keep
// its source coordinates with the view, never on a shared body cache entry.
struct OccurrenceContexts {
    nodes: NodeCtxOverrides,
    identifiers: Arc<jai_base::HashMap<TextRange, SyntaxContextId>>,
}

/// One owning view of lowered IR. Local IDs belong to the immutable arena
/// shared by this view and its subfragments, not to the source file.
pub struct Fragment {
    file: FileId,
    source: Arc<DirectSource>,
    root: FragmentRoot,
    statement_sequence: Option<LocalStmtId>,
    span: TextRange,
    origin: FragmentOrigin,
    context: SyntaxContextId,
    node_ctx_overrides: Option<Arc<OccurrenceContexts>>,
    pub(super) data: Arc<FragmentData>,
}

#[derive(Default)]
pub(super) struct FragmentData {
    pub(super) replay_diagnostics: Box<[Diag]>,
    pub(super) exprs: IndexVec<LocalExprId, ExprNode>,
    pub(super) expr_spans: IndexVec<LocalExprId, TextRange>,
    pub(super) stmts: IndexVec<LocalStmtId, StmtNode>,
    pub(super) while_labels: Vec<(LocalStmtId, SymId)>,
    pub(super) stmt_spans: IndexVec<LocalStmtId, TextRange>,
    pub(super) types: IndexVec<LocalTypeId, TypeExprNode>,
    pub(super) type_spans: IndexVec<LocalTypeId, TextRange>,
    pub(super) decls: IndexVec<LocalDeclId, Declaration>,
    pub(super) procs: IndexVec<LocalProcId, Procedure>,
    pub(super) aggregates: IndexVec<LocalAggregateId, Aggregate>,
    pub(super) directives: IndexVec<LocalDirectiveId, DirectiveUse>,
    pub(super) using: IndexVec<LocalUsingId, Using>,
    pub(super) lengths: IndexVec<LocalLengthId, Length>,
    pub(super) quotes: IndexVec<LocalQuoteId, QuoteSyntax>,
    pub(super) string_sequences: rustc_hash::FxHashMap<LocalTokenId, Box<[LocalTokenId]>>,
    pub(super) extra: ExtraBuf,
}

impl Fragment {
    pub(super) fn new(
        source: Arc<DirectSource>,
        file: FileId,
        root: FragmentRoot,
        span: TextRange,
        data: Arc<FragmentData>,
    ) -> Self {
        Self {
            file,
            source,
            root,
            statement_sequence: None,
            span,
            origin: FragmentOrigin::Authored,
            context: SyntaxContextId::from_u32(0),
            node_ctx_overrides: None,
            data,
        }
    }

    /// Parse generated statements directly, without adding a source wrapper.
    /// A recovery fragment and diagnostics use byte offsets in these bytes.
    /// The caller assigns the insertion's lexical context before publication.
    pub fn parse_generated_statements(
        file: FileId,
        source: jai_parse::GeneratedSource,
        origin: FragmentOrigin,
    ) -> (Self, Vec<Diag>) {
        let (mut fragment, diagnostics) = crate::lower_parse::generated(
            jai_parse::parse_statements_owned(file, source),
            origin,
            false,
        );
        let FragmentRoot::Statement(id) = fragment.root else {
            unreachable!("generated statement sequence")
        };
        fragment.statement_sequence = Some(id);
        (fragment, diagnostics)
    }

    /// Only the synthetic block around a generated list splices into the
    /// surrounding scope. An authored block, including one in the list or
    /// captured as Code, has its own lexical lifetime.
    pub fn statement_splice(&self) -> Option<List<LocalStmtId>> {
        let FragmentRoot::Statement(id) = self.root else {
            return None;
        };
        if self.statement_sequence != Some(id) {
            return None;
        }
        let StmtView::Block { statements } = self.stmt(id) else {
            unreachable!("statement sequence is a synthetic block")
        };
        Some(statements)
    }

    /// Parse one generated expression with an optional `;`. Empty input and
    /// extra tokens diagnose in the generated source's own file and coordinates.
    pub fn parse_generated_expression(
        file: FileId,
        source: jai_parse::GeneratedSource,
        origin: FragmentOrigin,
    ) -> (Self, Vec<Diag>) {
        crate::lower_parse::generated(
            jai_parse::parse_expression_owned(file, source),
            origin,
            true,
        )
    }

    /// Own another root in this arena without parsing, copying, or renumbering
    /// nodes. The same source, origin and node contexts remain live even if
    /// this fragment is dropped. Use the new root to traverse live syntax;
    /// the `*_ids` iterators still enumerate the whole shared arena.
    ///
    /// Use IDs issued by this arena. Out-of-bounds IDs
    /// return `None`; IDs from another arena cannot be distinguished by value.
    pub fn subfragment(&self, root: FragmentRoot) -> Option<Self> {
        let span = match root {
            FragmentRoot::File if matches!(self.root, FragmentRoot::File) => self.span,
            FragmentRoot::File => return None,
            FragmentRoot::Declaration(decl) => {
                let declaration = self.data.decls.get(decl)?;
                self.syntax_span(declaration.syntax)?
            },
            FragmentRoot::Statement(id) => *self.data.stmt_spans.get(id)?,
            FragmentRoot::Expression(id) => *self.data.expr_spans.get(id)?,
        };
        Some(Self {
            file: self.file,
            source: Arc::clone(&self.source),
            root,
            statement_sequence: self.statement_sequence,
            span,
            origin: self.origin,
            context: self.context,
            node_ctx_overrides: self.node_ctx_overrides.clone(),
            data: Arc::clone(&self.data),
        })
    }

    /// Set how this not-yet-published fragment was instantiated. Its source
    /// and coordinates remain those of the syntax it lowered.
    #[must_use]
    pub fn instantiated(mut self, origin: FragmentOrigin, context: SyntaxContextId) -> Self {
        self.origin = origin;
        self.context = context;
        self
    }

    /// Diagnostics from parsing the demanded syntax, in original file coordinates.
    pub fn replay_diagnostics(&self) -> &[Diag] {
        &self.data.replay_diagnostics
    }

    /// Replay one captured argument expression or quoted statement (including
    /// the statement view of a brace argument) on its admitted token stream.
    /// Only a complete, exact window reaches `project`. Replay-local nodes
    /// are valid only in the callback; tokens still index the original file.
    pub fn with_capture_syntax<R>(
        &self,
        project: impl FnOnce(&jai_parse::TokenStream, &jai_parse::SyntaxTree) -> R,
    ) -> Option<R> {
        self.source
            .with_capture_syntax(self.root, self.span, project)
    }

    pub fn file(&self) -> FileId {
        self.file
    }
    pub fn source(&self) -> &[u8] {
        self.source.bytes()
    }
    /// Retain the original bytes with their absolute coordinates, without a file-sized copy.
    pub fn shared_source(&self) -> Arc<[u8]> {
        self.source.shared_bytes()
    }

    /// An explicit context override, independent of the capture site's default.
    pub fn node_context_override(&self, node: LocalNode) -> Option<SyntaxContextId> {
        self.node_ctx_overrides.as_ref()?.nodes.get(node)
    }

    /// Syntax contexts explicitly assigned to occurrences within this view's
    /// span. Views may share an arena; no scan of its unmodified nodes is needed.
    pub fn context_overrides(
        &self,
    ) -> impl Iterator<Item = (LocalNode, TextRange, SyntaxContextId)> + '_ {
        self.node_ctx_overrides
            .iter()
            .flat_map(|table| table.nodes.iter())
            .filter_map(|(node, ctx)| {
                let span = match node {
                    LocalNode::Expression(id) => *self.data.expr_spans.get(id)?,
                    LocalNode::Statement(id) => *self.data.stmt_spans.get(id)?,
                    LocalNode::Type(id) => *self.data.type_spans.get(id)?,
                    LocalNode::Declaration(id) => {
                        self.syntax_span(self.data.decls.get(id)?.syntax)?
                    },
                };
                (span.start >= self.span.start && span.end <= self.span.end)
                    .then_some((node, span, ctx))
            })
    }

    pub fn syntax_span(&self, anchor: SyntaxAnchor) -> Option<TextRange> {
        self.source.anchor_span(anchor)
    }
    pub fn root(&self) -> FragmentRoot {
        self.root
    }
    pub fn span(&self) -> TextRange {
        self.span
    }
    pub fn origin(&self) -> FragmentOrigin {
        self.origin
    }
    pub fn context(&self) -> SyntaxContextId {
        self.context
    }
    pub fn node_context(&self, node: LocalNode) -> SyntaxContextId {
        self.node_context_override(node).unwrap_or(self.context)
    }

    #[must_use]
    pub fn with_node_contexts(mut self, overrides: NodeCtxOverrides) -> Self {
        let identifiers = overrides
            .iter()
            .filter_map(|(node, ctx)| {
                let LocalNode::Expression(id) = node else {
                    return None;
                };
                let &range = self.data.expr_spans.get(id)?;
                matches!(self.expr(id), ExprView::Ident { .. }).then_some((range, ctx))
            })
            .collect();
        self.node_ctx_overrides = Some(Arc::new(OccurrenceContexts {
            nodes: overrides,
            identifiers: Arc::new(identifiers),
        }));
        self
    }

    /// Identifier grafts in this source window, including names in bodies
    /// whose local expression IDs have not yet been allocated.
    pub fn identifier_contexts(&self) -> impl Iterator<Item = (TextRange, SyntaxContextId)> + '_ {
        self.node_ctx_overrides
            .iter()
            .flat_map(|table| table.identifiers.iter())
            .filter(|(range, _)| range.start >= self.span.start && range.end <= self.span.end)
            .map(|(&range, &ctx)| (range, ctx))
    }

    /// Assign exact rendered identifier occurrences to this view and any
    /// continuations replayed from it. Non-identifier nodes never match.
    #[must_use]
    pub fn with_identifier_contexts(
        mut self,
        identifiers: Arc<jai_base::HashMap<TextRange, SyntaxContextId>>,
    ) -> Self {
        if !identifiers.is_empty() {
            let entries = self
                .expr_ids()
                .filter_map(|id| {
                    let &ctx = identifiers.get(&self.expr_span(id))?;
                    matches!(self.expr(id), ExprView::Ident { .. })
                        .then_some((LocalNode::Expression(id), ctx))
                })
                .collect();
            self.node_ctx_overrides = Some(Arc::new(OccurrenceContexts {
                nodes: NodeCtxOverrides::new(entries).expect("one context per identifier"),
                identifiers,
            }));
        }
        self
    }

    pub(crate) fn replayed(&self, body: Self) -> Self {
        let body = body.instantiated(self.origin, self.context);
        match &self.node_ctx_overrides {
            Some(table) => body.with_identifier_contexts(Arc::clone(&table.identifiers)),
            None => body,
        }
    }

    /// Reads a view issued by this fragment; foreign/out-of-range IDs are not
    /// valid inputs. Use `*_ids` to iterate the complete local domain.
    pub fn expr(&self, id: LocalExprId) -> ExprView {
        self.data.exprs[id].view(&self.data.extra)
    }
    /// Known destination requirements, without evaluating an expression.
    pub fn contextual_result(&self, id: LocalExprId) -> Option<ContextualResult> {
        self.data.exprs[id].contextual_result()
    }
    /// An enum mask whose value leaves are all leading-dot members. This
    /// propagates through `~`, `&`, `|`, `^`, single-value block tails, and
    /// runtime `ifx` value arms, but not through `#ifx`.
    pub fn is_dotless_enum_mask(&self, id: LocalExprId) -> bool {
        self.contextual_result(id) == Some(ContextualResult::EnumMember)
    }
    pub fn stmt(&self, id: LocalStmtId) -> StmtView {
        self.data.stmts[id].view(&self.data.extra)
    }
    /// The authored selector in `while label := condition`. Other statements
    /// and unlabeled loops have no selector.
    pub fn while_label(&self, stmt: LocalStmtId) -> Option<SymId> {
        let labels = &self.data.while_labels;
        let index = labels
            .binary_search_by_key(&stmt.index(), |(id, _)| id.index())
            .ok()?;
        Some(labels[index].1)
    }
    pub fn ty(&self, id: LocalTypeId) -> TypeExprView {
        self.data.types[id].view(&self.data.extra)
    }
    pub fn expr_span(&self, id: LocalExprId) -> TextRange {
        self.data.expr_spans[id]
    }
    pub fn stmt_span(&self, id: LocalStmtId) -> TextRange {
        self.data.stmt_spans[id]
    }
    pub fn type_span(&self, id: LocalTypeId) -> TextRange {
        self.data.type_spans[id]
    }
    pub fn declaration(&self, id: LocalDeclId) -> &Declaration {
        &self.data.decls[id]
    }
    pub fn procedure(&self, id: LocalProcId) -> &Procedure {
        &self.data.procs[id]
    }
    /// Resume the header on the token stream that produced it. A generated
    /// fragment need not have an outline, even when nested in a source file.
    pub fn lower_procedure_body(&self, id: LocalProcId) -> Option<Self> {
        self.procedure_body::<true>(id)
    }
    /// A concrete declaration with a single publication owner needs no
    /// cross-instance lookup. Use `lower_procedure_body` for reusable syntax.
    pub fn lower_single_procedure_body(&self, id: LocalProcId) -> Option<Self> {
        self.procedure_body::<false>(id)
    }
    fn procedure_body<const SHARE: bool>(&self, id: LocalProcId) -> Option<Self> {
        let body = self
            .source
            .lower_procedure_continuation::<SHARE>(&self.procedure(id).body)?;
        Some(self.replayed(body))
    }
    /// Replay a local `#run` or `#modify` anchor from this fragment.
    pub fn lower_syntax_body(&self, at: SyntaxAnchor) -> Option<Self> {
        let body = self.source.lower_syntax_body(at)?;
        Some(self.replayed(body))
    }
    pub fn aggregate(&self, id: LocalAggregateId) -> &Aggregate {
        &self.data.aggregates[id]
    }
    /// Replay members on this fragment's admitted tokens. Generated text
    /// owns a token stream but has no file outline.
    pub fn lower_aggregate_body(&self, id: LocalAggregateId) -> Option<Fragment> {
        let body = self.source.lower_aggregate_body(self.aggregate(id))?;
        Some(self.replayed(body))
    }
    pub fn directive(&self, id: LocalDirectiveId) -> &DirectiveUse {
        &self.data.directives[id]
    }
    /// Resolve a replacement hook's lowered statement in this arena.
    /// Absent hooks and hooks without statement syntax return `None`.
    pub fn insert_hook_body(
        &self,
        id: LocalDirectiveId,
        option: crate::DirectiveInsertOptionKind,
    ) -> Option<LocalStmtId> {
        let DirectivePayload::Insert { options, .. } = &self.data.directives.get(id)?.payload
        else {
            return None;
        };
        let value = options
            .iter()
            .find_map(|&(kind, value)| (kind == option).then_some(value))?;
        match self.expr(value) {
            ExprView::Block { body } => Some(body),
            _ => None,
        }
    }

    pub fn using(&self, id: LocalUsingId) -> &Using {
        &self.data.using[id]
    }
    pub fn length(&self, id: LocalLengthId) -> Length {
        self.data.lengths[id]
    }
    pub fn quoted(&self, id: LocalQuoteId) -> QuoteSyntax {
        self.data.quotes[id]
    }
    /// Lower just this payload from its owning syntax, without evaluating it.
    /// `#code,null` has no payload and returns `None`.
    /// Generated fragments retain their parsed tree; temporary body trees
    /// leave exact replay windows in the same source's token stream.
    pub fn lower_quote(&self, id: LocalQuoteId) -> Option<Self> {
        let payload = self.source.lower_quote(self.quoted(id))?;
        Some(self.replayed(payload))
    }

    /// Re-root a named procedure or aggregate at the initializer expression.
    pub fn lower_definition(&self, id: LocalDeclId) -> Option<Self> {
        let decl = self.declaration(id);
        if !matches!(
            decl.initializer,
            Initializer::Procedure(_) | Initializer::Aggregate(_)
        ) {
            return None;
        }
        self.source.lower_definition(decl.syntax, self)
    }

    /// Candidate lexical names in this source window, including repeated uses
    /// and selectors. Does not replay syntax or scan the enclosing arena.
    pub fn identifiers(&self, span: TextRange) -> impl Iterator<Item = SymId> + '_ {
        self.lexical_inputs(span).flatten()
    }

    /// Candidate reads in source order. `None` represents an insertion whose
    /// generated text may read names absent from the source window.
    pub fn lexical_inputs(&self, span: TextRange) -> impl Iterator<Item = Option<SymId>> + '_ {
        self.source.lexical_inputs(span)
    }

    /// Like [`Self::lexical_inputs`], preserving caller marks on identifiers.
    pub fn lexical_names(&self, span: TextRange) -> impl Iterator<Item = Option<Name>> + '_ {
        self.source.lexical_names(span)
    }

    /// Significant tokens in a diagnostic window, excluding comments and whitespace.
    pub fn token_spans(&self, span: TextRange) -> impl DoubleEndedIterator<Item = TextRange> + '_ {
        self.source.token_spans(span)
    }

    /// Authored spans of name tokens wholly in `span`, matched by lexical
    /// spelling. `backticks` restricts the number of caller marks when the
    /// consumer's binding identity distinguishes them.
    pub fn name_spans(
        &self,
        span: TextRange,
        name: SymId,
        backticks: Option<u8>,
    ) -> impl DoubleEndedIterator<Item = TextRange> + '_ {
        self.source.name_spans(span, name, backticks)
    }

    pub fn assembly_lines(&self, body: TextRange) -> Result<Vec<jai_parse::AsmLine>, TextRange> {
        self.source.assembly_lines(body)
    }

    pub fn text(&self, range: TextRange) -> &[u8] {
        &self.source()[range.start as usize..range.end as usize]
    }

    pub fn list<T: ExtraRecord>(
        &self,
        list: List<T>,
    ) -> impl ExactSizeIterator<Item = T> + DoubleEndedIterator {
        self.data.extra.list(list.0)
    }
    pub fn expr_ids(
        &self,
    ) -> impl ExactSizeIterator<Item = LocalExprId> + DoubleEndedIterator + use<> {
        ids(self.data.exprs.len())
    }
    /// Statement dependencies precede their parents, not necessarily in execution order.
    pub fn stmt_ids(
        &self,
    ) -> impl ExactSizeIterator<Item = LocalStmtId> + DoubleEndedIterator + use<> {
        ids(self.data.stmts.len())
    }
    pub fn type_ids(
        &self,
    ) -> impl ExactSizeIterator<Item = LocalTypeId> + DoubleEndedIterator + use<> {
        ids(self.data.types.len())
    }
}

fn ids<I: PodU32>(len: usize) -> impl ExactSizeIterator<Item = I> + DoubleEndedIterator {
    (0..len).map(|id| I::from_u32(u32::try_from(id).expect("IR index space exhausted")))
}

/// The root has index zero. Publication order of subsequent fragments is
/// chosen by the caller, not by racing worker threads. A reader never waits
/// for any unpublished fragment and no existing fragment can be replaced.
pub struct FragmentArena {
    entries: ChunkedOnceTable<Box<Fragment>>,
    next: u32,
}

impl FragmentArena {
    pub(super) fn new(root: Fragment) -> Self {
        let entries = ChunkedOnceTable::<Box<Fragment>>::new();
        assert!(entries.insert(0, Box::new(root)).is_ok());
        Self { entries, next: 1 }
    }

    pub fn root(&self) -> &Fragment {
        self.get(FragmentId::ROOT)
            .expect("authored root is published at construction")
    }

    pub fn get(&self, id: FragmentId) -> Option<&Fragment> {
        self.entries.get(id.to_u32()).map(Box::as_ref)
    }

    /// Requires unique publication authority, even when a worker prepared the
    /// fragment. Already published products remain readable at their old IDs.
    pub fn append(&mut self, fragment: Fragment) -> FragmentId {
        let id = self.next;
        assert!(self.entries.insert(id, Box::new(fragment)).is_ok());
        self.next = id + 1;
        FragmentId::from_u32(id)
    }

    pub fn len(&self) -> usize {
        self.next as usize
    }
    pub fn is_empty(&self) -> bool {
        false
    }
}

#[derive(Debug)]
pub enum DecodedLiteral<'a> {
    Number {
        spelling: &'a [u8],
        kind: NumberKind,
    },
    Bytes(Vec<u8>),
    Character(Vec<u8>),
    Bool(bool),
    Null,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiteralError<'a> {
    /// Original lexical rejection of the selected token or string segment.
    Rejected(&'a Diag),
    Quoted(jai_parse::LiteralError),
    MalformedHereString,
}

impl Fragment {
    /// Decode the optional library handle and symbol on a global declaration.
    pub fn external_global(&self) -> Result<Option<ForeignOperands>, ForeignOperandError> {
        let FragmentRoot::Declaration(decl) = self.root() else {
            return Ok(None);
        };
        self.foreign_operands(self.list(self.declaration(decl).modifiers).map(|id| {
            let d = self.directive(id);
            (d.kind, d.span, d.arguments)
        }))
    }

    /// Structural procedure types carry only the calling convention. Use this
    /// for declarations, where the symbol and library have meaning.
    pub fn foreign_procedure(
        &self,
        procedure: &Procedure,
    ) -> Result<Option<ForeignOperands>, ForeignOperandError> {
        self.foreign_operands(
            procedure
                .modifiers
                .iter()
                .map(|m| (m.kind, m.range, m.arguments)),
        )
    }

    fn foreign_operands(
        &self,
        modifiers: impl Iterator<Item = (DirectiveKind, TextRange, List<LocalExprId>)>,
    ) -> Result<Option<ForeignOperands>, ForeignOperandError> {
        let mut linkage = None;
        for (kind, span, arguments) in modifiers {
            let directive = match kind {
                DirectiveKind::Foreign => "#foreign",
                DirectiveKind::Elsewhere => "#elsewhere",
                _ => continue,
            };
            if linkage.is_some() {
                return Err(ForeignOperandError {
                    span,
                    message: format!("duplicate linkage directive {directive}"),
                });
            }
            let mut library = None;
            let mut symbol = None;
            for arg in self.list(arguments) {
                let error = |message| ForeignOperandError {
                    span: self.expr_span(arg),
                    message,
                };
                let Some(bytes) = self
                    .string_argument(arg)
                    .map_err(|why| error(format!("invalid {directive} symbol: {why:?}")))?
                else {
                    if library.is_some() || symbol.is_some() {
                        return Err(error(format!("expected a quoted {directive} symbol")));
                    }
                    library = Some(arg);
                    continue;
                };
                if symbol.is_some() {
                    return Err(error(format!("duplicate {directive} symbol")));
                }
                let name = String::from_utf8(bytes)
                    .map_err(|_| error(format!("{directive} symbol must be UTF-8")))?;
                if name.is_empty() || name.contains('\0') {
                    return Err(error(format!(
                        "invalid empty or NUL-containing {directive} symbol"
                    )));
                }
                symbol = Some(name);
            }
            linkage = Some(ForeignOperands { library, symbol });
        }
        Ok(linkage)
    }

    fn string_argument(&self, arg: LocalExprId) -> Result<Option<Vec<u8>>, LiteralError<'_>> {
        let ExprView::Literal {
            kind: LiteralKind::String,
            token,
        } = self.expr(arg)
        else {
            return Ok(None);
        };
        let DecodedLiteral::Bytes(bytes) = self.decode_literal(token, LiteralKind::String)? else {
            unreachable!("string literal decodes to bytes");
        };
        Ok(Some(bytes))
    }

    /// Optional quoted payload of non-linkage modifiers such as `#deprecated`.
    pub fn modifier_string(
        &self,
        modifier: &ProcModifier,
    ) -> Result<Option<Vec<u8>>, LiteralError<'_>> {
        self.list(modifier.arguments)
            .find_map(|arg| self.string_argument(arg).transpose())
            .transpose()
    }

    /// Exact spelling, including number radix, escapes, and delimiters.
    pub fn literal_bytes(&self, token: LocalTokenId) -> &[u8] {
        let end = self
            .data
            .string_sequences
            .get(&token)
            .and_then(|sequence| sequence.last().copied())
            .unwrap_or(token);
        self.source.literal_bytes(token, end)
    }

    /// Decode closed literal forms without assigning a semantic numeric type
    /// or narrowing the original numeric lexeme.
    pub fn decode_literal(
        &self,
        token: LocalTokenId,
        kind: LiteralKind,
    ) -> Result<DecodedLiteral<'_>, LiteralError<'_>> {
        self.source.decode(
            token,
            kind,
            self.data.string_sequences.get(&token).map(Box::as_ref),
        )
    }
}
