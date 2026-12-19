//! Demand lowering from the immutable flat-parser product. Only stable file
//! coordinates ever escape temporary replay trees.

use std::sync::Arc;

use jai_base::{FileId, Inlining, TextRange};
use jai_core::{Diag, ExtraRecord, SymId};
use jai_parse::{NodeId, NodeView as V, Nodes, OwnedParsed, SyntaxTree, TokenId, TokenKind as K};
use smallvec::SmallVec;

use crate::fragments::FragmentData;
use crate::*;

mod build;
mod declarations;
mod directives;
mod expressions;
pub mod hints;
mod outline;
mod source;
mod statements;

use build::{Job, Lowerer, Need};
pub(crate) use source::Source as DirectSource;
use source::*;

/// The direct frontend's file owner. Body trees are temporary and can always
/// be replayed using the original token stream, including nested continuations.
pub struct IrFile {
    source: Arc<Source>,
    outline: TopLevelOutline,
    imports: Vec<ModuleDirectiveSite>,
    parameters: Vec<ModuleParametersSite>,
    effects: rustc_hash::FxHashMap<TokenId, NodeId>,
    fragments: FragmentArena,
}

impl IrFile {
    pub fn parse(file: FileId, source: Arc<[u8]>) -> Self {
        Self::from_parsed(jai_parse::parse_outline_owned(file, source))
    }

    pub fn from_parsed(input: OwnedParsed) -> Self {
        let source = Arc::new(Source::new(input));
        let root = Fragment::new(
            Arc::clone(&source),
            source.input.file,
            FragmentRoot::File,
            source.input.tree.span(source.input.tree.root()),
            Arc::default(),
        );
        let mut file = Self {
            source,
            fragments: FragmentArena::new(root),
            outline: TopLevelOutline::default(),
            imports: Vec::new(),
            parameters: Vec::new(),
            effects: rustc_hash::FxHashMap::default(),
        };
        file.index();
        file
    }

    pub fn file(&self) -> FileId {
        self.source.input.file
    }
    pub fn source(&self) -> &[u8] {
        self.source.bytes()
    }
    /// Canonical identifier spellings from the retained token stream, including
    /// opaque bodies. Ordinary names borrow source bytes; none are interned here.
    pub fn identifier_spellings(&self) -> impl Iterator<Item = std::borrow::Cow<'_, str>> + '_ {
        let input = &self.source.input;
        input
            .tokens
            .ids()
            .filter_map(|id| input.tokens.identifier_text(&input.source, id))
    }
    pub fn diagnostics(&self) -> impl Iterator<Item = &Diag> {
        self.source
            .input
            .lex_diagnostics()
            .iter()
            .chain(self.source.input.tree.diagnostics())
    }
    pub fn outline(&self) -> &TopLevelOutline {
        &self.outline
    }
    pub fn module_directives(&self) -> impl ExactSizeIterator<Item = &ModuleDirectiveSite> {
        self.imports.iter()
    }
    /// Retrieve by ordinal in this file's `module_directives()` iteration.
    pub fn module_directive(&self, index: usize) -> Option<&ModuleDirectiveSite> {
        self.imports.get(index)
    }
    pub fn module_parameters(&self) -> impl ExactSizeIterator<Item = &ModuleParametersSite> {
        self.parameters.iter()
    }
    pub fn fragments(&self) -> &FragmentArena {
        &self.fragments
    }

    pub fn fragments_mut(&mut self) -> &mut FragmentArena {
        &mut self.fragments
    }

    pub fn lower_declaration(&self, id: LocalDeclId) -> Option<Fragment> {
        let row = self.outline.declaration(id)?;
        self.lower_declaration_at(row.syntax)
    }

    pub fn lower_declaration_at(&self, anchor: SyntaxAnchor) -> Option<Fragment> {
        self.source
            .with_declaration_syntax_at(anchor, |_, tree, id| self.lower(tree, id, Need::Decl))?
    }

    /// Read one admitted declaration in its owning token stream. IDs in the
    /// supplied tree are product-local; only byte locations and body ranges
    /// can be used after the callback returns.
    pub fn with_declaration_syntax<R>(
        &self,
        id: LocalDeclId,
        project: impl FnOnce(&jai_parse::TokenStream, &SyntaxTree, NodeId) -> R,
    ) -> Option<R> {
        self.source
            .with_declaration_syntax_at(self.outline.declaration(id)?.syntax, project)
    }

    pub fn lower_procedure_body(&self, id: LocalDeclId) -> Option<Fragment> {
        let head = self.lower_declaration(id)?;
        let FragmentRoot::Declaration(decl) = head.root() else {
            return None;
        };
        let Initializer::Procedure(proc) = head.declaration(decl).initializer else {
            return None;
        };
        self.lower_procedure_continuation(&head.procedure(proc).body)
    }

    pub fn lower_procedure_continuation(&self, body: &ProcedureBody) -> Option<Fragment> {
        self.source.lower_procedure_continuation::<true>(body)
    }

    pub fn lower_syntax_body(&self, at: SyntaxAnchor) -> Option<Fragment> {
        self.source.lower_syntax_body(at)
    }

    pub fn lower_syntax_expression(&self, at: &SyntaxExpressionRef) -> Option<Fragment> {
        self.source.lower_syntax_expression(at)
    }

    /// Read the binding promise from an outline root without lowering a body.
    pub fn placeholder_name(&self, root: MandatoryRoot) -> Option<SymId> {
        if root.kind != MandatoryKind::Placeholder {
            return None;
        }
        let tree = &self.source.input.tree;
        let id = *self
            .effects
            .get(&TokenId::from_u32(u32::try_from(root.token).ok()?))?;
        let V::Directive { values, .. } = tree.node(id) else {
            return None;
        };
        let mut operands = tree.list(values);
        let V::Name {
            token,
            backticks: 0,
        } = tree.node(operands.next()?)
        else {
            return None;
        };
        operands
            .next()
            .is_none()
            .then(|| self.source.name(token, 0).symbol)
    }

    pub fn lower_mandatory(&self, root: MandatoryRoot) -> Option<Fragment> {
        let tree = &self.source.input.tree;
        let id = *self
            .effects
            .get(&TokenId::from_u32(u32::try_from(root.token).ok()?))?;
        if root.kind == MandatoryKind::CompileConditional {
            let V::Conditional { branches, .. } = tree.node(id) else {
                return None;
            };
            if branches.is_switch {
                return self.lower_case_labels(id, branches);
            }
            return self.lower(tree, branches.condition, Need::Expr);
        }
        self.lower(tree, id, Need::Stmt)
    }

    pub fn lower_run_operand(&self, root: MandatoryRoot) -> Option<Fragment> {
        root.kind.run_use()?;
        let tree = &self.source.input.tree;
        let id = *self
            .effects
            .get(&TokenId::from_u32(u32::try_from(root.token).ok()?))?;
        let V::Directive { values, .. } = tree.node(id) else {
            return None;
        };
        let operand = tree.list(values).next_back()?;
        match tree.node(operand) {
            V::Block { .. }
                if matches!(root.kind, MandatoryKind::HostRun(_))
                    && outline_anchor(id) == root.syntax =>
            {
                self.lower_host_block(tree.span(operand))
            },
            V::Block { .. } => self.lower_syntax_body(range_anchor(tree.span(operand))),
            V::Procedure {
                form: jai_parse::ProcForm::DirectiveBody,
                ..
            } => {
                let fragment = self.lower(tree, id, Need::Expr)?;
                let FragmentRoot::Expression(expr) = fragment.root() else {
                    return None;
                };
                let ExprView::Directive { directive } = fragment.expr(expr) else {
                    return None;
                };
                let invocation = fragment
                    .list(fragment.directive(directive).arguments)
                    .next_back()?;
                fragment.subfragment(FragmentRoot::Expression(invocation))
            },
            V::Procedure { signature, .. } => {
                let body = signature.body?;
                match tree.node(body) {
                    V::DeferredBody { range } => self.source.lower_braced::<true>(range),
                    V::Block { .. } => self.lower_syntax_body(range_anchor(tree.span(body))),
                    _ => self.lower(tree, body, Need::Expr),
                }
            },
            _ => self.lower(tree, operand, Need::Expr),
        }
    }

    fn lower_host_block(&self, span: TextRange) -> Option<Fragment> {
        let parsed = self.source.capture_tree(Need::Stmt, span)?;
        let tree = &parsed;
        let V::Block { items } = tree.node(tree.root()) else {
            return None;
        };
        // The indexed module requests execute as scope mutators, not
        // again as lexical imports while checking the run procedure.
        let mut lower = Lowerer::new(&self.source, tree);
        let mut statements = SmallVec::<[_; 8]>::new();
        for item in tree.list(items) {
            if let V::Directive { token, .. } = tree.node(item)
                && self.effects.contains_key(&token)
            {
                continue;
            }
            lower.walk(Job(item, Need::Stmt));
            statements.push(lower.stmt(item));
        }
        lower.data.replay_diagnostics = self.source.replay_diagnostics(tree, span);
        let statements = lower.list(&statements);
        let body = lower.push_stmt(StmtView::Block { statements }, span);
        Some(Fragment::new(
            Arc::clone(&self.source),
            self.file(),
            FragmentRoot::Statement(body),
            span,
            Arc::new(lower.data),
        ))
    }

    fn lower(&self, tree: &SyntaxTree, id: NodeId, need: Need) -> Option<Fragment> {
        lower_fragment(&self.source, tree, id, need)
    }
}

fn lower_fragment(
    source: &Arc<Source>,
    tree: &SyntaxTree,
    id: NodeId,
    need: Need,
) -> Option<Fragment> {
    lower_with_prefix(source, tree, id, need, Nodes::EMPTY)
}

fn lower_with_prefix(
    source: &Arc<Source>,
    tree: &SyntaxTree,
    id: NodeId,
    need: Need,
    prefix: Nodes,
) -> Option<Fragment> {
    let mut lower = Lowerer::new(source, tree);
    lower.walk(Job(id, need));
    if !prefix.is_empty() && matches!(tree.node(id), V::Procedure { .. }) {
        let abi = tree.list(prefix).filter(|&node| {
            matches!(tree.node(node), V::Directive { token, .. }
                if matches!(source.input.tokens.kind(token), K::DirNoContext | K::DirCCall))
        });
        lower.prepend_modifiers(lower.proc(id), abi);
    }
    let root = match need {
        Need::Decl => FragmentRoot::Declaration(lower.decl(id)?),
        Need::Expr => FragmentRoot::Expression(lower.expr(id)),
        Need::Stmt => FragmentRoot::Statement(lower.stmt(id)),
        _ => return None,
    };
    if !std::ptr::eq(tree, &source.input.tree) {
        lower.data.replay_diagnostics = source.replay_diagnostics(tree, tree.span(id));
    } else if let Some(cause) = source.input.declaration_error(id) {
        // An outline contains unrelated declarations. Propagate only the
        // cause owned by this binding, just as on a demanded body replay.
        lower.data.replay_diagnostics = Box::new([cause.clone()]);
    }
    Some(Fragment::new(
        Arc::clone(source),
        source.input.file,
        root,
        tree.span(id),
        Arc::new(lower.data),
    ))
}

pub(super) fn generated(
    input: OwnedParsed,
    origin: FragmentOrigin,
    expression: bool,
) -> (Fragment, Vec<Diag>) {
    let mut diagnostics = input.lex_diagnostics().to_vec();
    diagnostics.extend_from_slice(input.tree.diagnostics());
    let source = Arc::new(Source::new(input));
    let tree = &source.input.tree;
    let need = if expression { Need::Expr } else { Need::Stmt };
    let fragment = lower_fragment(&source, tree, tree.root(), need)
        .expect("a statement or expression root always has a recovery row");
    (
        fragment.instantiated(origin, ROOT_SYNTAX_CONTEXT),
        diagnostics,
    )
}
