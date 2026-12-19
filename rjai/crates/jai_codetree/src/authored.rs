//! Demand-scoped presentation from the frontend's admitted flat declarations.

mod compound;
mod members;

use std::borrow::Cow;

use jai_base::TextRange;
use jai_ir::{IrFile, LocalDeclId};
use jai_parse::{
    DeclForm, NodeId, NodeView as V, ProcForm, SyntaxTree, TokenId, TokenKind as K, TokenStream,
};

use crate::builder::NodeBuilder;
use crate::{
    AuthoredSyntax, CaptureError, CodeChildRole as Role, CodeClassification, CodeNodeData as Data,
    CodeNodeId, CodeNodeKind as Kind, CodeSourceText, CodeSyntaxContextId, CodeTree, ScopeRef,
};

/// Project an exact, retained full-file parser product. `Ok(None)` means a
/// form is not supported by flat presentation; a validation error is returned
/// without trying a different parser. Published occurrences retain this product.
pub fn project_source_code(
    unit: impl Into<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    parsed: &std::sync::Arc<jai_parse::OwnedParsed>,
    source_name: &[u8],
) -> Result<Option<CodeTree>, CaptureError> {
    if !parsed.tree.diagnostics().is_empty() {
        return recovered_directive_error(&parsed.tokens, &parsed.tree).map_or(Ok(None), Err);
    }
    let mut projection =
        Projection::for_retained_source(unit, parsed, CodeSyntaxContextId(0), RetainedView::File);
    let Some(root) = projection.file(&parsed.tree) else {
        return unowned_block_error(&parsed.tokens, &parsed.tree).map_or(Ok(None), Err);
    };
    let mut tree = projection.finish(
        root,
        CodeClassification::Block,
        parsed.source.clone().into(),
    )?;
    tree.source_name = Some(source_name.to_vec());
    Ok(Some(tree))
}

/// Project an authored macro body on its original flat parser product. The
/// procedure node ID is interpreted in `parsed` and must identify a braced
/// `#expand` procedure. The graph exposes identifier origins on its source
/// occurrences, rather than deriving them from name text or ranges.
pub fn project_macro_body(
    unit: impl Into<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
    parsed: &std::sync::Arc<jai_parse::OwnedParsed>,
    procedure: NodeId,
    context: CodeSyntaxContextId,
) -> Result<Option<CodeTree>, CaptureError> {
    let mut projection =
        Projection::for_retained_source(unit, parsed, context, RetainedView::Macro);
    let Some(root) = projection.macro_body(&parsed.tree, procedure) else {
        return Ok(None);
    };
    projection
        .finish(
            root,
            CodeClassification::Block,
            parsed.source.clone().into(),
        )
        .map(Some)
}

/// Project the selected declaration using the owner that admitted it. `backing`
/// must share the bytes of `file`, and `scope` must belong to that file.
/// A header projects its signature, including any `#modify` predicates, from
/// the outline without opening its runtime body. A non-procedure requested
/// as a header has no such projection.
pub fn admitted_declaration_tree(
    scope: ScopeRef,
    backing: CodeSourceText,
    file: &IrFile,
    id: LocalDeclId,
    context: CodeSyntaxContextId,
    header_only: bool,
) -> Result<Option<CodeTree>, CaptureError> {
    if scope.file != file.file() || !std::ptr::eq(backing.as_slice(), file.source()) {
        return Ok(None);
    }
    let Some(row) = file.outline().declaration(id) else {
        return Ok(None);
    };
    if let Some(candidate) = file.with_declaration_syntax(id, |tokens, tree, root| {
        let mut projection = Projection::for_scope(scope, &backing, tokens, context);
        let (root, class) = if header_only {
            (
                projection.procedure(tree, root, row.span, ProcedureView::Header(row.notes()))?,
                CodeClassification::Expression,
            )
        } else {
            let (node, class, _) = projection.source_item(tree, root)?;
            (node, class)
        };
        projection.expand_bodies()?;
        Some(projection.finish(root, class, backing.clone()))
    }) && let Some(tree) = candidate.transpose()?
    {
        let mut tree = tree;
        if !header_only {
            tree.capture_scope = Some(scope);
        }
        return Ok(Some(tree));
    }
    Ok(None)
}

/// Project the exact block checked after a procedure edit, not the mutable
/// graph it was rendered from. The owner supplies the recipient's header.
pub fn revised_body_tree(
    scope: ScopeRef,
    fragment: &jai_ir::Fragment,
) -> Result<Option<CodeTree>, CaptureError> {
    if scope.file != fragment.file()
        || !matches!(
            fragment.origin(),
            jai_ir::FragmentOrigin::BodyRevision { .. }
        )
    {
        return Ok(None);
    }
    let context = CodeSyntaxContextId(fragment.context().to_u32());
    fragment
        .with_capture_syntax(|tokens, tree| {
            if !tree.diagnostics().is_empty() {
                return None;
            }
            let mut projection = Projection::for_scope(scope, fragment.source(), tokens, context);
            let root = projection
                .builder
                .push(Kind::ProcedureBody, tree.span(tree.root()), None);
            projection.attach_body(tree, tree.root(), root, Role::ProcedureBodyBlock, false)?;
            projection.expand_bodies()?;
            Some(projection.finish(
                root,
                CodeClassification::ProcedureBody,
                fragment.shared_source().into(),
            ))
        })
        .flatten()
        .transpose()
}

/// Project the syntax roles absent from a lowered expression or quoted item.
/// Replay-local IDs are not references into the containing file.
pub(crate) fn capture_tree(
    scope: ScopeRef,
    fragment: &jai_ir::Fragment,
    context: CodeSyntaxContextId,
) -> Result<Option<CodeTree>, CaptureError> {
    fragment
        .with_capture_syntax(|tokens, tree| {
            if !tree.diagnostics().is_empty() {
                return recovered_directive_error(tokens, tree).map(Err);
            }
            let mut projection = Projection::for_scope(scope, fragment.source(), tokens, context);
            let (root, class) = match fragment.root() {
                jai_ir::FragmentRoot::Expression(id) => {
                    let header = match fragment.expr(id) {
                        jai_ir::ExprView::Procedure { header } => Some(header),
                        jai_ir::ExprView::TypeValue { ty } => match fragment.ty(ty) {
                            jai_ir::TypeExprView::Procedure { header } => Some(header),
                            _ => None,
                        },
                        _ => None,
                    };
                    if let Some(header) = header {
                        projection.detached_abi = fragment
                            .procedure(header)
                            .modifiers
                            .iter()
                            .take_while(|m| m.range.end <= fragment.span().start)
                            .filter_map(|m| crate::CodeProcedureAbi::from_directive(m.kind))
                            .collect();
                    }
                    (
                        projection.expression(tree, tree.root())?,
                        CodeClassification::Expression,
                    )
                },
                jai_ir::FragmentRoot::Statement(_) => {
                    let class = match tree.node(tree.root()) {
                        V::Block { .. } => CodeClassification::Block,
                        V::Using { target, .. }
                            if matches!(tree.node(target), V::Declaration { .. }) =>
                        {
                            CodeClassification::Expression
                        },
                        V::Declaration { .. } | V::ExprStatement { .. } => {
                            CodeClassification::Expression
                        },
                        _ => CodeClassification::Statement,
                    };
                    (projection.quoted_item(tree, tree.root())?, class)
                },
                _ => return None,
            };
            projection.expand_bodies()?;
            Some(projection.finish(root, class, fragment.shared_source().into()))
        })
        .flatten()
        .transpose()
}

/// An invalid body after a typed binding is a separate file item in the flat
/// tree. Only diagnose an adjacent block after projection has failed. Never
/// consume a block across a semicolon or claim a block in a procedure.
fn unowned_block_error(tokens: &TokenStream, tree: &SyntaxTree) -> Option<CaptureError> {
    let mut items = tree.file_items()?.peekable();
    while let Some(item) = items.next() {
        if matches!(tree.node(item), V::Declaration {
            form: DeclForm::Typed,
            ..
        }) && let Some(&next) = items.peek()
            && matches!(tree.node(next), V::Block { .. })
            && tokens.kind(tokens.token_at_byte(tree.span(next).start)?) == K::LBrace
            && tokens.kind(tokens.ids_in(tree.span(item)).next_back()?) != K::Semi
        {
            return Some(
                crate::CodeProjectionError::UnownedDeclarationBlock {
                    range: tree.span(next),
                }
                .into(),
            );
        }
    }
    None
}

/// Preserve the typed projection error for a block attached to a rejected
/// directive. The parser owns recovery, including whether a block belongs to
/// that directive; a sibling block is never its operand.
fn recovered_directive_error(tokens: &TokenStream, tree: &SyntaxTree) -> Option<CaptureError> {
    tree.nodes().find_map(|(_, node)| {
        let V::Directive { token, values } = node else {
            return None;
        };
        let child = only(tree.list(values))?;
        if tokens.kind(token) != K::DirUnknown || !matches!(tree.node(child), V::Block { .. }) {
            return None;
        }
        Some(
            crate::CodeProjectionError::UnclassifiedDirectiveChild {
                directive: jai_parse::DirectiveKind::Unknown,
                child_kind: Kind::Block,
                ordinal: 0,
                range: tree.span(child),
            }
            .into(),
        )
    })
}

/// A procedure type alias has an authored header only when it spells the
/// signature itself. A reference to another alias has no formal syntax.
pub fn has_procedure_header(file: &IrFile, id: LocalDeclId) -> bool {
    file.with_declaration_syntax(id, |tokens, tree, root| {
        let V::Declaration {
            form: DeclForm::Constant | DeclForm::TypedConstant,
            declaration,
        } = tree.node(root)
        else {
            return false;
        };
        tree.list(declaration.targets).len() == 1
            && only(tree.list(declaration.values))
                .and_then(|id| procedure_value(tokens, tree, id))
                .is_some()
    })
    .unwrap_or(false)
}

/// Projection and edits must agree which initializer owns a named header.
pub(crate) fn procedure_value(
    tokens: &TokenStream,
    tree: &SyntaxTree,
    id: NodeId,
) -> Option<NodeId> {
    let value = match tree.node(id) {
        V::Directive { token, values } if tokens.kind(token) == K::DirType => {
            only(tree.list(values))?
        },
        _ => id,
    };
    matches!(tree.node(value), V::Procedure { .. }).then_some(value)
}

/// The public binder spans the entire operator name. Its canonical spelling
/// excludes trivia, but a rename replaces all of `operator /*...*/ []`.
pub(crate) fn procedure_name(
    tokens: &TokenStream,
    source: &[u8],
    tree: &SyntaxTree,
    id: NodeId,
) -> Option<String> {
    match tree.node(id) {
        V::OperatorName { .. } => tokens
            .ids_in(tree.span(id))
            .map(|token| tokens.kind(token).spelling())
            .collect(),
        V::Name { token, .. } if tokens.kind(token) == K::BacktickIdent => {
            let range = tokens.span(token);
            Some(
                jai_parse::identifier_continuation_text(
                    source.get(range.start as usize..range.end as usize)?,
                )?
                .into_owned(),
            )
        },
        V::Name { token, .. } => Some(tokens.identifier_text(source, token)?.into_owned()),
        _ => None,
    }
}

fn is_sibling_prefix(kind: K) -> bool {
    matches!(
        kind,
        K::DirProgramExport
            | K::DirRuntimeSupport
            | K::DirNoContext
            | K::DirCCall
            | K::DirNoReset
            | K::DirNoDebug
            | K::DirDeprecated
            | K::DirEntryPoint
    )
}

// Standalone prefixes occupy consecutive sibling slots. Placement modifiers
// belong to the binding itself and must never overlap a preceding sibling.
fn sibling_prefixes<'a>(
    tree: &'a SyntaxTree,
    tokens: &'a TokenStream,
    id: NodeId,
) -> impl DoubleEndedIterator<Item = NodeId> + 'a {
    let modifiers = match tree.node(id) {
        V::Declaration { declaration, .. } => declaration.modifiers,
        _ => jai_parse::Nodes::EMPTY,
    };
    let count = tree
        .list(modifiers)
        .take_while(|&modifier| {
            let V::Directive { token, .. } = tree.node(modifier) else {
                return false;
            };
            is_sibling_prefix(tokens.kind(token))
        })
        .count();
    tree.list(modifiers).take(count)
}

fn block_items<'a>(
    tree: &'a SyntaxTree,
    tokens: &'a TokenStream,
    items: impl DoubleEndedIterator<Item = NodeId> + 'a,
) -> impl DoubleEndedIterator<Item = NodeId> + 'a {
    items.flat_map(move |id| sibling_prefixes(tree, tokens, id).chain([id]))
}

// Grouped binders share a source interval; synthesized signatures expand
// them into independent slots. Otherwise retain all the punctuation and
// gaps, including comments, explicit void and empty return lists.
fn grouped_parameters(tree: &SyntaxTree, params: jai_parse::Nodes) -> bool {
    tree.list(params).any(|p| {
        matches!(tree.node(p), V::Declaration { declaration, .. } if tree.list(declaration.targets).len() > 1)
    })
}

enum ProcedureView<'a> {
    Header(&'a [TextRange]),
    Definition { capture: bool },
}

struct DeferredBlock {
    capture: bool,
    range: jai_parse::BodyRange,
    parent: CodeNodeId,
    role: Role,
    expression_slot: usize,
}

#[derive(Clone, Copy)]
enum RetainedView {
    File,
    Macro,
}

struct Projection<'a> {
    detached_abi: Vec<crate::CodeProcedureAbi>,
    bodies: Vec<DeferredBlock>,
    builder: NodeBuilder<'a>,
    tokens: &'a TokenStream,
    expressions: Vec<CodeNodeId>,
    owner: Option<(&'a std::sync::Arc<jai_parse::OwnedParsed>, RetainedView)>,
    occurrences: Vec<Option<AuthoredSyntax>>,
}

impl<'a> Projection<'a> {
    fn for_scope(
        scope: ScopeRef,
        bytes: &'a [u8],
        tokens: &'a TokenStream,
        context: CodeSyntaxContextId,
    ) -> Self {
        Self {
            builder: NodeBuilder::new(bytes, scope.source, scope.file, context),
            tokens,
            expressions: Vec::new(),
            detached_abi: Vec::new(),
            bodies: Vec::new(),
            owner: None,
            occurrences: Vec::new(),
        }
    }

    fn for_retained_source(
        unit: impl Into<jai_base::SourceOwnerIdentity<jai_base::UnitId>>,
        parsed: &'a std::sync::Arc<jai_parse::OwnedParsed>,
        context: CodeSyntaxContextId,
        view: RetainedView,
    ) -> Self {
        Self {
            builder: NodeBuilder::new(&parsed.source, unit, parsed.file, context),
            tokens: &parsed.tokens,
            expressions: Vec::new(),
            detached_abi: Vec::new(),
            bodies: Vec::new(),
            owner: Some((parsed, view)),
            occurrences: Vec::new(),
        }
    }
}

impl Projection<'_> {
    fn finish(
        mut self,
        root: CodeNodeId,
        class: CodeClassification,
        backing: CodeSourceText,
    ) -> Result<CodeTree, CaptureError> {
        self.builder.shared_source = Some(backing);
        let mut tree = self.builder.try_finish(root, class, self.expressions)?;
        if let Some((parsed, _)) = self.owner {
            tree.flat_occurrences =
                crate::FlatOccurrences::new(parsed, &tree.source, self.occurrences);
        }
        Ok(tree)
    }

    fn record(&mut self, code: CodeNodeId, node: NodeId) {
        self.record_syntax(code, AuthoredSyntax::Node(node));
    }

    fn record_syntax(&mut self, code: CodeNodeId, syntax: AuthoredSyntax) {
        if self.owner.is_some() {
            let slot = code.0 as usize;
            if self.occurrences.len() <= slot {
                self.occurrences.resize(slot + 1, None);
            }
            self.occurrences[slot] = Some(syntax);
        }
    }

    fn file(&mut self, tree: &SyntaxTree) -> Option<CodeNodeId> {
        let root = self.builder.push(
            Kind::Block,
            TextRange::new(0, self.builder.source.len()),
            None,
        );
        self.declaration_block_items(tree, root, tree.file_items()?)?;
        Some(root)
    }

    fn macro_body(&mut self, tree: &SyntaxTree, procedure: NodeId) -> Option<CodeNodeId> {
        if procedure.index() >= tree.node_count() {
            return None;
        }
        let V::Procedure {
            form: ProcForm::Procedure,
            signature,
            ..
        } = tree.node(procedure)
        else {
            return None;
        };
        if !tree.list(signature.modifiers).any(|modifier| {
            matches!(tree.node(modifier), V::Directive { token, .. } if self.tokens.kind(token) == K::DirExpand)
        }) {
            return None;
        }
        let body = signature.body?;
        if !matches!(tree.node(body), V::Block { .. }) {
            return None;
        }
        // A macro body owns statements, not file members. Its declarations
        // are authored, not admitted as if they were inside a #code quote.
        let root = self.statement_tree(tree, body, false)?;
        let range = &mut self
            .builder
            .node_mut(root)
            .source
            .parser_location_mut()
            .range;
        range.start += 1;
        range.end -= 1;
        Some(root)
    }

    fn notes(
        &mut self,
        tree: &SyntaxTree,
        parent: CodeNodeId,
        notes: impl Iterator<Item = NodeId>,
    ) -> Option<()> {
        let role: fn(u32) -> Role = match self.builder.nodes[parent.0 as usize].kind {
            Kind::Declaration => Role::DeclarationNote,
            Kind::ProcedureHeader => Role::ProcedureHeaderNote,
            Kind::Struct => Role::StructNote,
            Kind::Enum => Role::EnumNote,
            _ => return None,
        };
        for (i, note) in notes.enumerate() {
            if !matches!(tree.node(note), V::Note { .. }) {
                return None;
            }
            let node = self.builder.push_spelled(Kind::Note, tree.span(note));
            self.record(node, note);
            self.builder.add_child(parent, role(i as u32), node);
        }
        Some(())
    }

    fn source_binding(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        form: DeclForm,
        declaration: jai_parse::DeclSyntax,
        capture: bool,
    ) -> Option<CodeNodeId> {
        if matches!(form, DeclForm::Constant | DeclForm::TypedConstant)
            && only(tree.list(declaration.values))
                .and_then(|id| procedure_value(self.tokens, tree, id))
                .is_some()
        {
            return self.procedure(tree, id, tree.span(id), ProcedureView::Definition {
                capture,
            });
        }
        let (node, value) =
            self.declaration(tree, id, form, declaration, tree.span(id), capture)?;
        if let Some(value) = value {
            let child = self.expression(tree, value)?;
            self.initializer(node, child);
        }
        Some(node)
    }

    fn initializer(&mut self, owner: CodeNodeId, value: CodeNodeId) {
        if let Some(ty) = self.builder.nodes[owner.0 as usize].child(Role::DeclarationType) {
            self.contextual_literal(value, ty);
        }
        self.builder
            .add_child(owner, Role::DeclarationExpression, value);
    }

    /// A single binding leaves its optional initializer for the enclosing use
    /// to schedule (e.g. nested quotes). Compound properties own their complete
    /// initializer list and are finalized before publication.
    fn declaration(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        form: DeclForm,
        declaration: jai_parse::DeclSyntax,
        mut range: TextRange,
        capture: bool,
    ) -> Option<(CodeNodeId, Option<NodeId>)> {
        let compound = tree.list(declaration.targets).len() > 1;
        // The parser emits an empty target list for an anonymous promoted
        // field (`using : Parent;`), never an invented identifier.
        let binder_range = if !compound && !declaration.targets.is_empty() {
            let target = only(tree.list(declaration.targets))?;
            self.written_name(tree, target)?;
            Some(tree.span(target))
        } else {
            None
        };
        if !matches!(
            form,
            DeclForm::Constant
                | DeclForm::Inferred
                | DeclForm::Typed
                | DeclForm::TypedConstant
                | DeclForm::TypedInitialized
                | DeclForm::Mixed
        ) || (!compound && (form == DeclForm::Mixed || tree.list(declaration.values).len() > 1))
        {
            return None;
        }
        let mut alignment = None;
        let mut start = tree
            .list(declaration.targets)
            .next()
            .map_or(range.start, |target| tree.span(target).start);
        for modifier in tree.list(declaration.modifiers) {
            let V::Directive { token, values } = tree.node(modifier) else {
                return None;
            };
            match self.tokens.kind(token) {
                K::DirAlign if alignment.is_none() => {
                    start = start.min(tree.span(modifier).start);
                    alignment = Some(only(tree.list(values))?);
                },
                K::DirElsewhere => {},
                kind if is_sibling_prefix(kind) => {},
                _ => return None,
            }
        }
        if !declaration.modifiers.is_empty() {
            range.start = start;
        }
        let node = self.builder.push(Kind::Declaration, range, None);
        self.record(node, id);
        if capture {
            self.builder
                .node_mut(node)
                .flags
                .insert(crate::CodeNodeFlags::ALLOWED_BY_CONTEXT);
        }
        self.builder.node_mut(node).metadata = Data::Declaration {
            flags: if matches!(form, DeclForm::Constant | DeclForm::TypedConstant) {
                crate::CodeDeclarationFlags::IS_CONSTANT
            } else {
                crate::CodeDeclarationFlags::default()
            },
            formal: None,
            binder_range,
        };
        if let Some(ty) = declaration.ty {
            let child = if let V::TypeList { types } = tree.node(ty) {
                if tree.list(types).len() != tree.list(declaration.targets).len() {
                    return None;
                }
                let (root, list) = self.builder.type_list(tree.span(ty));
                self.record(root, ty);
                for (i, element) in tree.list(types).enumerate() {
                    let item = self.type_instantiation(tree, element)?;
                    self.builder
                        .add_child(list, Role::AggregateElement(i as u32), item);
                }
                root
            } else {
                self.type_instantiation(tree, ty)?
            };
            self.builder.add_child(node, Role::DeclarationType, child);
        }
        if compound && let Some(alignment) = alignment {
            let value = self.expression(tree, alignment)?;
            self.builder
                .add_child(node, Role::DeclarationAlignment, value);
        }
        self.notes(tree, node, tree.list(declaration.notes))?;
        if compound {
            self.compound(tree, node, form, declaration)?;
            Some((node, None))
        } else {
            Some((node, tree.list(declaration.values).next()))
        }
    }

    fn builtin_type(&self, tree: &SyntaxTree, id: NodeId) -> bool {
        matches!(tree.node(id), V::Directive { token, values } if matches!(self.tokens.kind(token), K::DirContext | K::DirThis) && values.is_empty())
    }

    fn type_ident(&mut self, tree: &SyntaxTree, id: NodeId) -> Option<CodeNodeId> {
        if !self.builtin_type(tree, id) {
            self.written_name(tree, id)?;
        }
        let range = tree.span(id);
        let node = self.builder.push_type_ident(range);
        self.record(node, id);
        Some(node)
    }

    fn member_selector(&mut self, selector: TokenId, is_type: bool) -> Option<CodeNodeId> {
        if !self.tokens.kind(selector).is_name() {
            return None;
        }
        let range = self.tokens.span(selector);
        let name = if is_type {
            self.builder.push_type_ident(range)
        } else {
            self.builder.push_spelled(Kind::Ident, range)
        };
        self.record_syntax(name, AuthoredSyntax::Selector(selector));
        Some(name)
    }

    fn type_instantiation(&mut self, tree: &SyntaxTree, id: NodeId) -> Option<CodeNodeId> {
        self.project_type(tree, id, None)
    }

    fn value_actual(&self, tree: &SyntaxTree, id: NodeId) -> bool {
        match tree.node(id) {
            V::Literal { .. }
            | V::StringSequence { .. }
            | V::Binary { .. }
            | V::Group { .. }
            | V::Brace { .. }
            | V::BareBrace { .. }
            | V::DynamicMember { .. }
            | V::OperatorMember { .. }
            | V::Cast { .. }
            | V::Index { .. }
            | V::Procedure {
                form: ProcForm::Arrow,
                ..
            }
            | V::Member { base: None, .. } => true,
            V::Unary { op, .. } => !matches!(op, K::Star | K::Dollar | K::DollarDollar),
            V::Directive { token, .. } => {
                !matches!(self.tokens.kind(token), K::DirContext | K::DirType)
            },
            _ => false,
        }
    }

    /// A constructed `#type` value has an expression slot at its root. Only
    /// nodes below it occupy semantic type positions.
    fn project_type(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        expression: Option<TextRange>,
    ) -> Option<CodeNodeId> {
        use jai_parse::ArrayForm;
        let mut pending = vec![(id, None)];
        let mut root = None;
        while let Some((mut id, parent)) = pending.pop() {
            // Names in type applications are not runtime expression slots.
            // Only value actuals and query operands join the expression index,
            // in source order, even when nested in a type argument.
            if let Some((call, role @ Role::CallArgumentExpression(i))) = parent {
                if let Some((label, value)) = self.named_argument(tree, id) {
                    self.plain_name(tree, label)?;
                    let name = self.builder.push_spelled(Kind::Ident, tree.span(label));
                    self.record(name, label);
                    self.builder
                        .add_child(call, Role::CallArgumentName(i), name);
                    id = value;
                }
                if self.value_actual(tree, id) {
                    let value = self.expression(tree, id)?;
                    self.builder.add_child(call, role, value);
                    continue;
                }
            }
            // Typed child pointers require a type instantiation even for a
            // simple name. Other child roles can hold the identifier directly.
            if let Some((owner, role)) = parent
                && !matches!(
                    role,
                    Role::ArrayLiteralElementType | Role::TypeDirectiveTarget
                )
                && (matches!(tree.node(id), V::Name { .. }) || self.builtin_type(tree, id))
            {
                let ident = self.type_ident(tree, id)?;
                self.builder.add_child(owner, role, ident);
                continue;
            }
            // The parentheses in `(*T).[...]` group a pointer type;
            // they do not declare a procedure signature.
            let mut inner = expression::ungroup(tree, id);
            let range = tree.span(id);
            let node = self.builder.push_spelled(Kind::TypeInstantiation, range);
            self.record(node, id);
            if matches!(tree.node(id), V::Group { .. }) {
                self.builder
                    .node_mut(node)
                    .flags
                    .insert(crate::CodeNodeFlags::IS_PARENTHESIZED);
            }
            if let Some(extent) = expression
                && parent.is_none()
            {
                self.builder
                    .node_mut(node)
                    .source
                    .parser_location_mut()
                    .range = extent;
                self.expressions.push(node);
            } else {
                self.builder.node_mut(node).semantic_type_syntax_range = Some(range);
            }
            let mut flags = crate::CodeTypeInstantiationFlags::default();
            let mut modifiers = Vec::new();
            let constraint = if let V::PolyRestriction {
                interface,
                binder,
                constraint,
            } = tree.node(inner)
            {
                inner = binder;
                pending.push((constraint, Some((node, Role::TypeConstraint))));
                Some(if interface {
                    crate::CodeTypeConstraint::Interface
                } else {
                    crate::CodeTypeConstraint::Subtype
                })
            } else {
                None
            };
            let mut poly = None;
            match tree.node(inner) {
                V::Directive { token, values } if self.tokens.kind(token) == K::DirType => {
                    let mut values = tree.list(values);
                    let target = values.next_back()?;
                    modifiers = values
                        .map(|modifier| self.plain_identifier(tree, modifier).map(Cow::into_owned))
                        .collect::<Option<Vec<_>>>()?;
                    flags = crate::CodeTypeInstantiationFlags::TYPE_DIRECTIVE;
                    pending.push((target, Some((node, Role::TypeDirectiveTarget))));
                },
                V::Brace {
                    form: jai_parse::BraceForm::Array,
                    ty,
                    values,
                } if matches!(parent, Some((_, Role::TypeConstraint))) => {
                    // `$T/.[A, []B]` exposes an editable array, but each
                    // member is a type operand, not a runtime expression.
                    let list = self.builder.push(Kind::Literal, tree.span(inner), None);
                    self.record(list, inner);
                    self.builder.node_mut(list).literal =
                        Some(crate::CodeLiteralValue::ArrayLiteral);
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, list);
                    for (i, element) in tree.list(values).enumerate().rev() {
                        pending.push((element, Some((list, Role::ArrayLiteralMember(i as u32)))));
                    }
                    if let Some(ty) = ty {
                        pending.push((ty, Some((list, Role::ArrayLiteralElementType))));
                    }
                },
                V::Unary {
                    op: op @ (K::Dollar | K::DollarDollar),
                    value,
                } => {
                    poly = Some(crate::CodePolySyntax {
                        compile_time: op == K::DollarDollar,
                        constraint,
                    });
                    let ident = self.type_ident(tree, value)?;
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, ident);
                },
                // Only builtin type directives such as #context denote names.
                // Keep computed types (e.g. #run) as their authored expressions.
                V::DynamicMember { .. } | V::OperatorMember { .. } | V::Directive { .. }
                    if !self.builtin_type(tree, inner) =>
                {
                    let value = self.expression(tree, inner)?;
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, value);
                },
                V::Name { .. } | V::Directive { .. } => {
                    let ident = self.type_ident(tree, inner)?;
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, ident);
                },
                V::Member { base: Some(_), .. } => {
                    // A dotted path may start with a constructed type such as
                    // `type_of(x).Member`. Schedule that base as an operand.
                    let mut edge = (node, Role::TypeValuedExpression);
                    while let V::Member {
                        base: Some(base),
                        name,
                    } = tree.node(inner)
                    {
                        let selector = self.member_selector(name, true)?;
                        let joint = self.builder.push_type_selector(tree.span(inner), selector);
                        self.record(joint, inner);
                        self.builder.add_child(edge.0, edge.1, joint);
                        edge = (joint, Role::BinaryLeft);
                        inner = base;
                    }
                    pending.push((inner, Some(edge)));
                },
                V::Call {
                    callee, arguments, ..
                } if self.plain_identifier(tree, callee).as_deref() == Some("type_of") => {
                    let operand = only(tree.list(arguments))?;
                    let operand = self
                        .named_argument(tree, operand)
                        .map_or(operand, |(_, value)| value);
                    let expression = self.expression(tree, operand)?;
                    let query = self
                        .builder
                        .push_spelled(Kind::ExpressionQuery, tree.span(inner));
                    self.builder.node_mut(query).metadata = Data::Query {
                        kind: crate::code_node_data_flags::EXPRESSION_QUERY_KIND_TYPE_OF,
                    };
                    self.builder
                        .add_child(query, Role::ExpressionQueryOperand, expression);
                    self.record(query, inner);
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, query);
                },
                V::Call {
                    callee, arguments, ..
                } => {
                    let call = self.builder.push_type_call(tree.span(inner));
                    self.record(call, inner);
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, call);
                    for (i, argument) in tree.list(arguments).enumerate().rev() {
                        pending.push((
                            argument,
                            Some((call, Role::CallArgumentExpression(i as u32))),
                        ));
                    }
                    pending.push((callee, Some((call, Role::CallProcedureExpression))));
                },
                V::Procedure {
                    form: ProcForm::Signature,
                    signature,
                    ..
                } => {
                    flags.insert(crate::CodeTypeInstantiationFlags::TYPE_OF_PROCEDURE);
                    let header = self
                        .builder
                        .push(Kind::ProcedureHeader, tree.span(inner), None);
                    if grouped_parameters(tree, signature.params) {
                        self.builder.node_mut(header).presentation =
                            crate::CodePresentation::Synthesized;
                    }
                    self.record(header, inner);
                    self.signature(tree, header, ProcForm::Signature, signature, false)?;
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, header);
                },
                V::Aggregate { keyword, .. } => {
                    if keyword == K::Interface {
                        flags.insert(crate::CodeTypeInstantiationFlags::INTERFACE);
                    }
                    let mut members = Vec::new();
                    let payload = self.aggregate(tree, inner, inner, None, &mut members, false)?;
                    self.builder
                        .add_child(node, Role::TypeValuedExpression, payload);
                    self.members(tree, members, false)?;
                },
                V::Unary { op: K::Star, value } => {
                    pending.push((value, Some((node, Role::TypePointerTo))));
                },
                V::ArrayType {
                    form,
                    extent,
                    element: Some(element),
                } => {
                    match (form, extent) {
                        (ArrayForm::Fixed, Some(length)) => {
                            let dimension = if let V::Unary {
                                op: K::Dollar | K::DollarDollar,
                                value,
                            } = tree.node(length)
                            {
                                // `$N` is a binder in this dimension, not an operator.
                                self.plain_name(tree, value)?;
                                let name =
                                    self.builder.push_spelled(Kind::Ident, tree.span(length));
                                // The editable name includes the `$` or `$$` but not
                                // comments between the sigil and the name token.
                                if let Data::Ident { name_token, .. } =
                                    &mut self.builder.node_mut(name).metadata
                                {
                                    *name_token = Some(tree.span(value));
                                }
                                self.record(name, value);
                                self.expressions.push(name);
                                name
                            } else {
                                self.expression(tree, length)?
                            };
                            self.builder
                                .add_child(node, Role::TypeArrayDimension, dimension);
                        },
                        (ArrayForm::Slice | ArrayForm::ManyPointer, None) => {
                            flags.insert(crate::CodeTypeInstantiationFlags::ARRAY_VIEW)
                        },
                        (ArrayForm::Dynamic, None) => {
                            flags.insert(crate::CodeTypeInstantiationFlags::RESIZABLE)
                        },
                        _ => return None,
                    }
                    pending.push((element, Some((node, Role::TypeArrayElementType))));
                },
                _ => return None,
            }
            self.builder.node_mut(node).metadata = Data::TypeInstantiation {
                flags,
                modifiers,
                poly,
            };
            if let Some((owner, role)) = parent {
                self.builder.add_child(owner, role, node);
            } else {
                root = Some(node);
            }
        }
        root
    }

    fn procedure(
        &mut self,
        tree: &SyntaxTree,
        root: NodeId,
        extent: TextRange,
        view: ProcedureView<'_>,
    ) -> Option<CodeNodeId> {
        let V::Declaration {
            form: DeclForm::Constant | DeclForm::TypedConstant,
            declaration,
        } = tree.node(root)
        else {
            return None;
        };
        let target = only(tree.list(declaration.targets))?;
        let name = procedure_name(self.tokens, self.builder.source, tree, target)?;
        let procedure = only(tree.list(declaration.values))?;
        let procedure = procedure_value(self.tokens, tree, procedure)?;
        let V::Procedure {
            form, signature, ..
        } = tree.node(procedure)
        else {
            return None;
        };
        let mut extent = extent;
        if !declaration.modifiers.is_empty() {
            extent.start = tree.span(target).start;
        }
        if let Some((end, _)) = self.detached_terminator(tree, root) {
            extent.end = end;
        }
        let header = self.builder.push(Kind::ProcedureHeader, extent, Some(name));
        self.record(header, root);
        let capture = matches!(view, ProcedureView::Definition { capture: true });
        self.signature(tree, header, form, signature, capture)?;
        if let ProcedureView::Header(notes) = view {
            for (index, &range) in notes.iter().enumerate() {
                let note = self.builder.push_spelled(Kind::Note, range);
                self.builder
                    .add_child(header, Role::ProcedureHeaderNote(index as u32), note);
            }
            return Some(header);
        }
        self.notes(tree, header, tree.declaration_notes(declaration))?;
        self.procedure_body(tree, header, form, signature, capture)?;
        Some(header)
    }

    fn procedure_body(
        &mut self,
        tree: &SyntaxTree,
        header: CodeNodeId,
        form: ProcForm,
        signature: jai_parse::ProcSyntax,
        capture: bool,
    ) -> Option<()> {
        if let Some(body) = signature.body {
            let published_body = self.builder.push_procedure_body(header, tree.span(body));
            self.record(published_body, body);
            if form == ProcForm::Arrow
                && !matches!(tree.node(body), V::Block { .. } | V::DeferredBody { .. })
            {
                let expression = self.expression(tree, body)?;
                self.builder
                    .attach_procedure_content(published_body, expression);
            } else {
                self.attach_body(
                    tree,
                    body,
                    published_body,
                    Role::ProcedureBodyBlock,
                    capture,
                )?;
            }
            self.builder
                .add_child(header, Role::ProcedureHeaderBody, published_body);
        }
        Some(())
    }

    fn attach_body(
        &mut self,
        tree: &SyntaxTree,
        body: NodeId,
        parent: CodeNodeId,
        role: Role,
        capture: bool,
    ) -> Option<()> {
        match tree.node(body) {
            V::Block { .. } => {
                let block = self.statement_tree(tree, body, capture)?;
                self.builder.add_child(parent, role, block);
            },
            // Only detached captures and selected declarations can replay a
            // body. Never publish its local IDs against a retained file tree.
            V::DeferredBody { range } if self.owner.is_none() => {
                self.bodies.push(DeferredBlock {
                    capture,
                    range,
                    parent,
                    role,
                    expression_slot: self.expressions.len(),
                });
            },
            _ => return None,
        }
        Some(())
    }

    /// Each body can introduce more deferred procedures. Expand right-to-left
    /// without recursing or retaining the parent parse. Park the completed
    /// expression suffix once, so every slot stays in authored order in O(n).
    fn expand_bodies(&mut self) -> Option<()> {
        let mut suffix = Vec::new();
        while let Some(job) = self.bodies.pop() {
            suffix.extend(self.expressions.drain(job.expression_slot..).rev());
            let tree = jai_parse::parse_body_range_from(
                self.builder.file(),
                self.builder.source,
                self.tokens,
                job.range,
            )?;
            if !tree.diagnostics().is_empty() {
                return None;
            }
            let block = self.statement_tree(&tree, tree.root(), job.capture)?;
            self.builder.add_child(job.parent, job.role, block);
        }
        self.expressions.extend(suffix.into_iter().rev());
        Some(())
    }

    fn signature(
        &mut self,
        tree: &SyntaxTree,
        header: CodeNodeId,
        form: ProcForm,
        signature: jai_parse::ProcSyntax,
        capture: bool,
    ) -> Option<()> {
        if form == ProcForm::Arrow {
            self.builder
                .node_mut(header)
                .procedure_flags
                .insert(crate::CodeProcedureFlags::QUICK);
        }
        let mut abi = std::mem::take(&mut self.detached_abi);
        let detached = if abi.is_empty() {
            None
        } else {
            let span = self.builder.nodes[header.0 as usize]
                .source
                .parser_location()
                .range;
            let boundary = tree
                .list(signature.modifiers)
                .next()
                .or(signature.body)
                .map_or(span.end, |id| tree.span(id).start);
            let end = self
                .tokens
                .span(
                    self.tokens
                        .ids_in(TextRange {
                            end: boundary,
                            ..span
                        })
                        .next_back()?,
                )
                .end;
            let mut range = TextRange { start: end, end };
            // Otherwise a final procedure-valued result could consume the ABI.
            if let Some(first) = tree.list(signature.results).next() {
                let start = tree.span(first).start;
                let before = TextRange { end: start, ..span };
                if self.tokens.kind(self.tokens.ids_in(before).next_back()?) == K::Arrow {
                    range.start = start;
                }
            }
            Some((abi.len(), range))
        };
        let mut abi_extent: Option<TextRange> = None;
        let mut leading = detached.is_none();
        for modifier in tree.list(signature.modifiers) {
            let V::Directive { token, values } = tree.node(modifier) else {
                return None;
            };
            let kind = self.tokens.kind(token);
            if let Some(attribute) = crate::CodeProcedureAbi::from_directive(kind.directive_kind())
            {
                if !values.is_empty() {
                    return None;
                }
                abi.push(attribute);
                if leading {
                    let span = tree.span(modifier);
                    abi_extent = Some(TextRange {
                        start: abi_extent.map_or(span.start, |range| range.start),
                        end: span.end,
                    });
                }
            } else {
                // Non-ABI attributes are spelling, not editable header fields.
                self.builder.node_mut(header).presentation = crate::CodePresentation::Parsed;
                leading = false;
            }
        }
        for attribute in &abi {
            self.builder
                .node_mut(header)
                .procedure_flags
                .insert(match attribute {
                    crate::CodeProcedureAbi::CCall => crate::CodeProcedureFlags::C_CALL,
                    crate::CodeProcedureAbi::NoContext => crate::CodeProcedureFlags::HAS_NO_CONTEXT,
                    crate::CodeProcedureAbi::CppMethod => crate::CodeProcedureFlags::default(),
                });
        }
        self.builder.node_mut(header).metadata = Data::ProcedureHeader { abi, detached };
        self.formals(
            tree,
            header,
            signature.params,
            FormalPosition::Parameter,
            None,
        )?;
        self.formals(
            tree,
            header,
            signature.results,
            FormalPosition::Result,
            abi_extent,
        )?;
        self.modify_directives(tree, header, signature.modifiers, capture)
    }

    /// Only a braced `#modify` owns a predicate continuation. Non-block
    /// spellings such as `#modify gate(T)` remain in the source gap. The
    /// public list has no value-operand field, only `Code_Directive_Modify.block`.
    fn modify_directives(
        &mut self,
        tree: &SyntaxTree,
        owner: CodeNodeId,
        modifiers: jai_parse::Nodes,
        capture: bool,
    ) -> Option<()> {
        let mut next = 0;
        for modifier in tree.list(modifiers) {
            let V::Directive { token, values } = tree.node(modifier) else {
                continue;
            };
            if self.tokens.kind(token) != K::DirModify {
                continue;
            }
            let block = only(tree.list(values))?;
            if !matches!(tree.node(block), V::Block { .. } | V::DeferredBody { .. }) {
                continue;
            }
            let role = match self.builder.nodes[owner.0 as usize].kind {
                Kind::ProcedureHeader => Role::ProcedureHeaderModifyDirective(next),
                Kind::Struct => Role::StructModifyDirective(next),
                _ => return None,
            };
            let node = self.builder.push(
                Kind::Directive(jai_parse::DirectiveKind::Modify),
                tree.span(modifier),
                None,
            );
            self.record(node, modifier);
            self.attach_body(tree, block, node, Role::DirectiveBlock, capture)?;
            self.builder.add_child(owner, role, node);
            next += 1;
        }
        Some(())
    }

    fn formals(
        &mut self,
        tree: &SyntaxTree,
        header: CodeNodeId,
        list: jai_parse::Nodes,
        position: FormalPosition,
        abi_extent: Option<TextRange>,
    ) -> Option<()> {
        let owner = &self.builder.nodes[header.0 as usize];
        let synthesized = matches!(owner.presentation, crate::CodePresentation::Synthesized);
        let typed = position == FormalPosition::Aggregate
            || (owner.kind == Kind::ProcedureHeader && owner.text.is_none());
        let slots = tree.list(list);
        let count = slots.len();
        let mut next = 0;
        for (index, slot) in slots.enumerate() {
            let V::Declaration { form, declaration } = tree.node(slot) else {
                // The single binder in `x => expression` is a name, not a
                // typed declaration with a missing initializer.
                if position != FormalPosition::Parameter {
                    return None;
                }
                let name = self.written_name(tree, slot)?.to_owned();
                let formal = self
                    .builder
                    .push(Kind::Declaration, tree.span(slot), Some(name));
                self.record(formal, slot);
                let node = self.builder.node_mut(formal);
                node.presentation = crate::CodePresentation::Synthesized;
                node.metadata = Data::Declaration {
                    flags: crate::CodeDeclarationFlags::default(),
                    binder_range: Some(tree.span(slot)),
                    formal: Some(crate::CodeFormalSyntax {
                        inferred: true,
                        ..Default::default()
                    }),
                };
                self.builder.add_child(header, position.role(next), formal);
                next += 1;
                continue;
            };
            if form != position.form() {
                return None;
            }
            let mut is_using = false;
            let mut source_only = false;
            for modifier in tree.list(declaration.modifiers) {
                match tree.node(modifier) {
                    V::Directive { token, .. } if self.tokens.kind(token) == K::Using => {
                        is_using = true
                    },
                    V::Directive { token, .. } if self.tokens.kind(token) == K::DirDiscard => {
                        source_only = true
                    },
                    // The filter belongs to the formal's spelling. There is no
                    // Code_Using record inside a procedure argument slot.
                    _ if is_using => source_only = true,
                    _ => return None,
                }
            }

            let targets = tree.list(declaration.targets);
            let mut values = tree.list(declaration.values);
            if values.len() > 1 || (position == FormalPosition::Result && targets.len() > 1) {
                return None;
            }
            let value = values.next();
            // `..items: T` and `items: ..T` both parse as a unary type,
            // but only the latter's unary span excludes the binder. Keep the
            // marker in the formal's source gap and expose T as its own slot.
            let mut spread = None;
            let ty = declaration.ty.map(|id| {
                if let V::Unary {
                    op: K::DotDot,
                    value,
                } = tree.node(id)
                {
                    spread = Some(if tree.span(id).start == tree.span(slot).start {
                        crate::CodeFormalSpread::Leading
                    } else {
                        crate::CodeFormalSpread::BeforeType
                    });
                    value
                } else {
                    id
                }
            });
            // Expanding a grouped sibling does not require normalizing this
            // formal's spread placement or discarding its intervening trivia.
            let synthesized =
                synthesized && !source_only && (spread.is_none() || targets.len() > 1);
            if position == FormalPosition::Result
                && ty.and_then(|id| self.plain_identifier(tree, id)).as_deref() == Some("void")
            {
                continue;
            }
            if ty.is_none() && value.is_none() {
                return None;
            }
            let mut range = tree.span(slot);
            // A bare final result's public range includes trailing ABI
            // attributes. A closing parenthesis ends a grouped result first.
            if !typed
                && index + 1 == count
                && let Some(modifiers) = abi_extent
                && self
                    .tokens
                    .ids_in(TextRange {
                        start: range.end,
                        end: modifiers.start,
                    })
                    .next()
                    .is_none()
            {
                range.end = modifiers.end;
            }
            let must = typed && tree.list(declaration.notes).any(|note| {
                matches!(tree.node(note), V::Directive { token, .. } if self.tokens.kind(token) == K::DirMust)
            });
            let anonymous = declaration.targets.is_empty();
            let bindings = std::iter::once(None)
                .filter(|_| anonymous)
                .chain(targets.map(Some));
            // Only type and aggregate signatures use synthesized declarations
            // sharing one type/default. Named procedure slots stay independently editable.
            let mut shared_type = None;
            let mut shared_value = None;
            for binding in bindings {
                let (binding, binder) = match binding.map(|id| tree.node(id)) {
                    Some(V::Unary {
                        op: K::Dollar,
                        value,
                    }) => (Some(value), Some(crate::CodeFormalBinder::Polymorphic)),
                    Some(V::Unary {
                        op: K::DollarDollar,
                        value,
                    }) => (Some(value), Some(crate::CodeFormalBinder::CompileTime)),
                    _ => (binding, None),
                };
                let name = match binding {
                    Some(id) => self.written_name(tree, id)?.to_owned(),
                    None => String::new(),
                };
                let formal = self.builder.push(Kind::Declaration, range, Some(name));
                let node = self.builder.node_mut(formal);
                node.metadata = Data::Declaration {
                    flags: crate::CodeDeclarationFlags::default(),
                    binder_range: binding.map(|id| tree.span(id)),
                    formal: (typed || spread.is_some()).then_some(crate::CodeFormalSyntax {
                        spread,
                        inferred: ty.is_none(),
                        binder,
                        is_using,
                        must,
                        ..Default::default()
                    }),
                };
                if typed && synthesized {
                    node.presentation = crate::CodePresentation::Synthesized;
                }
                // One grouped formal can define several distinct binders.
                self.record(formal, binding.unwrap_or(slot));
                if let Some(ty) = ty {
                    let child = match shared_type {
                        Some(node) => node,
                        None => self.type_instantiation(tree, ty)?,
                    };
                    if spread.is_some() {
                        let Data::TypeInstantiation { flags, .. } =
                            &mut self.builder.node_mut(child).metadata
                        else {
                            return None;
                        };
                        flags.insert(crate::CodeTypeInstantiationFlags::VARARGS);
                    }
                    if synthesized {
                        shared_type = Some(child);
                    }
                    self.builder.add_child(formal, Role::DeclarationType, child);
                }
                if let Some(value) = value {
                    let child = match shared_value {
                        Some(node) => node,
                        None => self.expression(tree, value)?,
                    };
                    if synthesized {
                        shared_value = Some(child);
                    }
                    self.builder
                        .add_child(formal, Role::DeclarationExpression, child);
                }
                self.notes(tree, formal, tree.declaration_notes(declaration))?;
                self.builder.add_child(header, position.role(next), formal);
                next += 1;
            }
        }
        if position == FormalPosition::Parameter {
            self.builder.node_mut(header).procedure_argument_count = next;
        }
        Some(())
    }

    /// Directive expressions end before the statement terminator. Only
    /// consume the next significant token within the enclosing syntax.
    fn terminator(&self, start: u32, end: u32) -> Option<TextRange> {
        let next = self.tokens.ids_in(TextRange { start, end }).next()?;
        (self.tokens.kind(next) == K::Semi).then(|| self.tokens.span(next))
    }

    fn definition(&self, tree: &SyntaxTree, declaration: jai_parse::DeclSyntax) -> bool {
        only(tree.list(declaration.values)).is_some_and(|value| {
            matches!(tree.node(value), V::Aggregate { .. })
                || procedure_value(self.tokens, tree, value).is_some()
        })
    }

    fn quoted_item(&mut self, tree: &SyntaxTree, root: NodeId) -> Option<CodeNodeId> {
        #[derive(Clone, Copy)]
        enum Position {
            Quote,
            Member(TextRange),
            Statement(TextRange),
            Value { end: u32 },
            EmptyStatement(TextRange),
        }
        use Position::{EmptyStatement, Member, Quote, Statement, Value};
        let mut pending = vec![(root, Quote, None)];
        let mut result = None;
        while let Some((id, position, parent)) = pending.pop() {
            let mut range = match position {
                Member(span) | Statement(span) => span,
                _ => tree.span(id),
            };
            let node = match (position, tree.node(id)) {
                (Quote, V::Block { items }) => {
                    range.start += 1;
                    range.end -= 1;
                    let block = self.builder.push(Kind::Block, range, None);
                    self.record(block, id);
                    let head = pending.len();
                    let (mut members, mut statements) = (0, 0);
                    for child in block_items(tree, self.tokens, tree.list(items)) {
                        let mut span = tree.span(child);
                        let binding = match tree.node(child) {
                            V::Using { target, .. } => target,
                            _ => child,
                        };
                        let detached = self.detached_terminator(tree, binding);
                        if let Some((end, _)) = detached {
                            span.end = end;
                        }
                        // Imperative declarations execute in statement order. Keep
                        // their declaration syntax even when they are not members.
                        let (position, role) = match tree.node(binding) {
                            V::Declaration {
                                form: DeclForm::Constant | DeclForm::TypedConstant,
                                ..
                            } => {
                                members += 1;
                                (Member(span), Role::BlockMember(members - 1))
                            },
                            item => {
                                let position = if matches!(item, V::Declaration { .. }) {
                                    Member(span)
                                } else {
                                    Statement(span)
                                };
                                statements += 1;
                                (position, Role::BlockStatement(statements - 1))
                            },
                        };
                        pending.push((child, position, Some((block, role))));
                        if let Some((_, terminator)) = detached {
                            pending.push((
                                child,
                                EmptyStatement(terminator),
                                Some((block, Role::BlockStatement(statements))),
                            ));
                            statements += 1;
                        }
                    }
                    pending[head..].reverse();
                    block
                },
                (Quote | Member(_), V::Using { target, .. })
                    if matches!(tree.node(target), V::Declaration { .. }) =>
                {
                    self.field_binding(tree, id, true)?
                },
                (
                    Quote | Member(_),
                    V::Declaration {
                        declaration,
                        form: DeclForm::Constant | DeclForm::TypedConstant,
                    },
                ) if self.definition(tree, declaration) => {
                    let bare = matches!(position, Quote);
                    if bare && let Some((end, _)) = self.detached_terminator(tree, id) {
                        range.end = end;
                    }
                    self.quoted_definition(tree, id, declaration, range, bare)?
                },
                (Quote | Member(_), V::Declaration { form, declaration }) => {
                    if matches!(position, Quote) {
                        range = crate::capture::code_item_range(self.builder.source, range);
                    }
                    let (declaration, value) =
                        self.declaration(tree, id, form, declaration, range, true)?;
                    if let Some(value) = value {
                        pending.push((
                            value,
                            Value { end: range.end },
                            Some((declaration, Role::DeclarationExpression)),
                        ));
                    }
                    declaration
                },
                (
                    Statement(_) | Quote,
                    V::Control {
                        keyword: K::Return | K::BacktickReturn,
                        arguments,
                        body: None,
                    },
                ) if let Some(value) = only(tree.list(arguments))
                    && let V::Directive { token, .. } = tree.node(value)
                    && self.tokens.kind(token) == K::DirCode =>
                {
                    let ret = self.builder.push(Kind::Return, range, None);
                    self.record(ret, id);
                    pending.push((
                        value,
                        Value { end: range.end },
                        Some((ret, Role::ReturnArgumentExpression(0))),
                    ));
                    ret
                },
                (Value { .. } | Statement(_) | Quote, V::Directive { token, values })
                    if self.tokens.kind(token) == K::DirCode =>
                {
                    if let Value { end } = position
                        && let Some(terminator) = self.terminator(range.end, end)
                    {
                        range.end = terminator.end;
                    }
                    let kind = jai_parse::DirectiveKind::Code;
                    let directive = self.builder.push_spelled(Kind::Directive(kind), range);
                    self.record(directive, id);
                    self.expressions.push(directive);
                    if values.is_empty() {
                        self.builder.node_mut(directive).metadata = Data::for_directive(kind, true);
                    } else {
                        pending.push((
                            only(tree.list(values))?,
                            Quote,
                            Some((directive, Role::DirectiveExpression)),
                        ));
                    }
                    directive
                },
                (Value { .. }, _) => self.expression(tree, id)?,
                (
                    Quote,
                    V::Control { .. }
                    | V::Using { .. }
                    | V::ExprStatement { .. }
                    | V::Conditional { keyword: K::If, .. }
                    | V::WhileLoop { .. }
                    | V::ForLoop { .. },
                )
                | (Statement(_), _) => self.statement_tree(tree, id, true)?,
                (Quote, _) => self.expression(tree, id)?,
                (EmptyStatement(range), _) => self.builder.push_spelled(
                    Kind::Extension {
                        tag: "syntax::EmptyStatement".into(),
                    },
                    range,
                ),
                _ => return None,
            };
            match parent {
                Some((parent, Role::DeclarationExpression)) => self.initializer(parent, node),
                Some((parent, role)) => self.builder.add_child(parent, role, node),
                None => result = Some(node),
            }
        }
        result
    }

    fn statement_tree(
        &mut self,
        tree: &SyntaxTree,
        root: NodeId,
        capture: bool,
    ) -> Option<CodeNodeId> {
        self.walk_statements(tree, root, capture, None)
    }

    // A block in a value arm is both an expression occurrence and a block
    // with editable statements. Its parent also owns any switch flag.
    fn walk_statements(
        &mut self,
        tree: &SyntaxTree,
        root: NodeId,
        capture: bool,
        arm: Option<(CodeNodeId, Role)>,
    ) -> Option<CodeNodeId> {
        let mut pending = vec![(root, arm)];
        let mut case_blocks = Vec::new();
        let mut first = None;
        while let Some((id, mut parent)) = pending.pop() {
            let range = tree.span(id);
            let view = tree.node(id);
            // Inline arms own a presentation block, but no second parser
            // occurrence. The statement itself retains its authored identity.
            if let Some((owner, role)) = parent
                && !matches!(role, Role::BlockStatement(_))
                && !matches!(view, V::Block { .. })
            {
                let block = self.builder.push(Kind::Block, range, None);
                self.builder.add_child(owner, role, block);
                parent = Some((block, Role::BlockStatement(0)));
            }
            let node = match view {
                V::Block { items } => {
                    let block = self.builder.push(Kind::Block, range, None);
                    self.record(block, id);
                    if id == root && arm.is_some() {
                        self.expressions.push(block);
                    }
                    let mut has_cases = false;
                    for child in block_items(tree, self.tokens, tree.list(items)).rev() {
                        has_cases |= matches!(tree.node(child), V::Control {
                            keyword: K::Case,
                            ..
                        });
                        // Number siblings on attachment: a braced item may
                        // itself be followed by a public empty statement.
                        pending.push((child, Some((block, Role::BlockStatement(0)))));
                    }
                    if has_cases {
                        let (branch, Role::IfThenBlock | Role::DirectiveConditionalBody) = parent?
                        else {
                            return None;
                        };
                        // As for the legacy graph, only a populated case list
                        // raises IS_SWITCH_STATEMENT, never an empty `== {}`.
                        let Data::If { flags, .. } = &mut self.builder.node_mut(branch).metadata
                        else {
                            return None;
                        };
                        flags.insert(crate::CodeIfFlags::IS_SWITCH_STATEMENT);
                        case_blocks.push(block);
                    }
                    block
                },
                V::Declaration {
                    form: DeclForm::Constant | DeclForm::TypedConstant,
                    declaration,
                } if self.definition(tree, declaration) => {
                    if capture {
                        self.quoted_definition(tree, id, declaration, range, false)?
                    } else {
                        self.source_item(tree, id)?.0
                    }
                },
                V::Declaration { form, declaration } => {
                    self.source_binding(tree, id, form, declaration, capture)?
                },
                V::Asm { .. } => {
                    let node = self.builder.push(Kind::Assembly, range, None);
                    self.record(node, id);
                    node
                },
                V::Control {
                    keyword: K::PushContext | K::BacktickPushContext,
                    arguments,
                    body,
                } => {
                    let (mode, value) = tree.push_context_parts(self.tokens, id, arguments);
                    // The mode is syntax, not an expression or a semantic check.
                    // Most nodes can infer the spelling from the block edge alone.
                    let spelling = match mode {
                        Some(id) => match self.written_name(tree, id)? {
                            "defer_pop" if body.is_none() => None,
                            name => Some(name.to_owned()),
                        },
                        None => None,
                    };
                    let node = self.builder.push(Kind::PushContext, range, spelling);
                    self.record(node, id);
                    if let Some(value) = value {
                        let value = self.expression(tree, value)?;
                        self.builder.add_child(node, Role::PushContextValue, value);
                    } else if body.is_none() && mode.is_none() {
                        return None;
                    }
                    if let Some(body) = body {
                        pending.push((body, Some((node, Role::PushContextBlock))));
                    }
                    node
                },
                V::Conditional {
                    keyword: keyword @ (K::If | K::Ifx | K::DirIf),
                    branches,
                } => {
                    // Source inspection retains #if as a directive. Quotes and
                    // macro bodies expose a control-flow record with its static bit.
                    let directive = !capture
                        && !matches!(self.owner, Some((_, RetainedView::Macro)))
                        && keyword == K::DirIf
                        && !branches.is_switch;
                    let (kind, test, yes, no) = if directive {
                        (
                            Kind::Directive(jai_parse::DirectiveKind::If),
                            Role::DirectiveConditionalCondition,
                            Role::DirectiveConditionalBody,
                            Role::DirectiveConditionalElse,
                        )
                    } else {
                        (
                            Kind::If,
                            Role::IfCondition,
                            Role::IfThenBlock,
                            Role::IfElseBlock,
                        )
                    };
                    let node = self.builder.push(kind, range, None);
                    self.record(node, id);
                    if keyword == K::DirIf && !directive {
                        self.builder.node_mut(node).metadata = Data::If {
                            flags: crate::CodeIfFlags::IS_STATIC,
                            static_flags: crate::CodeStaticIfFlags::empty(),
                        };
                    }
                    let condition = self.expression(tree, branches.condition)?;
                    self.builder.add_child(node, test, condition);
                    if let Some(branch) = branches.no {
                        pending.push((branch, Some((node, no))));
                    }
                    pending.push((branches.yes?, Some((node, yes))));
                    node
                },
                V::Control {
                    keyword: K::Case,
                    arguments,
                    body,
                } if matches!(
                    (parent, body),
                    (Some((_, Role::BlockStatement(_))), None) | (None, Some(_))
                ) =>
                {
                    let case = self.builder.push(Kind::Case, range, None);
                    self.record(case, id);
                    if !arguments.is_empty() {
                        let condition = self.expression_list(tree, arguments)?;
                        self.builder.add_child(case, Role::CaseCondition, condition);
                    }
                    // A standalone quote owns its body directly, without a
                    // surrounding switch block for finish_cases to regroup.
                    if let Some(body) = body {
                        if let V::Block { items } = tree.node(body) {
                            self.builder.node_mut(case).metadata = Data::Case {
                                marked_as_fallthrough: tree.list(items).any(|item| matches!(
                                    tree.node(item), V::Directive { token, .. } if self.tokens.kind(token) == K::DirThrough
                                )),
                            };
                        }
                        pending.push((body, Some((case, Role::CaseThenBlock))));
                    }
                    case
                },
                V::Directive { token, values }
                    if matches!(self.tokens.kind(token), K::DirRun | K::DirRunAndInsert)
                        && let Some(value) = tree.list(values).next_back()
                        && let V::Procedure {
                            form: ProcForm::DirectiveBody,
                            signature,
                            ..
                        } = tree.node(value) =>
                {
                    let body = signature.body?;
                    let run = self.braced_run(tree, id, token, values, body)?;
                    self.attach_body(tree, body, run, Role::DirectiveProcedure, capture)?;
                    run
                },
                V::Directive { token, values }
                    if matches!(self.tokens.kind(token), K::DirRun | K::DirRunAndInsert)
                        && let Some(body) = tree.list(values).next_back()
                        && matches!(tree.node(body), V::Block { .. }) =>
                {
                    let run = self.braced_run(tree, id, token, values, body)?;
                    pending.push((body, Some((run, Role::DirectiveProcedure))));
                    run
                },
                V::Control {
                    keyword: K::Defer | K::BacktickDefer,
                    arguments,
                    body: Some(body),
                } if arguments.is_empty() => {
                    let node = self.builder.push(Kind::Defer, range, None);
                    self.record(node, id);
                    self.builder
                        .node_mut(node)
                        .flags
                        .insert(crate::CodeNodeFlags::STATEMENT_IS_DEFERRED);
                    pending.push((body, Some((node, Role::DeferBlock))));
                    node
                },
                V::Control {
                    keyword: kind @ (K::DirNoArrayBoundsCheck | K::DirNoArithmeticOverflowCheck),
                    body: Some(body),
                    ..
                } => {
                    let directive =
                        self.builder
                            .push(Kind::Directive(kind.directive_kind()), range, None);
                    self.record(directive, id);
                    pending.push((body, Some((directive, Role::DirectiveExpression))));
                    directive
                },
                V::WhileLoop { parts } => {
                    let node = self.builder.push(Kind::While, range, None);
                    self.record(node, id);
                    let condition = self.while_condition(tree, parts)?;
                    self.builder
                        .add_child(node, Role::WhileCondition, condition);
                    pending.push((parts.body, Some((node, Role::WhileBlock))));
                    node
                },
                V::ForLoop { parts } => {
                    let node = self.for_loop(tree, id, parts)?;
                    pending.push((parts.body, Some((node, Role::ForBlock))));
                    node
                },
                _ => self.statement(tree, id, capture)?,
            };
            first.get_or_insert(node);
            if let Some((parent, Role::BlockStatement(_))) = parent {
                let index = self.builder.nodes[parent.0 as usize].child_edges.len() as u32;
                self.builder
                    .add_child(parent, Role::BlockStatement(index), node);
                if let Some(terminator) = self.detach_terminator(tree, id, node) {
                    self.empty_statement(parent, Role::BlockStatement(index + 1), terminator);
                }
            } else if let Some((parent, role)) = parent {
                self.builder.add_child(parent, role, node);
            }
        }
        // Group already-projected siblings, inside out. This keeps syntax
        // identity on the marker and expression slots in authored order.
        for block in case_blocks.into_iter().rev() {
            self.builder.finish_cases(block);
        }
        first
    }

    /// The parser puts comma options before the single payload, even when
    /// that payload is a block or generated procedure. Don't count them as
    /// value slots or expose them as identifiers in the lexical environment.
    fn run_operand(
        &mut self,
        tree: &SyntaxTree,
        values: jai_parse::Nodes,
        node: CodeNodeId,
    ) -> Option<NodeId> {
        use crate::CodeRunMode;
        let mut parts = tree.list(values);
        let payload = parts.next_back()?;
        let (mut host, mut stallable) = (false, false);
        for part in parts {
            match self.plain_identifier(tree, part)?.as_ref() {
                "host" => host = true,
                "stallable" => stallable = true,
                _ => return None,
            }
        }
        let mode = match (host, stallable) {
            (false, false) => CodeRunMode::Ordinary,
            (true, false) => CodeRunMode::Host,
            (false, true) => CodeRunMode::Stallable,
            (true, true) => CodeRunMode::HostStallable,
        };
        self.builder.node_mut(node).metadata = Data::DirectiveRun(crate::CodeRunSyntax::new(
            mode,
            crate::CodeDirectiveRunFlags::empty(),
            Vec::new(),
        ));
        Some(payload)
    }

    fn braced_run(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        token: TokenId,
        values: jai_parse::Nodes,
        body: NodeId,
    ) -> Option<CodeNodeId> {
        let kind = self.tokens.kind(token).directive_kind();
        let run = self
            .builder
            .push(Kind::Directive(kind), tree.span(id), None);
        self.record(run, id);
        self.run_operand(tree, values, run)?;
        let range = tree.span(body);
        let mut prefix = self.tokens.ids_in(TextRange {
            start: self.tokens.span(token).end,
            end: range.start,
        });
        let marker_range = if let Some(first) = prefix.next() {
            let last = prefix.next_back().unwrap_or(first);
            TextRange {
                start: self.tokens.span(first).start,
                end: self.tokens.span(last).end,
            }
        } else {
            self.tokens.span(self.tokens.token_at_byte(range.start)?)
        };
        let marker = self.builder.push_spelled(
            Kind::Extension {
                tag: "expr::Opaque".into(),
            },
            marker_range,
        );
        self.expressions.push(marker);
        self.builder
            .add_child(run, Role::DirectiveExpression, marker);
        // An explicit result marker ends before the body. Without one,
        // the opener still has an expression slot but only the body emits it.
        if marker_range.end <= range.start {
            return Some(run);
        }
        self.builder.node_mut(run).presentation = crate::CodePresentation::SourceSlots(vec![
            crate::CodePresentationSlot {
                role: Role::DirectiveExpression,
                range: TextRange {
                    start: range.start,
                    end: range.start,
                },
            },
            crate::CodePresentationSlot {
                role: Role::DirectiveProcedure,
                range,
            },
        ]);
        Some(run)
    }

    fn for_loop(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        parts: jai_parse::ForSyntax,
    ) -> Option<CodeNodeId> {
        let range = tree.span(id);
        let node = self.builder.push(Kind::For, range, None);
        self.record(node, id);
        let selector = match parts.selector {
            Some(selector) => Some(self.written_name(tree, selector)?.to_owned()),
            None => None,
        };
        if let Data::For {
            flags,
            v2,
            macro_selector,
            ..
        } = &mut self.builder.node_mut(node).metadata
        {
            *macro_selector = selector;
            *v2 = tree.list(parts.modifiers).any(|modifier| matches!(tree.node(modifier), V::Directive {token,..} if self.tokens.kind(token) == K::DirV2));
            if parts.pointer {
                flags.insert(crate::CodeForFlags::POINTER);
            }
            if parts.reverse {
                flags.insert(crate::CodeForFlags::REVERSE);
            }
        }
        let mut names = [None, None];
        for (i, binding) in tree.list(parts.bindings).enumerate() {
            *names.get_mut(i)? = Some((
                self.written_name(tree, binding)?.to_owned(),
                tree.span(binding),
            ));
        }
        let [value, index] = names;
        let pairs = self
            .builder
            .for_identifiers(node, range.start, value, index);
        use crate::MacroIteratorSlot::{Index, Value};
        let mut bindings = tree.list(parts.bindings);
        for (slot, (declaration, ident)) in [Value, Index].into_iter().zip(pairs) {
            if let Some(declaration) = declaration {
                let binding = bindings.next()?;
                self.record(declaration, binding);
                self.record(ident, binding);
            } else if matches!(self.owner, Some((_, RetainedView::Macro))) {
                self.record_syntax(ident, AuthoredSyntax::ImplicitIterator { owner: id, slot });
            }
        }
        // The expression index follows source order even when reverse was
        // specified before pointer. The two Code roles remain independent.
        let mut conditions = [
            (parts.pointer_when, Role::ForPointerCondition),
            (parts.reverse_when, Role::ForReverseCondition),
        ];
        if let (Some(pointer), Some(reverse)) = (parts.pointer_when, parts.reverse_when)
            && tree.span(reverse).start < tree.span(pointer).start
        {
            conditions.swap(0, 1);
        }
        for (condition, role) in conditions {
            if let Some(condition) = condition {
                let value = self.expression(tree, condition)?;
                self.builder.add_child(node, role, value);
            }
        }
        let iteration = parts.iteration;
        let (left, right) = match tree.node(iteration) {
            V::Binary {
                op: K::DotDot,
                left,
                right,
            } => {
                // The public expression slot for the range is the loop node
                // itself, followed by its two independently editable operands.
                self.expressions.push(node);
                (left, Some(right))
            },
            _ => (iteration, None),
        };
        let left = self.expression(tree, left)?;
        self.builder.add_child(node, Role::ForIterationLeft, left);
        if let Some(right) = right {
            let right = self.expression(tree, right)?;
            self.builder.add_child(node, Role::ForIterationRight, right);
        }
        Some(node)
    }

    fn statement(&mut self, tree: &SyntaxTree, id: NodeId, capture: bool) -> Option<CodeNodeId> {
        match tree.node(id) {
            V::ExprStatement { values } => self.expression_list(tree, values),
            V::Assignment {
                op,
                targets,
                values,
            } => self.assignment(tree, id, op, targets, values),
            V::Directive { token, values }
                if matches!(self.tokens.kind(token), K::DirImport | K::DirLoad) =>
            {
                self.module_statement(tree, id, token, values)
            },
            V::Directive { token, values }
                if self.tokens.kind(token) == K::DirAssert
                    && only(tree.list(values))
                        .is_some_and(|value| matches!(tree.node(value), V::Block { .. })) =>
            {
                self.expression(tree, id)
            },
            V::Directive { token, .. } if is_sibling_prefix(self.tokens.kind(token)) => {
                let kind = self.tokens.kind(token).directive_kind();
                let node = self
                    .builder
                    .push(Kind::Directive(kind), tree.span(id), None);
                self.record(node, id);
                Some(node)
            },
            V::Using { filters, target } => {
                let node = self.builder.push(Kind::Using, tree.span(id), None);
                self.record(node, id);
                let target = match tree.node(target) {
                    V::Declaration { form, declaration } => {
                        self.source_binding(tree, target, form, declaration, capture)?
                    },
                    _ => self.expression(tree, target)?,
                };
                // Keep the operand first in the expression index; filter
                // expressions precede it in the source-facing child list.
                for (i, filter) in tree.list(filters).enumerate() {
                    let value = match tree.node(filter) {
                        V::UsingConstant { value, .. } => self.expression(tree, value)?,
                        V::Call {
                            callee, arguments, ..
                        } => match self.plain_identifier(tree, callee)?.as_ref() {
                            "only" | "except" => self.expression_list(tree, arguments)?,
                            "map" => self.expression(tree, only(tree.list(arguments))?)?,
                            _ => return None,
                        },
                        _ => return None,
                    };
                    self.builder
                        .add_child(node, Role::UsingFilter(i as u32), value);
                }
                self.builder.add_child(node, Role::UsingExpression, target);
                Some(node)
            },
            V::Directive { token, values }
                if matches!(
                    self.tokens.kind(token),
                    K::DirScopeFile
                        | K::DirScopeModule
                        | K::DirScopeExport
                        | K::DirThrough
                        | K::DirPlace
                        | K::DirAlign
                        | K::DirDiscard
                        | K::DirAssert
                        | K::DirRun
                        | K::DirRunAndInsert
                ) =>
            {
                let kind = self.tokens.kind(token).directive_kind();
                let mut range = tree.span(id);
                if let Some(terminator) = self.terminator(range.end, tree.span(tree.root()).end) {
                    range.end = terminator.end;
                }
                let node = self.builder.push(Kind::Directive(kind), range, None);
                self.record(node, id);
                let expression = match kind {
                    // The statement owns the terminator; its inner assertion
                    // is itself the expression that owns the argument slots.
                    jai_parse::DirectiveKind::Assert | jai_parse::DirectiveKind::Discard => {
                        Some(id)
                    },
                    jai_parse::DirectiveKind::Place | jai_parse::DirectiveKind::Align => {
                        Some(only(tree.list(values))?)
                    },
                    jai_parse::DirectiveKind::Run | jai_parse::DirectiveKind::RunAndInsert => {
                        Some(self.run_operand(tree, values, node)?)
                    },
                    _ if values.is_empty() => None,
                    _ => return None,
                };
                if let Some(expression) = expression {
                    let value = self.expression(tree, expression)?;
                    self.builder
                        .add_child(node, Role::DirectiveExpression, value);
                }
                Some(node)
            },
            V::Directive { token, .. } if self.tokens.kind(token) != K::DirUnknown => {
                self.expression(tree, id)
            },
            V::Note { .. } => {
                let note = self.builder.push_spelled(Kind::Note, tree.span(id));
                self.record(note, id);
                Some(note)
            },
            V::Control {
                keyword: K::Return | K::BacktickReturn,
                arguments,
                body: None,
            } => {
                let ret = self.builder.push(Kind::Return, tree.span(id), None);
                self.record(ret, id);
                for (i, argument) in tree.list(arguments).enumerate() {
                    let expression = self.expression(tree, argument)?;
                    self.builder.add_child(
                        ret,
                        Role::ReturnArgumentExpression(i as u32),
                        expression,
                    );
                }
                Some(ret)
            },
            V::Control {
                keyword,
                arguments,
                body: None,
            } => {
                let kind = match keyword {
                    K::BacktickBreak | K::BacktickContinue | K::BacktickRemove => {
                        // The caller-control name, including the backtick, is
                        // the public expression. A following label stays in the source gap.
                        let token = self.tokens.token_at_byte(tree.span(id).start)?;
                        let name = self
                            .builder
                            .push_spelled(Kind::Ident, self.tokens.span(token));
                        self.record(name, id);
                        self.expressions.push(name);
                        return Some(name);
                    },
                    K::Break => Kind::Break,
                    K::Continue => Kind::Continue,
                    K::Remove => Kind::Remove,
                    _ => return None,
                };
                let control = self.builder.push(kind, tree.span(id), None);
                self.record(control, id);
                if !arguments.is_empty() {
                    let target = only(tree.list(arguments))?;
                    self.plain_name(tree, target)?;
                    let label = self.builder.push_spelled(Kind::Ident, tree.span(target));
                    self.record(label, target);
                    self.builder
                        .add_child(control, Role::LoopControlTarget, label);
                }
                Some(control)
            },
            _ => None,
        }
    }

    fn plain_name(&self, tree: &SyntaxTree, id: NodeId) -> Option<&str> {
        let V::Name { backticks: 0, .. } = tree.node(id) else {
            return None;
        };
        self.written_name(tree, id)
    }

    /// Compare a plain identifier by its lexical identity, not its source spelling.
    fn plain_identifier(&self, tree: &SyntaxTree, id: NodeId) -> Option<Cow<'_, str>> {
        jai_parse::identifier_continuation_text(self.plain_name(tree, id)?.as_bytes())
    }

    /// Declaration and expression spelling includes the lexical backticks.
    /// A modifier or a plain type name still requires an unescaped identifier.
    fn written_name(&self, tree: &SyntaxTree, id: NodeId) -> Option<&str> {
        let V::Name { token, .. } = tree.node(id) else {
            return None;
        };
        let span = tree.span(id);
        if !matches!(
            self.tokens.kind(token),
            K::Ident | K::EscapedIdent | K::BacktickIdent | K::Remove
        ) || self.tokens.span(token) != span
        {
            return None;
        }
        std::str::from_utf8(
            self.builder
                .source
                .get(span.start as usize..span.end as usize)?,
        )
        .ok()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FormalPosition {
    Aggregate,
    Parameter,
    Result,
}

impl FormalPosition {
    fn form(self) -> DeclForm {
        match self {
            Self::Aggregate | Self::Parameter => DeclForm::Parameter,
            Self::Result => DeclForm::Return,
        }
    }

    fn role(self, index: u32) -> Role {
        match self {
            Self::Aggregate => Role::BlockMember(index),
            Self::Parameter => Role::ProcedureParameter(index),
            Self::Result => Role::ProcedureReturn(index),
        }
    }
}

fn only<T>(mut nodes: impl ExactSizeIterator<Item = T>) -> Option<T> {
    (nodes.len() == 1).then(|| nodes.next()).flatten()
}

mod expression;

#[cfg(test)]
mod tests;
