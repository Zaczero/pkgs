//! Code projection from a demanded clean fragment. IR owns executable syntax;
//! missing presentation roles come from the admitted syntax.

use jai_base::TextRange;
use jai_ir::{
    DeclTarget, DeclarationKind, ExprView, Fragment, FragmentRoot, Initializer, LocalDeclId,
    LocalExprId, LocalNode, LocalStmtId, LocalTypeId, StmtView, TypeExprView,
};

use crate::builder::NodeBuilder;
use crate::{
    CaptureError, CodeChildRole as Role, CodeClassification as Class, CodeNodeId,
    CodeNodeKind as Kind, CodePresentation, CodeSyntaxContextId, CodeTree, ScopeRef,
};

/// `code_of` on a named struct denotes a type definition, not the struct
/// syntax exposed by a quote. Its descriptor is issued only on first inspection.
pub fn struct_definition_tree(
    scope: ScopeRef,
    fragment: &Fragment,
    context: CodeSyntaxContextId,
) -> Result<Option<CodeTree>, CaptureError> {
    if fragment.file() != scope.file {
        return Ok(None);
    }
    let FragmentRoot::Expression(id) = fragment.root() else {
        return Ok(None);
    };
    let ExprView::TypeValue { ty } = fragment.expr(id) else {
        return Ok(None);
    };
    let TypeExprView::AnonymousAggregate { aggregate } = fragment.ty(ty) else {
        return Ok(None);
    };
    let aggregate = fragment.aggregate(aggregate);
    if aggregate.kind != jai_ir::TypeSyntaxAggregateKind::Struct {
        return Ok(None);
    }
    let context = fragment
        .node_context_override(LocalNode::Expression(id))
        .map_or(context, |id| CodeSyntaxContextId(id.to_u32()));
    let mut builder = NodeBuilder::new(fragment.source(), scope.source, scope.file, context);
    builder.shared_source = Some(fragment.shared_source().into());
    let root = builder.push(Kind::Type, fragment.expr_span(id), None);
    let mut tree = builder.try_finish(root, Class::Type, Vec::new())?;
    tree.capture_scope = Some(scope);
    // A template has no concrete layout. Do not select a default instance.
    if aggregate.parameters.is_none() {
        tree.descriptor_capture = Some(crate::CodeDescriptorCapture::Struct);
    }
    Ok(Some(tree))
}

/// Project a retained argument expression or quoted statement payload. All
/// locations index the original, shared file. Parser-local references from a
/// delimited replay never become references into the containing file.
/// Returns `Ok(None)` for a foreign scope or an unsupported root. Projection
/// failures retain their source location and are not retried as unsupported syntax.
pub fn fragment_tree(
    scope: ScopeRef,
    fragment: &Fragment,
    context: CodeSyntaxContextId,
) -> Result<Option<CodeTree>, CaptureError> {
    if fragment.file() != scope.file {
        return Ok(None);
    }
    let mut projection = Projection {
        fragment,
        builder: NodeBuilder::new(fragment.source(), scope.source, scope.file, context),
        expressions: Vec::new(),
    };
    let direct = match fragment.root() {
        FragmentRoot::Expression(id) => projection.expr(id).map(|id| (id, Class::Expression)),
        FragmentRoot::Statement(id) => projection.stmt(id, true).map(|(node, class)| {
            // A quoted block presents its contents, not its capture delimiters.
            if class == Class::Block
                && let [b'{', .., b'}'] = fragment.text(fragment.span())
            {
                let range = &mut projection
                    .builder
                    .node_mut(node)
                    .source
                    .parser_location_mut()
                    .range;
                range.start += 1;
                range.end -= 1;
            }
            if projection.builder.nodes[node.0 as usize].kind == Kind::Declaration {
                let range = crate::capture::code_item_range(fragment.source(), fragment.span());
                projection
                    .builder
                    .node_mut(node)
                    .source
                    .parser_location_mut()
                    .range = range;
            }
            (node, class)
        }),
        FragmentRoot::Declaration(decl) => projection
            .declaration(decl, fragment.span(), false)
            .map(|node| (node, Class::Declaration)),
        FragmentRoot::File => return Ok(None),
    };
    let mut tree = if let Some((root, class)) = direct {
        projection.builder.shared_source = Some(fragment.shared_source().into());
        projection
            .builder
            .try_finish(root, class, projection.expressions)?
    } else {
        drop(projection);
        let Some(mut tree) = crate::authored::capture_tree(scope, fragment, context)? else {
            return Ok(None);
        };
        apply_context_overrides(fragment, &mut tree);
        tree
    };
    tree.capture_scope = Some(scope);
    Ok(Some(tree))
}

struct Projection<'a> {
    fragment: &'a Fragment,
    builder: NodeBuilder<'a>,
    expressions: Vec<CodeNodeId>,
}

impl Projection<'_> {
    fn context(&mut self, node: CodeNodeId, local: LocalNode) {
        if let Some(context) = self.fragment.node_context_override(local) {
            *self
                .builder
                .node_mut(node)
                .source
                .authored_context_mut()
                .expect("authored IR node") = CodeSyntaxContextId(context.to_u32());
        }
    }

    fn expr(&mut self, root: LocalExprId) -> Option<CodeNodeId> {
        // Preorder IDs and expression slots match the editable expression graph.
        let mut work = vec![(root, None)];
        let mut first = None;
        let f = self.fragment;
        while let Some((id, parent)) = work.pop() {
            let range = f.expr_span(id);
            let text = f.text(range);
            let expr = f.expr(id);
            // Grouping, inlining and names on arguments are presentation facts;
            // never infer them from the lowered expression's operands.
            if text.starts_with(b"(") || text.starts_with(b"#") {
                return None;
            }
            let kind = match expr {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } if symbol.as_str().as_bytes() == text => Kind::Ident,
                ExprView::Literal { token, .. } if f.literal_bytes(token) == text => Kind::Literal,
                ExprView::Binary { .. } => Kind::BinaryOperator,
                ExprView::Unary { .. } => Kind::UnaryOperator,
                ExprView::Call { .. } => Kind::ProcedureCall,
                _ => return None,
            };
            let node = self.builder.push_spelled(kind, range);
            self.context(node, LocalNode::Expression(id));
            first.get_or_insert(node);
            self.expressions.push(node);
            if let Some((owner, role)) = parent {
                self.builder.add_child(owner, role, node);
            }
            match expr {
                ExprView::Literal { token, kind } => {
                    use jai_ir::DecodedLiteral as L;

                    use crate::CodeLiteralValue as V;
                    let value = match f.decode_literal(token, kind).ok()? {
                        L::Bytes(bytes) => V::String(bytes),
                        L::Character(bytes) => V::Character(bytes),
                        L::Null => V::Null,
                        L::Bool(b) => V::Other(b.to_string()),
                        L::Number { spelling, kind } => crate::literal::number_literal(
                            std::str::from_utf8(spelling).ok()?,
                            kind,
                        ),
                    };
                    self.builder.node_mut(node).literal = Some(value);
                },
                ExprView::Binary { op, lhs, rhs } => {
                    let token = jai_parse::operator_token(op.spelling().as_bytes())?;
                    self.builder.node_mut(node).operator_type =
                        Some(jai_parse::compiler_operator_type_value(
                            jai_parse::SyntaxOperator::Infix(token),
                        )?);
                    work.push((rhs, Some((node, Role::BinaryRight))));
                    work.push((lhs, Some((node, Role::BinaryLeft))));
                },
                ExprView::Unary { op, value } => {
                    let token = jai_parse::operator_token(op.spelling().as_bytes())?;
                    self.builder.node_mut(node).operator_type =
                        Some(jai_parse::compiler_operator_type_value(
                            jai_parse::SyntaxOperator::Prefix(token),
                        )?);
                    work.push((value, Some((node, Role::UnarySubexpression))));
                },
                ExprView::Call { callee, args, .. } => {
                    for (i, arg) in f.list(args).enumerate().rev() {
                        if arg.spread || arg.name.is_some() || arg.after_context_separator {
                            return None;
                        }
                        work.push((
                            arg.value,
                            Some((node, Role::CallArgumentExpression(i as u32))),
                        ));
                    }
                    work.push((callee, Some((node, Role::CallProcedureExpression))));
                },
                _ => {},
            }
        }
        first
    }

    fn named_type(&mut self, ty: LocalTypeId) -> Option<CodeNodeId> {
        let f = self.fragment;
        let TypeExprView::Named { path } = f.ty(ty) else {
            return None;
        };
        let mut path = f.list(path);
        let name = path.next()?;
        let span = f.type_span(ty);
        if path.next().is_some() || f.text(span) != name.as_str().as_bytes() {
            return None;
        }
        let node = self.builder.push_spelled(Kind::TypeInstantiation, span);
        let ident = self.builder.push_spelled(Kind::Ident, span);
        self.builder.node_mut(node).semantic_type_syntax_range = Some(span);
        self.context(node, LocalNode::Type(ty));
        self.context(ident, LocalNode::Type(ty));
        self.builder
            .add_child(node, Role::TypeValuedExpression, ident);
        Some(node)
    }

    fn declaration(
        &mut self,
        id: LocalDeclId,
        span: TextRange,
        capture: bool,
    ) -> Option<CodeNodeId> {
        let f = self.fragment;
        let declaration = f.declaration(id);
        let [DeclTarget::Bind { name, ty }] = declaration.targets.as_slice() else {
            return None;
        };
        if name.backticks != 0
            || !declaration.modifiers.is_empty()
            || declaration.union_case.is_some()
        {
            return None;
        }
        // This direct path only admits unmodified, single-name bindings.
        // Use the declaration's own syntax anchor, not the enclosing statement.
        let first = f.token_spans(f.syntax_span(declaration.syntax)?).next()?;
        let binder_range = f
            .name_spans(first, name.symbol, Some(name.backticks))
            .next()?;
        let node = self.builder.push(Kind::Declaration, span, None);
        self.context(node, LocalNode::Declaration(id));
        self.builder.node_mut(node).metadata = crate::CodeNodeData::Declaration {
            flags: if declaration.kind == DeclarationKind::Constant {
                crate::CodeDeclarationFlags::IS_CONSTANT
            } else {
                crate::CodeDeclarationFlags::default()
            },
            formal: None,
            binder_range: Some(binder_range),
        };
        if capture {
            self.builder
                .node_mut(node)
                .flags
                .insert(crate::CodeNodeFlags::ALLOWED_BY_CONTEXT);
        }
        if let Some(ty) = ty {
            let ty = self.named_type(*ty)?;
            self.builder.add_child(node, Role::DeclarationType, ty);
        }
        match declaration.initializer {
            Initializer::Absent => {},
            Initializer::Values(values) => {
                let mut values = f.list(values);
                let value = values.next()?;
                if values.next().is_some() {
                    return None;
                }
                let value = self.expr(value)?;
                self.builder
                    .add_child(node, Role::DeclarationExpression, value);
            },
            _ => return None,
        }
        for (i, &range) in declaration.notes.iter().enumerate() {
            let note = self.builder.push_spelled(Kind::Note, range);
            self.builder
                .add_child(node, Role::DeclarationNote(i as u32), note);
        }
        Some(node)
    }

    fn stmt(&mut self, id: LocalStmtId, mixed_block: bool) -> Option<(CodeNodeId, Class)> {
        let f = self.fragment;
        let (node, class) = match f.stmt(id) {
            StmtView::Block { statements } => {
                let root = self.builder.push(Kind::Block, f.stmt_span(id), None);
                let (mut members, mut statements_count) = (0, 0);
                for child in f.list(statements) {
                    let (node, _) = self.stmt(child, false)?;
                    let role = if mixed_block
                        && matches!(f.stmt(child), StmtView::Decl { decl } if f.declaration(decl).kind == DeclarationKind::Constant)
                    {
                        let role = Role::BlockMember(members);
                        members += 1;
                        role
                    } else {
                        let role = Role::BlockStatement(statements_count);
                        statements_count += 1;
                        role
                    };
                    self.builder.add_child(root, role, node);
                }
                (root, Class::Block)
            },
            StmtView::Decl { decl } => {
                let node = self.declaration(decl, f.stmt_span(id), true)?;
                (node, Class::Expression)
            },
            StmtView::Return {
                values,
                backticks: 0,
            } => {
                let root = self.builder.push(Kind::Return, f.stmt_span(id), None);
                for (i, value) in f.list(values).enumerate() {
                    let child = self.expr(value)?;
                    self.builder
                        .add_child(root, Role::ReturnArgumentExpression(i as u32), child);
                }
                (root, Class::Statement)
            },
            StmtView::Expr { values } => {
                let mut values = f.list(values);
                if values.len() != 1 {
                    return None;
                }
                return Some((self.expr(values.next()?)?, Class::Expression));
            },
            _ => return None,
        };
        self.context(node, LocalNode::Statement(id));
        Some((node, class))
    }
}

/// A statement and its declaration (or a type and its value) may occupy the
/// same bytes. Only explicit overrides in the same occurrence domain apply;
/// they never change a nested operand's default capture context.
fn apply_context_overrides(fragment: &Fragment, tree: &mut CodeTree) {
    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    enum Occurrence {
        Expression(TextRange),
        Statement(TextRange),
        Type(TextRange),
        Declaration(TextRange),
        // Presentation extends a case marker over its arm and directives
        // over their terminator. Their keyword still identifies exactly one
        // statement, distinct from an inline block or expression at that byte.
        StatementKeyword(u32),
    }
    let mut overrides = jai_base::HashMap::default();
    // The syntax projection opens deferred bodies without lowering the IR.
    for (range, context) in fragment.identifier_contexts() {
        overrides.insert(
            Occurrence::Expression(range),
            CodeSyntaxContextId(context.to_u32()),
        );
    }
    for (node, range, context) in fragment.context_overrides() {
        let key = match node {
            LocalNode::Expression(_) => Occurrence::Expression(range),
            LocalNode::Statement(id) => match fragment.stmt(id) {
                StmtView::Case { .. } | StmtView::Directive { .. } => {
                    Occurrence::StatementKeyword(range.start)
                },
                _ => Occurrence::Statement(range),
            },
            LocalNode::Type(_) => Occurrence::Type(range),
            LocalNode::Declaration(_) => Occurrence::Declaration(range),
        };
        overrides.insert(key, CodeSyntaxContextId(context.to_u32()));
    }
    if overrides.is_empty() {
        return;
    }
    let expressions: jai_base::HashSet<_> = tree.expression_node_ids.iter().copied().collect();
    for node in &mut tree.nodes {
        // Presentation trims the quote braces or the bare declaration's
        // terminator. The override belongs to the original syntax extent.
        let range = if node.id == tree.root && matches!(node.kind, Kind::Block | Kind::Declaration)
        {
            fragment.span()
        } else {
            node.source.parser_location().range
        };
        let key = match node.kind {
            Kind::Declaration | Kind::CompoundDeclaration => Occurrence::Declaration(range),
            _ if expressions.contains(&node.id) => Occurrence::Expression(range),
            Kind::Type | Kind::TypeInstantiation => Occurrence::Type(range),
            Kind::Case | Kind::Directive(_) => Occurrence::StatementKeyword(range.start),
            _ => Occurrence::Statement(range),
        };
        // A directive can present parentheses around a separately lowered
        // leaf (`#location(name)`). Keep the leaf's own context reset when
        // no override was issued for the wider expression.
        if let Some(ctx) = overrides.get(&key).or_else(|| match node.presentation {
            CodePresentation::GroupedToken(token) => overrides.get(&Occurrence::Expression(token)),
            _ => None,
        }) {
            *node
                .source
                .authored_context_mut()
                .expect("authored capture node") = *ctx;
        }
    }
}

#[cfg(test)]
mod tests;
