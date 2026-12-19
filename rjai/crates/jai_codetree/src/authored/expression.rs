//! Editable expression roles from admitted syntax.

use jai_parse::{
    BraceForm, DirectiveKind as D, SyntaxOperator, compiler_operator_type_value, operator_token,
};

use super::*;
use crate::{CodeLiteralValue, CodeNodeFlags, code_node_data_flags as query_tag};

pub(super) fn ungroup(tree: &SyntaxTree, mut id: NodeId) -> NodeId {
    while let V::Group { inner } = tree.node(id) {
        id = inner;
    }
    id
}

fn prefix(op: K) -> Option<u32> {
    // The parser records `(.*) value` as unary Dot, not a single prefix token.
    if op == K::Dot {
        return Some(jai_parse::compiler_postfix_dereference_operator_type());
    }
    let token = operator_token(op.spelling()?.as_bytes())?;
    compiler_operator_type_value(SyntaxOperator::Prefix(token))
}

fn infix(op: K) -> Option<u32> {
    let token = operator_token(op.spelling()?.as_bytes())?;
    compiler_operator_type_value(SyntaxOperator::Infix(token))
}

enum Work {
    Expression(NodeId, Option<(CodeNodeId, Role)>),
    Transfer(NodeId, CodeNodeId, Role),
    Selector(TokenId, CodeNodeId),
    Grouped(NodeId, TextRange, CodeNodeId, Role),
    Skipped(TextRange, CodeNodeId, Role),
}

fn list_span(tree: &SyntaxTree, list: jai_parse::Nodes) -> Option<TextRange> {
    Some(TextRange {
        start: tree.span(tree.list(list).next()?).start,
        end: tree.span(tree.list(list).next_back()?).end,
    })
}

impl Projection<'_> {
    /// A leading-dot literal exposes its contextual type without spelling it
    /// a second time. Anchor the synthesized view in an empty slot at the dot,
    /// not across the literal's editable arguments. The real type still owns
    /// its identifiers and (for anonymous types) the sole declaration block.
    pub(super) fn contextual_literal(&mut self, literal: CodeNodeId, mut ty: CodeNodeId) {
        let node = &self.builder.nodes[literal.0 as usize];
        let role = match node.literal {
            Some(CodeLiteralValue::StructLiteral) => Role::StructLiteralTypeExpression,
            Some(CodeLiteralValue::ArrayLiteral) => Role::ArrayLiteralElementType,
            _ => return,
        };
        if node.child(role).is_some() {
            return;
        }
        let start = node.source.parser_location().range.start;
        if role == Role::ArrayLiteralElementType
            && let Some(element) =
                self.builder.nodes[ty.0 as usize].child(Role::TypeArrayElementType)
        {
            ty = element;
        }
        let declared = &self.builder.nodes[ty.0 as usize];
        let range = declared.source.parser_location().range;
        let payload = declared.child(Role::TypeValuedExpression).unwrap_or(ty);
        let payload = if matches!(
            self.builder.nodes[payload.0 as usize].kind,
            Kind::Struct | Kind::Enum
        ) {
            self.builder.push(Kind::Type, range, None)
        } else {
            payload
        };
        // The occurrence has the declared spelling for inspection, but no
        // written prefix at the literal. Editing a child still renders it.
        let view = self.builder.push_spelled(Kind::TypeInstantiation, range);
        let context = self.builder.node_mut(view);
        context.source.parser_location_mut().range = TextRange { start, end: start };
        context.presentation = crate::CodePresentation::Synthesized;
        context.semantic_type_syntax_range = Some(range);
        self.builder
            .add_child(view, Role::TypeValuedExpression, payload);
        self.builder.add_child(literal, role, view);
    }

    pub(super) fn expression_list(
        &mut self,
        tree: &SyntaxTree,
        list: jai_parse::Nodes,
    ) -> Option<CodeNodeId> {
        if let Some(item) = only(tree.list(list)) {
            return self.expression(tree, item);
        }
        let comma = self
            .builder
            .push_spelled(Kind::BinaryOperator, list_span(tree, list)?);
        self.builder.node_mut(comma).operator_type = Some(u32::from(b','));
        self.expressions.push(comma);
        for (i, item) in tree.list(list).enumerate() {
            let child = self.expression(tree, item)?;
            self.builder
                .add_child(comma, Role::BinaryOperand(i as u32), child);
        }
        Some(comma)
    }

    /// A statement's terminator is not part of the assignment expression.
    /// The public comma operator groups multiple operands on either side.
    pub(super) fn assignment(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        op: K,
        targets: jai_parse::Nodes,
        values: jai_parse::Nodes,
    ) -> Option<CodeNodeId> {
        let lhs = list_span(tree, targets)?;
        let rhs = list_span(tree, values)?;
        let node = self.assignment_operator(op, lhs, rhs)?;
        self.record(node, id);
        for (role, list) in [(Role::BinaryLeft, targets), (Role::BinaryRight, values)] {
            let operand = self.expression_list(tree, list)?;
            self.builder.add_child(node, role, operand);
        }
        Some(node)
    }

    fn assignment_operator(
        &mut self,
        op: K,
        left: TextRange,
        right: TextRange,
    ) -> Option<CodeNodeId> {
        let range = TextRange {
            start: left.start,
            end: right.end,
        };
        let node = self.builder.push_spelled(Kind::BinaryOperator, range);
        self.builder.node_mut(node).operator_type = Some(infix(op)?);
        self.expressions.push(node);
        Some(node)
    }

    /// A named while condition exposes the `:=` binding as a binary
    /// expression. Only its operands have individual parser occurrences.
    pub(super) fn while_condition(
        &mut self,
        tree: &SyntaxTree,
        parts: jai_parse::WhileSyntax,
    ) -> Option<CodeNodeId> {
        let Some(label) = parts.label else {
            return self.expression(tree, parts.condition);
        };
        let node =
            self.assignment_operator(K::ColonEq, tree.span(label), tree.span(parts.condition))?;
        let name = self.expression(tree, label)?;
        self.builder.add_child(node, Role::BinaryLeft, name);
        let condition = self.expression(tree, parts.condition)?;
        self.builder.add_child(node, Role::BinaryRight, condition);
        Some(node)
    }

    pub(super) fn named_argument(
        &self,
        tree: &SyntaxTree,
        argument: NodeId,
    ) -> Option<(NodeId, NodeId)> {
        let V::Binary {
            op: K::Eq,
            left,
            right,
        } = tree.node(ungroup(tree, argument))
        else {
            return None;
        };
        self.plain_name(tree, ungroup(tree, left))?;
        Some((left, right))
    }

    /// The public call retains skipped arguments, including one slot for
    /// the context separator. `ContextArgument` wraps every subsequent
    /// argument but doesn't add an expression slot or shadow its name.
    fn call_operands(
        &self,
        tree: &SyntaxTree,
        callee: NodeId,
        arguments: jai_parse::Nodes,
        node: CodeNodeId,
        work: &mut Vec<Work>,
    ) -> Option<()> {
        let head = work.len();
        work.push(Work::Expression(
            callee,
            Some((node, Role::CallProcedureExpression)),
        ));
        let mut previous = callee;
        let mut context = false;
        let mut index = 0;
        for argument in tree.list(arguments) {
            let argument = if let V::ContextArgument { value } = tree.node(argument) {
                if !context {
                    let separator = self
                        .tokens
                        .ids_in(TextRange {
                            start: tree.span(previous).end,
                            end: tree.span(value).start,
                        })
                        .find(|&token| self.tokens.kind(token) == K::CommaComma)?;
                    work.push(Work::Skipped(
                        self.tokens.span(separator),
                        node,
                        Role::CallArgumentExpression(index),
                    ));
                    index += 1;
                    context = true;
                }
                value
            } else {
                argument
            };
            let role = Role::CallArgumentExpression(index);
            if let Some((left, right)) = self.named_argument(tree, argument) {
                work.push(Work::Expression(
                    left,
                    Some((node, Role::CallArgumentName(index))),
                ));
                work.push(Work::Expression(right, Some((node, role))));
            } else {
                work.push(Work::Expression(argument, Some((node, role))));
            }
            previous = argument;
            index += 1;
        }
        work[head..].reverse();
        Some(())
    }

    /// The generator's result and expansion are separate public expression
    /// slots. The body is a single aggregate, not a demanded procedure body.
    fn insert_generator(
        &mut self,
        tree: &SyntaxTree,
        node: CodeNodeId,
        signature: jai_parse::ProcSyntax,
        expansion_role: Role,
    ) -> Option<()> {
        let result = only(tree.list(signature.results))?;
        let V::Declaration {
            form: DeclForm::Return,
            declaration,
        } = tree.node(result)
        else {
            return None;
        };
        let ty = declaration.ty?;
        self.plain_name(tree, ty)?;
        let body = signature.body?;
        if tree.span(result) != tree.span(ty)
            || !matches!(tree.node(body), V::Block { .. } | V::DeferredBody { .. })
        {
            return None;
        }
        let value = self.expression(tree, ty)?;
        self.builder
            .add_child(node, Role::DirectiveInsertExpression(0), value);
        let expansion = self.builder.push_spelled(Kind::Aggregate, tree.span(body));
        self.record(expansion, body);
        self.expressions.push(expansion);
        self.builder.add_child(node, expansion_role, expansion);
        Some(())
    }

    /// An insertion's replacement arms occur before its inserted expression.
    /// Scope options stay in the directive's source gap, not its operand list.
    fn insert_operands(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        values: jai_parse::Nodes,
        node: CodeNodeId,
        work: &mut Vec<Work>,
    ) -> Option<()> {
        let mut values = tree.list(values);
        let operand = values.next_back()?;
        if let V::Procedure {
            form: ProcForm::DirectiveBody,
            signature,
            ..
        } = tree.node(operand)
        {
            // A standalone expression has no statement expansion field.
            let role = if id == tree.root() {
                Role::DirectiveInsertExpression(1)
            } else {
                Role::DirectiveInsertExpansion
            };
            self.insert_generator(tree, node, signature, role)?;
        } else {
            work.push(Work::Expression(
                operand,
                Some((node, Role::DirectiveInsertExpression(0))),
            ));
        }
        for option in values.rev() {
            match tree.node(option) {
                V::Call { callee, .. }
                    if self.plain_identifier(tree, callee).as_deref() == Some("scope") => {},
                V::InsertControl { token, value } => {
                    let role = match self.tokens.kind(token) {
                        K::Break => Role::DirectiveInsertBreakReplacement,
                        K::Continue => Role::DirectiveInsertContinueReplacement,
                        K::Remove => Role::DirectiveInsertRemoveReplacement,
                        _ => return None,
                    };
                    if matches!(tree.node(value), V::Control { .. }) {
                        work.push(Work::Transfer(value, node, role));
                    } else {
                        work.push(Work::Expression(value, Some((node, role))));
                    }
                },
                _ => return None,
            }
        }
        Some(())
    }

    pub(super) fn expression(&mut self, tree: &SyntaxTree, root: NodeId) -> Option<CodeNodeId> {
        let mut work = vec![Work::Expression(root, None)];
        let mut first = None;
        while let Some(job) = work.pop() {
            let (outer, group, parent) = match job {
                Work::Expression(id, parent) => (id, None, parent),
                Work::Transfer(id, parent, role) => {
                    let node = self.statement(tree, id, false)?;
                    self.builder.add_child(parent, role, node);
                    continue;
                },
                Work::Grouped(id, span, parent, role) => (id, Some(span), Some((parent, role))),
                Work::Skipped(range, parent, role) => {
                    let node = self.builder.push_spelled(
                        Kind::Extension {
                            tag: "expr::Skipped".into(),
                        },
                        range,
                    );
                    self.builder.add_child(parent, role, node);
                    self.expressions.push(node);
                    continue;
                },
                Work::Selector(token, parent) => {
                    let selector = self.member_selector(token, false)?;
                    self.builder.add_child(parent, Role::BinaryRight, selector);
                    self.expressions.push(selector);
                    continue;
                },
            };
            // Grouping affects the spelling, not the number of Code slots or
            // the syntax identity of a referenced name.
            let range = group.unwrap_or_else(|| tree.span(outer));
            let id = ungroup(tree, outer);
            let grouped = group.is_some() || outer != id;
            let view = tree.node(id);
            let query = match view {
                V::Call {
                    callee, arguments, ..
                } if let V::Name { token, .. } = tree.node(callee)
                    && only(tree.list(arguments)).is_some() =>
                {
                    // IR recognizes builtin names before binding, including joined
                    // identifier tokens; a member selector is still a normal call.
                    let name = self.tokens.identifier_text(self.builder.source, token);
                    match name.as_deref() {
                        Some("type_of") => Some((
                            Kind::ExpressionQuery,
                            query_tag::EXPRESSION_QUERY_KIND_TYPE_OF,
                        )),
                        Some("is_constant") => Some((
                            Kind::ExpressionQuery,
                            query_tag::EXPRESSION_QUERY_KIND_IS_CONSTANT,
                        )),
                        Some("code_of") => Some((
                            Kind::ExpressionQuery,
                            query_tag::EXPRESSION_QUERY_KIND_CODE_OF,
                        )),
                        Some("size_of") => {
                            Some((Kind::TypeQuery, query_tag::TYPE_QUERY_KIND_SIZE_OF))
                        },
                        Some("type_info") => {
                            Some((Kind::TypeQuery, query_tag::TYPE_QUERY_KIND_TYPE_INFO))
                        },
                        Some("initializer_of") => {
                            Some((Kind::TypeQuery, query_tag::TYPE_QUERY_KIND_INITIALIZER_OF))
                        },
                        _ => None,
                    }
                },
                _ => None,
            };
            let kind = match view {
                V::Name { .. } if self.written_name(tree, id).is_some() => Kind::Ident,
                V::OperatorName { .. } => Kind::Ident,
                V::Procedure { .. } => Kind::ProcedureHeader,
                V::BareBrace { literal: true, .. } => Kind::Aggregate,
                V::BareBrace { literal: false, .. } => Kind::Block,
                V::Omitted => Kind::Extension {
                    tag: "expr::Skipped".into(),
                },
                V::Block { .. }
                    if matches!(
                        parent,
                        Some((
                            _,
                            Role::DirectiveExpression
                                | Role::DirectiveInsertExpression(_)
                                | Role::DirectiveInsertBreakReplacement
                                | Role::DirectiveInsertContinueReplacement
                                | Role::DirectiveInsertRemoveReplacement
                        ))
                    ) =>
                {
                    Kind::Aggregate
                },
                V::Literal { token } if matches!(self.tokens.kind(token), K::True | K::False) => {
                    Kind::Ident
                },
                V::Uninitialized { .. } if !grouped => Kind::Literal,
                V::Literal { .. } | V::StringSequence { .. } | V::Brace { .. } => Kind::Literal,
                V::Asm { .. } => Kind::Assembly,
                V::ArrayType { .. } | V::Aggregate { .. } => Kind::TypeInstantiation,
                V::Unary { .. } => Kind::UnaryOperator,
                V::Directive { token, .. } => match self.tokens.kind(token) {
                    K::DirLocation | K::DirCallerLocation => Kind::Directive(D::Location),
                    K::DirType => Kind::TypeInstantiation,
                    // An import or library used as a value has one opaque slot;
                    // its path isn't a string operand.
                    K::DirImport
                    | K::DirLoad
                    | K::DirLibrary
                    | K::DirForeignLibrary
                    | K::DirForeignSystemLibrary => Kind::Extension {
                        tag: "expr::Opaque".into(),
                    },
                    _ => Kind::Directive(self.tokens.kind(token).directive_kind()),
                },
                V::Conditional {
                    keyword: K::If | K::Ifx | K::DirIfx,
                    ..
                } => Kind::Directive(D::Ifx),
                V::Block { .. }
                    if matches!(
                        parent,
                        Some((
                            _,
                            Role::DirectiveConditionalBody
                                | Role::DirectiveConditionalElse
                                | Role::DirectiveProcedure
                        ))
                    ) =>
                {
                    self.walk_statements(tree, id, false, parent)?;
                    continue;
                },
                V::Call { callee, .. }
                    if let V::Directive { token, .. } = tree.node(callee)
                        && self.tokens.kind(token) == K::DirLocation =>
                {
                    Kind::Directive(D::Location)
                },
                V::Call { .. } if let Some((kind, _)) = &query => kind.clone(),
                V::Call { .. } => Kind::ProcedureCall,
                V::Index { .. } => Kind::Subscript,
                V::Member {
                    base: Some(_),
                    name,
                } if self.tokens.kind(name) == K::Star => Kind::UnaryOperator,
                V::Binary { .. }
                | V::Member { .. }
                | V::OperatorMember { .. }
                | V::DynamicMember { .. } => Kind::BinaryOperator,
                V::Cast { .. } => Kind::Cast,
                _ => return None,
            };
            let kind_is_literal = kind == Kind::Literal;
            let location = kind == Kind::Directive(D::Location);
            let grouped_leaf = grouped
                && matches!(
                    view,
                    V::Name { .. } | V::Literal { .. } | V::StringSequence { .. }
                );
            let spelling = if grouped_leaf { tree.span(id) } else { range };
            let node = if kind == Kind::TypeInstantiation {
                self.project_type(tree, id, Some(range))?
            } else {
                let node = if kind == Kind::ProcedureHeader {
                    self.builder.push(kind, range, None)
                } else {
                    self.builder.push_expression_spelling(kind, range, spelling)
                };
                self.record(node, id);
                self.expressions.push(node);
                node
            };
            // An operator name spans several tokens; a backslash in a
            // comment between them is not a name continuation.
            if matches!(view, V::OperatorName { .. })
                && let Data::Ident { name_token, .. } = &mut self.builder.node_mut(node).metadata
            {
                *name_token = None;
            }
            if grouped {
                self.builder
                    .node_mut(node)
                    .flags
                    .insert(CodeNodeFlags::IS_PARENTHESIZED);
            }
            first.get_or_insert(node);
            if let Some((parent, role)) = parent {
                self.builder.add_child(parent, role, node);
            }
            match view {
                V::Literal { token } | V::Uninitialized { token } if kind_is_literal => {
                    let bytes = self
                        .builder
                        .source
                        .get(spelling.start as usize..spelling.end as usize)?;
                    self.builder.node_mut(node).literal = Some(crate::literal::parse_literal(
                        bytes,
                        Some(self.tokens.kind(token)),
                    ));
                },
                // One value and one editable occurrence, including the trivia
                // between segments. Decode each issued token independently.
                V::StringSequence { segments } => {
                    let mut bytes = Vec::new();
                    for segment in tree.list(segments) {
                        let V::Literal { token } = tree.node(segment) else {
                            return None;
                        };
                        let jai_parse::Literal::Bytes(part) =
                            self.tokens.literal(self.builder.source, token).ok()?
                        else {
                            return None;
                        };
                        bytes.extend_from_slice(&part);
                    }
                    self.builder.node_mut(node).literal = Some(CodeLiteralValue::String(bytes));
                },
                V::Procedure {
                    form, signature, ..
                } => {
                    self.signature(tree, node, form, signature, false)?;
                    self.procedure_body(tree, node, form, signature, false)?;
                },
                // The parser exposes both views. Project exactly one so a
                // named entry never overlaps a second assignment occurrence.
                V::BareBrace {
                    literal: true,
                    entries,
                    ..
                } => {
                    for (i, entry) in tree.list(entries).enumerate().rev() {
                        work.push(Work::Expression(
                            entry,
                            Some((node, Role::AggregateElement(i as u32))),
                        ));
                    }
                },
                V::BareBrace {
                    literal: false,
                    body,
                    ..
                } => {
                    let V::Block { items } = tree.node(body) else {
                        return None;
                    };
                    for (i, item) in block_items(tree, self.tokens, tree.list(items)).enumerate() {
                        let child = self.statement_tree(tree, item, false)?;
                        self.builder
                            .add_child(node, Role::BlockStatement(i as u32), child);
                    }
                },
                V::Brace { form, ty, values } => {
                    let (literal, member): (_, fn(u32) -> Role) = match form {
                        BraceForm::Array => {
                            (CodeLiteralValue::ArrayLiteral, Role::ArrayLiteralMember)
                        },
                        BraceForm::Struct => {
                            (CodeLiteralValue::StructLiteral, Role::StructLiteralArgument)
                        },
                    };
                    self.builder.node_mut(node).literal = Some(literal);
                    if let Some(ty) = ty {
                        // `[N]T.[...]` exposes the element type T, not its extent.
                        let (role, id) = match form {
                            BraceForm::Array => {
                                (Role::ArrayLiteralElementType, match tree.node(ty) {
                                    V::ArrayType { element, .. } => element?,
                                    _ => ty,
                                })
                            },
                            BraceForm::Struct => (Role::StructLiteralTypeExpression, ty),
                        };
                        let ty = self.type_instantiation(tree, id)?;
                        self.builder.add_child(node, role, ty);
                    }
                    for (i, value) in tree.list(values).enumerate().rev() {
                        work.push(Work::Expression(value, Some((node, member(i as u32)))));
                    }
                },
                V::Block { items }
                    if self.builder.nodes[node.0 as usize].kind == Kind::Aggregate =>
                {
                    for (i, item) in tree.list(items).enumerate() {
                        let child = match tree.node(item) {
                            // A standalone expression quote exposes its braces
                            // as a comma aggregate, with `:=` as an operator.
                            V::Declaration {
                                form: DeclForm::Inferred,
                                declaration,
                            } if matches!(parent, Some((_, Role::DirectiveExpression))) => self
                                .assignment(
                                    tree,
                                    item,
                                    K::ColonEq,
                                    declaration.targets,
                                    declaration.values,
                                )?,
                            _ => self.statement_tree(tree, item, false)?,
                        };
                        self.builder
                            .add_child(node, Role::AggregateElement(i as u32), child);
                    }
                },
                V::Directive { token, values } => match self.tokens.kind(token) {
                    K::DirCallerLocation if values.is_empty() => {
                        self.builder.node_mut(node).metadata =
                            Data::for_directive(D::CallerLocation, false);
                        continue;
                    },
                    K::DirLocation if values.is_empty() => {
                        let end = tree.span(id).end;
                        work.push(Work::Skipped(
                            TextRange { start: end, end },
                            node,
                            Role::DirectiveExpression,
                        ));
                        continue;
                    },
                    K::DirInsert => self.insert_operands(tree, id, values, node, &mut work)?,
                    K::DirType => {},
                    K::DirImport
                    | K::DirLoad
                    | K::DirLibrary
                    | K::DirForeignLibrary
                    | K::DirForeignSystemLibrary => {},
                    K::DirAddContext => {
                        let value = only(tree.list(values))?;
                        let child = match tree.node(value) {
                            V::Declaration { form, declaration } => {
                                self.source_binding(tree, value, form, declaration, false)?
                            },
                            V::Using { .. } => self.field_binding(tree, value, false)?,
                            _ => self.expression(tree, value)?,
                        };
                        self.builder
                            .add_child(node, Role::DirectiveAddContextExpression, child);
                    },
                    K::DirModuleParameters => {
                        let mut open = self.tokens.ids_in(tree.span(id)).nth(1);
                        let (groups, common) = tree.module_parameter_parts(values);
                        for (i, (group, params)) in groups.enumerate() {
                            let role = match i {
                                0 => Role::DirectiveModuleParameters,
                                1 => Role::DirectiveProgramParameters,
                                _ => return None,
                            };
                            let start = open?;
                            let close = self.tokens.closing(start)?;
                            let range = TextRange {
                                start: self.tokens.span(start).start,
                                end: self.tokens.span(close).end,
                            };
                            let header = self.builder.push(Kind::ProcedureHeader, range, None);
                            self.record(header, group);
                            self.formals(tree, header, params, FormalPosition::Parameter, None)?;
                            self.builder.add_child(node, role, header);
                            open = self
                                .tokens
                                .ids_in(TextRange {
                                    start: range.end,
                                    end: tree.span(id).end,
                                })
                                .next();
                        }
                        if let Some(body) = common {
                            let V::Block { items } = tree.node(body) else {
                                return None;
                            };
                            let block = self.builder.push(Kind::Block, tree.span(body), None);
                            self.record(block, body);
                            self.declaration_block_items(tree, block, tree.list(items))?;
                            self.builder
                                .add_child(node, Role::DirectiveCommonCode, block);
                        }
                    },
                    K::DirCode if values.is_empty() => {
                        self.builder.node_mut(node).metadata = Data::for_directive(D::Code, true);
                    },
                    K::DirCode
                        if id == tree.root()
                            && matches!(tree.node(only(tree.list(values))?), V::Block { .. }) =>
                    {
                        work.push(Work::Expression(
                            only(tree.list(values))?,
                            Some((node, Role::DirectiveExpression)),
                        ));
                    },
                    K::DirCode => {
                        let child = self.quoted_item(tree, only(tree.list(values))?)?;
                        self.builder
                            .add_child(node, Role::DirectiveExpression, child);
                    },
                    K::DirAssert
                        if let Some(body) = only(tree.list(values))
                            && matches!(tree.node(body), V::Block { .. }) =>
                    {
                        self.attach_body(tree, body, node, Role::DirectiveBlock, false)?;
                    },
                    K::DirAssert if values.is_empty() => {
                        let open = self
                            .tokens
                            .ids_in(TextRange {
                                start: self.tokens.span(token).end,
                                end: tree.span(id).end,
                            })
                            .next()?;
                        let range = TextRange {
                            start: self.tokens.span(open).start,
                            end: tree.span(id).end,
                        };
                        let error = self.builder.push_spelled(
                            Kind::Extension {
                                tag: "expr::Error".into(),
                            },
                            range,
                        );
                        self.builder
                            .node_mut(error)
                            .flags
                            .insert(CodeNodeFlags::IS_PARENTHESIZED);
                        self.expressions.push(error);
                        self.builder
                            .add_child(node, Role::DirectiveAssertArgument(0), error);
                    },
                    K::DirAssert => {
                        let arguments = tree.list(values);
                        if let Some(value) = only(arguments)
                            && let Some(open) = self
                                .tokens
                                .ids_in(TextRange {
                                    start: self.tokens.span(token).end,
                                    end: tree.span(value).start,
                                })
                                .next()
                        {
                            // A lone parenthesized argument keeps the outer
                            // parentheses, not an extra expression occurrence.
                            if self.tokens.kind(open) != K::LParen {
                                return None;
                            }
                            let range = TextRange {
                                start: self.tokens.span(open).start,
                                end: tree.span(id).end,
                            };
                            work.push(Work::Grouped(
                                value,
                                range,
                                node,
                                Role::DirectiveAssertArgument(0),
                            ));
                        } else {
                            for (i, value) in tree.list(values).enumerate().rev() {
                                work.push(Work::Expression(
                                    value,
                                    Some((node, Role::DirectiveAssertArgument(i as u32))),
                                ));
                            }
                        }
                    },
                    K::DirRun | K::DirRunAndInsert => {
                        let value = self.run_operand(tree, values, node)?;
                        if let V::Procedure {
                            form: ProcForm::DirectiveBody,
                            signature,
                            ..
                        } = tree.node(value)
                        {
                            self.attach_body(
                                tree,
                                signature.body?,
                                node,
                                Role::DirectiveProcedure,
                                false,
                            )?;
                        } else {
                            work.push(Work::Expression(
                                value,
                                Some((node, Role::DirectiveProcedure)),
                            ));
                        }
                    },
                    K::DirExists
                    | K::DirBytes
                    | K::DirChar
                    | K::DirProcedureOfCall
                    | K::DirPokeName
                    | K::DirDiscard
                    | K::DirBakeArguments
                    | K::DirBakeConstants
                    | K::DirDynamicSpecialize
                    | K::DirIsConstant
                    | K::DirPlaceholder
                    | K::DirAlign
                    | K::DirPlace => {
                        for (i, value) in tree.list(values).enumerate().rev() {
                            let role = match (self.tokens.kind(token), i) {
                                (K::DirExists, 0) => Role::DirectiveExistsQueryExpression,
                                (K::DirExists, 1) => Role::DirectiveExistsSyncExpression,
                                (K::DirPokeName, 0) => Role::DirectivePokeModule,
                                (K::DirPokeName, 1) => Role::DirectivePokeValue,
                                (K::DirExists | K::DirPokeName, _) => return None,
                                _ => Role::DirectiveExpression,
                            };
                            work.push(Work::Expression(value, Some((node, role))));
                        }
                    },
                    kind if values.is_empty() && kind != K::DirUnknown => {},
                    _ => return None,
                },
                V::Conditional { keyword, branches } => {
                    if keyword == K::DirIfx
                        && let Data::If { flags, .. } = &mut self.builder.node_mut(node).metadata
                    {
                        flags.insert(crate::CodeIfFlags::IS_STATIC);
                    }
                    if let Some(no) = branches.no {
                        work.push(Work::Expression(
                            no,
                            Some((node, Role::DirectiveConditionalElse)),
                        ));
                    }
                    let role = Role::DirectiveConditionalBody;
                    if let Some(yes) = branches.yes {
                        work.push(Work::Expression(yes, Some((node, role))));
                    } else {
                        let end = tree.span(branches.condition).end;
                        work.push(Work::Skipped(TextRange { start: end, end }, node, role));
                    }
                    work.push(Work::Expression(
                        branches.condition,
                        Some((node, Role::DirectiveConditionalCondition)),
                    ));
                },
                V::Call {
                    callee, arguments, ..
                } if location => {
                    // `#location(expr)` is a directive with a parenthesized
                    // operand, not a call to a zero-argument directive.
                    let open = self
                        .tokens
                        .ids_in(TextRange {
                            start: tree.span(callee).end,
                            end: tree.span(id).end,
                        })
                        .next()?;
                    let span = TextRange {
                        start: self.tokens.span(open).start,
                        end: tree.span(id).end,
                    };
                    let role = Role::DirectiveExpression;
                    work.push(if arguments.is_empty() {
                        Work::Skipped(span, node, role)
                    } else {
                        Work::Grouped(only(tree.list(arguments))?, span, node, role)
                    });
                },
                V::Call {
                    callee, arguments, ..
                } => {
                    if let Some((kind, tag)) = query {
                        let arg = only(tree.list(arguments))?;
                        let arg = self
                            .named_argument(tree, arg)
                            .map_or(arg, |(_, value)| value);
                        self.builder.node_mut(node).metadata = Data::Query { kind: tag };
                        if kind == Kind::ExpressionQuery {
                            work.push(Work::Expression(
                                arg,
                                Some((node, Role::ExpressionQueryOperand)),
                            ));
                        } else if matches!(
                            tree.node(arg),
                            V::ArrayType { .. }
                                | V::Aggregate { .. }
                                | V::Unary { op: K::Star, .. }
                                | V::Procedure {
                                    form: ProcForm::Signature,
                                    ..
                                }
                        ) {
                            let ty = self.project_type(tree, arg, Some(tree.span(arg)))?;
                            self.builder.add_child(node, Role::TypeQueryOperand, ty);
                        } else {
                            // IR lowers builtin operands as expressions, including a
                            // value like size_of(f()). Keep that occurrence editable;
                            // the query's type wrapper is not a second evaluated value.
                            let ty = self
                                .builder
                                .push_spelled(Kind::TypeInstantiation, tree.span(arg));
                            self.record(ty, arg);
                            self.builder.add_child(node, Role::TypeQueryOperand, ty);
                            work.push(Work::Expression(
                                arg,
                                Some((ty, Role::TypeValuedExpression)),
                            ));
                        }
                    } else {
                        self.call_operands(tree, callee, arguments, node, &mut work)?;
                    }
                },
                V::Unary { op, value } => {
                    if op == K::DotDot {
                        self.builder
                            .node_mut(node)
                            .flags
                            .insert(CodeNodeFlags::EXPRESSION_IS_SPREAD);
                    }
                    self.builder.node_mut(node).operator_type = Some(prefix(op)?);
                    work.push(Work::Expression(
                        value,
                        Some((node, Role::UnarySubexpression)),
                    ));
                },
                V::Binary { op, left, right } => {
                    self.builder.node_mut(node).operator_type = Some(infix(op)?);
                    work.push(Work::Expression(right, Some((node, Role::BinaryRight))));
                    work.push(Work::Expression(left, Some((node, Role::BinaryLeft))));
                },
                V::Index { base, indices } => {
                    let index = only(tree.list(indices))?;
                    self.builder.node_mut(node).operator_type =
                        Some(jai_parse::COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT);
                    work.push(Work::Expression(index, Some((node, Role::BinaryRight))));
                    work.push(Work::Expression(base, Some((node, Role::BinaryLeft))));
                },
                V::Member {
                    base: Some(base),
                    name,
                } if self.tokens.kind(name) == K::Star => {
                    self.builder.node_mut(node).operator_type =
                        Some(jai_parse::compiler_postfix_dereference_operator_type());
                    work.push(Work::Expression(
                        base,
                        Some((node, Role::UnarySubexpression)),
                    ));
                },
                V::OperatorMember { base, name }
                | V::DynamicMember {
                    base: Some(base),
                    selector: name,
                } => {
                    self.builder.node_mut(node).operator_type = Some(u32::from(b'.'));
                    work.push(Work::Expression(name, Some((node, Role::BinaryRight))));
                    work.push(Work::Expression(base, Some((node, Role::BinaryLeft))));
                },
                V::DynamicMember {
                    base: None,
                    selector,
                } => {
                    self.builder.node_mut(node).operator_type = Some(u32::from(b'.'));
                    work.push(Work::Expression(selector, Some((node, Role::BinaryLeft))));
                },
                V::Member { base, name } => {
                    self.builder.node_mut(node).operator_type = Some(u32::from(b'.'));
                    if let Some(base) = base {
                        work.push(Work::Selector(name, node));
                        work.push(Work::Expression(base, Some((node, Role::BinaryLeft))));
                    } else {
                        // The public leading-dot form has a single (left) operand.
                        let name = self.member_selector(name, false)?;
                        self.builder.add_child(node, Role::BinaryLeft, name);
                        self.expressions.push(name);
                    }
                },
                V::Cast { mode, ty, value } => {
                    self.builder.node_mut(node).metadata = Data::Cast {
                        mode,
                        automatic: ty.is_none(),
                    };
                    if let Some(ty) = ty {
                        let ty = self.type_instantiation(tree, ty)?;
                        self.builder.add_child(node, Role::CastTargetType, ty);
                    }
                    work.push(Work::Expression(value, Some((node, Role::CastExpression))));
                },
                _ => {},
            }
        }
        first
    }
}
