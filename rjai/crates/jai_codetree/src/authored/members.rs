//! Source and TYPECHECKED declarations, including aggregate member blocks.

use super::*;

fn aggregate_form(
    keyword: K,
    binder: Option<crate::CodeAggregateBinder>,
) -> Option<(Kind, Data, Role)> {
    match keyword {
        K::Struct | K::Union | K::Interface => Some((
            Kind::Struct,
            Data::Struct {
                binder,
                flags: if keyword == K::Union {
                    crate::CodeStructFlags::UNION
                } else {
                    crate::CodeStructFlags::empty()
                },
                interface: keyword == K::Interface,
            },
            Role::StructDeclarationBlock,
        )),
        K::Enum | K::EnumFlags => Some((
            Kind::Enum,
            Data::Enum {
                binder,
                flags: if keyword == K::EnumFlags {
                    crate::CodeEnumFlags::FLAGS
                } else {
                    crate::CodeEnumFlags::empty()
                },
            },
            Role::EnumMemberBlock,
        )),
        _ => None,
    }
}

impl Projection<'_> {
    pub(super) fn declaration_block_items(
        &mut self,
        tree: &SyntaxTree,
        root: CodeNodeId,
        items: impl DoubleEndedIterator<Item = NodeId>,
    ) -> Option<()> {
        self.builder.node_mut(root).metadata = Data::Block {
            block_type: crate::code_node_data_flags::BLOCK_TYPE_DATA_DECLARATIONS,
        };
        let (mut members, mut statements) = (0, 0);
        for item in block_items(tree, self.tokens, items) {
            let (node, class, terminator) = self.source_item(tree, item)?;
            let role = if class == CodeClassification::Statement {
                statements += 1;
                Role::BlockStatement(statements - 1)
            } else {
                members += 1;
                Role::BlockMember(members - 1)
            };
            self.builder.add_child(root, role, node);
            if let Some(terminator) = terminator {
                self.empty_statement(root, Role::BlockStatement(statements), terminator);
                statements += 1;
            }
        }
        Some(())
    }

    /// Keep a computed path editable as an expression. Only a string
    /// literal mirrors its spelling into the public name field; neither
    /// field identifies a resolved file.
    pub(super) fn module_statement(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        token: TokenId,
        values: jai_parse::Nodes,
    ) -> Option<CodeNodeId> {
        let kind = self.tokens.kind(token).directive_kind();
        let mut metadata = Data::for_directive(kind, false);
        let mut values = tree.list(values).peekable();
        // A quoted directive may stop after its comma modifiers. A bare
        // name is an operand unless a significant comma precedes it.
        while let Some(&next) = values.peek()
            && let V::Name { token, .. } = tree.node(next)
            && self.tokens.kinds().get(token.index().checked_sub(1)?) == Some(&K::Comma)
        {
            metadata.apply_module_modifier(&self.plain_identifier(tree, next)?)?;
            values.next();
        }
        let (path, groups) =
            tree.module_operand(values.next(), jai_parse::ModulePathMode::Expression);
        if values.next().is_some() || groups.len() > 2 {
            return None;
        }
        let mut range = tree.span(id);
        if let Some(semi) = self.terminator(range.end, tree.span(tree.root()).end) {
            range.end = semi.end;
        }
        let node = self.builder.push(Kind::Directive(kind), range, None);
        self.record(node, id);
        if let Some(path) = path {
            let path = self.expression(tree, path)?;
            if let Some(crate::CodeLiteralValue::String(name)) =
                &self.builder.nodes[path.0 as usize].literal
            {
                *metadata.directive_path_name_mut()? = name.clone();
            }
            self.builder
                .add_child(node, Role::DirectivePathExpression(0), path);
        }
        self.builder.node_mut(node).metadata = metadata;
        for (role, group) in [
            Role::DirectiveModuleParameters,
            Role::DirectiveProgramParameters,
        ]
        .into_iter()
        .zip(groups)
        {
            let call = self.builder.push(Kind::ProcedureCall, group.range, None);
            self.record(call, group.call);
            self.builder.add_child(node, role, call);
            for (index, argument) in tree.list(group.arguments).enumerate() {
                let index = index as u32;
                let value = if let Some((label, value)) = self.named_argument(tree, argument) {
                    let name = self.builder.push_spelled(Kind::Ident, tree.span(label));
                    self.record(name, label);
                    self.builder
                        .add_child(call, Role::CallArgumentName(index), name);
                    value
                } else {
                    argument
                };
                let child = self.expression(tree, value)?;
                self.builder
                    .add_child(call, Role::CallArgumentExpression(index), child);
            }
        }
        Some(node)
    }

    /// A braced definition or quote owns the closing brace. A following
    /// semicolon is a separate public empty statement, not part of the node.
    pub(super) fn detached_terminator(
        &self,
        tree: &SyntaxTree,
        id: NodeId,
    ) -> Option<(u32, TextRange)> {
        let value = match tree.node(id) {
            V::Declaration { declaration, .. } if declaration.values.is_empty() => declaration.ty?,
            V::Declaration { declaration, .. } => {
                let value = only(tree.list(declaration.values))?;
                if !matches!(tree.node(value), V::Aggregate { .. })
                    && procedure_value(self.tokens, tree, value).is_none()
                    && !self.braced_directive(tree, value)
                {
                    return None;
                }
                value
            },
            V::Control {
                keyword: K::Return | K::BacktickReturn,
                arguments,
                ..
            } => {
                let value = only(tree.list(arguments))?;
                self.braced_directive(tree, value).then_some(value)?
            },
            _ => return None,
        };
        let end = tree.span(value).end;
        let close = self.tokens.token_at_byte(end.checked_sub(1)?)?;
        if self.tokens.kind(close) != K::RBrace {
            return None;
        }
        let semicolon = only(self.tokens.ids_in(TextRange {
            start: end,
            end: tree.span(id).end,
        }))?;
        if self.tokens.kind(semicolon) != K::Semi {
            return None;
        }
        Some((end, self.tokens.span(semicolon)))
    }

    fn braced_directive(&self, tree: &SyntaxTree, id: NodeId) -> bool {
        let V::Directive { token, values } = tree.node(id) else {
            return false;
        };
        matches!(
            self.tokens.kind(token),
            K::DirCode | K::DirRun | K::DirRunAndInsert
        ) && tree
            .list(values)
            .next_back()
            .is_some_and(|value| matches!(tree.node(value), V::Block { .. } | V::Procedure { .. }))
    }

    pub(super) fn detach_terminator(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        node: CodeNodeId,
    ) -> Option<TextRange> {
        let (end, terminator) = self.detached_terminator(tree, id)?;
        self.builder
            .node_mut(node)
            .source
            .parser_location_mut()
            .range
            .end = end;
        Some(terminator)
    }

    pub(super) fn empty_statement(&mut self, parent: CodeNodeId, role: Role, range: TextRange) {
        let node = self.builder.push_spelled(
            Kind::Extension {
                tag: "syntax::EmptyStatement".into(),
            },
            range,
        );
        self.builder.add_child(parent, role, node);
    }

    /// The public member of a named aggregate or procedure is the definition
    /// itself. Other bindings retain their declaration and initializer edges.
    pub(super) fn source_item(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
    ) -> Option<(CodeNodeId, CodeClassification, Option<TextRange>)> {
        let mut pending = Vec::new();
        let root = self.member(tree, id, &mut pending, false)?;
        self.members(tree, pending, false)?;
        let class = match self.builder.nodes[root.0 as usize].kind {
            Kind::Using | Kind::Directive(_) | Kind::If | Kind::Note => {
                CodeClassification::Statement
            },
            Kind::Declaration | Kind::CompoundDeclaration => CodeClassification::Declaration,
            Kind::ProcedureHeader | Kind::Struct | Kind::Enum => CodeClassification::Expression,
            _ => return None,
        };
        Some((root, class, self.detach_terminator(tree, id, root)))
    }

    pub(super) fn members(
        &mut self,
        tree: &SyntaxTree,
        mut pending: Vec<(CodeNodeId, NodeId)>,
        capture: bool,
    ) -> Option<()> {
        while let Some((block, item)) = pending.pop() {
            let index = self.builder.nodes[block.0 as usize].child_edges.len() as u32;
            // The public member is the declaration, not the case label. Leave
            // the label and `,,` in the enclosing block's source gap so a
            // field rename targets its binder, never the discriminant.
            let item = match tree.node(item) {
                V::TaggedField { field, .. } => field,
                _ => item,
            };
            // A default for an existing field (`base.x = 1;`) is an
            // assignment in the aggregate's member order, not a new binder.
            let node = if matches!(tree.node(item), V::Assignment { .. }) {
                self.statement(tree, item, capture)?
            } else {
                self.member(tree, item, &mut pending, capture)?
            };
            self.builder
                .add_child(block, Role::BlockMember(index), node);
            if let Some(terminator) = self.detach_terminator(tree, item, node) {
                self.empty_statement(block, Role::BlockMember(index + 1), terminator);
            }
        }
        Some(())
    }

    /// A promoted field is still a declaration with the written binder. An
    /// overlay additionally owns the target expression and a distinct field.
    pub(super) fn field_binding(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        capture: bool,
    ) -> Option<CodeNodeId> {
        let (target, filters) = match tree.node(id) {
            V::Using { filters, target } => (target, filters),
            _ => (id, jai_parse::Nodes::EMPTY),
        };
        let V::Declaration {
            form,
            mut declaration,
        } = tree.node(target)
        else {
            return None;
        };
        if declaration.targets.is_empty() {
            let field = self.source_binding(tree, target, form, declaration, capture)?;
            self.builder
                .node_mut(field)
                .source
                .parser_location_mut()
                .range = tree.span(id);
            return Some(field);
        }
        if !filters.is_empty()
            && tree
                .list(filters)
                .any(|filter| !matches!(tree.node(filter), V::Directive { .. }))
        {
            return self.statement(tree, id, capture);
        }
        let name = only(tree.list(declaration.targets))?;
        let mut range = tree.span(id);
        let mut overlay = None;
        let mut marked = false;
        // `#overlay(a) #as b` and `#overlay(a) using #as b` have the
        // same two public roles. The parser attaches #as to the using
        // occurrence when one is present, and to the binding otherwise.
        for modifier in tree.list(declaration.modifiers).chain(tree.list(filters)) {
            let V::Directive { token, values } = tree.node(modifier) else {
                return None;
            };
            match self.tokens.kind(token) {
                K::DirAs if !marked => {
                    marked = true;
                    continue;
                },
                K::DirOverlay if overlay.is_none() && !marked => {},
                K::DirAlign if tree.list(values).len() == 1 => continue,
                _ => return None,
            }
            let node = self.builder.push(
                Kind::Directive(jai_parse::DirectiveKind::Overlay),
                range,
                None,
            );
            self.record(node, modifier);
            let expression = self.expression(tree, only(tree.list(values))?)?;
            self.builder
                .add_child(node, Role::DirectiveOverlayTarget, expression);
            overlay = Some(node);
            let first = self
                .tokens
                .ids_in(TextRange {
                    start: tree.span(modifier).end,
                    end: range.end,
                })
                .next()?;
            range.start = self.tokens.span(first).start;
        }
        declaration.modifiers = jai_parse::Nodes::EMPTY;
        let field = self.source_binding(tree, target, form, declaration, capture)?;
        let name = self.written_name(tree, name)?.to_owned();
        let binding = self.builder.node_mut(field);
        let Data::Declaration { flags, .. } = &mut binding.metadata else {
            return None;
        };
        if marked {
            flags.insert(crate::CodeDeclarationFlags::IS_MARKED_AS_AS);
        }
        binding.source.parser_location_mut().range = range;
        binding.text = Some(name);
        if let Some(node) = overlay {
            self.builder
                .add_child(node, Role::DirectiveOverlayDeclarationOrUsing, field);
            Some(node)
        } else {
            Some(field)
        }
    }

    fn member(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        pending: &mut Vec<(CodeNodeId, NodeId)>,
        capture: bool,
    ) -> Option<CodeNodeId> {
        if let V::Using { target, .. } = tree.node(id) {
            return if matches!(tree.node(target), V::Declaration { .. }) {
                self.field_binding(tree, id, capture)
            } else {
                self.statement(tree, id, capture)
            };
        }
        let V::Declaration { form, declaration } = tree.node(id) else {
            if matches!(tree.node(id), V::Directive { .. } | V::Note { .. }) {
                return self.statement_tree(tree, id, capture);
            }
            // In an aggregate, a static conditional is a member, but each
            // arm still presents a block of statements.
            if matches!(tree.node(id), V::Conditional {
                keyword: K::DirIf,
                ..
            }) {
                return self.statement_tree(tree, id, capture);
            }
            // An enum member without an explicit initializer is a name.
            let V::ExprStatement { values } = tree.node(id) else {
                return None;
            };
            let value = only(tree.list(values))?;
            if matches!(tree.node(value), V::Aggregate { .. }) {
                return self.aggregate(tree, value, value, None, pending, capture);
            }
            self.plain_name(tree, value)?;
            return self.expression(tree, value);
        };
        if let Some(modifier) = tree.list(declaration.modifiers).next()
            && let V::Directive { token, .. } = tree.node(modifier)
            && matches!(self.tokens.kind(token), K::DirOverlay | K::DirAs)
        {
            return self.field_binding(tree, id, capture);
        }
        let value = only(tree.list(declaration.values));
        match value.map(|item| tree.node(item)) {
            Some(V::Aggregate { .. }) => {
                if !matches!(form, DeclForm::Constant | DeclForm::TypedConstant) {
                    return None;
                }
                let target = only(tree.list(declaration.targets))?;
                let node = self.aggregate(tree, id, value?, Some(target), pending, capture)?;
                self.builder
                    .node_mut(node)
                    .source
                    .parser_location_mut()
                    .range
                    .start = tree.span(target).start;
                self.notes(tree, node, tree.declaration_notes(declaration))?;
                Some(node)
            },
            _ => self.source_binding(tree, id, form, declaration, capture),
        }
    }

    /// Only a bare named type quote exposes its binding as a separate
    /// declaration. In a block the aggregate itself occupies the member slot.
    pub(super) fn quoted_definition(
        &mut self,
        tree: &SyntaxTree,
        id: NodeId,
        declaration: jai_parse::DeclSyntax,
        range: TextRange,
        bare: bool,
    ) -> Option<CodeNodeId> {
        let value = only(tree.list(declaration.values))?;
        if !matches!(tree.node(value), V::Aggregate { .. }) {
            return self.procedure(tree, id, range, ProcedureView::Definition { capture: true });
        }
        let mut pending = Vec::new();
        let root = if bare {
            if declaration.ty.is_some() {
                // An explicit type already owns the declaration's type edge;
                // the aggregate belongs to the initializer instead.
                return self.source_binding(tree, id, DeclForm::TypedConstant, declaration, true);
            }
            let target = only(tree.list(declaration.targets))?;
            let range = crate::capture::code_item_range(self.builder.source, range);
            let (node, _) =
                self.declaration(tree, id, DeclForm::Constant, declaration, range, true)?;
            let span = tree.span(value);
            let ty = self.builder.push_spelled(Kind::TypeInstantiation, span);
            self.builder.node_mut(ty).semantic_type_syntax_range = Some(span);
            let aggregate = self.aggregate(tree, value, value, Some(target), &mut pending, true)?;
            self.builder
                .add_child(ty, Role::TypeValuedExpression, aggregate);
            self.builder.add_child(node, Role::DeclarationType, ty);
            node
        } else {
            let node = self.member(tree, id, &mut pending, true)?;
            self.builder
                .node_mut(node)
                .source
                .parser_location_mut()
                .range
                .end = range.end;
            node
        };
        self.members(tree, pending, true)?;
        Some(root)
    }

    pub(super) fn aggregate(
        &mut self,
        tree: &SyntaxTree,
        owner: NodeId,
        value: NodeId,
        target: Option<NodeId>,
        pending: &mut Vec<(CodeNodeId, NodeId)>,
        capture: bool,
    ) -> Option<CodeNodeId> {
        let V::Aggregate { keyword, parts } = tree.node(value) else {
            return None;
        };
        // Layout, reflection and linkage directives stay in the aggregate's
        // spelling; only notes and braced #modify have dedicated Code slots.
        let value_notes = || {
            tree.list(parts.modifiers)
                .filter(|&id| matches!(tree.node(id), V::Note { .. }))
        };
        let binder = target.map(|id| {
            if owner == value {
                crate::CodeAggregateBinder::Declaration(tree.span(id))
            } else {
                crate::CodeAggregateBinder::Member {
                    name: tree.span(id),
                    value: tree.span(value),
                    value_notes: value_notes().count() as u32,
                }
            }
        });
        let (kind, metadata, role) = aggregate_form(keyword, binder)?;
        let name = if let Some(target) = target {
            Some(self.plain_identifier(tree, target)?.into_owned())
        } else {
            None
        };
        let node = self.builder.push(kind, tree.span(owner), name);
        self.record(node, owner);
        self.builder.node_mut(node).metadata = metadata;
        if owner == value {
            self.notes(tree, node, value_notes())?;
        }
        if !parts.params.is_empty() {
            if role != Role::StructDeclarationBlock {
                return None;
            }
            // Parser-owned delimiters, not the range of the first/last binder:
            // the public argument block includes the parentheses and trivia.
            let open = self.tokens.ids_in(tree.span(value)).nth(1)?;
            if self.tokens.kind(open) != K::LParen {
                return None;
            }
            let close = self.tokens.closing(open)?;
            let span = TextRange {
                start: self.tokens.span(open).start,
                end: self.tokens.span(close).end,
            };
            let block = self.builder.push(Kind::Block, span, None);
            self.builder.node_mut(block).metadata = Data::Block {
                block_type: crate::code_node_data_flags::BLOCK_TYPE_STRUCT_ARGUMENTS,
            };
            if grouped_parameters(tree, parts.params) {
                self.builder.node_mut(block).presentation = crate::CodePresentation::Synthesized;
            }
            self.formals(tree, block, parts.params, FormalPosition::Aggregate, None)?;
            self.builder
                .add_child(node, Role::StructArgumentsBlock, block);
        }
        self.modify_directives(tree, node, parts.modifiers, capture)?;
        if let Some(tag) = parts.tag {
            if keyword == K::Union {
                // The tag is written before the union's block and owns its
                // type and optional default like any other single binding.
                let V::Declaration { declaration, .. } = tree.node(tag) else {
                    return None;
                };
                let form = if declaration.values.is_empty() {
                    DeclForm::Typed
                } else {
                    DeclForm::TypedInitialized
                };
                let binding = self.source_binding(tree, tag, form, declaration, capture)?;
                self.builder.add_child(node, Role::StructMember(0), binding);
            } else {
                let backing = self.type_instantiation(tree, tag)?;
                self.builder.add_child(node, Role::EnumBackingType, backing);
            }
        }
        let V::Block { items } = tree.node(parts.body) else {
            return None;
        };
        let block = self.builder.push(Kind::Block, tree.span(parts.body), None);
        self.builder.node_mut(block).metadata = Data::Block {
            block_type: crate::code_node_data_flags::BLOCK_TYPE_DATA_DECLARATIONS,
        };
        self.record(block, parts.body);
        self.builder.add_child(node, role, block);
        pending.extend(
            block_items(tree, self.tokens, tree.list(items))
                .rev()
                .map(|child| (block, child)),
        );
        Some(node)
    }
}
