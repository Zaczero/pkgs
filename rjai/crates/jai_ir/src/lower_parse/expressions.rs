//! Expression and type views share the same work stack, but issue distinct IDs.

use jai_parse::{ArrayForm, BraceForm, ProcForm};

use super::build::Deps;
use super::*;

impl Lowerer<'_> {
    pub(super) fn expression_deps(&self, id: NodeId, need: Need, deps: &mut Deps) {
        let view = self.tree.node(id);
        if need == Need::Type {
            match view {
                V::Group { inner }
                | V::Unary {
                    op: K::Star,
                    value: inner,
                } => deps.push(Job(inner, Need::Type)),
                V::PolyRestriction { constraint, .. } => deps.push(Job(constraint, Need::Type)),
                V::Member { base: Some(_), .. } => {
                    // Visit only the final base, not every proper prefix of a
                    // qualified type. Otherwise collecting paths is quadratic.
                    let base = self.type_member_chain(id).last().expect("type path base");
                    if !matches!(self.tree.node(base), V::Name { .. }) {
                        deps.push(Job(base, Need::Type));
                    }
                },
                V::ArrayType {
                    extent, element, ..
                } => {
                    deps.extend(extent.map(|id| Job(id, Need::Expr)));
                    deps.extend(element.map(|id| Job(id, Need::Type)));
                },
                V::Procedure { .. } => deps.push(Job(id, Need::Proc)),
                V::Aggregate { .. } => deps.push(Job(id, Need::Aggregate)),
                V::Directive { values, token }
                    if self.source.input.tokens.kind(token) == K::DirType =>
                {
                    deps.extend(
                        self.tree
                            .list(values)
                            .next_back()
                            .map(|id| Job(id, Need::Type)),
                    );
                },
                V::Call {
                    callee, arguments, ..
                } => {
                    let reflected = self
                        .name(callee)
                        .is_some_and(|name| name.symbol == SymId::TYPE_OF);
                    if !reflected {
                        deps.push(Job(callee, Need::Type));
                    }
                    self.arg_deps(deps, arguments);
                },
                V::Brace {
                    form: BraceForm::Array,
                    ..
                }
                | V::Literal { .. }
                | V::Binary { .. }
                | V::Directive { .. } => deps.push(Job(id, Need::Expr)),
                _ => {},
            }
            return;
        }
        match view {
            V::Group { inner }
            | V::ContextArgument { value: inner }
            | V::Unary { value: inner, .. } => deps.push(Job(inner, Need::Expr)),
            V::Binary { left, right, .. } => {
                deps.extend([Job(left, Need::Expr), Job(right, Need::Expr)])
            },
            V::Member { base, .. } => deps.extend(base.map(|id| Job(id, Need::Expr))),
            V::OperatorMember { base, .. } => deps.push(Job(base, Need::Expr)),
            V::Cast { ty, value, .. } => {
                deps.extend(ty.map(|id| Job(id, Need::Type)));
                deps.push(Job(value, Need::Expr));
            },
            V::Index { base, indices } => {
                deps.push(Job(base, Need::Expr));
                self.add_list(deps, indices, Need::Expr);
            },
            V::Call {
                callee, arguments, ..
            } => {
                deps.push(Job(callee, Need::Expr));
                self.arg_deps(deps, arguments);
            },
            V::Brace { ty, values, .. } => {
                deps.extend(ty.map(|id| Job(id, Need::Type)));
                self.arg_deps(deps, values);
            },
            V::BareBrace { body, entries, .. } => {
                deps.push(Job(body, Need::Stmt));
                self.arg_deps(deps, entries);
            },
            V::Conditional { branches, .. } => {
                deps.push(Job(branches.condition, Need::Expr));
                deps.extend(
                    branches
                        .yes
                        .into_iter()
                        .chain(branches.no)
                        .map(|id| Job(id, Need::Expr)),
                );
            },
            V::Procedure {
                form: ProcForm::Signature,
                ..
            }
            | V::Aggregate { .. }
            | V::ArrayType { .. } => deps.push(Job(id, Need::Type)),
            V::Procedure { .. } => deps.push(Job(id, Need::Proc)),
            V::Directive { token, .. } => match self.source.input.tokens.kind(token) {
                // Checking a quote creates a Code value, not checked payload IR.
                K::DirCode => {},
                K::DirType => deps.push(Job(id, Need::Type)),
                _ => deps.push(Job(id, Need::Directive)),
            },
            V::Assignment {
                targets, values, ..
            } => {
                deps.extend(
                    self.tree
                        .list(targets)
                        .map(|id| Job(self.target_place(id), Need::Expr)),
                );
                self.add_list(deps, values, Need::Expr);
            },
            V::Block { .. } | V::Control { .. } => deps.push(Job(id, Need::Stmt)),
            _ => {},
        }
    }

    fn arg_deps(&self, deps: &mut Deps, nodes: Nodes) {
        deps.extend(
            self.tree
                .list(nodes)
                .map(|node| Job(self.argument(node).0, Need::Expr)),
        );
    }

    fn argument(&self, id: NodeId) -> (NodeId, Option<SymId>, bool, bool) {
        self.source.argument(self.tree, id)
    }
}

impl Source {
    pub(super) fn argument(
        &self,
        tree: &SyntaxTree,
        mut id: NodeId,
    ) -> (NodeId, Option<SymId>, bool, bool) {
        let (mut name, mut spread, mut context) = (None, false, false);
        loop {
            match tree.node(id) {
                V::ContextArgument { value } if !context => {
                    context = true;
                    id = value;
                },
                V::Binary {
                    op: K::Eq,
                    left,
                    right,
                } if name.is_none() => {
                    let Some(label) = self.node_name(tree, left) else {
                        break;
                    };
                    name = Some(label.symbol);
                    id = right;
                },
                V::Assignment {
                    op: K::Eq,
                    targets,
                    values,
                } if name.is_none()
                    && tree.list(targets).len() == 1
                    && tree.list(values).len() == 1 =>
                {
                    let target = tree.list(targets).next().unwrap();
                    let Some(label) =
                        self.node_name(tree, super::declarations::target_place(tree, target))
                    else {
                        break;
                    };
                    name = Some(label.symbol);
                    id = tree.list(values).next().unwrap();
                },
                V::Unary {
                    op: K::DotDot,
                    value,
                } if !spread => {
                    spread = true;
                    id = value;
                },
                _ => break,
            }
        }
        (id, name, spread, context)
    }
}

impl Lowerer<'_> {
    fn arguments(&mut self, values: Nodes) -> List<CallArg> {
        let mut after = false;
        let args: SmallVec<[_; 4]> = self
            .tree
            .list(values)
            .map(|id| {
                let (value, name, spread, context) = self.argument(id);
                after |= context;
                CallArg {
                    name,
                    spread,
                    after_context_separator: after,
                    value: self.expr(value),
                }
            })
            .collect();
        self.list(&args)
    }

    pub(super) fn expression_view(&mut self, id: NodeId) -> ExprView {
        match self.tree.node(id) {
            view @ (V::Name { .. } | V::OperatorName { .. }) => {
                self.source
                    .view_name(view)
                    .map_or(ExprView::Invalid, |name| ExprView::Ident {
                        symbol: name.symbol,
                        backticks: name.backticks,
                    })
            },
            V::Uninitialized { .. } => ExprView::Uninitialized,
            V::Literal { token } => literal_kind(self.source.input.tokens.kind(token)).map_or(
                ExprView::Invalid,
                |kind| ExprView::Literal {
                    kind,
                    token: local_token(token),
                },
            ),
            V::StringSequence { segments } => {
                let tokens: Box<[_]> = self
                    .tree
                    .list(segments)
                    .filter_map(|id| match self.tree.node(id) {
                        V::Literal { token } => Some(local_token(token)),
                        _ => None,
                    })
                    .collect();
                let Some(&first) = tokens.first() else {
                    return ExprView::Invalid;
                };
                self.data.string_sequences.insert(first, tokens);
                ExprView::Literal {
                    kind: LiteralKind::String,
                    token: first,
                }
            },
            V::Group { inner } | V::ContextArgument { value: inner } => {
                self.data.exprs[self.expr(inner)].view(&self.data.extra)
            },
            V::Unary { op, value } => {
                let operator = if op == K::Dot {
                    Some(Operator::Dereference)
                } else {
                    op.spelling().and_then(Operator::from_spelling)
                };
                operator.map_or(ExprView::Invalid, |op| ExprView::Unary {
                    op,
                    value: self.expr(value),
                })
            },
            V::Binary { op, left, right } => op
                .spelling()
                .and_then(Operator::from_spelling)
                .map_or(ExprView::Invalid, |op| ExprView::Binary {
                    op,
                    lhs: self.expr(left),
                    rhs: self.expr(right),
                }),
            V::Assignment {
                op,
                targets,
                values,
            } => {
                let Some(op) = op.spelling().and_then(Operator::from_spelling) else {
                    return ExprView::Invalid;
                };
                let left: SmallVec<[_; 4]> = self
                    .tree
                    .list(targets)
                    .map(|id| self.expr(self.target_place(id)))
                    .collect();
                let right: SmallVec<[_; 4]> =
                    self.tree.list(values).map(|id| self.expr(id)).collect();
                let span = self.tree.span(id);
                let lhs = self.single_or_tuple(&left, span);
                let rhs = self.single_or_tuple(&right, span);
                ExprView::Binary { op, lhs, rhs }
            },
            V::Member { base, name } => {
                if self.source.input.tokens.kind(name) == K::Star {
                    return base.map_or(ExprView::Invalid, |value| ExprView::Unary {
                        op: Operator::Dereference,
                        value: self.expr(value),
                    });
                }
                ExprView::Member {
                    base: base.map(|id| self.expr(id)),
                    name: self.source.name(name, 0).symbol,
                }
            },
            V::OperatorMember { base, name } => {
                self.name(name)
                    .map_or(ExprView::Invalid, |name| ExprView::Member {
                        base: Some(self.expr(base)),
                        name: name.symbol,
                    })
            },
            V::Index { base, indices } => ExprView::Index {
                base: self.expr(base),
                indices: self.expressions(indices),
            },
            V::Call {
                inlining,
                callee,
                arguments,
            } => {
                let args = self.arguments(arguments);
                if let Some(builtin) = self.name(callee).and_then(|name| builtin(name.symbol)) {
                    ExprView::Builtin {
                        kind: builtin,
                        args,
                    }
                } else {
                    ExprView::Call {
                        inlining,
                        callee: self.expr(callee),
                        args,
                    }
                }
            },
            V::Cast { mode, ty, value } => ExprView::Cast {
                mode: cast_mode(mode),
                ty: ty.map(|id| self.ty(id)),
                value: self.expr(value),
            },
            V::BareBrace {
                body,
                entries,
                literal,
            } => ExprView::BareBrace {
                body: self.stmt(body),
                fields: self.arguments(entries),
                literal,
            },
            V::Brace { form, ty, values } => ExprView::Aggregate {
                is_array: form == BraceForm::Array,
                ty: ty.map(|id| self.ty(id)),
                fields: self.arguments(values),
            },
            V::Conditional { keyword, branches } => ExprView::If(IfExpr {
                phase: phase_of(keyword),
                condition: self.expr(branches.condition),
                yes: branches.yes.map(|id| self.expr(id)),
                no: branches.no.map(|id| self.expr(id)),
            }),
            V::Procedure {
                form: ProcForm::Signature,
                ..
            }
            | V::Aggregate { .. }
            | V::ArrayType { .. } => ExprView::TypeValue { ty: self.ty(id) },
            V::Procedure { form, .. } => {
                let header = self.proc(id);
                if form == ProcForm::Arrow {
                    ExprView::Lambda {
                        header: Some(header),
                        operands: List::EMPTY,
                    }
                } else {
                    ExprView::Procedure { header }
                }
            },
            V::Directive { token, values } => match self.source.input.tokens.kind(token) {
                K::DirType => ExprView::TypeValue { ty: self.ty(id) },
                K::DirCode => {
                    let Some(payload) = self.quote_payload(values) else {
                        return ExprView::Invalid;
                    };
                    ExprView::Quoted {
                        syntax: self.data.quotes.push(payload),
                    }
                },
                _ => ExprView::Directive {
                    directive: self.directive_at(id, DirectivePosition::Expression),
                },
            },
            V::Block { .. } | V::Control { .. } => ExprView::Block {
                body: self.stmt(id),
            },
            V::DeferredBody { .. } => ExprView::Skipped,
            V::Note { .. } => ExprView::Opaque,
            _ => ExprView::Invalid,
        }
    }

    fn quote_payload(&self, values: Nodes) -> Option<QuoteSyntax> {
        let Some(value) = self.tree.list(values).next() else {
            return Some(QuoteSyntax::Null);
        };
        match self.tree.node(value) {
            V::Block { .. }
            | V::Declaration { .. }
            | V::Using { .. }
            | V::Control { .. }
            | V::Conditional { keyword: K::If, .. }
            | V::ForLoop { .. }
            | V::WhileLoop { .. } => Some(QuoteSyntax::Statement(self.anchor(value))),
            V::Missing | V::Error | V::Omitted => None,
            _ => Some(QuoteSyntax::Expression(self.anchor(value))),
        }
    }

    fn single_or_tuple(&mut self, values: &[LocalExprId], span: TextRange) -> LocalExprId {
        if let [value] = values {
            return *value;
        }
        let values = self.list(values);
        self.push_expr(ExprView::Tuple { values }, span)
    }

    fn type_member_chain(&self, id: NodeId) -> impl Iterator<Item = NodeId> + '_ {
        std::iter::successors(Some(id), |&id| match self.tree.node(id) {
            V::Member { base, .. } => base,
            _ => None,
        })
    }

    fn type_member_view(&mut self, id: NodeId) -> TypeExprView {
        let mut selectors = SmallVec::<[_; 4]>::new();
        let mut base = id;
        for node in self.type_member_chain(id) {
            base = node;
            if let V::Member {
                base: Some(_),
                name,
            } = self.tree.node(node)
            {
                selectors.push((node, self.source.name(name, 0).symbol));
            }
        }
        if let Some(name) = self.name(base) {
            let path: SmallVec<[_; 4]> = std::iter::once(name.symbol)
                .chain(selectors.into_iter().rev().map(|(_, symbol)| symbol))
                .collect();
            return TypeExprView::Named {
                path: self.list(&path),
            };
        }

        // A computed base such as `Family(T).Inner.Type` still has member
        // projections, not a lexical name path. Emit each row once.
        let mut base = self.ty(base);
        let mut selectors = selectors.into_iter().rev();
        let (_, member) = selectors.next_back().expect("at least one type member");
        for (node, member) in selectors {
            base = self.push_type(TypeExprView::Member { base, member }, self.tree.span(node));
        }
        TypeExprView::Member { base, member }
    }

    pub(super) fn type_view(&mut self, id: NodeId) -> TypeExprView {
        let invalid = TypeExprView::Invalid {
            reason: UnsupportedTypeSyntax::UnexpectedToken,
        };
        match self.tree.node(id) {
            V::Name { token, backticks } => TypeExprView::Named {
                path: self.list(&[self.source.name(token, backticks).symbol]),
            },
            V::Group { inner } => self.data.types[self.ty(inner)].view(&self.data.extra),
            V::Unary { op: K::Star, value } => TypeExprView::Pointer {
                pointee: self.ty(value),
            },
            V::Unary {
                op: K::Dollar | K::DollarDollar,
                value,
            } => self.name(value).map_or(invalid, |name| {
                TypeExprView::Poly(PolyType {
                    name: name.symbol,
                    compile_time: self.head(id) == K::DollarDollar,
                    restriction: None,
                })
            }),
            V::PolyRestriction {
                interface,
                binder,
                constraint,
            } => {
                let V::Unary { op, value } = self.tree.node(binder) else {
                    return invalid;
                };
                let Some(name) = self.name(value) else {
                    return invalid;
                };
                let kind = if interface {
                    PolyRestrictionKind::Interface
                } else {
                    PolyRestrictionKind::Subtype
                };
                TypeExprView::Poly(PolyType {
                    name: name.symbol,
                    compile_time: op == K::DollarDollar,
                    restriction: Some((kind, self.ty(constraint))),
                })
            },
            V::Member { base: Some(_), .. } => self.type_member_view(id),
            V::ArrayType {
                form,
                extent,
                element: Some(element),
            } => {
                let element = self.ty(element);
                match form {
                    ArrayForm::Fixed => {
                        let Some(extent) = extent else {
                            return invalid;
                        };
                        let length = self.array_length(extent);
                        TypeExprView::FixedArray { length, element }
                    },
                    ArrayForm::Dynamic => TypeExprView::ResizableArray { element },
                    ArrayForm::Slice | ArrayForm::ManyPointer => {
                        TypeExprView::ArrayView { element }
                    },
                    ArrayForm::Bare => invalid,
                }
            },
            V::Procedure { .. } => TypeExprView::Procedure {
                header: self.proc(id),
            },
            V::Aggregate { .. } => TypeExprView::AnonymousAggregate {
                aggregate: self.aggregate(id),
            },
            V::Directive { token, values }
                if self.source.input.tokens.kind(token) == K::DirType =>
            {
                let mut operands = self.tree.list(values);
                let Some(inner) = operands.next_back() else {
                    return invalid;
                };
                let modifiers: SmallVec<[_; 3]> = operands
                    .filter_map(|node| self.name(node).map(|name| name.symbol))
                    .collect();
                TypeExprView::TypeDirective {
                    modifiers: self.list(&modifiers),
                    inner: self.ty(inner),
                }
            },
            V::Call {
                callee, arguments, ..
            } => {
                if self
                    .name(callee)
                    .is_some_and(|name| name.symbol == SymId::TYPE_OF)
                {
                    return self.tree.list(arguments).next().map_or(invalid, |id| {
                        TypeExprView::Reflected {
                            operand: self.expr(self.argument(id).0),
                        }
                    });
                }
                let args: SmallVec<[_; 4]> = self
                    .tree
                    .list(arguments)
                    .map(|id| {
                        let (value, name, ..) = self.argument(id);
                        TypeArg::Value {
                            name,
                            value: self.expr(value),
                        }
                    })
                    .collect();
                TypeExprView::Application(TypeApplication {
                    base: self.ty(callee),
                    args: self.list(&args),
                    value_expression: None,
                    member_values: List::EMPTY,
                })
            },
            V::Brace {
                form: BraceForm::Array,
                ..
            }
            | V::Literal { .. }
            | V::Binary { .. }
            | V::Directive { .. } => TypeExprView::Value {
                expression: self.expr(id),
            },
            _ => invalid,
        }
    }

    fn array_length(&mut self, id: NodeId) -> LocalLengthId {
        let expression = self.expr(id);
        let length = if let V::Literal { token } = self.tree.node(id) {
            // Keep the original value occurrence for the checker's ordinary
            // lexical rejection path instead of manufacturing an invalid extent.
            if self.source.input.tokens.rejection(token).is_some() {
                return self.data.lengths.push(Length::Expression(expression));
            }
            use jai_parse::literal::IntegerLiteralError as E;
            match jai_parse::literal::decode_integer_literal(
                self.source.text(token),
                self.source.input.tokens.kind(token),
            ) {
                Ok(value) => Length::Literal(value),
                Err(E::NotInteger) => Length::Invalid(InvalidLength::NotInteger),
                Err(E::Invalid) => Length::Invalid(InvalidLength::Invalid),
                Err(E::OutOfRange) => Length::Invalid(InvalidLength::OutOfRange),
            }
        } else if let Some(name) = self.name(id) {
            Length::Symbolic {
                name: name.symbol,
                expression,
            }
        } else {
            Length::Expression(expression)
        };
        self.data.lengths.push(length)
    }
}

pub(super) fn phase_of(kind: K) -> EvalPhase {
    if matches!(kind, K::DirIf | K::DirIfx) {
        EvalPhase::CompileTime
    } else {
        EvalPhase::Runtime
    }
}

pub(super) fn builtin(name: SymId) -> Option<Builtin> {
    Some(match name {
        name if name.as_str() == "is_constant" => Builtin::IsConstant,
        SymId::SIZE_OF => Builtin::SizeOf,
        SymId::ALIGN_OF => Builtin::AlignOf,
        SymId::TYPE_OF => Builtin::TypeOf,
        SymId::CODE_OF => Builtin::CodeOf,
        SymId::TYPE_INFO => Builtin::TypeInfo,
        SymId::INITIALIZER_OF => Builtin::InitializerOf,
        _ => return None,
    })
}
