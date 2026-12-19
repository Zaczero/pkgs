//! Statement forms consume parser-owned body and label edges directly.

use super::build::Deps;
use super::expressions::phase_of;
use super::*;

impl Lowerer<'_> {
    fn embedded_aggregate(&self, id: NodeId, view: V) -> Option<NodeId> {
        let (id, value) = match view {
            V::ExprStatement { values } => {
                let mut values = self.tree.list(values);
                let id = values.next().filter(|_| values.len() == 0)?;
                (id, self.tree.node(id))
            },
            value => (id, value),
        };
        matches!(value, V::Aggregate {
            keyword: K::Struct | K::Union,
            ..
        })
        .then_some(id)
    }

    pub(super) fn statement_deps(&self, id: NodeId, view: V, deps: &mut Deps) {
        if let Some(aggregate) = self.embedded_aggregate(id, view) {
            deps.push(Job(aggregate, Need::Aggregate));
            return;
        }
        match view {
            V::File { .. } | V::Block { .. } => unreachable!("block cursor"),
            V::Declaration { .. } => deps.push(Job(id, Need::Decl)),
            V::Using { .. } => deps.push(Job(id, Need::Using)),
            V::TaggedField { field, .. } => deps.push(Job(
                id,
                if matches!(self.tree.node(field), V::Using { .. }) {
                    Need::Using
                } else {
                    Need::Decl
                },
            )),
            V::ExprStatement { values } => self.add_list(deps, values, Need::Expr),
            V::Directive { .. } => deps.push(Job(id, Need::Directive)),
            V::Control {
                keyword,
                arguments,
                body,
            } => {
                match keyword {
                    K::Break
                    | K::Continue
                    | K::BacktickBreak
                    | K::BacktickContinue
                    | K::Defer
                    | K::BacktickDefer => {},
                    K::PushContext | K::BacktickPushContext => deps.extend(
                        self.push_context(id, arguments)
                            .1
                            .map(|id| Job(id, Need::Expr)),
                    ),
                    _ => self.add_list(deps, arguments, Need::Expr),
                }
                deps.extend(body.map(|id| Job(id, Need::Stmt)));
            },
            V::Conditional { branches, .. } => {
                deps.push(Job(branches.condition, Need::Expr));
                deps.extend(
                    branches
                        .yes
                        .into_iter()
                        .chain(branches.no)
                        .map(|id| Job(id, Need::Stmt)),
                );
            },
            V::ForLoop { parts } => {
                deps.extend([
                    Job(parts.iteration, Need::Expr),
                    Job(parts.body, Need::Stmt),
                ]);
                deps.extend(
                    parts
                        .pointer_when
                        .into_iter()
                        .chain(parts.reverse_when)
                        .map(|id| Job(id, Need::Expr)),
                );
            },
            V::WhileLoop { parts } => deps.extend([
                Job(parts.condition, Need::Expr),
                Job(parts.body, Need::Stmt),
            ]),
            V::Missing
            | V::Error
            | V::Omitted
            | V::Note { .. }
            | V::Asm { .. }
            | V::DeferredBody { .. } => {},
            _ => deps.push(Job(id, Need::Expr)),
        }
    }

    pub(super) fn statement(&mut self, id: NodeId, span: TextRange) -> LocalStmtId {
        let syntax = self.tree.node(id);
        // In the statement view of an unquoted Code argument a lone
        // nested brace is itself a block, not a value to initialize.
        if let V::ExprStatement { values } = syntax {
            let mut values = self.tree.list(values);
            if let Some(value) = values.next()
                && values.len() == 0
                && let V::BareBrace { body, .. } = self.tree.node(value)
            {
                return self.stmt(body);
            }
        }
        let view = self.statement_view(id, syntax);
        let row = self.push_stmt(view, span);
        if let V::WhileLoop { parts } = syntax
            && let Some(label) = parts.label.and_then(|id| self.name(id))
        {
            self.data.while_labels.push((row, label.symbol));
        }
        row
    }

    fn statement_view(&mut self, id: NodeId, view: V) -> StmtView {
        if let Some(aggregate) = self.embedded_aggregate(id, view) {
            return StmtView::EmbeddedAggregate {
                aggregate: self.aggregate(aggregate),
            };
        }
        match view {
            V::File { .. } | V::Block { .. } => unreachable!("block cursor"),
            V::DeferredBody { .. } | V::Missing | V::Error => StmtView::Invalid,
            V::Omitted | V::Note { .. } => StmtView::Empty,
            V::Asm { parts } => {
                let ts = &self.source.input.tokens;
                let Some((open, close)) =
                    parts.body.and_then(|open| Some((open, ts.closing(open)?)))
                else {
                    return StmtView::Invalid;
                };
                let Some(names) = self
                    .tree
                    .list(parts.features)
                    .map(|id| self.name(id).map(|name| name.symbol))
                    .collect::<Option<Vec<_>>>()
                else {
                    return StmtView::Invalid;
                };
                StmtView::Assembly(AsmStmt {
                    body: TextRange {
                        start: ts.span(open).end,
                        end: ts.span(close).start,
                    },
                    features: self.list(&names),
                })
            },
            V::Using { .. } => StmtView::Using {
                using: self.using(id),
            },
            V::TaggedField { field, .. } if matches!(self.tree.node(field), V::Using { .. }) => {
                StmtView::Using {
                    using: self.using(id),
                }
            },
            V::Declaration { .. } | V::TaggedField { .. } => self
                .decl(id)
                .map_or(StmtView::Invalid, |decl| StmtView::Decl { decl }),
            V::ExprStatement { values } if values.is_empty() => StmtView::Empty,
            V::ExprStatement { values } => StmtView::Expr {
                values: self.expressions(values),
            },
            V::Directive { .. } => StmtView::Directive {
                directive: self.directive_at(id, DirectivePosition::Statement),
            },
            V::Control {
                keyword,
                arguments,
                body,
            } => self.control(id, keyword, arguments, body),
            V::Conditional { keyword, branches } => StmtView::If(IfStmt {
                condition: Some(self.expr(branches.condition)),
                phase: phase_of(keyword),
                is_switch: branches.is_switch,
                exhaustive: branches.exhaustive,
                yes: branches.yes.map(|id| self.stmt(id)),
                no: branches.no.map(|id| self.stmt(id)),
            }),
            V::WhileLoop { parts } => StmtView::While {
                condition: Some(self.expr(parts.condition)),
                body: Some(self.stmt(parts.body)),
            },
            V::ForLoop { parts } => {
                let mut flags = ForFlags::empty();
                flags.set(ForFlags::POINTER, parts.pointer);
                flags.set(ForFlags::REVERSE, parts.reverse);
                flags.set(
                    ForFlags::V2,
                    self.tree
                        .list(parts.modifiers)
                        .any(|id| self.head(id) == K::DirV2),
                );
                let mut bindings = self.tree.list(parts.bindings);
                StmtView::For(ForLoop {
                    flags,
                    selector: parts.selector.and_then(|id| self.name(id)),
                    value: bindings.next().and_then(|id| self.name(id)),
                    index: bindings.next().and_then(|id| self.name(id)),
                    pointer_condition: parts.pointer_when.map(|id| self.expr(id)),
                    reverse_condition: parts.reverse_when.map(|id| self.expr(id)),
                    iteration: Some(self.expr(parts.iteration)),
                    body: Some(self.stmt(parts.body)),
                })
            },
            _ => StmtView::Expr {
                values: self.list(&[self.expr(id)]),
            },
        }
    }

    fn control(
        &mut self,
        id: NodeId,
        keyword: K,
        arguments: Nodes,
        body: Option<NodeId>,
    ) -> StmtView {
        let backticks = self
            .source
            .slice(self.tree.span(id))
            .iter()
            .take_while(|&&byte| byte == b'`')
            .count()
            .min(u8::MAX as usize) as u8;
        let body = body.map(|id| self.stmt(id));
        let first = self.tree.list(arguments).next();
        let label = || first.and_then(|id| self.name(id)).map(|name| name.symbol);
        match keyword {
            K::Return | K::BacktickReturn => StmtView::Return {
                values: self.expressions(arguments),
                backticks,
            },
            K::Defer | K::BacktickDefer => StmtView::Defer { body, backticks },
            K::Case => StmtView::Case {
                values: self.expressions(arguments),
                body,
            },
            K::Break | K::BacktickBreak => StmtView::Break {
                label: label(),
                backticks,
            },
            K::Continue | K::BacktickContinue => StmtView::Continue {
                label: label(),
                backticks,
            },
            K::Remove | K::BacktickRemove => StmtView::Remove {
                value: first.map(|id| self.expr(id)),
                backticks,
            },
            K::PushContext | K::BacktickPushContext => {
                let (defer_pop, value) = self.push_context(id, arguments);
                StmtView::PushContext {
                    defer_pop,
                    value: value.map(|id| self.expr(id)),
                    body,
                    backticks,
                }
            },
            _ => match (
                SuppressedCheck::from_directive(keyword.directive_kind()),
                body,
            ) {
                (Some(check), Some(body)) => StmtView::SuppressCheck { check, body },
                _ => StmtView::Invalid,
            },
        }
    }

    fn push_context(&self, id: NodeId, arguments: Nodes) -> (bool, Option<NodeId>) {
        let (mode, value) = self
            .tree
            .push_context_parts(&self.source.input.tokens, id, arguments);
        (
            mode.and_then(|id| self.name(id))
                .is_some_and(|name| name.symbol.as_str() == "defer_pop"),
            value,
        )
    }
}
