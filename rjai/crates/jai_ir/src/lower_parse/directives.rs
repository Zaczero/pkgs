//! Split parser-owned directive operands from comma modifiers and deferred bodies.

use super::build::Deps;
use super::*;

pub(super) fn split_directive(
    source: &Source,
    tree: &SyntaxTree,
    token: TokenId,
    values: Nodes,
) -> (SmallVec<[NodeId; 4]>, SmallVec<[NodeId; 4]>) {
    // A #run always has one payload after its modifiers. A comma in trivia
    // before a name or call cannot turn the payload into another modifier.
    if source.input.tokens.kind(token) == K::DirRun {
        let mut parts = tree.list(values);
        let payload = parts.next_back();
        return (parts.collect(), payload.into_iter().collect());
    }
    let mut operands = tree.list(values).peekable();
    let mut modifiers = SmallVec::new();
    // These are the only directive heads with leading comma modifiers. The
    // first actual operand may also be a name, so its node kind is not enough.
    let tokens = &source.input.tokens;
    if matches!(
        tokens.kind(token),
        K::DirImport
            | K::DirLoad
            | K::DirLibrary
            | K::DirForeignLibrary
            | K::DirForeignSystemLibrary
            | K::DirInsert
            | K::DirRunAndInsert
            | K::DirType
            | K::DirAssert
    ) {
        let mut end = tokens.span(token).end;
        while let Some(&next) = operands.peek() {
            let start = tree.span(next).start;
            if end > start
                || source
                    .slice(TextRange::new(end as usize, start as usize))
                    .iter()
                    .all(|&b| b != b',')
            {
                break;
            }
            if !matches!(tree.node(next), V::Name { .. } | V::Call { .. }) {
                break;
            }
            modifiers.push(operands.next().unwrap());
            end = tree.span(next).end;
        }
    }
    (modifiers, operands.collect())
}

#[derive(Default)]
pub(super) struct RunModifiers {
    pub host: bool,
    pub stallable: bool,
}

/// Classify before extracting a run body or indexing its host imports. A
/// rejected modifier is only diagnosed if this occurrence becomes active.
pub(super) fn run_modifiers(
    source: &Source,
    tree: &SyntaxTree,
    token: TokenId,
    prefix: &[NodeId],
) -> Result<RunModifiers, TextRange> {
    let mut flags = RunModifiers::default();
    let mut last = token;
    for &id in prefix {
        let V::Name {
            token,
            backticks: 0,
        } = tree.node(id)
        else {
            return Err(tree.span(id));
        };
        match source.name(token, 0).symbol.as_str() {
            "host" => flags.host = true,
            "stallable" => flags.stallable = true,
            _ => return Err(tree.span(id)),
        }
        last = token;
    }
    // The parser consumes a dangling comma even without a modifier name.
    let tokens = &source.input.tokens;
    if tokens.kinds().get(last.index() + 1) == Some(&K::Comma) {
        return Err(tokens.span(TokenId::from_u32(last.to_u32() + 1)));
    }
    Ok(flags)
}

pub(super) fn comma_modifier(
    source: &Source,
    tree: &SyntaxTree,
    node: NodeId,
) -> Option<DirectiveModifier> {
    let (name, argument) = match tree.node(node) {
        V::Call {
            callee, arguments, ..
        } => (callee, tree.list(arguments).next()),
        _ => (node, None),
    };
    let name = source.node_name(tree, name)?.symbol;
    let argument = argument
        .and_then(|id| source.node_name(tree, id))
        .map(|name| name.symbol);
    Some(DirectiveModifier {
        name,
        argument,
        span: tree.span(node),
    })
}

impl Lowerer<'_> {
    pub(super) fn directive_deps(&self, id: NodeId, need: Need, deps: &mut Deps) {
        if need == Need::Using {
            let Some((filters, target, tag)) = self.using_parts(id) else {
                return;
            };
            deps.extend(tag.map(|id| Job(id, Need::Expr)));
            for id in self.tree.list(filters) {
                match self.tree.node(id) {
                    V::Call { arguments, .. } => self.add_list(deps, arguments, Need::Expr),
                    V::UsingConstant { value, .. } => deps.push(Job(value, Need::Expr)),
                    _ => {},
                }
            }
            match self.tree.node(target) {
                V::Declaration { .. } => deps.push(Job(target, Need::Decl)),
                _ => deps.push(Job(target, Need::Expr)),
            }
            return;
        }
        let V::Directive { token, values } = self.tree.node(id) else {
            return;
        };
        let kind = self.source.input.tokens.kind(token);
        let (prefix, operands) = split_directive(self.source, self.tree, token, values);
        if matches!(kind, K::DirInsert | K::DirRunAndInsert) {
            for id in prefix {
                if let V::Call {
                    callee, arguments, ..
                } = self.tree.node(id)
                    && self
                        .name(callee)
                        .is_some_and(|n| n.symbol.as_str() == "scope")
                {
                    self.add_list(deps, arguments, Need::Expr);
                }
            }
        }
        if !matches!(kind, K::DirAddContext | K::DirModuleParameters) {
            for id in operands {
                match self.tree.node(id) {
                    V::Block { .. } | V::DeferredBody { .. } => {},
                    V::InsertControl { value, .. } => deps.push(Job(value, Need::Stmt)),
                    _ => deps.push(Job(id, Need::Expr)),
                }
            }
        }
    }

    pub(super) fn directive_view(&mut self, id: NodeId) -> DirectiveUse {
        let V::Directive { token, values } = self.tree.node(id) else {
            unreachable!("directive job")
        };
        let key = self.source.input.tokens.kind(token);
        let kind = key.directive_kind();
        let (prefix, operands) = split_directive(self.source, self.tree, token, values);
        let modifiers: Box<[_]> = prefix
            .iter()
            .copied()
            .filter_map(|id| comma_modifier(self.source, self.tree, id))
            .collect();
        let raw_arguments = operands.iter().map(|&id| self.tree.span(id)).collect();
        let mut args = SmallVec::<[_; 4]>::new();
        let mut body = None;
        let mut options = Vec::new();
        let mut scope = Ok(InsertScope::Operand);
        if matches!(key, K::DirInsert | K::DirRunAndInsert) {
            for &id in &prefix {
                let V::Call {
                    callee, arguments, ..
                } = self.tree.node(id)
                else {
                    if self.name(id).is_some_and(|n| n.symbol.as_str() == "scope") {
                        scope = Err(self.tree.span(id));
                    }
                    continue;
                };
                if self
                    .name(callee)
                    .is_some_and(|n| n.symbol.as_str() == "scope")
                {
                    let mut args = self.tree.list(arguments);
                    scope = match (scope, args.next(), args.next()) {
                        (Ok(InsertScope::Operand), None, None) => Ok(InsertScope::Insertion),
                        (Ok(InsertScope::Operand), Some(arg), None) => {
                            Ok(InsertScope::Target(self.expr(arg)))
                        },
                        _ => Err(self.tree.span(id)),
                    };
                }
            }
        }
        let mut insert = InsertValue::Invalid;
        if !matches!(key, K::DirAddContext | K::DirModuleParameters) {
            for id in operands.iter().copied() {
                match self.tree.node(id) {
                    V::Block { .. } | V::DeferredBody { .. } => body = Some(self.continuation(id)),
                    V::InsertControl { token, value } => {
                        let kind = match self.source.input.tokens.kind(token) {
                            K::Break => DirectiveInsertOptionKind::BreakReplacement,
                            K::Continue => DirectiveInsertOptionKind::ContinueReplacement,
                            K::Remove => DirectiveInsertOptionKind::RemoveReplacement,
                            _ => {
                                scope = Err(self.tree.span(id));
                                continue;
                            },
                        };
                        // All replacements execute as statements. Preserve the same
                        // statement-root carrier for blocks, transfers and bare operands.
                        let body = self.stmt(value);
                        let hook = self.push_expr(ExprView::Block { body }, self.tree.span(value));
                        options.push((kind, hook));
                    },
                    V::Procedure {
                        form: jai_parse::ProcForm::DirectiveBody,
                        ..
                    } if key == K::DirRun => {
                        let callee = self.expr(id);
                        args.push(self.push_expr(
                            ExprView::Call {
                                inlining: Inlining::Automatic,
                                callee,
                                args: List::EMPTY,
                            },
                            self.tree.span(id),
                        ));
                    },
                    V::Procedure { form, .. }
                        if matches!(key, K::DirInsert | K::DirRunAndInsert) =>
                    {
                        let value = self.expr(id);
                        insert = if form == jai_parse::ProcForm::DirectiveBody {
                            InsertValue::Generator
                        } else {
                            InsertValue::Procedure
                        };
                        args.push(value);
                    },
                    _ => {
                        let expr = self.expr(id);
                        args.push(expr);
                        insert = InsertValue::Expression(Some(expr));
                    },
                }
            }
        }
        let payload = match key {
            // Generated fragments and file-level quotes use the input tree
            // directly. Like replayed bodies they can contain local imports.
            K::DirImport | K::DirLoad => {
                super::outline::module_site(self.source, self.tree, id, id, [])
                    .map_or(DirectivePayload::None, |site| {
                        DirectivePayload::Module(Box::new(site))
                    })
            },
            K::DirRun => match run_modifiers(self.source, self.tree, token, &prefix) {
                Ok(flags) => DirectivePayload::Run {
                    host: flags.host,
                    stallable: flags.stallable,
                    body,
                },
                Err(span) => DirectivePayload::InvalidRunModifier(span),
            },
            K::DirInsert | K::DirRunAndInsert => DirectivePayload::Insert {
                value: insert,
                scope,
                options: options.into_boxed_slice(),
            },
            K::DirAddContext => operands
                .first()
                .and_then(|&node| {
                    let node = match self.tree.node(node) {
                        V::Using { target, .. } => target,
                        _ => node,
                    };
                    let V::Declaration { form, declaration } = self.tree.node(node) else {
                        return None;
                    };
                    let name =
                        self.name(self.target_place(self.tree.list(declaration.targets).next()?))?;
                    let (kind, _) = super::outline::binding_kind(self.tree, form, declaration);
                    Some(DirectivePayload::Context {
                        name,
                        kind,
                        declaration: self.anchor(node),
                        initialized: self.tree.list(declaration.values).next().is_some(),
                    })
                })
                .unwrap_or(DirectivePayload::None),
            _ => body.map_or(DirectivePayload::None, DirectivePayload::Body),
        };
        DirectiveUse {
            position: None,
            kind,
            token: local_token(token),
            span: self.tree.span(id),
            arguments: self.list(&args),
            raw_arguments,
            modifiers,
            payload,
        }
    }

    fn using_parts(&self, id: NodeId) -> Option<(Nodes, NodeId, Option<NodeId>)> {
        let (node, tag) = match self.tree.node(id) {
            V::TaggedField { field, tag } => (self.tree.node(field), Some(tag)),
            node => (node, None),
        };
        let V::Using { filters, target } = node else {
            return None;
        };
        Some((filters, target, tag))
    }

    pub(super) fn using_view(&mut self, id: NodeId) -> Using {
        let (filters, target, tag) = self.using_parts(id).expect("using job");
        let mut as_conversion = false;
        let mut selection = Vec::new();
        for id in self.tree.list(filters) {
            if self.head(id) == K::DirAs {
                as_conversion = true;
                continue;
            }
            let span = self.tree.span(id);
            let node = self.tree.node(id);
            let modifier = match node {
                V::Call { callee, .. } => callee,
                V::UsingConstant { modifier, .. } => modifier,
                _ => id,
            };
            let kind = match self.name(modifier).map(|name| name.symbol.as_str()) {
                Some("only") => UsingModifierKind::Only,
                Some("except") => UsingModifierKind::Except,
                Some("map") => UsingModifierKind::Map,
                _ => UsingModifierKind::Invalid,
            };
            let value = match node {
                V::UsingConstant { value, .. } => {
                    UsingFilterValue::Constant(Some(self.expr(value)))
                },
                V::Call { arguments, .. } => match kind {
                    UsingModifierKind::Only | UsingModifierKind::Except => {
                        let names: SmallVec<[_; 8]> = self
                            .tree
                            .list(arguments)
                            .map(|arg| self.expr(arg))
                            .collect();
                        UsingFilterValue::Names(self.list(&names))
                    },
                    UsingModifierKind::Map => UsingFilterValue::Mapper(
                        self.tree.list(arguments).next().map(|arg| self.expr(arg)),
                    ),
                    UsingModifierKind::Invalid => UsingFilterValue::Invalid(span),
                },
                _ => UsingFilterValue::Invalid(span),
            };
            selection.push(UsingFilter { kind, span, value });
        }
        let mut form = UsingForm::Statement;
        let span = self.tree.span(target);
        let operand = match self.tree.node(target) {
            V::Declaration { .. } => {
                form = UsingForm::Field;
                UsingOperand::Declaration(self.decl(target).expect("using declaration"))
            },
            V::Directive { token, .. } if self.source.input.tokens.kind(token) == K::DirImport => {
                form = UsingForm::InlineImport;
                UsingOperand::Import(span)
            },
            _ => UsingOperand::Expr(Some(self.expr(target))),
        };
        let union_case = tag.map(|id| self.expr(id));
        Using {
            form,
            operand,
            as_conversion,
            union_case,
            filters: selection.into_boxed_slice(),
        }
    }
}
