//! Declaration groups and signature/aggregate headers. Bodies remain source
//! continuations: no dependency in this module visits one.

use jai_parse::{DeclForm, DeclSyntax, ProcForm, TargetMode};

use super::build::Deps;
use super::*;

/// Only a single name can own a named procedure or aggregate. A group
/// shares a literal expression (and its identity) across its uses.
pub(super) enum SpecialInitializer {
    Procedure(NodeId, Nodes),
    Aggregate(NodeId, K),
}

impl SpecialInitializer {
    fn job(self) -> Job {
        match self {
            Self::Procedure(id, _) => Job(id, Need::Proc),
            Self::Aggregate(id, _) => Job(id, Need::Aggregate),
        }
    }
}

pub(super) fn special_initializer(
    tree: &SyntaxTree,
    kind: DeclarationKind,
    decl: DeclSyntax,
) -> Option<SpecialInitializer> {
    if kind != DeclarationKind::Constant || tree.list(decl.targets).len() != 1 {
        return None;
    }
    let mut values = tree.list(decl.values);
    if values.len() != 1 {
        return None;
    }
    let id = values.next()?;
    match tree.node(id) {
        V::Procedure {
            form: ProcForm::Procedure | ProcForm::Signature,
            signature,
            ..
        } => Some(SpecialInitializer::Procedure(id, signature.modifiers)),
        V::Aggregate { keyword, .. } => Some(SpecialInitializer::Aggregate(id, keyword)),
        _ => None,
    }
}

pub(super) fn target_place(tree: &SyntaxTree, id: NodeId) -> NodeId {
    match tree.node(id) {
        V::Target { place, .. } => place,
        _ => id,
    }
}

pub(super) fn excess_type(tree: &SyntaxTree, form: DeclForm, decl: DeclSyntax) -> Option<NodeId> {
    let V::TypeList { types } = tree.node(decl.ty?) else {
        return None;
    };
    let slots = tree
        .list(decl.targets)
        .filter(|&id| tree.declaration_target(id, form).2.is_none())
        .count();
    tree.list(types).nth(slots)
}

/// Keep the shared annotation separate: it has one set of effects regardless
/// of the number of targets. Inline types do not consume a trailing list slot.
pub(super) fn binding_targets(
    tree: &SyntaxTree,
    form: DeclForm,
    decl: DeclSyntax,
) -> (
    Option<NodeId>,
    impl Iterator<Item = (NodeId, TargetMode, Option<NodeId>)>,
) {
    let (shared, types) = match decl.ty {
        Some(id) if let V::TypeList { types } = tree.node(id) => (None, types),
        ty => (ty, Nodes::EMPTY),
    };
    let mut types = tree.list(types);
    let targets = tree.list(decl.targets).map(move |id| {
        let (place, mode, annotation) = tree.declaration_target(id, form);
        let local = annotation.or_else(|| {
            types
                .next()
                .filter(|&id| !matches!(tree.node(id), V::Omitted))
        });
        (place, mode, local)
    });
    (shared, targets)
}

/// Project a destination requirement while the original syntax is in hand.
/// A typed peer can supply the type of a mask or runtime choice. Don't
/// inspect a body, a condition or an unselected compile-time branch.
fn arrow_context(tree: &SyntaxTree, id: NodeId) -> Option<ContextualResult> {
    use jai_parse::BraceForm;
    let mut work = SmallVec::<[(NodeId, bool); 4]>::new();
    work.push((id, false));
    let mut context: Option<ContextualResult> = None;
    while let Some((node, in_array)) = work.pop() {
        let requirement = match tree.node(node) {
            V::Group { inner }
            | V::Unary {
                op: K::Tilde,
                value: inner,
            } => {
                work.push((inner, in_array));
                continue;
            },
            V::Binary {
                op: K::Amp | K::Pipe | K::Caret,
                left,
                right,
            } => {
                work.push((right, in_array));
                work.push((left, in_array));
                continue;
            },
            V::Conditional { keyword, branches }
                if expressions::phase_of(keyword) == EvalPhase::Runtime =>
            {
                work.extend(branches.no.map(|arm| (arm, in_array)));
                work.push((branches.yes.unwrap_or(branches.condition), in_array));
                continue;
            },
            V::Block { items } => {
                let V::ExprStatement { values } = tree.node(tree.list(items).next_back()?) else {
                    return None;
                };
                let mut tail = tree.list(values);
                if tail.len() != 1 {
                    return None;
                }
                work.push((tail.next()?, in_array));
                continue;
            },
            V::Cast { ty: None, .. } => ContextualResult::Cast,
            V::Member { base: None, .. } => ContextualResult::EnumMember,
            V::Brace {
                form: BraceForm::Struct,
                ty: None,
                ..
            }
            | V::BareBrace { literal: true, .. } => ContextualResult::Aggregate,
            V::Brace {
                form: BraceForm::Array,
                ty: None,
                values,
            } => {
                if let Some(first) = tree.list(values).next() {
                    // A nonempty array takes its element type from its first value.
                    work.push((first, true));
                    continue;
                }
                ContextualResult::EmptyArray
            },
            _ => return None,
        };
        let result = if in_array {
            ContextualResult::ArrayElement
        } else {
            requirement
        };
        context = Some(context.map_or(result, |prior| prior.with_peer(result)));
    }
    context
}

impl Lowerer<'_> {
    pub(super) fn target_place(&self, id: NodeId) -> NodeId {
        target_place(self.tree, id)
    }

    fn decl_parts(&self, id: NodeId) -> Option<(DeclForm, DeclSyntax, Option<NodeId>)> {
        let (node, tag) = match self.tree.node(id) {
            V::TaggedField { field, tag } => (self.tree.node(field), Some(tag)),
            node => (node, None),
        };
        let V::Declaration { form, declaration } = node else {
            return None;
        };
        Some((form, declaration, tag))
    }

    pub(super) fn declaration_deps(&self, id: NodeId, need: Need, deps: &mut Deps) {
        match need {
            Need::Decl => {
                let Some((form, decl, tag)) = self.decl_parts(id) else {
                    return;
                };
                deps.extend(tag.map(|id| Job(id, Need::Expr)));
                let kind = declaration_kind(form);
                self.type_list_deps(deps, decl.ty);
                for target in self.tree.list(decl.targets) {
                    let (place, mode, annotation) = self.tree.declaration_target(target, form);
                    deps.extend(annotation.map(|ty| Job(ty, Need::Type)));
                    if mode == TargetMode::Assign
                        || !matches!(
                            self.tree.node(place),
                            V::Name { .. } | V::OperatorName { .. }
                        )
                    {
                        deps.push(Job(place, Need::Expr));
                    }
                }
                self.modifier_deps(deps, decl.modifiers);
                if let Some(init) = special_initializer(self.tree, kind, decl) {
                    deps.push(init.job());
                } else {
                    self.add_list(deps, decl.values, Need::Expr);
                }
            },
            Need::Proc => {
                if let V::Procedure { signature, .. } = self.tree.node(id) {
                    for id in self.tree.list(signature.modifiers) {
                        self.add_list(deps, self.proc_arguments(id), Need::Expr);
                    }
                    for param in self
                        .tree
                        .list(signature.params)
                        .chain(self.tree.list(signature.results))
                    {
                        self.parameter_deps(deps, param);
                    }
                }
            },
            Need::Aggregate => {
                if let V::Aggregate { keyword, parts } = self.tree.node(id) {
                    if let Some(tag) = parts.tag {
                        if keyword == K::Union {
                            self.parameter_deps(deps, tag);
                        } else {
                            deps.push(Job(tag, Need::Type));
                        }
                    }
                    for param in self.tree.list(parts.params) {
                        self.parameter_deps(deps, param);
                    }
                    self.modifier_deps(deps, parts.modifiers);
                }
            },
            _ => unreachable!("declaration work"),
        }
    }

    fn type_list_deps(&self, deps: &mut Deps, ty: Option<NodeId>) {
        let Some(ty) = ty else {
            return;
        };
        match self.tree.node(ty) {
            V::TypeList { types } => self.add_list(deps, types, Need::Type),
            _ => deps.push(Job(ty, Need::Type)),
        }
    }

    fn modifier_deps(&self, deps: &mut Deps, modifiers: Nodes) {
        deps.extend(
            self.tree
                .list(modifiers)
                .filter(|&id| matches!(self.tree.node(id), V::Directive { .. }))
                .map(|id| Job(id, Need::Directive)),
        );
    }

    fn lower_modifiers(&mut self, modifiers: Nodes) -> List<LocalDirectiveId> {
        let modifiers: SmallVec<[_; 4]> = self
            .tree
            .list(modifiers)
            .filter(|&id| matches!(self.tree.node(id), V::Directive { .. }))
            .map(|id| self.directive(id))
            .collect();
        self.list(&modifiers)
    }

    pub(super) fn declaration(&mut self, id: NodeId) -> Option<Declaration> {
        let (form, decl, tag) = self.decl_parts(id)?;
        let kind = declaration_kind(form);
        let (shared, targets) = binding_targets(self.tree, form, decl);
        let targets = targets
            .map(|(place, mode, annotation)| {
                if mode == TargetMode::Declare
                    && let Some(name) = self.name(place)
                {
                    let ty = annotation.or(shared).map(|id| self.ty(id));
                    DeclTarget::Bind { name, ty }
                } else {
                    DeclTarget::AssignPlace(self.expr(place))
                }
            })
            .collect();
        let initializer = match special_initializer(self.tree, kind, decl) {
            Some(SpecialInitializer::Procedure(id, _)) => {
                let proc = self.proc(id);
                if !decl.modifiers.is_empty() {
                    self.prepend_modifiers(proc, self.tree.list(decl.modifiers));
                }
                Initializer::Procedure(proc)
            },
            Some(SpecialInitializer::Aggregate(id, _)) => {
                let aggregate = self.aggregate(id);
                if !decl.notes.is_empty() {
                    self.data.aggregates[aggregate].notes = self
                        .tree
                        .declaration_notes(decl)
                        .map(|note| self.tree.span(note))
                        .collect();
                }
                Initializer::Aggregate(aggregate)
            },
            None if excess_type(self.tree, form, decl).is_some() => Initializer::Invalid,
            None if decl.values.is_empty() => Initializer::Absent,
            None => Initializer::Values(self.expressions(decl.values)),
        };
        let notes = self
            .tree
            .list(decl.notes)
            .map(|id| self.tree.span(id))
            .collect();
        let union_case = tag.map(|tag| self.expr(tag));
        Some(Declaration {
            syntax: self.anchor(id),
            kind,
            targets,
            union_case,
            initializer,
            notes,
            modifiers: self.lower_modifiers(decl.modifiers),
        })
    }

    fn parameter_deps(&self, deps: &mut Deps, id: NodeId) {
        if let Some((_, decl, _)) = self.decl_parts(id) {
            let (ty, _) = self.source.parameter_type(self.tree, decl);
            self.type_list_deps(deps, ty);
            if let Some(default) = self.tree.list(decl.values).next() {
                deps.push(Job(default, Need::Expr));
            }
        } else {
            deps.push(Job(id, Need::Type));
        }
    }
}

impl Source {
    pub(super) fn parameter_type(
        &self,
        tree: &SyntaxTree,
        decl: DeclSyntax,
    ) -> (Option<NodeId>, Option<TypeProcedureSpread>) {
        if let Some(ty) = decl.ty
            && let V::Unary {
                op: K::DotDot,
                value,
            } = tree.node(ty)
        {
            return (Some(value), Some(TypeProcedureSpread::BeforeType));
        }
        let spread = tree
            .list(decl.modifiers)
            .any(|id| {
                self.token(tree, id)
                    .is_some_and(|t| self.input.tokens.kind(t) == K::DotDot)
            })
            .then_some(TypeProcedureSpread::Leading);
        (decl.ty, spread)
    }
}

impl Lowerer<'_> {
    fn parameter_binding(&self, mut id: NodeId) -> Option<ParameterBinding> {
        id = self.target_place(id);
        let binder = if let V::Unary {
            op: op @ (K::Dollar | K::DollarDollar),
            value,
        } = self.tree.node(id)
        {
            id = value;
            Some(if op == K::Dollar {
                TypeProcedureBinder::Polymorphic
            } else {
                TypeProcedureBinder::CompileTime
            })
        } else {
            None
        };
        Some(ParameterBinding {
            name: self.name(id)?,
            binder,
        })
    }

    fn parameter(&mut self, id: NodeId, untyped_names: bool) -> Parameter {
        let span = self.tree.span(id);
        let Some((_, decl, _)) = self.decl_parts(id) else {
            if untyped_names && let Some(binding) = self.parameter_binding(id) {
                return Parameter {
                    bindings: Box::new([binding]),
                    using: false,
                    using_only: None,
                    spread: None,
                    ty: None,
                    constraint: None,
                    default: None,
                    inferred: true,
                    span,
                };
            }
            return Parameter {
                bindings: Box::new([]),
                using: false,
                using_only: None,
                spread: None,
                ty: Some(self.ty(id)),
                constraint: None,
                default: None,
                inferred: false,
                span,
            };
        };
        let bindings: Box<[_]> = self
            .tree
            .list(decl.targets)
            .filter_map(|id| self.parameter_binding(id))
            .collect();
        let (ty, spread) = self.source.parameter_type(self.tree, decl);
        let default = self.tree.list(decl.values).next().map(|id| self.expr(id));
        let using = self
            .tree
            .list(decl.modifiers)
            .any(|id| self.head(id) == K::Using);
        if untyped_names
            && bindings.is_empty()
            && default.is_none()
            && spread.is_none()
            && let Some(ty_node) = ty
            && let Some(binding) = self.parameter_binding(ty_node)
        {
            return Parameter {
                bindings: Box::new([binding]),
                using,
                using_only: None,
                spread: None,
                ty: None,
                constraint: None,
                default: None,
                inferred: true,
                span,
            };
        }
        Parameter {
            bindings,
            using,
            using_only: None,
            spread,
            ty: ty.map(|id| self.ty(id)),
            constraint: None,
            default,
            inferred: ty.is_none() && default.is_some(),
            span,
        }
    }

    fn return_slot(&self, id: NodeId) -> ReturnSlot {
        let span = self.tree.span(id);
        let Some((_, decl, _)) = self.decl_parts(id) else {
            return ReturnSlot {
                name: None,
                ty: Some(self.ty(id)),
                default: None,
                inferred: false,
                must: false,
                span,
            };
        };
        let ty = decl.ty.map(|id| self.ty(id));
        let name = self
            .tree
            .list(decl.targets)
            .next()
            .and_then(|id| self.name(id));
        let default = self.tree.list(decl.values).next().map(|id| self.expr(id));
        let must = self
            .tree
            .list(decl.notes)
            .any(|id| self.head(id) == K::DirMust);
        ReturnSlot {
            name,
            ty,
            default,
            inferred: ty.is_none() && default.is_some(),
            must,
            span,
        }
    }

    fn proc_arguments(&self, id: NodeId) -> Nodes {
        match self.tree.node(id) {
            V::Directive { token, values }
                if matches!(
                    self.source.input.tokens.kind(token),
                    K::DirForeign | K::DirElsewhere | K::DirIntrinsic | K::DirDeprecated
                ) =>
            {
                values
            },
            _ => Nodes::EMPTY,
        }
    }

    pub(super) fn prepend_modifiers(
        &mut self,
        proc: LocalProcId,
        nodes: impl Iterator<Item = NodeId>,
    ) {
        let mut modify = self.data.procs[proc].modify;
        // A prefix #entry_point selects this declaration, not the callable.
        let mut prefix = self.proc_modifiers(nodes, &mut modify).into_vec();
        prefix.retain(|modifier| modifier.kind != DirectiveKind::EntryPoint);
        let header = &mut self.data.procs[proc];
        prefix.extend(std::mem::take(&mut header.modifiers));
        header.modifiers = prefix.into_boxed_slice();
        header.modify = modify;
    }

    fn proc_modifiers(
        &mut self,
        nodes: impl Iterator<Item = NodeId>,
        modify: &mut Option<SyntaxAnchor>,
    ) -> Box<[ProcModifier]> {
        nodes
            .filter_map(|id| {
                let V::Directive { token, values } = self.tree.node(id) else {
                    return None;
                };
                let kind = self.source.input.tokens.kind(token).directive_kind();
                if kind == DirectiveKind::Modify {
                    *modify = self
                        .tree
                        .list(values)
                        .find(|&node| {
                            matches!(
                                self.tree.node(node),
                                V::Block { .. } | V::DeferredBody { .. }
                            )
                        })
                        .map(|id| self.continuation(id));
                }
                Some(ProcModifier {
                    kind,
                    spelling: SymId::intern(&String::from_utf8_lossy(self.source.text(token))),
                    range: self.source.input.tokens.span(token),
                    arguments: self.expressions(self.proc_arguments(id)),
                })
            })
            .collect()
    }

    pub(super) fn procedure(&mut self, id: NodeId) -> Procedure {
        let V::Procedure {
            form,
            inlining,
            signature,
        } = self.tree.node(id)
        else {
            unreachable!("procedure job")
        };
        let params: Box<[_]> = self
            .tree
            .list(signature.params)
            .map(|id| self.parameter(id, form == ProcForm::Arrow))
            .collect();
        let returns = self
            .tree
            .list(signature.results)
            .map(|id| self.return_slot(id))
            .collect();
        let mut modify = None;
        let modifiers = self.proc_modifiers(self.tree.list(signature.modifiers), &mut modify);
        let body = signature
            .body
            .map_or(ProcedureBody::Absent, |id| match self.tree.node(id) {
                V::DeferredBody { range } => ProcedureBody::Braced(range),
                V::Block { .. } => self
                    .source
                    .token(self.tree, id)
                    .and_then(|token| self.source.input.tokens.body_range(token))
                    .map_or(
                        ProcedureBody::Invalid(self.tree.span(id)),
                        ProcedureBody::Braced,
                    ),
                V::Error | V::Missing => ProcedureBody::Invalid(self.tree.span(id)),
                _ => ProcedureBody::Arrow {
                    expression: expr_anchor(self.tree.span(id)),
                    context: arrow_context(self.tree, id),
                },
            });
        Procedure {
            params,
            returns,
            explicit_returns: signature.explicit_results,
            inlining,
            modifiers,
            body,
            modify,
        }
    }

    pub(super) fn aggregate_view(&mut self, id: NodeId) -> Aggregate {
        let V::Aggregate { keyword, parts } = self.tree.node(id) else {
            unreachable!("aggregate job")
        };
        let kind = aggregate_kind(keyword).expect("closed aggregate vocabulary");
        let tag = parts.tag.filter(|_| keyword == K::Union).and_then(|id| {
            let slot = self.return_slot(id);
            Some(UnionTag {
                name: slot.name?,
                ty: slot.ty,
                default: slot.default,
            })
        });
        let backing = parts
            .tag
            .filter(|_| matches!(keyword, K::Enum | K::EnumFlags))
            .map(|id| self.ty(id));
        let parameters = if parts.params.is_empty() {
            None
        } else {
            let params: Box<[_]> = self
                .tree
                .list(parts.params)
                .map(|id| self.parameter(id, false))
                .collect();
            let header = self.data.procs.push(Procedure {
                params,
                returns: Box::new([]),
                explicit_returns: false,
                inlining: Inlining::Automatic,
                modifiers: Box::new([]),
                body: ProcedureBody::Absent,
                modify: None,
            });
            let ty = self.data.types.push(TypeExprNode::encode(
                TypeExprView::Procedure { header },
                &mut self.data.extra,
            ));
            self.data.type_spans.push(self.tree.span(id));
            Some(ty)
        };
        let modifiers = self.lower_modifiers(parts.modifiers);
        let modify = self
            .data
            .extra
            .list(modifiers.0)
            .find_map(|id: LocalDirectiveId| {
                let row = &self.data.directives[id];
                match (row.kind, &row.payload) {
                    (DirectiveKind::Modify, DirectivePayload::Body(anchor)) => Some(*anchor),
                    _ => None,
                }
            });
        Aggregate {
            kind,
            syntax: Some(self.anchor(id)),
            parameters,
            tag,
            backing,
            modifiers,
            modify,
            notes: self
                .tree
                .list(parts.modifiers)
                .filter(|&id| matches!(self.tree.node(id), V::Note { .. }))
                .map(|id| self.tree.span(id))
                .collect(),
            body_range: self.tree.span(parts.body),
        }
    }
}

pub(super) fn declaration_kind(form: DeclForm) -> DeclarationKind {
    match form {
        DeclForm::Constant | DeclForm::TypedConstant => DeclarationKind::Constant,
        DeclForm::Inferred => DeclarationKind::Inferred,
        DeclForm::Mixed | DeclForm::TypedInitialized => DeclarationKind::TypedInitialized,
        DeclForm::Parameter | DeclForm::Return | DeclForm::Typed => DeclarationKind::Typed,
    }
}
