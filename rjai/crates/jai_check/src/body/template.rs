//! Inputs to declaration-only reflection. Structural binders can survive in
//! a type, but ordinary expression checking needs the whole input closed
//! before it may issue demands (including detached #run or #insert sites).
use jai_ir::{DeclTarget, DirectiveKind, Length, LocalTypeId, TypeArg, TypeExprView};

use super::*;
use crate::header::{member_declaration, member_region_declarations};

#[derive(Default)]
pub(super) struct TemplateInputs {
    open: FxHashSet<SymId>,
    effects: FxHashSet<SymId>,
    fields: FxHashSet<SymId>,
    users: FxHashMap<SymId, SmallVec<[SymId; 2]>>,
    pub(super) unknown_members: bool,
    extents: FxHashMap<SymId, jai_ir::ExprRef>,
}

#[derive(Clone, Copy)]
enum Input {
    Expr(LocalExprId),
    Ty(LocalTypeId),
    Directive(jai_ir::LocalDirectiveId),
    Detached(TextRange),
    ResumeDirect,
}

// Follow lexical references, not selector or argument names (`Limits.N` is
// independent of an open N). Only opaque bodies need a conservative window.
// Returns whether lowering the input may issue a detached effect.
fn visit_names(ir: &Fragment, root: Input, mut visit: impl FnMut(SymId, bool)) -> bool {
    walk_inputs::<true>(ir, root, |name, detached, _| visit(name, detached))
}

fn walk_inputs<const OPAQUE: bool>(
    ir: &Fragment,
    root: Input,
    mut visit: impl FnMut(SymId, bool, bool),
) -> bool {
    use Input::*;
    let mut effect = false;
    let mut detached = false;
    let mut todo = SmallVec::<[_; 8]>::from_slice(&[root]);
    while let Some(input) = todo.pop() {
        match input {
            Expr(id) => match ir.expr(id) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } => visit(symbol, detached, false),
                ExprView::Literal { .. } | ExprView::Ident { .. } => {},
                ExprView::Member {
                    base: Some(base), ..
                } => match ir.expr(base) {
                    ExprView::Ident {
                        symbol,
                        backticks: 0,
                    } => visit(symbol, detached, true),
                    _ => todo.push(Expr(base)),
                },
                ExprView::Member { base: None, .. } => {},
                ExprView::Unary { value, .. } => todo.push(Expr(value)),
                ExprView::Binary { lhs, rhs, .. } => todo.extend([Expr(lhs), Expr(rhs)]),
                ExprView::Call { callee, args, .. } => {
                    todo.push(Expr(callee));
                    todo.extend(ir.list(args).map(|a| Expr(a.value)));
                },
                ExprView::Builtin { args, .. } => todo.extend(ir.list(args).map(|a| Expr(a.value))),
                ExprView::Index { base, indices } => {
                    todo.push(Expr(base));
                    todo.extend(ir.list(indices).map(Expr));
                },
                ExprView::If(node) => {
                    todo.push(Expr(node.condition));
                    todo.extend(node.yes.map(Expr));
                    todo.extend(node.no.map(Expr));
                },
                ExprView::Cast { ty, value, .. } => {
                    todo.extend(ty.map(Ty));
                    todo.push(Expr(value));
                },
                ExprView::TypeValue { ty } => todo.push(Ty(ty)),
                ExprView::Aggregate { ty, fields, .. } => {
                    todo.extend(ty.map(Ty));
                    todo.extend(ir.list(fields).map(|field| Expr(field.value)));
                },
                ExprView::Tuple { values } => todo.extend(ir.list(values).map(Expr)),
                ExprView::Directive { directive } => todo.push(Directive(directive)),
                _ => todo.push(Detached(ir.expr_span(id))),
            },
            Ty(id) => match ir.ty(id) {
                TypeExprView::Named { path } => {
                    if let Some(name) = ir.list(path).next() {
                        visit(name, detached, ir.list(path).len() > 1);
                    }
                },
                TypeExprView::Member { base, .. } => {
                    if let TypeExprView::Named { path } = ir.ty(base)
                        && let Some(name) = ir.list(path).next()
                    {
                        visit(name, detached, true);
                    } else {
                        todo.push(Ty(base));
                    }
                },
                TypeExprView::Pointer { pointee: base }
                | TypeExprView::ArrayView { element: base }
                | TypeExprView::ResizableArray { element: base }
                | TypeExprView::TypeDirective { inner: base, .. } => todo.push(Ty(base)),
                TypeExprView::Value { expression }
                | TypeExprView::Reflected {
                    operand: expression,
                } => todo.push(Expr(expression)),
                TypeExprView::FixedArray { length, element } => {
                    todo.push(Ty(element));
                    if let Length::Expression(expr)
                    | Length::Symbolic {
                        expression: expr, ..
                    } = ir.length(length)
                    {
                        todo.push(Expr(expr));
                    }
                },
                TypeExprView::Procedure { header } => {
                    let procedure = ir.procedure(header);
                    for arg in &procedure.params {
                        todo.extend(arg.ty.map(Ty));
                        todo.extend(arg.constraint.map(|(_, ty)| Ty(ty)));
                        todo.extend(arg.default.map(Expr));
                    }
                    for result in &procedure.returns {
                        todo.extend(result.ty.map(Ty));
                        todo.extend(result.default.map(Expr));
                    }
                },
                TypeExprView::Application(app) => {
                    todo.push(Ty(app.base));
                    todo.extend(ir.list(app.args).map(|arg| match arg {
                        TypeArg::Type { ty, .. } => Ty(ty),
                        TypeArg::Value { value, .. } => Expr(value),
                    }));
                },
                _ => todo.push(Detached(ir.type_span(id))),
            },
            Directive(id) => {
                let directive = ir.directive(id);
                if !detached
                    && matches!(
                        directive.kind,
                        DirectiveKind::Run | DirectiveKind::Insert | DirectiveKind::RunAndInsert
                    )
                {
                    effect = true;
                    detached = true;
                    todo.push(ResumeDirect);
                }
                todo.extend(ir.list(directive.arguments).map(Expr));
                match &directive.payload {
                    jai_ir::DirectivePayload::Run { body: Some(_), .. }
                    | jai_ir::DirectivePayload::Body(_) => todo.push(Detached(directive.span)),
                    jai_ir::DirectivePayload::Insert { scope, options, .. } => {
                        if let Ok(jai_ir::InsertScope::Target(expr)) = *scope {
                            todo.push(Expr(expr));
                        }
                        todo.extend(options.iter().map(|&(_, expr)| Expr(expr)));
                    },
                    _ => {},
                }
            },
            ResumeDirect => detached = false,
            Detached(span) => {
                // No typed children are available to rule out effects here.
                effect = true;
                if OPAQUE {
                    ir.identifiers(span)
                        .for_each(|symbol| visit(symbol, true, false));
                }
            },
        }
    }
    effect
}

#[derive(Clone, Copy)]
enum Requirement {
    // Visible to a direct type_of after its declaration, never to a detached
    // check: the template has no instance namespace to give that checker.
    Field,
    Open,
    Effect,
}

impl TemplateInputs {
    fn unavailable(&self, name: SymId, detached: bool) -> bool {
        self.open.contains(&name) || (detached && self.fields.contains(&name))
    }

    fn depends(&self, ir: &Fragment, input: Input) -> bool {
        let mut open = false;
        visit_names(ir, input, |name, detached| {
            open |= self.unavailable(name, detached)
        });
        open
    }

    // A helper can precede its inputs, even in a different selected block or
    // generated fragment. Keep edges until shape completion, propagating each
    // newly established requirement once. Only the first hop can be a field:
    // a constant that reads a field requires an instance wherever it is used.
    fn require(&mut self, name: SymId, requirement: Requirement) {
        let (added, facts) = match requirement {
            Requirement::Field => (self.fields.insert(name), &mut self.open),
            Requirement::Open => (self.open.insert(name), &mut self.open),
            Requirement::Effect => (self.effects.insert(name), &mut self.effects),
        };
        if !added {
            return;
        }
        let mut todo = SmallVec::<[_; 4]>::from_slice(&[name]);
        while let Some(name) = todo.pop() {
            if let Some(users) = self.users.get(&name) {
                todo.extend(users.iter().copied().filter(|n| facts.insert(*n)));
            }
        }
    }

    fn collect_members(&mut self, ir: &Fragment, root: LocalStmtId) {
        for (stmt, decl) in member_region_declarations(ir, root) {
            let decl = ir.declaration(decl);
            let values = match decl.initializer {
                Initializer::Values(list) => list,
                _ => jai_ir::List::EMPTY,
            };
            for (ordinal, target) in decl.targets.iter().enumerate() {
                let DeclTarget::Bind { name, ty } = *target else {
                    continue;
                };
                let name = name.symbol;
                if decl.kind != DeclarationKind::Constant {
                    self.require(name, Requirement::Field);
                    continue;
                }
                let mut reference = |symbol, _| {
                    self.users.entry(symbol).or_default().push(name);
                    if self.unavailable(symbol, true) {
                        self.require(name, Requirement::Open);
                    }
                    if self.effects.contains(&symbol) {
                        self.require(name, Requirement::Effect);
                    }
                };
                let mut effect =
                    ty.is_some_and(|ty| visit_names(ir, Input::Ty(ty), &mut reference));
                let input = BindingInput::operand(ir, values, ordinal, decl.targets.len())
                    .map(|input| Input::Expr(input.expr()))
                    .unwrap_or_else(|| Input::Detached(ir.stmt_span(stmt)));
                effect |= visit_names(ir, input, reference);
                if effect {
                    self.require(name, Requirement::Effect);
                }
            }
        }
    }

    // A later type_of(field) cannot select a declaration hidden behind
    // an open guard. Record possible names, not values or type demands.
    fn defer_branches(&mut self, ir: &Fragment, node: jai_ir::IfStmt) {
        let mut todo = SmallVec::<[_; 4]>::new();
        todo.extend(node.yes);
        todo.extend(node.no);
        while let Some(stmt) = todo.pop() {
            match ir.stmt(stmt) {
                StmtView::Block { statements } => todo.extend(ir.list(statements)),
                StmtView::If(node) => {
                    todo.extend(node.yes);
                    todo.extend(node.no);
                },
                StmtView::Case { body, .. } => todo.extend(body),
                StmtView::EmbeddedAggregate { .. } => self.unknown_members = true,
                StmtView::Directive { directive }
                    if matches!(
                        ir.directive(directive).kind,
                        DirectiveKind::Insert | DirectiveKind::RunAndInsert
                    ) =>
                {
                    self.unknown_members = true
                },
                statement => {
                    let Some((decl, _)) = member_declaration(ir, statement) else {
                        continue;
                    };
                    for target in &ir.declaration(decl).targets {
                        if let DeclTarget::Bind { name, .. } = *target {
                            self.require(name.symbol, Requirement::Open);
                        }
                    }
                },
            }
        }
    }
}

impl BodyChecker<'_, '_> {
    /// A receiver with a known namespace is not a value read: `s.Item`
    /// resolves the type in the signature even if `s` is a runtime operand.
    /// Outlined bodies have their own lexical scopes and shadowing.
    pub(super) fn reads_signature_value(&self, root: LocalExprId) -> bool {
        let mut dependent = false;
        walk_inputs::<false>(
            self.fragment,
            Input::Expr(root),
            |name, detached, qualifier| {
                if let Some(LocalName::SignatureParameter { receiver, .. }) =
                    self.draft.binding(name)
                {
                    dependent |= detached || !qualifier || receiver.is_none();
                }
            },
        );
        dependent
    }

    pub(crate) fn seed_template(&mut self, header: &AggregateHeader, root: LocalStmtId) {
        let mut template = TemplateInputs::default();
        for param in header.parameters() {
            template.require(param.name, Requirement::Open);
            if param.ty == TypeId::TYPE {
                let ty = self
                    .pool()
                    .intern_type(TypeView::PolymorphicVar(param.name));
                self.seed_type_parameter(param.name, ty);
            } else {
                self.draft
                    .bind_name(param.name, LocalName::SignatureParameter {
                        value: SignatureValue::Constant(param.ty),
                        receiver: None,
                    });
            }
        }
        for binder in header.inferred_parameters(self.pool()) {
            let name = binder.name;
            template.require(name, Requirement::Open);
            let ty = self.pool().intern_type(TypeView::PolymorphicVar(name));
            self.seed_type_parameter(name, ty);
        }
        template.collect_members(self.fragment, root);
        self.draft.template = Some(Box::new(template));
    }

    pub(crate) fn collect_template_region(&mut self, ir: &Fragment, root: LocalStmtId) {
        if let Some(template) = &mut self.draft.template {
            template.collect_members(ir, root);
        }
    }

    pub(crate) fn take_template_extents(&mut self) -> FxHashMap<SymId, jai_ir::ExprRef> {
        self.draft.template.take().expect("template shape").extents
    }

    pub(crate) fn template_field(
        &mut self,
        name: SymId,
        ty: Option<LocalTypeId>,
        init: Option<BindingInput>,
        span: TextRange,
        open_fields: &mut SmallVec<[SymId; 2]>,
    ) -> Checked<TypeId> {
        let template = self.draft.template.as_ref().expect("template member");
        let mut open = false;
        let result = if let Some(ty) = ty {
            // Preflight the entire field, not just individual operands: an
            // effect in an earlier dimension or argument can precede an open
            // nested type. Track even representable open fields for subsequent
            // queries like size_of(type_of(field)).
            let mut indirect_effect = false;
            let effect = visit_names(self.fragment, Input::Ty(ty), |symbol, detached| {
                open |= template.unavailable(symbol, detached);
                indirect_effect |= template.effects.contains(&symbol);
            });
            if open && (effect || indirect_effect) {
                Err(CheckError::OpenTemplate)
            } else {
                self.ty(ty)
            }
        } else {
            init.ok_or_else(|| invalid(span, "field needs a type"))?
                .template_type(self, span)
        };
        if open || matches!(result, Err(CheckError::OpenTemplate)) {
            open_fields.push(name);
        }
        result
    }

    pub(crate) fn seed_open_fields(&mut self, names: &[SymId]) {
        let template = self.draft.template.as_mut().expect("template member");
        for &name in names {
            template.require(name, Requirement::Open);
        }
    }

    pub(crate) fn open_template_selection(&mut self, stmt: StmtView) -> bool {
        let Some(template) = &mut self.draft.template else {
            return false;
        };
        let ir = self.fragment;
        // Selection precedes the symbolic field pass. Even a direct read
        // cannot yet borrow that pass's prefix; never bind a file decoy.
        let open = |expr| {
            let mut depends = false;
            visit_names(ir, Input::Expr(expr), |name, _| {
                depends |= template.unavailable(name, true);
            });
            depends
        };
        match stmt {
            StmtView::If(node) if node.phase == EvalPhase::CompileTime => {
                let mut dependent = node.condition.is_some_and(open);
                if node.is_switch
                    && let Some(body) = node.yes
                    && let StmtView::Block { statements } = ir.stmt(body)
                {
                    dependent |= ir.list(statements).any(|s| match ir.stmt(s) {
                        StmtView::Case { values, .. } => ir.list(values).any(open),
                        _ => false,
                    });
                }
                if dependent {
                    template.defer_branches(ir, node);
                }
                dependent
            },
            StmtView::EmbeddedAggregate { aggregate } => {
                let open =
                    template.depends(ir, Input::Detached(ir.aggregate(aggregate).body_range));
                template.unknown_members |= open;
                open
            },
            StmtView::Directive { directive } => {
                let d = ir.directive(directive);
                let open = matches!(d.kind, DirectiveKind::Insert | DirectiveKind::RunAndInsert)
                    && template.depends(ir, Input::Directive(directive));
                template.unknown_members |= open;
                open
            },
            _ => false,
        }
    }

    pub(super) fn require_bound(&self, name: SymId, projected: bool) -> Checked<()> {
        if let Some(template) = &self.draft.template
            && template.open.contains(&name)
            && (projected || !self.draft.type_params.contains_key(&name))
        {
            return Err(CheckError::OpenTemplate);
        }
        Ok(())
    }

    pub(super) fn require_closed(&self, id: LocalExprId) -> Checked<()> {
        if let Some(template) = &self.draft.template
            && template.depends(self.fragment, Input::Expr(id))
        {
            return Err(CheckError::OpenTemplate);
        }
        Ok(())
    }

    pub(super) fn require_closed_type(&self, id: LocalTypeId) -> Checked<()> {
        if let Some(template) = &self.draft.template
            && template.depends(self.fragment, Input::Ty(id))
        {
            return Err(CheckError::OpenTemplate);
        }
        Ok(())
    }

    // A value pack needs concrete elements. Type positions, including a
    // declared ..Type tail, can retain structural types.
    pub(super) fn template_argument(&self, arg: TypeArg, fixed: Option<TypeId>) -> Checked<()> {
        let mut id = match arg {
            TypeArg::Type { ty, .. } => {
                if fixed.is_none() {
                    self.require_closed_type(ty)?;
                }
                return Ok(());
            },
            TypeArg::Value { value, .. } => value,
        };
        if fixed.is_some()
            && let ExprView::Ident {
                symbol,
                backticks: 0,
            } = self.fragment.expr(id)
            && matches!(
                self.draft.binding(symbol),
                Some(LocalName::SignatureParameter {
                    value: SignatureValue::Constant(_),
                    ..
                })
            )
        {
            return Ok(());
        }
        if fixed == Some(TypeId::TYPE) {
            id = super::expr::pointer_target(self.fragment, id).0;
            match self.fragment.expr(id) {
                ExprView::Ident { symbol, .. } if self.draft.type_params.contains_key(&symbol) => {
                    return Ok(());
                },
                ExprView::TypeValue { .. } => return Ok(()),
                // Call resolution distinguishes constructors from procedures.
                ExprView::Call { callee, .. } => id = callee,
                _ => {},
            }
        }
        self.require_closed(id)?;
        Ok(())
    }

    // Keep an extent in the same symbolic type tree at any nesting depth.
    // The local key is only a lookup handle; the retained expression, including
    // every binder, determines the lowered type identity.
    pub(super) fn template_extent(&mut self, root: LocalExprId) -> Checked<Option<SymId>> {
        let mut pending = SmallVec::<[_; 4]>::from_slice(&[root]);
        let mut open = false;
        while let Some(expr) = pending.pop() {
            match self.fragment.expr(expr) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } if matches!(
                    self.draft.binding(symbol),
                    Some(LocalName::SignatureParameter {
                        value: SignatureValue::Constant(_),
                        ..
                    })
                ) =>
                {
                    open = true
                },
                ExprView::Literal { .. } => {},
                ExprView::Binary {
                    op:
                        Operator::Plus
                        | Operator::Minus
                        | Operator::Star
                        | Operator::Slash
                        | Operator::Modulo,
                    lhs,
                    rhs,
                } => pending.extend([rhs, lhs]),
                _ => {
                    self.require_closed(root)?;
                    return Ok(None);
                },
            }
        }
        if !open {
            return Ok(None);
        }
        let key = match self.fragment.expr(root) {
            ExprView::Ident { symbol, .. } => symbol,
            _ => SymId::intern(&format!(
                "#extent:{}:{}",
                self.fragment_id.to_u32(),
                root.to_u32()
            )),
        };
        self.draft
            .template
            .as_mut()
            .expect("template expression")
            .extents
            .insert(key, jai_ir::ExprRef {
                fragment: self.fragment_id,
                id: root,
            });
        Ok(Some(key))
    }
}
