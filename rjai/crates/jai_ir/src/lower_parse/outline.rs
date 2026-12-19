//! Index source-order file bindings, guards and exact directive occurrences.

use jai_parse::{DeclForm, DeclSyntax};

use super::declarations::{
    SpecialInitializer, binding_targets, declaration_kind, excess_type, special_initializer,
    target_place,
};
use super::directives::{comma_modifier, split_directive};
use super::*;

pub(super) fn binding_kind(
    tree: &SyntaxTree,
    form: DeclForm,
    decl: DeclSyntax,
) -> (DeclKind, Nodes) {
    let kind = declaration_kind(form);
    let binding = match special_initializer(tree, kind, decl) {
        Some(SpecialInitializer::Procedure(_, modifiers)) => return (DeclKind::Proc, modifiers),
        Some(SpecialInitializer::Aggregate(_, K::Struct | K::Interface)) => DeclKind::Struct,
        Some(SpecialInitializer::Aggregate(_, K::Union)) => DeclKind::Union,
        Some(SpecialInitializer::Aggregate(_, K::Enum | K::EnumFlags)) => DeclKind::Enum,
        _ if kind == DeclarationKind::Constant => DeclKind::Const,
        _ => DeclKind::Global,
    };
    (binding, Nodes::EMPTY)
}

/// A `case` begins a run of sibling items. The colon form also owns its
/// first item directly. Keep the outline and demanded label fragment in sync.
enum CaseItem {
    Label {
        ordinal: u32,
        values: Nodes,
        body: Option<NodeId>,
    },
    Through,
    Item,
    BeforeFirst,
}

impl Source {
    fn case_items(&self, items: Nodes) -> impl Iterator<Item = (NodeId, CaseItem)> {
        let tree = &self.input.tree;
        let mut next = 0;
        tree.list(items).filter_map(move |id| {
            let item = match tree.node(id) {
                V::Control {
                    keyword: K::Case,
                    arguments,
                    body,
                } => {
                    let ordinal = next;
                    next += 1;
                    CaseItem::Label {
                        ordinal,
                        values: arguments,
                        body,
                    }
                },
                V::Note { .. } | V::Omitted => return None,
                V::ExprStatement { values } if values.is_empty() => return None,
                _ if next == 0 => CaseItem::BeforeFirst,
                V::Directive { token, .. } if self.input.tokens.kind(token) == K::DirThrough => {
                    CaseItem::Through
                },
                _ => CaseItem::Item,
            };
            Some((id, item))
        })
    }
}

impl IrFile {
    pub(super) fn index(&mut self) {
        #[derive(Clone, Copy)]
        enum Work {
            Item(NodeId),
            Body(NodeId),
            Branch(NodeId, ConditionalBranch),
            Leave(ScopeVisibility),
            LeaveParameters(ScopeVisibility, bool, usize),
        }
        let source = Arc::clone(&self.source);
        let tree = &source.input.tree;
        let mut visibility = ScopeVisibility::Export;
        let mut common = false;
        let mut common_names = rustc_hash::FxHashSet::default();
        let mut stack = Vec::new();
        let mut guards = Vec::new();
        if let Some(items) = tree.file_items() {
            stack.extend(items.rev().map(Work::Item));
        }
        while let Some(work) = stack.pop() {
            match work {
                Work::Body(body) => match tree.node(body) {
                    V::Block { items } => stack.extend(tree.list(items).rev().map(Work::Item)),
                    _ => stack.push(Work::Item(body)),
                },
                Work::Branch(owner, when) => {
                    let parent = guards.last().map(|(id, _)| *id);
                    let conditional = outline_anchor(owner);
                    let branch = self.outline.branches.push(OutlineBranch {
                        common,
                        conditional,
                        when,
                        parent,
                    });
                    let begin = self.outline.decls.len();
                    self.outline.branch_ranges.push(begin..begin);
                    guards.push((branch, ConditionalBranchRef {
                        owner: conditional,
                        branch: when,
                    }));
                },
                Work::Leave(previous) => {
                    let (id, _) = guards.pop().expect("open conditional arm");
                    self.outline.branch_ranges[id].end = self.outline.decls.len();
                    visibility = previous;
                },
                Work::LeaveParameters(previous, was_common, start) => {
                    if common && !was_common {
                        common_names.extend(
                            self.outline.decls.as_slice()[start..]
                                .iter()
                                .map(|d| d.name),
                        );
                    }
                    visibility = previous;
                    common = was_common;
                },
                Work::Item(id) => {
                    let branch = guards.last().map(|(id, _)| *id);
                    let ctx = At {
                        binding: RootBinding::Standalone,
                        common,
                        source: &source,
                        tree,
                        visibility,
                        guards: &guards,
                        branch,
                    };
                    match tree.node(id) {
                        V::Conditional {
                            keyword: K::DirIf,
                            branches,
                        } => {
                            if let Some(token) = source.token(tree, id) {
                                self.root(&ctx, id, id, token, MandatoryKind::CompileConditional);
                            }
                            if branches.is_switch {
                                let Some(V::Block { items }) =
                                    branches.yes.map(|body| tree.node(body))
                                else {
                                    continue;
                                };
                                let mark = stack.len();
                                for (item, kind) in source.case_items(items) {
                                    match kind {
                                        CaseItem::Label { ordinal, body, .. } => {
                                            if ordinal > 0 {
                                                stack.push(Work::Leave(visibility));
                                            }
                                            stack.push(Work::Branch(
                                                id,
                                                ConditionalBranch::Case(ordinal),
                                            ));
                                            stack.extend(body.map(Work::Body));
                                        },
                                        CaseItem::Item => stack.push(Work::Item(item)),
                                        CaseItem::Through | CaseItem::BeforeFirst => {},
                                    }
                                }
                                if stack.len() > mark {
                                    stack.push(Work::Leave(visibility));
                                    stack[mark..].reverse();
                                }
                            } else {
                                for (body, when) in [
                                    (branches.no, ConditionalBranch::Else),
                                    (branches.yes, ConditionalBranch::Then),
                                ] {
                                    if let Some(body) = body {
                                        stack.push(Work::Leave(visibility));
                                        stack.push(Work::Body(body));
                                        stack.push(Work::Branch(id, when));
                                    }
                                }
                            }
                        },
                        // The parser preserves detached prefix chains as a synthetic
                        // block. Diagnose their exports just like a lone #program_export;
                        // an authored brace block must not introduce file effects here.
                        V::Block { items }
                            if source.token(tree, id).is_some_and(|token| {
                                source.input.tokens.kind(token).is_directive()
                            }) =>
                        {
                            stack.extend(tree.list(items).rev().map(Work::Item));
                        },
                        V::Directive { token, values } => {
                            let kind = source.input.tokens.kind(token);
                            if let Some(scope) = scope_visibility(kind) {
                                visibility = scope;
                            }
                            if kind == K::DirDiscard {
                                self.file_discard(&ctx, id, values);
                            } else if let Some(kind) = mandatory(kind) {
                                self.root(&ctx, id, id, token, kind);
                            }
                            // Common code contributes ordinary file bindings and effects
                            // under the same guards. Its scope directives end at `}`.
                            if kind == K::DirModuleParameters
                                && let (_, Some(body)) = tree.module_parameter_parts(values)
                            {
                                stack.push(Work::LeaveParameters(
                                    visibility,
                                    common,
                                    self.outline.decls.len(),
                                ));
                                common |= branch.is_none();
                                stack.push(Work::Body(body));
                            }
                        },
                        V::Using { target, .. } => match tree.node(target) {
                            V::Declaration { form, declaration } => {
                                self.binding(ctx, target, form, declaration, Some(id));
                            },
                            _ => {
                                if let Some(token) = source.token(tree, id) {
                                    let using = if source.input.tokens.kind(token) == K::DirAs {
                                        TokenId::from_u32(token.to_u32() + 1)
                                    } else {
                                        token
                                    };
                                    self.root(&ctx, id, id, using, MandatoryKind::Using);
                                }
                                self.item_effects::<false>(&ctx, id, target);
                            },
                        },
                        V::Declaration { form, declaration } => {
                            self.binding(ctx, id, form, declaration, None)
                        },
                        V::ExprStatement { values } => {
                            for operand in tree.list(values) {
                                self.item_effects::<false>(&ctx, id, operand);
                            }
                        },
                        V::Note { .. } | V::Missing | V::Error | V::Omitted => {},
                        _ => self.invalid_statement(&ctx, id),
                    }
                },
            }
        }
        for site in self.parameters.iter_mut().filter(|site| site.common) {
            for group in &mut site.groups {
                for parameters in group.parameters.chunk_by_mut(|a, b| a.header == b.header) {
                    if let Some(ModuleParameterHeader::Shared(syntax)) = parameters[0].header
                        && !shared_parameter_header(&source, syntax, &common_names)
                    {
                        for param in parameters {
                            param.header = None;
                        }
                    }
                }
            }
        }
        self.outline.roots.sort_unstable_by_key(|row| row.token);
        self.imports.sort_unstable_by_key(|row| row.directive_token);
        self.parameters
            .sort_unstable_by_key(|row| row.directive_token);
    }

    /// Check only the selector and labels. Even the winning declarations and
    /// effects retain their independent demand roots in the file outline.
    pub(super) fn lower_case_labels(
        &self,
        owner: NodeId,
        branches: jai_parse::IfSyntax,
    ) -> Option<Fragment> {
        let tree = &self.source.input.tree;
        let mut lower = Lowerer::new(&self.source, tree);
        lower.walk(Job(branches.condition, Need::Expr));
        let body = branches.yes?;
        let block = if let V::Block { items } = tree.node(body) {
            let mut labels = SmallVec::<[_; 8]>::new();
            for (id, kind) in self.source.case_items(items) {
                labels.push(match kind {
                    CaseItem::Label { values, .. } => {
                        for value in tree.list(values) {
                            lower.walk(Job(value, Need::Expr));
                        }
                        let values = lower.expressions(values);
                        lower.push_stmt(StmtView::Case { values, body: None }, tree.span(id))
                    },
                    CaseItem::Through => {
                        lower.walk(Job(id, Need::Stmt));
                        lower.stmt(id)
                    },
                    CaseItem::BeforeFirst => lower.push_stmt(StmtView::Invalid, tree.span(id)),
                    CaseItem::Item => continue,
                });
            }
            StmtView::Block {
                statements: lower.list(&labels),
            }
        } else {
            StmtView::Invalid
        };
        let block = lower.push_stmt(block, tree.span(body));
        let root = lower.push_stmt(
            StmtView::If(IfStmt {
                condition: Some(lower.expr(branches.condition)),
                phase: EvalPhase::CompileTime,
                is_switch: true,
                exhaustive: branches.exhaustive,
                yes: Some(block),
                no: None,
            }),
            tree.span(owner),
        );
        Some(Fragment::new(
            Arc::clone(&self.source),
            self.file(),
            FragmentRoot::Statement(root),
            tree.span(owner),
            Arc::new(lower.data),
        ))
    }

    fn binding(
        &mut self,
        mut ctx: At<'_>,
        owner: NodeId,
        form: DeclForm,
        decl: DeclSyntax,
        using: Option<NodeId>,
    ) {
        let At { source, tree, .. } = ctx;
        if let Some(extra) = excess_type(tree, form, decl)
            && let Some(token) = source.token(tree, extra)
        {
            self.root(&ctx, owner, extra, token, MandatoryKind::ExcessType);
            return;
        }
        let (kind, proc_modifiers) = binding_kind(tree, form, decl);
        // Postfix #entry_point describes a reference to the selected
        // procedure, not a second selection. Only a prefix is a file effect.
        let declaration_modifier = |&id: &NodeId| match tree.node(id) {
            V::Directive { token, .. } => source.input.tokens.kind(token) != K::DirEntryPoint,
            _ => true,
        };
        let modifiers = || {
            tree.list(decl.modifiers)
                .chain(tree.list(proc_modifiers).filter(declaration_modifier))
        };
        let mut runtime_support = false;
        let mut no_reset = false;
        for id in modifiers() {
            if let V::Directive { token, .. } = tree.node(id) {
                let kind = source.input.tokens.kind(token);
                runtime_support |= kind == K::DirRuntimeSupport;
                no_reset |= kind == K::DirNoReset;
                if let Some(scope) = scope_visibility(kind) {
                    ctx.visibility = scope;
                }
            }
        }
        ctx.binding = RootBinding::Group;
        // The using edge refers to the declaration itself, not another lookup
        // of a name in the scope that the edge is waiting to modify.
        if let Some(using) = using
            && let Some(token) = source.token(tree, using)
        {
            self.root(&ctx, owner, using, token, MandatoryKind::Using);
        }
        for id in modifiers() {
            self.item_effects::<false>(&ctx, owner, id);
        }
        let (shared, targets) = binding_targets(tree, form, decl);
        let shared_splice =
            shared.is_some_and(|ty| self.item_effects::<true>(&ctx, owner, ty).insert);
        let notes: Vec<_> = tree
            .declaration_notes(decl)
            .map(|id| tree.span(id))
            .collect();
        let notes = (!notes.is_empty()).then(|| Arc::from(notes));
        let mut initializers = tree.list(decl.values);
        // Scan a shared operand once, even when it contains a large literal.
        let shared_value = if initializers.len() == 1 && tree.list(decl.targets).len() > 1 {
            initializers.next().map(|id| {
                self.item_effects::<true>(
                    &At {
                        binding: RootBinding::Shared,
                        ..ctx
                    },
                    owner,
                    id,
                )
            })
        } else {
            None
        };
        let mut shared_header = None;
        let mut shared_operand = None;
        let mut header_read = false;
        let mut operand_read = false;
        for (target, (place, mode, annotation)) in targets.enumerate() {
            let local_splice =
                annotation.is_some_and(|ty| self.item_effects::<true>(&ctx, owner, ty).insert);
            let name = source.node_name(tree, place);
            let discard = name.is_some_and(Name::is_discard);
            let value = shared_value
                .or_else(|| {
                    initializers.next().map(|id| {
                        let binding = if discard && using.is_none() {
                            RootBinding::Discard
                        } else {
                            RootBinding::Target(target as u32)
                        };
                        self.item_effects::<true>(&At { binding, ..ctx }, owner, id)
                    })
                })
                .unwrap_or_default();
            if mode == jai_parse::TargetMode::Assign {
                continue;
            }
            let Some(name) = name else {
                continue;
            };
            let uses_header = annotation.is_none() && shared_splice;
            // Only a valid import gives `using _ :: ...` a module to promote.
            if discard && !(using.is_some() && value.import) {
                // Independent splices always need their own reader. Otherwise
                // one fallback target can cover both shared type and value.
                if local_splice || (shared_value.is_none() && value.insert) {
                    if let Some(token) = source.token(tree, place) {
                        self.root(
                            &ctx,
                            owner,
                            place,
                            token,
                            MandatoryKind::Discard(target as u32),
                        );
                        header_read |= uses_header;
                        operand_read = true;
                    }
                } else if uses_header {
                    shared_header = Some((place, target));
                } else if shared_value.is_some()
                    && (value.directive == Some(K::DirRun) || value.insert)
                {
                    shared_operand = Some((place, target));
                }
                continue;
            }
            header_read |= uses_header;
            operand_read = true;
            let splice = if value.insert {
                Some(SpliceDemand::Value)
            } else if local_splice || uses_header {
                Some(SpliceDemand::Header)
            } else {
                None
            };
            let kind = if kind == DeclKind::Const && value.directive == Some(K::DirType) {
                DeclKind::Alias
            } else {
                kind
            };
            self.outline.insert(DeclOutline {
                common: ctx.common,
                name: name.symbol,
                discard,
                visibility: ctx.visibility,
                kind,
                runtime_support,
                no_reset,
                splice,
                link_always: value.link_always,
                notes: notes.clone(),
                syntax: outline_anchor(owner),
                target: target as u32,
                span: tree.span(owner),
                branch: ctx.branch,
            });
        }
        let fallback = shared_header
            .filter(|_| !header_read)
            .or_else(|| shared_operand.filter(|_| !operand_read));
        if let Some((place, target)) = fallback
            && let Some(token) = source.token(tree, place)
        {
            self.root(
                &ctx,
                owner,
                place,
                token,
                MandatoryKind::Discard(target as u32),
            );
        }
        for id in initializers {
            self.item_effects::<false>(&ctx, owner, id);
        }
    }

    /// Register independent file effects. In a binding, a splice produces
    /// an operand, not another file insertion with its own namespace.
    fn item_effects<const BINDING: bool>(
        &mut self,
        ctx: &At<'_>,
        owner: NodeId,
        id: NodeId,
    ) -> ItemEffects {
        let mut effects = ItemEffects::default();
        // Parentheses preserve a module alias. A selector, cast or any other
        // surrounding operation must not turn its entire binding into one.
        let operand = ungroup(ctx.tree, id);
        // Grouping is transparent. A runtime statement cannot acquire file
        // scope by nesting a directive, but a misplaced import still deserves
        // its specific diagnostic. Walk its operands without admitting effects.
        let invalid_statement = !BINDING
            && matches!(ctx.tree.node(owner), V::ExprStatement { .. })
            && !matches!(ctx.tree.node(operand), V::Directive { token, .. }
                if mandatory(ctx.source.input.tokens.kind(token)).is_some());
        let mut pending = SmallVec::<[_; 8]>::from_slice(&[operand]);
        while let Some(id) = pending.pop() {
            match ctx.tree.node(id) {
                V::Directive { token, values } => {
                    let kind = ctx.source.input.tokens.kind(token);
                    if BINDING && id == operand {
                        effects.directive = Some(kind);
                        if matches!(
                            kind,
                            K::DirLibrary | K::DirForeignLibrary | K::DirForeignSystemLibrary
                        ) {
                            let (modifiers, _) =
                                split_directive(ctx.source, ctx.tree, token, values);
                            effects.link_always = modifiers.into_iter().any(|id| {
                                comma_modifier(ctx.source, ctx.tree, id)
                                    .is_some_and(|row| row.name.as_str() == "link_always")
                            });
                        }
                    }
                    if matches!(
                        kind,
                        K::DirAlign | K::DirBytes | K::DirBakeArguments | K::DirBakeConstants
                    ) {
                        pending.extend(ctx.tree.list(values).rev());
                    } else if kind == K::DirType {
                        pending.extend(ctx.tree.list(values).next_back());
                    } else if let Some(kind) = mandatory(kind) {
                        if invalid_statement {
                            if kind == MandatoryKind::Import {
                                self.root(ctx, owner, id, token, MandatoryKind::InvalidImport);
                                return effects;
                            }
                        } else if BINDING && kind == MandatoryKind::Insert {
                            effects.insert = true;
                        } else if kind == MandatoryKind::Import {
                            let kind = import_operand(ctx, owner, id == operand);
                            effects.import |= kind == MandatoryKind::Import;
                            self.root(ctx, owner, id, token, kind);
                        } else if let MandatoryKind::Run(_) = kind {
                            // Only a direct initializer sees the entire group. A run
                            // inside a call, selector or other operand is scalar.
                            let usage = match ctx.tree.node(owner) {
                                V::ExprStatement { .. } if id == operand => ResultUse::Prefix(0),
                                V::Declaration { declaration, .. }
                                    if id == operand && ctx.binding == RootBinding::Shared =>
                                {
                                    ResultUse::group(ctx.tree.list(declaration.targets).len())
                                },
                                _ => ResultUse::Prefix(1),
                            };
                            self.root(ctx, owner, id, token, MandatoryKind::Run(usage));
                        } else {
                            self.root(ctx, owner, id, token, kind);
                        }
                    }
                },
                V::Group { inner }
                | V::Unary { value: inner, .. }
                | V::ContextArgument { value: inner }
                | V::OperatorMember { base: inner, .. } => pending.push(inner),
                V::Member { base, .. } => pending.extend(base),
                V::DynamicMember { base, selector } => {
                    pending.push(selector);
                    pending.extend(base);
                },
                V::Procedure {
                    form: jai_parse::ProcForm::Signature,
                    signature,
                    ..
                } => {
                    for node in ctx
                        .tree
                        .list(signature.params)
                        .chain(ctx.tree.list(signature.results))
                    {
                        match ctx.tree.node(node) {
                            V::Declaration { declaration, .. } => pending.extend(declaration.ty),
                            _ => pending.push(node),
                        }
                    }
                },
                V::TypeList { types } => pending.extend(ctx.tree.list(types).rev()),
                V::Binary { left, right, .. } => pending.extend([right, left]),
                V::Cast { ty, value, .. } => {
                    pending.push(value);
                    pending.extend(ty);
                },
                V::ArrayType {
                    extent, element, ..
                } => pending.extend(element.into_iter().chain(extent)),
                V::Call {
                    callee, arguments, ..
                } => {
                    // A mandatory type_of(#run ...) still executes. Only the
                    // immediate operand is inspected; nested uses remain scalar.
                    let mut args = ctx.tree.list(arguments);
                    if !invalid_statement
                        && args.len() == 1
                        && let Some(run) = args
                            .next()
                            .map(|arg| ungroup(ctx.tree, ctx.source.argument(ctx.tree, arg).0))
                        && let V::Directive { token, .. } = ctx.tree.node(run)
                        && ctx.source.input.tokens.kind(token) == K::DirRun
                        && ctx
                            .source
                            .node_name(ctx.tree, callee)
                            .and_then(|name| super::expressions::builtin(name.symbol))
                            .is_some_and(Builtin::queries_operand)
                    {
                        self.root(
                            ctx,
                            owner,
                            run,
                            token,
                            MandatoryKind::Run(ResultUse::Inspect),
                        );
                    } else {
                        pending.extend(ctx.tree.list(arguments).rev());
                        pending.push(callee);
                    }
                },
                V::Index { base, indices } => {
                    pending.extend(ctx.tree.list(indices).rev());
                    pending.push(base);
                },
                V::Brace { ty, values, .. } => {
                    pending.extend(ctx.tree.list(values).rev());
                    pending.extend(ty);
                },
                // Bodies, ambiguous bare braces and conditional arms need their
                // own activation. In particular a Code argument may be quoted.
                _ => {},
            }
        }
        if invalid_statement {
            self.invalid_statement(ctx, operand);
        }
        effects
    }

    fn file_discard(&mut self, ctx: &At<'_>, id: NodeId, values: Nodes) {
        let mut operands = ctx.tree.list(values);
        if let Some(operand) = operands.next().filter(|_| operands.len() == 0) {
            let operand = ungroup(ctx.tree, operand);
            if let V::Directive { token, .. } = ctx.tree.node(operand)
                && ctx.source.input.tokens.kind(token) == K::DirRun
            {
                // The waiver neither executes runtime code nor opens up arbitrary
                // operands for effect discovery. Keep the explicit run's identity.
                if ctx.source.input.declaration_error(id).is_none() {
                    self.root(
                        ctx,
                        operand,
                        operand,
                        token,
                        MandatoryKind::Run(ResultUse::Discard),
                    );
                }
                return;
            }
            if matches!(ctx.tree.node(operand), V::Call { .. }) {
                self.invalid_statement(ctx, operand);
                return;
            }
        }
        self.invalid_statement(ctx, id);
    }

    fn invalid_statement(&mut self, ctx: &At<'_>, id: NodeId) {
        let Some(token) = ctx.source.token(ctx.tree, id) else {
            return;
        };
        // Recovery can split one malformed declaration into several items.
        // Leave that diagnosis to the parser, not the recovered fragments.
        if self.diagnostics().next().is_some() {
            return;
        }
        let statement = match ctx.tree.node(id) {
            V::Conditional { keyword: K::If, .. } => FileStatement::RuntimeIf,
            V::Assignment { .. } => FileStatement::Assignment,
            V::Call { .. } => FileStatement::Call,
            V::Block { .. } => FileStatement::Block,
            _ => FileStatement::Other,
        };
        self.root(
            ctx,
            id,
            id,
            token,
            MandatoryKind::InvalidFileStatement(statement),
        );
    }

    fn root(
        &mut self,
        ctx: &At<'_>,
        owner: NodeId,
        id: NodeId,
        token: TokenId,
        kind: MandatoryKind,
    ) {
        // A sibling #run still has its own demand, even in a broken file.
        // An operand recovered inside this binding must never start one.
        if ctx.source.input.declaration_error(owner).is_some()
            || self.effects.insert(token, id).is_some()
        {
            return;
        }
        let mut kind = kind;
        let mut span = match kind {
            MandatoryKind::InvalidFileStatement(_) => ctx.source.input.tokens.span(token),
            _ => ctx.tree.span(id),
        };
        if let MandatoryKind::Run(usage) = kind
            && let V::Directive { values, .. } = ctx.tree.node(id)
        {
            let (prefix, operands) = split_directive(ctx.source, ctx.tree, token, values);
            match directives::run_modifiers(ctx.source, ctx.tree, token, &prefix) {
                Err(invalid) => {
                    kind = MandatoryKind::InvalidRunModifier;
                    span = invalid;
                },
                Ok(flags) if flags.host => {
                    kind = MandatoryKind::HostRun(usage);
                    // Only this block's immediate bare imports belong to the host
                    // namespace. Nested blocks and declarations are ordinary locals.
                    if owner == id
                        && let [operand] = operands.as_slice()
                        && let V::Block { items } = ctx.tree.node(*operand)
                    {
                        for item in ctx.tree.list(items) {
                            if let V::Directive { token, .. } = ctx.tree.node(item)
                                && ctx.source.input.tokens.kind(token) == K::DirImport
                            {
                                self.root(ctx, item, item, token, MandatoryKind::HostImport);
                            }
                        }
                    }
                },
                Ok(_) => {},
            }
        }
        // A standalone import contributes a view to this module, even in a
        // file-private section. An import initializer belongs to its binding.
        // Record the destination here for both conditional watchers and admission.
        let visibility = match (kind, ctx.visibility) {
            (MandatoryKind::Import, ScopeVisibility::File)
                if ctx.binding == RootBinding::Standalone =>
            {
                ScopeVisibility::Module
            },
            _ => ctx.visibility,
        };
        let binding = match (kind, ctx.binding) {
            (MandatoryKind::ProgramExport, RootBinding::Group) => match ctx.tree.node(id) {
                V::Directive { values, .. }
                    if ctx.source.input.tokens.kind(token) == K::DirProgramExport
                        && values.is_empty() =>
                {
                    RootBinding::Group
                },
                _ => RootBinding::Single,
            },
            (MandatoryKind::Import | MandatoryKind::Using, binding) => binding,
            _ => RootBinding::Standalone,
        };
        self.outline.roots.push(MandatoryRoot {
            binding,
            common: ctx.common,
            kind,
            syntax: outline_anchor(owner),
            token: token.index(),
            span,
            visibility,
            branch: ctx.branch,
        });
        match kind {
            MandatoryKind::Import | MandatoryKind::HostImport | MandatoryKind::Load => {
                if let Some(site) = module_site(
                    ctx.source,
                    ctx.tree,
                    owner,
                    id,
                    ctx.guards.iter().map(|(_, site)| *site),
                ) {
                    self.imports.push(site);
                }
            },
            MandatoryKind::ModuleParameters if !ctx.common => {
                if let Some(site) = parameter_site(ctx, owner, id) {
                    self.parameters.push(site);
                }
            },
            _ => {},
        }
    }
}

/// A named import bypasses ordinary value checking, so the complete operand
/// and the declaration receiving the module must both be valid here. Parentheses
/// are transparent, but an import embedded in another operation is not a view.
fn import_operand(ctx: &At<'_>, owner: NodeId, whole: bool) -> MandatoryKind {
    if !whole {
        return MandatoryKind::InvalidImport;
    }
    let tree = ctx.tree;
    match (ctx.binding, tree.node(owner)) {
        (RootBinding::Standalone, V::ExprStatement { values }) if tree.list(values).len() == 1 => {
            MandatoryKind::Import
        },
        (
            RootBinding::Target(_) | RootBinding::Shared | RootBinding::Discard,
            V::Declaration { form, declaration },
        ) => {
            if form != DeclForm::Constant {
                return MandatoryKind::InvalidImportBinding;
            }
            let values = tree.list(declaration.values).len();
            if values != 1 && values != tree.list(declaration.targets).len() {
                return MandatoryKind::InvalidImportArity;
            }
            MandatoryKind::Import
        },
        _ => MandatoryKind::InvalidImport,
    }
}

fn ungroup(tree: &SyntaxTree, mut expr: NodeId) -> NodeId {
    while let V::Group { inner } = tree.node(expr) {
        expr = inner;
    }
    expr
}

#[derive(Clone, Copy, Default)]
struct ItemEffects {
    directive: Option<K>,
    insert: bool,
    import: bool,
    link_always: bool,
}

struct At<'a> {
    binding: RootBinding,
    common: bool,
    source: &'a Source,
    tree: &'a SyntaxTree,
    visibility: ScopeVisibility,
    guards: &'a [(BranchId, ConditionalBranchRef)],
    branch: Option<BranchId>,
}

pub(super) fn module_site(
    source: &Source,
    tree: &SyntaxTree,
    owner: NodeId,
    id: NodeId,
    guards: impl IntoIterator<Item = ConditionalBranchRef>,
) -> Option<ModuleDirectiveSite> {
    let V::Directive { token, values } = tree.node(id) else {
        return None;
    };
    let kind = if source.input.tokens.kind(token) == K::DirImport {
        ModuleDirectiveKind::Import
    } else {
        ModuleDirectiveKind::Load
    };
    let (modifiers, operands) = split_directive(source, tree, token, values);
    let modifiers: Vec<_> = modifiers
        .into_iter()
        .filter_map(|id| comma_modifier(source, tree, id))
        .collect();
    enum OperandMode {
        Path(ModulePathKind),
        Inline,
    }
    let (mode, mode_error) = match kind {
        ModuleDirectiveKind::Load => (
            OperandMode::Path(ModulePathKind::File),
            modifiers
                .iter()
                .find(|m| m.name.as_str() == "string")
                .map(|m| (m.span, "UNSUPPORTED", "`#load` does not support `,string`")),
        ),
        ModuleDirectiveKind::Import => {
            // A second source mode must never turn inline text into a disk
            // lookup (or a file name into code), regardless of ordering.
            let mut modes = modifiers.iter().filter_map(|m| {
                let mode = match m.name.as_str() {
                    "file" => OperandMode::Path(ModulePathKind::File),
                    "dir" => OperandMode::Path(ModulePathKind::Directory),
                    "string" => OperandMode::Inline,
                    _ => return None,
                };
                Some((mode, m.span))
            });
            let mode = modes
                .next()
                .map_or(OperandMode::Path(ModulePathKind::Named), |(mode, _)| mode);
            let error = modes.next().map(|(_, span)| {
                (
                    span,
                    "EXPECTED",
                    "conflicting `#import` modifiers; use only one of `,file`, `,dir` or `,string`",
                )
            });
            (mode, error)
        },
    };
    let (path, groups) = tree.module_operand(
        operands.first().copied(),
        jai_parse::ModulePathMode::Literal,
    );
    let inline = matches!(mode, OperandMode::Inline);
    let path_token = path.and_then(|id| match tree.node(id) {
        V::Literal { token }
            if source.input.tokens.kind(token) == K::String
                || (inline && source.input.tokens.kind(token) == K::HereString) =>
        {
            Some(token)
        },
        _ => None,
    });
    let operand_range = path.map_or_else(
        || {
            let end = tree.span(id).end;
            TextRange { start: end, end }
        },
        |operand| tree.span(operand),
    );
    // These are request errors, not file-wide parser errors: quotes and
    // unselected branches retain the written syntax without acquiring source.
    let rejected_operand = mode_error
        .or_else(|| {
            (inline && path_token.is_none()).then_some((
                operand_range,
                "EXPECTED",
                "`#import,string` requires literal Jai source text",
            ))
        })
        .map(|(range, code, message)| jai_core::Diag {
            location: Some((source.input.file, range)),
            severity: jai_core::DiagSeverity::Error,
            code,
            message: message.into(),
            label: None,
            notes: Vec::new(),
        })
        .or_else(|| {
            path_token
                .and_then(|token| source.input.tokens.rejection(token))
                .cloned()
        })
        .or_else(|| {
            if path_token.is_some() || !modifiers.is_empty() {
                return None;
            }
            let (directive, expected) = match kind {
                ModuleDirectiveKind::Import => ("#import", "module name"),
                ModuleDirectiveKind::Load => ("#load", "file path"),
            };
            let mut notes = Vec::new();
            if let Some(operand) = path
                && let V::Name {
                    token,
                    backticks: 0,
                } = tree.node(operand)
            {
                let name = String::from_utf8_lossy(source.text(token));
                notes.push(jai_core::DiagNote::help(format!(
                    "write `{directive} {name:?};`"
                )));
            }
            Some(jai_core::Diag {
                location: Some((source.input.file, operand_range)),
                severity: jai_core::DiagSeverity::Error,
                code: "EXPECTED",
                message: format!("expected a quoted {expected} after `{directive}`"),
                label: None,
                notes,
            })
        })
        .map(Box::new);
    let operand = if let Some(diag) = rejected_operand {
        Err(diag)
    } else {
        Ok(path_token.and_then(|token| {
            use jai_parse::literal::{decode_here_string_literal, decode_string_literal};
            let spelling = source.text(token);
            let bytes = if source.input.tokens.kind(token) == K::HereString {
                decode_here_string_literal(spelling)?
            } else {
                decode_string_literal(spelling).ok()?
            };
            Some(match mode {
                OperandMode::Inline => ModuleDirectiveOperand::Inline {
                    bytes: bytes.into(),
                    range: operand_range,
                },
                OperandMode::Path(kind) => ModuleDirectiveOperand::Path(ModuleDirectivePath {
                    kind,
                    token: token.index(),
                    value: String::from_utf8(bytes).ok()?,
                }),
            })
        }))
    };
    let argument_groups = groups
        .enumerate()
        .map(|(index, group)| {
            let range = group.range;
            let arguments = tree
                .list(group.arguments)
                .map(|arg| {
                    let (name, value) = match tree.node(arg) {
                        V::Binary {
                            op: K::Eq,
                            left,
                            right,
                        } => (source.node_name(tree, left).map(|name| name.symbol), right),
                        _ => (None, arg),
                    };
                    ModuleArgument {
                        name,
                        value: expr_anchor(tree.span(value)),
                        range: tree.span(arg),
                    }
                })
                .collect();
            ModuleArgumentGroup {
                kind: if index == 0 {
                    ModuleParameterGroup::Instance
                } else {
                    ModuleParameterGroup::Program
                },
                range,
                arguments,
            }
        })
        .collect();
    Some(ModuleDirectiveSite {
        owner: source.anchor(tree, owner),
        directive_token: token.index(),
        kind,
        range: tree.span(id),
        operand,
        modifiers,
        argument_groups,
        conditional_branches: guards.into_iter().collect(),
    })
}

/// Keep dependent defaults on the instance. For a closed expression such as
/// `Mode.READ | Mode.WRITE`, the normal declaration checker can infer its type
/// using just the provider's common names, without guessing an enum from a dot.
fn shared_parameter_header(
    source: &Source,
    syntax: SyntaxAnchor,
    common: &rustc_hash::FxHashSet<SymId>,
) -> bool {
    let Some((tree, id)) = source.outline_node(syntax) else {
        return false;
    };
    let V::Declaration { declaration, .. } = tree.node(id) else {
        return false;
    };
    if declaration.ty.is_some() {
        return true;
    }
    let Some(root) = tree.list(declaration.values).next() else {
        return false;
    };
    let mut pending = SmallVec::<[_; 4]>::from_slice(&[root]);
    let mut anchored = false;
    while let Some(id) = pending.pop() {
        match tree.node(id) {
            V::Aggregate {
                keyword: K::Enum | K::EnumFlags,
                ..
            } => anchored = true,
            V::Name { .. }
                if source
                    .node_name(tree, id)
                    .is_some_and(|n| common.contains(&n.symbol)) =>
            {
                anchored = true
            },
            V::Group { inner } | V::Unary { value: inner, .. } => pending.push(inner),
            V::Member { base, .. } => pending.extend(base),
            V::Binary { left, right, .. } => pending.extend([left, right]),
            V::Literal { .. } => {},
            _ => return false,
        }
    }
    anchored
}

fn parameter_site(ctx: &At<'_>, owner: NodeId, id: NodeId) -> Option<ModuleParametersSite> {
    let (source, tree) = (ctx.source, ctx.tree);
    let V::Directive { token, values } = tree.node(id) else {
        return None;
    };
    let (groups, common) = tree.module_parameter_parts(values);
    let common = ctx.branch.is_none()
        && common
            .is_some_and(|body| matches!(tree.node(body), V::Block { items } if !items.is_empty()));
    let groups = groups
        .enumerate()
        .map(|(index, (_, values))| {
            let mut earlier = rustc_hash::FxHashSet::default();
            let mut parameters = Vec::new();
            for id in tree.list(values) {
                let V::Declaration { declaration, .. } = tree.node(id) else {
                    continue;
                };
                let initializer = tree.list(declaration.values).next();
                let default = initializer.map(|id| expr_anchor(tree.span(id)));
                let header = match declaration.ty {
                    _ if ctx.branch.is_some() => None,
                    Some(ty)
                        if matches!(tree.node(ty), V::PolyRestriction {
                            interface: true,
                            ..
                        }) =>
                    {
                        Some(ModuleParameterHeader::Interface)
                    },
                    Some(ty) => {
                        let span = tree.span(ty);
                        let tokens = &source.input.tokens;
                        // A pattern containing a $ binder isn't a concrete type.
                        // Keep inline enum identities on the physical provider:
                        // member declarations may shadow earlier parameter names.
                        if tokens
                            .ids_in(span)
                            .any(|t| matches!(tokens.kind(t), K::Dollar | K::DollarDollar))
                        {
                            None
                        } else if !matches!(tree.node(ty), V::Aggregate {
                            keyword: K::Enum | K::EnumFlags,
                            ..
                        }) && source
                            .lexical_inputs(span)
                            .any(|name| name.is_none_or(|name| earlier.contains(&name)))
                        {
                            Some(ModuleParameterHeader::Dependent(outline_anchor(id)))
                        } else {
                            Some(ModuleParameterHeader::Shared(outline_anchor(id)))
                        }
                    },
                    None if common => Some(ModuleParameterHeader::Shared(outline_anchor(id))),
                    None => None,
                };
                for name in tree.list(declaration.targets) {
                    let Some(name) = source.node_name(tree, target_place(tree, name)) else {
                        continue;
                    };
                    earlier.insert(name.symbol);
                    parameters.push(ModuleParameter {
                        name: name.symbol,
                        header,
                        default,
                        range: tree.span(id),
                    });
                }
            }
            ModuleParameterGroupSite {
                kind: if index == 0 {
                    ModuleParameterGroup::Instance
                } else {
                    ModuleParameterGroup::Program
                },
                parameters,
            }
        })
        .collect();
    Some(ModuleParametersSite {
        branch: ctx.branch,
        owner: outline_anchor(owner),
        directive_token: token.index(),
        range: tree.span(id),
        common,
        groups,
    })
}

fn scope_visibility(kind: K) -> Option<ScopeVisibility> {
    match kind {
        K::DirScopeFile => Some(ScopeVisibility::File),
        K::DirScopeModule => Some(ScopeVisibility::Module),
        K::DirScopeExport => Some(ScopeVisibility::Export),
        _ => None,
    }
}

fn mandatory(kind: K) -> Option<MandatoryKind> {
    Some(match kind {
        K::DirRun => MandatoryKind::Run(ResultUse::Prefix(0)),
        K::DirAssert => MandatoryKind::Assert,
        K::DirAddContext => MandatoryKind::ContextContribution,
        K::DirEntryPoint | K::DirProgramExport => MandatoryKind::ProgramExport,
        K::DirPlaceholder => MandatoryKind::Placeholder,
        K::DirPokeName => MandatoryKind::Poke,
        K::DirLoad => MandatoryKind::Load,
        K::DirImport => MandatoryKind::Import,
        K::DirModuleParameters => MandatoryKind::ModuleParameters,
        K::DirInsert | K::DirRunAndInsert => MandatoryKind::Insert,
        _ => return None,
    })
}

impl IrFile {
    /// Authored declaration up to (but not including) the procedure,
    /// aggregate or #module_parameters body. Never replay a body.
    pub fn declaration_header(&self, syntax: SyntaxAnchor) -> Option<TextRange> {
        let (tree, owner) = self.source.outline_node(syntax)?;
        let item = match tree.node(owner) {
            V::Using { target, .. } => target,
            _ => owner,
        };
        let body = match tree.node(item) {
            V::Directive { values, .. } => tree.module_parameter_parts(values).1,
            V::Declaration { declaration, .. } => {
                tree.list(declaration.values)
                    .next()
                    .and_then(|value| match tree.node(value) {
                        V::Procedure { signature, .. } => signature.body,
                        V::Aggregate { parts, .. } => Some(parts.body),
                        _ => None,
                    })
            },
            _ => None,
        };
        let mut span = tree.span(owner);
        if let Some(body) = body {
            span.end = tree.span(body).start;
        }
        Some(span)
    }

    /// Bytes between the token before an outline item and the item itself.
    pub fn leading_trivia(&self, start: u32) -> TextRange {
        let tokens = &self.source.input.tokens;
        let end = start;
        let start = tokens
            .ids_in(TextRange { start: 0, end })
            .next_back()
            .map_or(0, |id| tokens.span(id).end);
        TextRange { start, end }
    }

    /// Parsed condition and optional case label for an outline guard. The
    /// label excludes the first declaration in a colon-form case.
    pub fn guard_syntax(
        &self,
        guard: ConditionalBranchRef,
    ) -> Option<(&OwnedParsed, NodeId, Option<TextRange>)> {
        let (tree, id) = self.source.outline_node(guard.owner)?;
        let V::Conditional { branches, .. } = tree.node(id) else {
            return None;
        };
        let label = if let ConditionalBranch::Case(index) = guard.branch {
            let V::Block { items } = tree.node(branches.yes?) else {
                return None;
            };
            Some(
                self.source
                    .case_items(items)
                    .find_map(|(id, item)| match item {
                        CaseItem::Label { ordinal, body, .. } if ordinal == index => {
                            let mut span = tree.span(id);
                            if let Some(body) = body {
                                span.end = tree.span(body).start;
                            }
                            Some(span)
                        },
                        _ => None,
                    })?,
            )
        } else {
            None
        };
        Some((&self.source.input, branches.condition, label))
    }
}
