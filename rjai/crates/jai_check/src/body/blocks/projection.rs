//! Evaluate a demanded spelling at a forward declaration's source position.
//! Temporary rows and slots roll back. Only a selected namespace delta or an
//! immutable import continuation can survive this visit.

mod views;

use views::GuardedViews;

use super::*;

/// The explicitly written result of a scalar cast is available before its
/// runtime initializer. Evaluating the operand here would advance effects.
fn cast_annotation(ir: &Fragment, decl: jai_ir::LocalDeclId) -> Option<jai_ir::LocalTypeId> {
    let declaration = ir.declaration(decl);
    if declaration.kind != DeclarationKind::Inferred || declaration.targets.len() != 1 {
        return None;
    }
    let Initializer::Values(list) = declaration.initializer else {
        return None;
    };
    let mut values = ir.list(list);
    if values.len() == 1
        && let ExprView::Cast { ty: Some(ty), .. } = ir.expr(values.next()?)
        && matches!(ir.ty(ty), jai_ir::TypeExprView::Named { .. })
    {
        return Some(ty);
    }
    None
}

/// A prefix contains namespace facts only. Runtime declarations supply
/// shadows, not storage or a reason to run their initializers.
#[derive(Default)]
pub(in super::super) struct Projection {
    // Selected constants whose reads outlived their temporary selection block.
    needed: FxHashSet<LocalStmtId>,
    position: Option<LocalPrefix>,
    container: Option<StmtRef>,
    // Only a namespace read searches by spelling. Replaying a known
    // declaration must not select unrelated providers of the same name.
    target: Option<PrefixDemand>,
    base: Option<(LocalImportLayer, usize)>,
    // Only the owning block can reserve an insertion predecessor.
    root: Option<usize>,
    splice: Option<jai_ir::LocalDirectiveId>,
    splices: FxHashMap<jai_ir::LocalDirectiveId, SpliceDemand>,
    skipped: FxHashSet<LocalStmtId>,
    // Knowledge local to this projection. An unselected arm can bound the
    // possible outputs, but must never contribute any input demands.
    selected: FxHashMap<LocalStmtId, Selection>,
    views: GuardedViews,
    replan: bool,
    inputs: Inputs,
    reached: bool,
}

/// Inputs to the left of the current planning position. A name already
/// needed at an earlier cut is not necessarily available at a later one.
#[derive(Default)]
struct Inputs {
    // Keep preceding views for opaque syntax or an unreserved insertion.
    opaque: bool,
    arguments: FxHashSet<SymId>,
}

/// The names needed *after* this splice are distinct from inputs its
/// selected code needs *before* it. Inputs grow until selection settles.
#[derive(Default)]
struct SpliceDemand {
    outputs: FxHashSet<SymId>,
    inputs: FxHashSet<SymId>,
    opaque: bool,
}

#[derive(Clone, Copy)]
enum Selection {
    Arm(Option<LocalStmtId>),
    Cases(StaticCases),
}

/// Only immutable import snapshots can outlive a rolled-back prefix.
/// The enclosing LocalBlock owns both the cursor and this continuation.
pub(super) struct SuspendedPrefix {
    demand: (LocalPrefix, SymId),
    work: SmallVec<[LocalStmtId; 4]>,
    next: usize,
    view: Option<ScopeId>,
    projection: Projection,
}

#[derive(Clone, Copy)]
pub(super) enum PrefixDemand {
    Read(LocalPrefix, SymId),
    Constant(StmtRef),
    Procedure(LocalProcRef),
}

impl PrefixDemand {
    fn fragment(self) -> FragmentId {
        match self {
            Self::Read(key, _) => key.site.fragment,
            Self::Constant(site) => site.fragment,
            Self::Procedure(site) => site.fragment,
        }
    }

    fn matches(self, id: LocalStmtId, view: StmtView) -> bool {
        match self {
            Self::Read(key, _) => key.site.id == id,
            Self::Constant(site) => site.id == id,
            Self::Procedure(site) => matches!(view, StmtView::Decl { decl } if decl == site.decl),
        }
    }
}

impl Projection {
    fn reset(&mut self) {
        self.reached = false;
        self.inputs.arguments.clear();
        self.skipped.clear();
        self.views.reset();
        self.inputs.opaque = false;
        self.replan = false;
    }

    fn requires(&self, ir: &Fragment, contribution: &Contribution) -> bool {
        if !self.inputs.opaque && self.inputs.arguments.is_empty() {
            return false;
        }
        let needs_view = |filter: &UsingFilter| match filter {
            UsingFilter::Only(names) => !names.is_disjoint(&self.inputs.arguments),
            _ => self
                .inputs
                .arguments
                .iter()
                .any(|name| filter.permits(*name)),
        };
        self.inputs.opaque
            || match contribution {
                Contribution::View { filter, .. } => needs_view(filter),
                Contribution::Declaration(decl, view) => {
                    view.as_ref().is_some_and(needs_view)
                        || ir
                            .declaration(*decl)
                            .targets
                            .iter()
                            .any(|target| match target {
                                jai_ir::DeclTarget::Bind { name, .. } => {
                                    self.inputs.arguments.contains(&name.symbol)
                                },
                                _ => true,
                            })
                },
                Contribution::Insertion | Contribution::Unbounded => true,
            }
    }

    // Selected values can remain pending in their original fragment. A
    // temporary index or child fragment cannot outlive this traversal.
    fn materialize(&self, ir: &Fragment, decl: jai_ir::LocalDeclId) -> bool {
        let declaration = ir.declaration(decl);
        declaration.kind == DeclarationKind::Constant
            && (self.root.is_none() || !matches!(declaration.initializer, Initializer::Values(_)))
            && declaration.targets.iter().any(|target| match target {
                jai_ir::DeclTarget::Bind { name, .. } => {
                    name.backticks == 0 && self.inputs.arguments.contains(&name.symbol)
                },
                _ => false,
            })
    }
}

impl Inputs {
    fn syntax_inputs(&mut self, ir: &Fragment, span: TextRange) {
        for input in ir.lexical_inputs(span) {
            let Some(name) = input else {
                self.opaque = true;
                return;
            };
            self.arguments.insert(name);
        }
    }

    // The type annotation contributes lexical reads for both constants
    // and storage. A runtime initializer contributes none.
    fn annotation_inputs(&mut self, ir: &Fragment, decl: jai_ir::LocalDeclId) {
        if let Some(ty) = cast_annotation(ir, decl) {
            self.syntax_inputs(ir, ir.type_span(ty));
        }
        for target in &ir.declaration(decl).targets {
            if let jai_ir::DeclTarget::Bind { ty: Some(ty), .. } = *target {
                self.syntax_inputs(ir, ir.type_span(ty));
            }
        }
    }

    /// Selectors and named argument labels are not lexical reads. Preserve a
    /// conservative bound for syntax whose operands are still opaque.
    fn guard_inputs(&mut self, checker: &BodyChecker<'_, '_>, expr: LocalExprId) {
        let ir = checker.fragment;
        let mut work = SmallVec::<[_; 4]>::from_slice(&[expr]);
        while let Some(expr) = work.pop() {
            match ir.expr(expr) {
                ExprView::Ident { symbol, backticks } => {
                    if backticks == 0 && checker.direct_constant(symbol) {
                        continue;
                    }
                    self.arguments.insert(symbol);
                },
                ExprView::Literal { .. } => {},
                ExprView::Member { base, .. } => work.extend(base),
                ExprView::Unary { value, .. } => work.push(value),
                ExprView::Binary { lhs, rhs, .. } => work.extend([lhs, rhs]),
                ExprView::Index { base, indices } => {
                    work.push(base);
                    work.extend(ir.list(indices));
                },
                ExprView::Call { callee, args, .. } => {
                    work.push(callee);
                    work.extend(ir.list(args).map(|arg| arg.value));
                },
                ExprView::Builtin { args, .. } => work.extend(ir.list(args).map(|arg| arg.value)),
                ExprView::Directive { directive }
                    if matches!(
                        ir.directive(directive).kind,
                        jai_ir::DirectiveKind::Insert | jai_ir::DirectiveKind::RunAndInsert
                    ) =>
                {
                    self.opaque = true;
                    return;
                },
                ExprView::Directive { directive }
                    if ir.list(ir.directive(directive).arguments).next().is_some() =>
                {
                    work.extend(ir.list(ir.directive(directive).arguments));
                },
                _ => self.syntax_inputs(ir, ir.expr_span(expr)),
            }
        }
    }
}

impl BodyChecker<'_, '_> {
    // Direct scalar values at this level shadow all promotions. Procedures
    // and aliases can still join the family; keep their possible inputs.
    fn direct_constant(&self, symbol: SymId) -> bool {
        let draft = &self.draft;
        if let Some(&index) = draft.visible.get(&symbol)
            && index >= draft.scope_start
            && let LocalName::Storage(slot, _) = *draft.binding_at(index)
            && matches!(draft.local_values[slot.index()], LocalValue::Constant(..))
        {
            !matches!(
                self.pool().type_view(draft.locals[slot.index()].ty),
                TypeView::Procedure(_) | TypeView::ProcedureTemplate { .. }
            )
        } else {
            false
        }
    }

    pub(super) fn publish_prefix(
        &mut self,
        key: LocalPrefix,
        requested: Option<SymId>,
    ) -> Checked<()> {
        let publication = self
            .world
            .publish_local_prefix(key, self.import_layer(), requested);
        if matches!(publication, Err(WaitTarget::PublishLocalPrefix(..))) {
            // Publish the actual same-level delta: inactive arms and nested
            // braces leave no bindings. The original projection already owns
            // everything committed before reservation, including forward names.
            let bound = self.world.prefix_footprint(key).expect("reserved prefix");
            let mut level = LocalLevel::default();
            // A text insertion continues the receiving level. Imports already
            // compose through the splice, so include its direct names too.
            let owner = bound
                .container
                .map_or(self.fragment_id, |stmt| stmt.fragment);
            let mut depth = 0;
            let mut fragment = self.fragment_id;
            let mut draft = &*self.draft;
            loop {
                let outer = fragment == owner || draft.splice.is_none();
                let start = if outer {
                    bound.start
                } else {
                    draft.scope_start
                };
                for (index, change) in draft.lexical.iter().enumerate().skip(start) {
                    let LexicalChange::Name(name, ..) = change else {
                        continue;
                    };
                    if requested.is_some_and(|symbol| symbol != *name)
                        || draft.visible.get(name) != Some(&index)
                    {
                        continue;
                    }
                    self.capture_prefix_chain(
                        (depth, fragment, draft),
                        *name,
                        index,
                        start,
                        &mut level,
                    );
                }
                if outer {
                    break;
                }
                depth += 1;
                let frame = self.frames[self.frames.len() - usize::from(depth)];
                fragment = frame.fragment;
                draft = frame.draft;
            }
            if !level.direct.is_empty() || !level.promoted.is_empty() {
                self.draft.local_admission = Some(LocalAdmission {
                    levels: vec![level],
                    ..LocalAdmission::default()
                });
            }
        }
        self.fact(self.fragment.stmt_span(key.site.id), publication)
    }

    /// Only admitted facts survive: neither the caller's cursor nor runtime
    /// code advances past a blocked statement.
    pub(super) fn produce_prefix(&mut self, demand: PrefixDemand, end: usize) -> Checked<()> {
        let root = self.draft.local_blocks.len();
        let durable = self.frames.is_empty()
            && self.draft.identity.is_some()
            && self.draft.progress.len() == self.draft.local_blocks.len();
        let base = self.draft.lexical.len();
        let read = match demand {
            PrefixDemand::Read(key, name) => Some((key, name)),
            _ => None,
        };
        // A regular read stops at `end` in the durable block. All other
        // demands have an exact endpoint inside its last contribution.
        let target = match read {
            Some((key, _))
                if self
                    .world
                    .prefix_footprint(key)
                    .is_none_or(|bound| bound.container.is_none()) =>
            {
                None
            },
            _ => Some(demand),
        };
        let previous = self.import_layer();
        let block = self.current_block();
        let park = read.filter(|_| durable && base == block.committed);
        let (work, mut projection, mut next, mut view) = if let Some(state) = block
            .suspended
            .take()
            .filter(|state| Some(state.demand) == park)
        {
            (state.work, state.projection, state.next, state.view)
        } else {
            let work: SmallVec<[_; 4]> = block.contributions[block.cursor.min(end)..end]
                .iter()
                .copied()
                .collect();
            let projection = Projection {
                position: read.map(|(key, _)| key),
                root: Some(root),
                target,
                base: Some((previous, base)),
                replan: true,
                ..Projection::default()
            };
            (work, projection, 0, None)
        };
        loop {
            if projection.replan {
                projection.reset();
                if let Some((_, name)) = read
                    && target.is_none()
                {
                    projection.inputs.arguments.insert(name);
                }
                self.plan_projection(work.iter().rev().copied(), &mut projection)?;
                next = 0;
                view = None;
            }
            let mark = self.draft.checkpoint();
            let depth = mark.blocks;
            projection.reached = false;
            let mut can_park = park.is_some();
            if let Some(scope) = view {
                self.enter_import(scope);
            }
            let result = (|| {
                while let Some(&id) = work.get(next) {
                    let start = self.draft.lexical.len();
                    projection.container = Some(StmtRef {
                        fragment: self.fragment_id,
                        id,
                    });
                    self.prefix_statement(id, &mut projection)?;
                    if projection.replan {
                        return Ok(());
                    }
                    can_park = can_park
                        && self.draft.locals.len() == mark.locals
                        && self.draft.pending_exports.len() == mark.exports
                        && self.draft.lexical[start..]
                            .iter()
                            .all(|change| matches!(change, LexicalChange::Import(_)));
                    if can_park && start != self.draft.lexical.len() {
                        view = self.draft.import_scope;
                    }
                    next += 1;
                    if projection.reached {
                        break;
                    }
                }
                if let Some((key, name)) = read
                    && target.is_none()
                {
                    self.publish_prefix(key, Some(name))?;
                }
                Ok(())
            })();
            self.draft.rollback(mark);
            if can_park
                && let Some(demand) = park
                && next < work.len()
                && matches!(result, Err(CheckError::Wait(..)))
            {
                self.current_block().suspended = Some(Box::new(SuspendedPrefix {
                    demand,
                    work,
                    next,
                    view,
                    projection,
                }));
                return result;
            }
            if !self.repeat_projection(&mut projection, depth, result)? {
                return Ok(());
            }
        }
    }

    // A selected constant may be read after its temporary block has gone.
    // Retry in this fragment, never transfer a statement ID to a caller frame.
    fn repeat_projection(
        &self,
        projection: &mut Projection,
        depth: usize,
        result: Checked<()>,
    ) -> Checked<bool> {
        if let Err(CheckError::Forward {
            frame,
            block,
            stmt,
            name,
        }) = result
            && frame == self.frames.len()
            && block > depth
        {
            if !projection.needed.insert(stmt) {
                return Err(invalid(
                    self.fragment.stmt_span(stmt),
                    format!("cyclic local constant initializer involving {name}"),
                ));
            }
            projection.replan = true;
            return Ok(true);
        }
        result.map(|()| projection.replan)
    }

    fn insertions(&self, view: StmtView) -> SmallVec<[jai_ir::LocalDirectiveId; 1]> {
        let ir = self.fragment;
        let mut sites = SmallVec::new();
        match view {
            StmtView::Directive { directive } => sites.push(directive),
            StmtView::Expr { values } => {
                for expr in ir.list(values) {
                    if let ExprView::Directive { directive } = ir.expr(expr)
                        && matches!(
                            ir.directive(directive).kind,
                            jai_ir::DirectiveKind::Insert | jai_ir::DirectiveKind::RunAndInsert
                        )
                    {
                        sites.push(directive);
                    }
                }
            },
            _ => unreachable!("insertion contribution"),
        }
        sites
    }

    fn plan_splice(&self, id: jai_ir::LocalDirectiveId, projection: &mut Projection) {
        // The operand and scope are read before admission, not by the
        // generated fragment. Only earlier sites can supply those names.
        let splice = projection.splices.entry(id).or_default();
        splice.outputs.clone_from(&projection.inputs.arguments);
        projection.inputs.opaque |= splice.opaque;
        projection.inputs.arguments.extend(
            splice
                .inputs
                .iter()
                .copied()
                .filter(|&symbol| !self.direct_constant(symbol)),
        );
        let directive = self.fragment.directive(id);
        if let jai_ir::DirectivePayload::Insert {
            scope: Ok(jai_ir::InsertScope::Target(expr)),
            ..
        } = directive.payload
        {
            projection.inputs.guard_inputs(self, expr);
        }
        for expr in self.fragment.list(directive.arguments) {
            projection.inputs.guard_inputs(self, expr);
        }
    }

    /// Follow the generated fragment's issuing directive, never the source
    /// offsets of rendered Code. Each inline draft plans only its own sites.
    fn next_insertion(&self, mut fragment: FragmentId) -> Option<jai_ir::LocalDirectiveId> {
        while fragment != self.fragment_id {
            let site = match self.world.signature_fragment(fragment)?.origin() {
                jai_ir::FragmentOrigin::InsertText { site }
                | jai_ir::FragmentOrigin::InsertCode { site, .. } => site,
                _ => return None,
            };
            if site.fragment == self.fragment_id {
                return Some(jai_ir::LocalDirectiveId::from_u32(site.index));
            }
            fragment = site.fragment;
        }
        None
    }

    /// Trace potential contributors backwards, then check only selected
    /// contributions in source order. A guard may itself need an earlier view.
    fn plan_projection(
        &self,
        statements: impl Iterator<Item = LocalStmtId>,
        projection: &mut Projection,
    ) -> Checked<bool> {
        let mut any = false;
        let local = projection
            .target
            .filter(|t| t.fragment() == self.fragment_id);
        let via = projection
            .target
            .and_then(|t| self.next_insertion(t.fragment()));
        let exact = |id, view| {
            local.is_some_and(|t| t.matches(id, view))
                || via.is_some_and(|directive| match view {
                    StmtView::Directive { directive: d } => d == directive,
                    StmtView::Expr { .. } => self.insertions(view).contains(&directive),
                    _ => false,
                })
        };
        for id in statements {
            let span = self.statement_span(id)?;
            let ir = self.fragment;
            let view = ir.stmt(id);
            // Walk backwards: the queried spelling becomes live exactly at
            // the cut, not in any following statement in the same arm.
            if let Some(PrefixDemand::Read(key, name)) = local
                && key.site.id == id
            {
                projection.inputs.arguments.insert(name);
                any = true;
                continue;
            }
            let relevant = match view {
                StmtView::If(node) if node.phase == EvalPhase::CompileTime => {
                    let relevant = match projection.selected.get(&id).copied() {
                        Some(Selection::Cases(selected)) => {
                            let body = node.yes.expect("checked static switch");
                            let statements: SmallVec<[_; 4]> =
                                selected.statements(ir, body).collect();
                            self.plan_projection(statements.into_iter().rev(), projection)?
                        },
                        Some(Selection::Arm(None)) => false,
                        Some(Selection::Arm(Some(arm))) => {
                            if let StmtView::Block { statements } = ir.stmt(arm) {
                                self.plan_projection(ir.list(statements).rev(), projection)?
                            } else {
                                self.plan_projection(std::iter::once(arm), projection)?
                            }
                        },
                        None => self.any_contribution(id, view, |stmt, leaf| {
                            exact(stmt, leaf) || projection.requires(ir, &self.contribution(leaf))
                        }),
                    };
                    // An open view is not proof of a hit. Defer the guard's
                    // inputs until replay can see the operand at this cut.
                    let deferred = relevant
                        && !node.is_switch
                        && node.no.is_none()
                        && !projection.selected.contains_key(&id)
                        && !projection.inputs.opaque
                        && node.yes.is_some_and(|arm| {
                            projection.views.defer(
                                self,
                                id,
                                arm,
                                &projection.inputs.arguments,
                                exact,
                            )
                        });
                    if relevant
                        && !deferred
                        && let Some(cond) = node.condition
                    {
                        projection.inputs.guard_inputs(self, cond);
                    }
                    // Selection checks every label, even on an inactive case.
                    if relevant
                        && node.is_switch
                        && let Some(body) = node.yes
                        && let StmtView::Block { statements } = ir.stmt(body)
                    {
                        for stmt in ir.list(statements) {
                            if let StmtView::Case { values, .. } = ir.stmt(stmt) {
                                for value in ir.list(values) {
                                    projection.inputs.guard_inputs(self, value);
                                }
                            }
                        }
                    }
                    relevant
                },
                StmtView::SuppressCheck { body, .. } => {
                    self.plan_projection(std::iter::once(body), projection)?
                },
                _ if self.contributes(view) => {
                    let leaf = self.contribution(view);
                    let needed = exact(id, view) || projection.requires(ir, &leaf);
                    if needed {
                        match leaf {
                            Contribution::View { operand, .. } => {
                                projection.inputs.arguments.insert(operand);
                            },
                            Contribution::Insertion => {
                                // Without a reserved predecessor, admission uses the live
                                // import scope. Dropping views changes insertion identity
                                // and can run a generated guard twice. This does not tell
                                // earlier fragments which constants to materialize.
                                projection.inputs.opaque |= self.literal_splice(id).is_none();
                                for directive in self.insertions(view).into_iter().rev() {
                                    self.plan_splice(directive, projection);
                                }
                            },
                            Contribution::Declaration(decl, _) => {
                                projection.inputs.annotation_inputs(ir, decl);
                                if ir.declaration(decl).kind == DeclarationKind::Constant
                                    && let Initializer::Values(list) =
                                        ir.declaration(decl).initializer
                                {
                                    for expr in ir.list(list) {
                                        projection.inputs.guard_inputs(self, expr);
                                    }
                                }
                                // Procedures and aggregates read at their declaration
                                // positions. Neither a binding nor a field label is an input.
                            },
                            Contribution::Unbounded => {
                                if let StmtView::Using { using } = ir.stmt(id)
                                    && let jai_ir::UsingOperand::Declaration(decl) =
                                        ir.using(using).operand
                                    && ir.declaration(decl).kind != DeclarationKind::Constant
                                {
                                    projection.inputs.annotation_inputs(ir, decl);
                                    for filter in &ir.using(using).filters {
                                        projection.inputs.syntax_inputs(ir, filter.span);
                                    }
                                } else {
                                    projection.inputs.syntax_inputs(ir, span);
                                }
                            },
                        }
                    }
                    needed
                },
                _ => false,
            };
            if !relevant {
                projection.skipped.insert(id);
            }
            any |= relevant;
        }
        Ok(any)
    }

    fn project_storage(
        &mut self,
        decl: jai_ir::LocalDeclId,
        using: Option<&jai_ir::Using>,
        span: TextRange,
    ) -> Checked<()> {
        let ir = self.fragment;
        for target in &ir.declaration(decl).targets {
            if let jai_ir::DeclTarget::Bind { name, ty, .. } = *target
                && name.backticks == 0
            {
                let receiver = if let Some(ty) = ty.or_else(|| cast_annotation(ir, decl)) {
                    RuntimeReceiver::Typed(ReceiverType::Concrete(self.annotation(ty)?.ty))
                } else {
                    RuntimeReceiver::Unavailable(name.symbol)
                };
                self.draft
                    .bind_name(name.symbol, LocalName::Projected(receiver));
                if let (Some(using), RuntimeReceiver::Typed(ty)) = (using, receiver) {
                    let ty = ty.resolve(self, span)?;
                    self.bind_using_receiver(ty, None, span, Some(using))?;
                }
            }
        }
        Ok(())
    }

    // When the only possible output is one view, reaching this guard has
    // already proved its relevance. No earlier omission can matter if the
    // whole pending interval excludes its operand.
    fn independent_view(&self, arm: LocalStmtId, projection: &Projection) -> bool {
        let Some(key) = projection.position else {
            return false;
        };
        let id = match self.fragment.stmt(arm) {
            StmtView::Block { statements } => {
                let mut members = self.fragment.list(statements);
                if members.len() != 1 {
                    return false;
                }
                members.next().expect("one statement")
            },
            _ => arm,
        };
        let StmtView::Using { using } = self.fragment.stmt(id) else {
            return false;
        };
        let using = self.fragment.using(using);
        let jai_ir::UsingOperand::Expr(Some(expr)) = using.operand else {
            return false;
        };
        let ExprView::Ident { symbol, .. } = self.fragment.expr(expr) else {
            return false;
        };
        using
            .filters
            .iter()
            .all(|filter| matches!(filter.value, jai_ir::UsingFilterValue::Names(_)))
            && self
                .world
                .prefix_footprint(key)
                .is_some_and(|bound| !bound.may_supply(symbol))
    }

    pub(super) fn prefix_statement(
        &mut self,
        id: LocalStmtId,
        projection: &mut Projection,
    ) -> Checked<()> {
        if projection.skipped.contains(&id) {
            projection.views.omit(self, id);
            return Ok(());
        }
        let span = self.statement_span(id)?;
        let ir = self.fragment;
        if let Some(directive) = self.literal_splice(id) {
            let scope = self.projected_position(id, projection)?;
            projection.splice = Some(directive);
            let result = self.project_insertion(directive, scope, projection);
            projection.splice = None;
            return result;
        }
        match ir.stmt(id) {
            StmtView::SuppressCheck { body, .. } => self.prefix_statement(body, projection)?,
            StmtView::If(node) if node.phase == EvalPhase::CompileTime => {
                match projection.selected.get(&id).copied() {
                    Some(Selection::Cases(selected)) => {
                        let body = node.yes.expect("checked static switch");
                        self.project_selected(|| selected.statements(ir, body), projection)?;
                    },
                    Some(Selection::Arm(None)) => {},
                    Some(Selection::Arm(Some(arm))) => {
                        if let StmtView::Block { statements } = ir.stmt(arm) {
                            self.project_selected(|| ir.list(statements), projection)?;
                        } else {
                            self.project_selected(|| std::iter::once(arm), projection)?;
                        }
                    },
                    None => {
                        if let Some(probe) = projection.views.deferred(id) {
                            if projection.views.excludes(self, probe)? {
                                projection.views.omit(self, id);
                                return Ok(());
                            }
                            projection.views.require(id);
                            if let Some(cond) = node.condition {
                                // Plan from this condition's own position, not from
                                // the union of inputs at the start of the block.
                                let mut guard = Inputs::default();
                                guard.guard_inputs(self, cond);
                                if guard.opaque
                                    || guard.arguments.iter().any(|&name| {
                                        !projection.inputs.arguments.contains(&name)
                                            || projection.views.may_shadow(self, cond, name)
                                    })
                                {
                                    projection.replan = true;
                                    return Ok(());
                                }
                            }
                        }
                        let selection = if node.is_switch {
                            Selection::Cases(self.static_cases(node, span)?)
                        } else {
                            Selection::Arm(self.static_arm(node, span)?)
                        };
                        projection.selected.insert(id, selection);
                        match selection {
                            Selection::Arm(None) => (),
                            Selection::Arm(Some(arm))
                                if node.no.is_none() && self.independent_view(arm, projection) =>
                            {
                                self.prefix_statement(id, projection)?;
                            },
                            _ => projection.replan = true,
                        }
                    },
                }
            },
            StmtView::Decl { decl } if ir.declaration(decl).kind != DeclarationKind::Constant => {
                self.project_storage(decl, None, span)?;
            },
            StmtView::Directive { directive }
                if ir.directive(directive).kind == jai_ir::DirectiveKind::Import =>
            {
                self.open_bare_import(directive, span)?
            },
            view @ (StmtView::Directive { .. } | StmtView::Expr { .. })
                if self.contributes(view) =>
            {
                for directive in self.insertions(view) {
                    projection.splice = Some(directive);
                    self.project_insertion(directive, None, projection)?;
                    projection.splice = None;
                    if projection.replan {
                        break;
                    }
                }
            },
            StmtView::Using { using } => {
                let using = ir.using(using);
                match using.operand {
                    jai_ir::UsingOperand::Expr(Some(expr)) => {
                        if let ExprView::Ident {
                            symbol,
                            backticks: 0,
                        } = ir.expr(expr)
                            && let Some(&LocalName::Projected(receiver)) =
                                self.draft.binding(symbol)
                        {
                            if let RuntimeReceiver::Typed(ty) = receiver {
                                let ty = ty.resolve(self, span)?;
                                self.bind_using_receiver(ty, None, span, Some(using))?;
                            }
                            return Ok(());
                        }
                        if !self.open_module_expr(id, expr, using, span)? {
                            self.stmt(id)?;
                        }
                    },
                    jai_ir::UsingOperand::Declaration(decl)
                        if ir.declaration(decl).kind != DeclarationKind::Constant =>
                    {
                        self.project_storage(decl, Some(using), span)?;
                    },
                    jai_ir::UsingOperand::Declaration(decl) => {
                        if self.current_block().early.contains(&id) {
                            self.promote_declaration(id, decl, using, span, None)?;
                        } else if self.deferred_declaration(decl) {
                            let position = self.projected_position(id, projection)?;
                            let slot = self.constant_at(id, decl, span, position)?;
                            self.promote_declaration(id, decl, using, span, slot)?;
                        } else {
                            self.stmt(id)?;
                        }
                    },
                    _ => {},
                }
            },
            _ => {},
        }
        Ok(())
    }

    pub(in super::super) fn project_splice(
        &mut self,
        root: jai_ir::List<LocalStmtId>,
        projection: &mut Projection,
    ) -> Checked<()> {
        // Forward sites belong to the child fragment. Resolve candidate
        // constants here: only materialized bindings can outlive its draft.
        let ir = self.fragment;
        let mut child = Projection {
            container: projection.container,
            target: projection.target,
            base: if self.draft.splice.is_some() {
                projection.base
            } else {
                Some((self.import_layer(), self.draft.lexical.len()))
            },
            ..Projection::default()
        };
        loop {
            child.reset();
            child.views.inherit(&projection.views);
            let site = projection
                .splices
                .get_mut(&projection.splice.expect("projecting insertion"))
                .expect("planned insertion");
            child.inputs.arguments.clone_from(&site.outputs);
            self.plan_projection(ir.list(root).rev(), &mut child)?;
            // A live parent promotion can win before syntax falls back to
            // the insertion anchor. Supply the actual inputs to that live
            // level before evaluating a guard in the child.
            let prior = site.inputs.len();
            site.inputs
                .extend(child.inputs.arguments.difference(&site.outputs).copied());
            projection.replan = site.inputs.len() != prior || (child.inputs.opaque && !site.opaque);
            site.opaque |= child.inputs.opaque;
            if projection.replan {
                return Ok(());
            }
            let mark = self.draft.checkpoint();
            let result = self.project_selected(|| ir.list(root), &mut child);
            if !self.repeat_projection(&mut child, mark.blocks, result)? {
                projection.reached = child.reached;
                if self.draft.splice.is_some() {
                    projection.views.merge(&mut child.views);
                }
                return Ok(());
            }
            self.draft.rollback(mark);
        }
    }

    // A selected declaration or literal splice is revisited in a fresh
    // temporary block. Keep one position for both early and source readers.
    fn projected_position(
        &mut self,
        id: LocalStmtId,
        projection: &Projection,
    ) -> Checked<Option<ScopeId>> {
        let key = self.prefix_key(id);
        let span = self.fragment.stmt_span(id);
        let prefix = self.world.local_prefix(key);
        if matches!(prefix, Err(WaitTarget::AdmitLocalPrefix(_))) {
            let depth = self.draft.local_blocks.len();
            if projection.root == Some(depth) {
                return self.forward_prefix(depth, id);
            }
            let (previous, start) = projection.base.expect("projection base");
            self.draft.local_admission = Some(LocalAdmission {
                prefix_footprint: Some(Box::new(PrefixFootprint {
                    previous,
                    start,
                    container: projection.container,
                    resolved: FxHashMap::default(),
                    direct: FxHashSet::default(),
                    views: vec![UsingFilter::All],
                })),
                ..LocalAdmission::default()
            });
        }
        self.fact(span, prefix)
    }

    fn project_declaration(
        &mut self,
        id: LocalStmtId,
        projection: &Projection,
        mode: StatementMode<'_>,
    ) -> Checked<()> {
        if let Some(decl) = self.indexed_declaration(id, self.fragment.stmt(id))
            && self.deferred_declaration(decl)
        {
            let position = self.projected_position(id, projection)?;
            let span = self.fragment.stmt_span(id);
            self.constant_at(id, decl, span, position)?;
            Ok(())
        } else {
            self.check_block_statement(id, mode)
        }
    }

    fn project_selected<I: Iterator<Item = LocalStmtId>>(
        &mut self,
        statements: impl Fn() -> I,
        projection: &mut Projection,
    ) -> Checked<()> {
        let local = projection
            .target
            .filter(|t| t.fragment() == self.fragment_id);
        self.with_block(&statements, projection.container, |this, id| {
            if projection.replan || projection.reached {
                return Ok(());
            }
            if let Some(target) = local
                && target.matches(id, this.fragment.stmt(id))
            {
                match target {
                    PrefixDemand::Read(key, name) => this.publish_prefix(key, Some(name))?,
                    PrefixDemand::Constant(_) | PrefixDemand::Procedure(_) => {
                        this.project_declaration(id, projection, StatementMode::Forward)?
                    },
                }
                projection.reached = true;
            } else if projection.needed.contains(&id) && !this.current_block().early.contains(&id) {
                this.project_declaration(id, projection, StatementMode::Forward)?;
            } else if this.current_block().next_contribution() == Some(id) {
                this.check_block_statement(id, StatementMode::Prefix(projection))?;
                this.current_block().cursor += 1;
            } else if projection.skipped.contains(&id) {
                projection.views.omit(this, id);
            } else if let StmtView::Decl { decl } = this.fragment.stmt(id)
                && projection.materialize(this.fragment, decl)
            {
                this.project_declaration(id, projection, StatementMode::Source(None))?;
            }
            Ok(())
        })
    }
}
