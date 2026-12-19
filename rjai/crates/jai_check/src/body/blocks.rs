//! Statement progress and forward demand within a procedure or splice.
//! Durable body cursors can also park a runtime switch between arms.

mod projection;

pub(super) use projection::Projection;
use projection::{PrefixDemand, SuspendedPrefix};

use super::*;

#[derive(Default)]
pub(super) struct LocalBlock {
    procs: Option<Arc<SiblingIndex>>,
    suspended: Option<Box<SuspendedPrefix>>,
    // Only contributions relevant to a later namespace position, in source
    // order. `cursor` is advanced only by committed source statements.
    contributions: Vec<LocalStmtId>,
    cursor: usize,
    // Same-level view at the committed cursor, not a forward initializer's
    // temporary provider or the caller's inner block.
    previous: Option<LocalImportLayer>,
    pub(super) start: usize,
    pub(super) committed: usize,
    pub(super) imports: Option<ScopeId>,
    // Tied to this incarnation: re-entering the same statement after
    // resolving an ancestor can reuse lexical offsets, never a provider.
    pub(super) published: Option<(ScopeId, usize)>,
    cuts: FxHashMap<LocalStmtId, Cut>,
    // Built only on the first early value read crossing plain storage.
    storage: Option<Box<StoragePositions>>,
    // Declarations in transparent selections are indexed for demand only.
    // Whether they actually bind a name belongs to the selected block.
    selected: Vec<(LocalStmtId, usize)>,
    has_constants: bool,
    early: FxHashSet<LocalStmtId>,
}

type StoragePositions = FxHashMap<SymId, SmallVec<[usize; 1]>>;

#[derive(Clone, Copy)]
struct Cut {
    end: usize,
    last_view: usize,
}

impl LocalBlock {
    // An ordinary local can hide an outer constant, but cannot introduce a
    // view. In a storage-only interval a negative answer needs no anchor.
    fn needs_prefix(&mut self, ir: &Fragment, stmt: LocalStmtId) -> Option<usize> {
        let &Cut { end, last_view } = self.cuts.get(&stmt)?;
        if end <= self.cursor {
            return None;
        }
        if last_view > self.cursor {
            return Some(end);
        }
        let storage = self.storage.get_or_insert_with(|| {
            let mut names = FxHashMap::<_, SmallVec<[usize; 1]>>::default();
            for (position, &site) in self.contributions.iter().enumerate() {
                if let StmtView::Decl { decl } = ir.stmt(site) {
                    for target in &ir.declaration(decl).targets {
                        if let jai_ir::DeclTarget::Bind { name, .. } = target {
                            names.entry(name.symbol).or_default().push(position);
                        }
                    }
                }
            }
            Box::new(names)
        });
        ir.lexical_inputs(ir.stmt_span(stmt))
            .any(|name| {
                let Some(name) = name else { return true };
                storage.get(&name).is_some_and(|positions| {
                    let first = positions.partition_point(|&position| position < self.cursor);
                    positions.get(first).is_some_and(|&position| position < end)
                })
            })
            .then_some(end)
    }

    fn replay_end(&self, container: LocalStmtId) -> Option<usize> {
        self.contributions[self.cursor..]
            .iter()
            .position(|&id| id == container)
            .map(|offset| self.cursor + offset + 1)
    }

    fn next_contribution(&self) -> Option<LocalStmtId> {
        self.contributions.get(self.cursor).copied()
    }
}

enum Contribution {
    Declaration(jai_ir::LocalDeclId, Option<UsingFilter>),
    View { filter: UsingFilter, operand: SymId },
    Unbounded,
    Insertion,
}

enum StatementMode<'a> {
    Source(Option<jai_ir::IfStmt>),
    Forward,
    Prefix(&'a mut Projection),
}

/// A nested block commits one statement at a time just like the root.
/// Its entry mark is needed only for a demand on an enclosing initializer.
pub(super) struct BlockProgress {
    statements: jai_ir::List<LocalStmtId>,
    cursor: usize,
    entry: DraftMark,
}

impl BodyDraft {
    /// Several transparent selections can supply siblings to the same
    /// lexical level. A borrowed reader must not admit another block's sites.
    pub(super) fn level_procedures(
        &self,
        start: usize,
        name: SymId,
    ) -> impl Iterator<Item = (LocalProcRef, LocalDeclOwner)> {
        self.root_block
            .iter()
            .chain(&self.local_blocks)
            .filter(move |block| block.start == start)
            .filter_map(|block| block.procs.as_ref())
            .flat_map(move |index| index.procedures(name))
    }

    pub(super) fn proc_indexes(
        &self,
    ) -> impl DoubleEndedIterator<Item = (usize, &Arc<SiblingIndex>)> {
        self.root_block
            .iter()
            .map(|block| (0, block))
            .chain(
                self.local_blocks
                    .iter()
                    .enumerate()
                    .map(|(i, block)| (i + 1, block)),
            )
            .filter_map(|(depth, block)| Some((depth, block.procs.as_ref()?)))
    }
}

impl BodyChecker<'_, '_> {
    fn using_constant(
        &self,
        stmt: LocalStmtId,
    ) -> Option<(jai_ir::LocalDeclId, jai_ir::LocalUsingId)> {
        let StmtView::Using { using } = self.fragment.stmt(stmt) else {
            return None;
        };
        let jai_ir::UsingOperand::Declaration(decl) = self.fragment.using(using).operand else {
            return None;
        };
        let declaration = self.fragment.declaration(decl);
        if declaration.kind == DeclarationKind::Constant
            && matches!(
                declaration.initializer,
                Initializer::Values(_) | Initializer::Aggregate(_)
            )
        {
            return Some((decl, using));
        }
        None
    }

    fn indexed_declaration(
        &self,
        stmt: LocalStmtId,
        view: StmtView,
    ) -> Option<jai_ir::LocalDeclId> {
        match view {
            StmtView::Decl { decl } => Some(decl),
            StmtView::Using { .. } => self.using_constant(stmt).map(|(decl, _)| decl),
            _ => None,
        }
    }

    fn deferred_declaration(&self, decl: jai_ir::LocalDeclId) -> bool {
        matches!(
            self.fragment.declaration(decl).initializer,
            Initializer::Aggregate(_) | Initializer::Procedure(_)
        )
    }

    // Direct declarations already belong to this block. Only transparent
    // control flow needs a walk to discover conditional contributions.
    fn prefix_contribution(
        &self,
        stmt: LocalStmtId,
        view: StmtView,
        block: &mut LocalBlock,
    ) -> bool {
        if matches!(view, StmtView::Decl { .. }) {
            return false;
        }
        let mut contributes = false;
        self.any_contribution(stmt, view, |id, leaf| {
            if id != stmt && matches!(leaf, StmtView::Decl { .. } | StmtView::Using { .. }) {
                block.selected.push((id, block.contributions.len() + 1));
            }
            contributes = true;
            false
        });
        contributes
    }

    // A standalone text literal has no lexical inputs to its generator.
    // The inserted fragment can demand its own inputs through the position
    // before this statement, even while the ordinary cursor is parked.
    fn literal_splice(&self, stmt: LocalStmtId) -> Option<jai_ir::LocalDirectiveId> {
        use jai_ir::{DirectivePayload, InsertScope, InsertValue, LiteralKind};
        let ir = self.fragment;
        let directive = match ir.stmt(stmt) {
            StmtView::Directive { directive } => directive,
            StmtView::Expr { values } => {
                let mut values = ir.list(values);
                if values.len() != 1 {
                    return None;
                }
                let ExprView::Directive { directive } = ir.expr(values.next()?) else {
                    return None;
                };
                directive
            },
            _ => return None,
        };
        let node = ir.directive(directive);
        if node.kind == jai_ir::DirectiveKind::Insert
            && let DirectivePayload::Insert {
                value: InsertValue::Expression(Some(expr)),
                scope: Ok(InsertScope::Operand),
                ..
            } = node.payload
            && matches!(ir.expr(expr), ExprView::Literal {
                kind: LiteralKind::String | LiteralKind::HereString,
                ..
            })
        {
            Some(directive)
        } else {
            None
        }
    }

    pub(super) fn splice_position(&self, directive: jai_ir::LocalDirectiveId) -> Option<ScopeId> {
        let block = self
            .draft
            .local_blocks
            .last()
            .or(self.draft.root_block.as_ref())?;
        let stmt = block.next_contribution()?;
        if !block.cuts.contains_key(&stmt) || self.literal_splice(stmt) != Some(directive) {
            return None;
        }
        self.world
            .local_prefix(self.prefix_key(stmt))
            .ok()
            .flatten()
    }

    fn contributes(&self, view: StmtView) -> bool {
        let insert = |directive| {
            matches!(
                self.fragment.directive(directive).kind,
                jai_ir::DirectiveKind::Insert | jai_ir::DirectiveKind::RunAndInsert
            )
        };
        match view {
            StmtView::Decl { .. } | StmtView::Using { .. } => true,
            StmtView::Directive { directive } => insert(directive) || matches!(self.fragment.directive(directive).kind, jai_ir::DirectiveKind::Import | jai_ir::DirectiveKind::Load),
            StmtView::Expr { values } => self.fragment.list(values).any(|expr| matches!(self.fragment.expr(expr), ExprView::Directive {directive} if insert(directive))),
            _ => false,
        }
    }

    fn any_contribution(
        &self,
        mut id: LocalStmtId,
        mut view: StmtView,
        mut visit: impl FnMut(LocalStmtId, StmtView) -> bool,
    ) -> bool {
        let mut work = SmallVec::<[_; 4]>::new();
        loop {
            match view {
                StmtView::If(node) if node.phase == EvalPhase::CompileTime => {
                    for arm in [node.yes, node.no].into_iter().flatten() {
                        if let StmtView::Block { statements } = self.fragment.stmt(arm) {
                            work.extend(self.fragment.list(statements));
                        } else {
                            work.push(arm);
                        }
                    }
                },
                StmtView::Case {
                    body: Some(body), ..
                }
                | StmtView::SuppressCheck { body, .. } => work.push(body),
                _ if self.contributes(view) && visit(id, view) => return true,
                _ => {},
            }
            let Some(next) = work.pop() else { return false };
            id = next;
            view = self.fragment.stmt(next);
        }
    }

    // A literal filter restricts the introduced names. Its name list is
    // not a set of lexical reads: only the operand needs a predecessor.
    fn contribution(&self, view: StmtView) -> Contribution {
        let ir = self.fragment;
        match view {
            StmtView::Decl { decl } => Contribution::Declaration(decl, None),
            StmtView::Using { using } => {
                let using = ir.using(using);
                let filter = match using.filters.as_ref() {
                    [] => UsingFilter::All,
                    [filter] => match Self::literal_using_filter(ir, filter, |_| Ok(())) {
                        Ok(filter) => filter,
                        Err(_) => return Contribution::Unbounded,
                    },
                    _ => return Contribution::Unbounded,
                };
                match using.operand {
                    jai_ir::UsingOperand::Declaration(decl) => {
                        // Filters restrict promotions, never the binding itself.
                        Contribution::Declaration(decl, Some(filter))
                    },
                    jai_ir::UsingOperand::Expr(Some(expr)) => match ir.expr(expr) {
                        ExprView::Ident { symbol, .. } => Contribution::View {
                            filter,
                            operand: symbol,
                        },
                        _ => Contribution::Unbounded,
                    },
                    _ => Contribution::Unbounded,
                }
            },
            StmtView::Directive { directive }
                if matches!(
                    ir.directive(directive).kind,
                    jai_ir::DirectiveKind::Import | jai_ir::DirectiveKind::Load
                ) =>
            {
                Contribution::Unbounded
            },
            _ => Contribution::Insertion,
        }
    }

    fn prefix_footprint(&self, block: &LocalBlock, end: usize) -> Option<Box<PrefixFootprint>> {
        let mut bound = PrefixFootprint {
            container: None,
            previous: block.previous?,
            start: block.committed,
            resolved: FxHashMap::default(),
            direct: FxHashSet::default(),
            views: Vec::new(),
        };
        for &stmt in &block.contributions[block.cursor..end] {
            if self.any_contribution(stmt, self.fragment.stmt(stmt), |_, leaf| {
                let view = match self.contribution(leaf) {
                    Contribution::Declaration(decl, view) => {
                        for target in &self.fragment.declaration(decl).targets {
                            let jai_ir::DeclTarget::Bind { name, .. } = target else {
                                return true;
                            };
                            bound.direct.insert(name.symbol);
                        }
                        view
                    },
                    Contribution::View { filter, .. } => Some(filter),
                    _ => return true,
                };
                match view {
                    None => {},
                    Some(UsingFilter::Only(names)) => bound.direct.extend(names),
                    Some(filter @ UsingFilter::Except(_)) => bound.views.push(filter),
                    Some(_) => return true,
                }
                false
            }) {
                bound.views.clear();
                bound.views.push(UsingFilter::All);
                break;
            }
        }
        Some(Box::new(bound))
    }

    fn prefix_key(&self, id: LocalStmtId) -> LocalPrefix {
        LocalPrefix {
            site: StmtRef {
                fragment: self.fragment_id,
                id,
            },
            activation: self.scope,
        }
    }

    pub(super) fn forward_prefix(
        &mut self,
        depth: usize,
        stmt: LocalStmtId,
    ) -> Checked<Option<ScopeId>> {
        let key = self.prefix_key(stmt);
        let block = if depth == 0 {
            self.draft.root_block.as_mut().expect("active root")
        } else {
            &mut self.draft.local_blocks[depth - 1]
        };
        let Some(end) = block.needs_prefix(self.fragment, stmt) else {
            return Ok(None);
        };
        let prefix = self.world.local_prefix(key);
        if matches!(prefix, Err(WaitTarget::AdmitLocalPrefix(_))) {
            self.draft.local_admission = Some(LocalAdmission {
                prefix_footprint: self.prefix_footprint(
                    if depth == 0 {
                        self.draft.root_block.as_ref().expect("active root")
                    } else {
                        &self.draft.local_blocks[depth - 1]
                    },
                    end,
                ),
                ..Default::default()
            });
        }
        self.fact(self.fragment.stmt_span(stmt), prefix)
    }

    fn load_site(&self, view: StmtView) -> Option<jai_ir::LocalDirectiveId> {
        if let StmtView::Directive { directive } = view
            && self.fragment.directive(directive).kind == jai_ir::DirectiveKind::Load
        {
            return Some(directive);
        }
        None
    }

    pub(super) fn open_loads(&mut self, loads: Vec<jai_ir::LocalDirectiveId>) -> Checked<()> {
        let id = loads[0];
        let span = self.fragment.directive(id).span;
        let request = LocalImport::Load {
            activation: self.scope,
            site: jai_ir::DirectiveRef {
                fragment: self.fragment_id,
                id,
            },
            layer: self.import_layer(),
        };
        let fact = self.world.local_import(request);
        if matches!(fact, Err(WaitTarget::LocalImport(_))) {
            self.draft.local_admission = Some(LocalAdmission {
                view: Some(LocalView::Loads(loads.into_boxed_slice())),
                ..Default::default()
            });
        }
        let scope = self
            .fact(span, fact)?
            .and_then(|binding| binding.scope)
            .ok_or_else(|| invalid(span, "local #load has no admitted scope"))?;
        self.enter_import(scope);
        Ok(())
    }

    /// Index names, not initializers. Only an actual read can move checking
    /// ahead of the declaration, and only in this declaration's own block.
    fn index_block(
        &mut self,
        statements: impl Iterator<Item = LocalStmtId>,
        depth: usize,
        container: Option<StmtRef>,
    ) -> Checked<LocalBlock> {
        let start = self.draft.lexical.len();
        let mut loads = Vec::new();
        let mut block = LocalBlock::default();
        let mut last_view = 0;
        let mut procs = LocalProcs::default();
        let mut first = None;
        // A selected arm or generated statement sequence can start in a
        // pending view. Its destination controls lookup, not publication.
        let nested = depth != 0 || self.fragment.statement_splice().is_some();
        for stmt in statements {
            let before = last_view;
            let predecessor = block.contributions.len();
            let view = self.fragment.stmt(stmt);
            // Transparent selections and splices index their own active
            // statements. Never descend into a guard to discover files.
            if let Some(site) = self.load_site(view) {
                loads.push(site);
                continue;
            }
            if self.prefix_contribution(stmt, view, &mut block) {
                // A first insertion in a transparent arm can have predecessors
                // in the receiving level even at index zero in its own list.
                if (predecessor != 0 || nested) && self.literal_splice(stmt).is_some() {
                    block.cuts.insert(stmt, Cut {
                        end: predecessor,
                        last_view: predecessor,
                    });
                }
                block.contributions.push(stmt);
                last_view = block.contributions.len();
            }
            let Some(decl) = self.indexed_declaration(stmt, view) else {
                continue;
            };
            let declaration = self.fragment.declaration(decl);
            if declaration.kind != DeclarationKind::Constant {
                // A local receiver can hide an outer module, but discovering
                // this never requires its initializer or a runtime slot.
                block.contributions.push(stmt);
                continue;
            }
            let [jai_ir::DeclTarget::Bind { name, .. }] = declaration.targets.as_ref() else {
                continue;
            };
            let cut = if matches!(
                declaration.initializer,
                Initializer::Values(_) | Initializer::Aggregate(_)
            ) || self.expansion_span(declaration).is_some()
            {
                // Module actuals and local expansions can query receiver
                // types even before the declaring block has live slots.
                predecessor
            } else {
                before
            };
            if cut != 0 || (nested && self.deferred_declaration(decl)) {
                block.cuts.insert(stmt, Cut {
                    end: cut,
                    last_view: before,
                });
            }
            match declaration.initializer {
                Initializer::Procedure(_) => {
                    block.has_constants |= cut != 0;
                    first.get_or_insert(decl);
                    procs.entry(name.symbol).or_default().push(LocalProcSite {
                        decl,
                        block: self.draft.names().block(),
                        forward: Some((depth, stmt)),
                        enclosing_loop: self.control.enclosing_loop(),
                    })
                },
                Initializer::Values(_) | Initializer::Aggregate(_)
                    if name.backticks == 0 && name.symbol.as_str() != "_" =>
                {
                    self.draft.bind_name(name.symbol, LocalName::Forward {
                        stmt,
                        block: depth,
                        container,
                    });
                    block.has_constants = true;
                },
                _ => {},
            }
        }
        block.procs = first.map(|first| {
            Arc::new(SiblingIndex {
                block: self.draft.names().block(),
                first,
                procs,
                fragment: self.fragment_id,
                activation: self.scope,
                owner: LocalDeclOwner {
                    task: self.consumer,
                    container,
                },
            })
        });
        if let Some(index) = &block.procs {
            self.draft
                .lexical
                .push(LexicalChange::Siblings(Arc::clone(index)));
        }
        if !loads.is_empty() {
            block.has_constants = true;
            if let Err(error) = self.open_loads(loads) {
                self.draft.leave_scope(start);
                return Err(error);
            }
        }
        if !block.cuts.is_empty() {
            block.previous = Some(self.import_layer());
        }
        block.start = self.draft.scope_start;
        block.committed = self.draft.lexical.len();
        block.imports = self.draft.import_scope;
        Ok(block)
    }

    pub(super) fn proc_scopes(&self) -> impl DoubleEndedIterator<Item = &LocalProcs> {
        self.draft.proc_indexes().map(|(_, index)| &index.procs)
    }

    /// Admit only an exact site in an active block of this activation. This
    /// does not advance source or bind the declaration at the reader's cut.
    fn requested_procedure(&mut self) -> Checked<()> {
        for &request in self.requests {
            let LexicalRequest::Procedure(key, owner) = request else {
                continue;
            };
            if owner.task != self.consumer {
                continue;
            }
            if key.fragment == self.fragment_id && key.owner_scope == self.scope {
                let [jai_ir::DeclTarget::Bind { name, .. }] =
                    self.fragment.declaration(key.decl).targets.as_ref()
                else {
                    unreachable!("indexed procedure")
                };
                let site = self
                    .proc_scopes()
                    .rev()
                    .filter_map(|procs| procs.get(&name.symbol))
                    .flatten()
                    .find(|site| site.decl == key.decl)
                    .copied();
                if let Some(site) = site {
                    let (_, stmt) = site.forward.expect("indexed procedure");
                    self.local_proc_id(site, self.fragment.stmt_span(stmt))?;
                    continue;
                }
            }
            if let Some(container) = owner.container
                && container.fragment == self.fragment_id
                && let Some(end) = self.current_block().replay_end(container.id)
            {
                self.project_prefix(PrefixDemand::Procedure(key), end)?;
            }
        }
        Ok(())
    }

    fn current_block(&mut self) -> &mut LocalBlock {
        self.draft
            .local_blocks
            .last_mut()
            .or(self.draft.root_block.as_mut())
            .expect("active block")
    }

    fn prefix_end(&self, block: &LocalBlock, key: LocalPrefix) -> Option<usize> {
        if let Some(container) = self.world.prefix_footprint(key)?.container {
            if container.fragment == self.fragment_id {
                return block.replay_end(container.id);
            }
            return None;
        }
        (self.prefix_key(key.site.id) == key)
            .then(|| block.cuts.get(&key.site.id).map(|cut| cut.end))
            .flatten()
    }

    fn requested_prefix(&self) -> Option<((LocalPrefix, SymId), usize)> {
        let block = self
            .draft
            .local_blocks
            .last()
            .or(self.draft.root_block.as_ref())?;
        if block.cuts.is_empty() && block.contributions.is_empty() {
            return None;
        }
        self.requests.iter().rev().find_map(|&request| {
            let LexicalRequest::Prefix(key, name) = request else {
                return None;
            };
            self.prefix_end(block, key).map(|end| ((key, name), end))
        })
    }

    fn static_arm(
        &mut self,
        node: jai_ir::IfStmt,
        span: TextRange,
    ) -> Checked<Option<LocalStmtId>> {
        let cond = node
            .condition
            .ok_or_else(|| invalid(span, "missing if condition"))?;
        Ok(if self.check_static_condition(cond, span)? {
            node.yes
        } else {
            node.no
        })
    }

    // A selected constant can be requested after the position itself was
    // published. Re-enter its selected block through the same dependency path.
    fn captured_here(&self, site: StmtRef) -> bool {
        self.world.captured_constant(site).is_some_and(|target| {
            self.draft
                .captured_constants
                .iter()
                .any(|&(def, _)| def == target)
        })
    }

    pub(super) fn requested_constants(&self) -> impl Iterator<Item = RequestedConstant> + '_ {
        self.requests.iter().filter_map(|&request| match request {
            LexicalRequest::Constant(request) => Some(request),
            _ => None,
        })
    }

    fn requested_selection(&self, block: &LocalBlock) -> Option<(RequestedConstant, usize)> {
        if block.contributions.is_empty() {
            return None;
        }
        self.requested_constants().find_map(|request| {
            if request.owner.task != self.consumer || self.captured_here(request.site) {
                return None;
            }
            let end = if let Some(container) = request.owner.container {
                block.replay_end(container.id)?
            } else {
                block
                    .selected
                    .iter()
                    .find(|&&(stmt, end)| stmt == request.site.id && end > block.cursor)?
                    .1
            };
            Some((request, end))
        })
    }

    fn current_selection(&self) -> Option<(RequestedConstant, usize)> {
        self.requested_selection(
            self.draft
                .local_blocks
                .last()
                .or(self.draft.root_block.as_ref())?,
        )
    }

    // Prefix projection also uses the forward initializer walk, but its
    // bindings are temporary. Only its final error can reach the source.
    fn project_prefix(&mut self, demand: PrefixDemand, end: usize) -> Checked<()> {
        let recovery = self.recovery.take();
        let result = self.produce_prefix(demand, end);
        self.recovery = recovery;
        result
    }

    /// Retry the consumer only after checking each required initializer in
    /// the owning scope. Rolling back first keeps trial arguments, inner
    /// shadows and nested loops out of the initializer's environment.
    fn block_statement(
        &mut self,
        stmt: LocalStmtId,
        switch: Option<jai_ir::IfStmt>,
    ) -> Checked<()> {
        if !self.requests.is_empty() {
            self.requested_procedure()?;
        }
        let block = self.current_block();
        if block.cuts.contains_key(&stmt) {
            self.publish_prefix(self.prefix_key(stmt), None)?;
        }
        let before = self.draft.import_scope;
        if let Err(error) = self.check_block_statement(stmt, StatementMode::Source(switch)) {
            self.recover_statement(stmt, error)?;
        }
        if before != self.draft.import_scope {
            self.current_block().previous = Some(self.import_layer());
        }
        self.commit_names();
        let block = self.current_block();
        block.suspended = None;
        if block.next_contribution() == Some(stmt) {
            block.cursor += 1;
        }
        Ok(())
    }

    pub(super) fn recover_error(&mut self, site: RecoverySite, error: CheckError) -> Checked<()> {
        let Some(recovery) = &mut self.recovery else {
            return Err(error);
        };
        if self.projection {
            return Err(error);
        }
        match error {
            CheckError::Poisoned => {},
            CheckError::Invalid(..) | CheckError::Lexical(_)
                if recovery.reported.contains(&site) => {},
            CheckError::Invalid(..) | CheckError::Lexical(_) => {
                let CheckOutcome::Failed(id) = outcome::<()>(
                    self.world,
                    recovery.sink,
                    self.fragment.file(),
                    &mut self.draft.bypasses,
                    Err(error),
                ) else {
                    unreachable!("recovery is disabled during source interception")
                };
                recovery.reported.push(site);
                let first = *recovery.first.get_or_insert(id);
                if recovery.reported.len() >= crate::PRIMARY_ERROR_LIMIT {
                    return Err(CheckError::Failed(first));
                }
            },
            // Waits, forward reads and dependency failures have other owners.
            _ => return Err(error),
        }
        Ok(())
    }

    /// Only after the statement transaction has unwound. A failed binding
    /// still shadows outer names, but cannot supply a value, type or callable.
    /// A dependent declaration propagates the poison without another primary.
    pub(super) fn recover_statement(
        &mut self,
        stmt: LocalStmtId,
        error: CheckError,
    ) -> Checked<()> {
        self.recover_error(RecoverySite::Statement(stmt), error)?;
        let decl = match self.fragment.stmt(stmt) {
            StmtView::Decl { decl } => decl,
            StmtView::Using { using } => match self.fragment.using(using).operand {
                jai_ir::UsingOperand::Declaration(decl) => decl,
                _ => return Ok(()),
            },
            _ => return Ok(()),
        };
        for target in &self.fragment.declaration(decl).targets {
            if let jai_ir::DeclTarget::Bind { name, .. } = target
                && !matches!(name.symbol, SymId::EMPTY | SymId::UNDERSCORE)
                && name.backticks == 0
            {
                self.draft.bind_name(name.symbol, LocalName::Poisoned);
            }
        }
        Ok(())
    }

    fn commit_names(&mut self) {
        let end = self.draft.lexical.len();
        let imports = self.draft.import_scope;
        let block = self.current_block();
        block.committed = end;
        block.imports = imports;
    }

    fn check_block_statement(&mut self, stmt: LocalStmtId, mut mode: StatementMode) -> Checked<()> {
        if self.load_site(self.fragment.stmt(stmt)).is_some() {
            return Ok(()); // Already opened when the block was indexed.
        }
        let source_mode = !matches!(mode, StatementMode::Prefix(_));
        let early = self.current_block().early.contains(&stmt);
        let mut check = |this: &mut Self, current| {
            // Only the qualifier is a forward constant. Its export view must
            // still be opened once, in source order, even after an early read.
            let demand = current != stmt || matches!(mode, StatementMode::Forward);
            if current == stmt
                && (!this.requests.is_empty() || matches!(mode, StatementMode::Prefix(_)))
            {
                if let Some(((key, name), end)) = this.requested_prefix() {
                    return this.project_prefix(PrefixDemand::Read(key, name), end);
                }
                if let StatementMode::Prefix(projection) = &mut mode {
                    return this.transaction(|this| this.prefix_statement(stmt, projection));
                }
                if let Some((request, end)) = this.current_selection() {
                    this.project_prefix(PrefixDemand::Constant(request.site), end)?;
                }
            }
            if demand {
                let prior = this.draft.import_scope;
                if let Some(scope) = this.forward_prefix(this.draft.local_blocks.len(), current)? {
                    this.draft.import_scope = Some(scope);
                }
                let result = this.transaction(|this| {
                    if let Some((decl, _)) = this.using_constant(current) {
                        this.constant_statement(current, decl, this.statement_span(current)?)?;
                        Ok(())
                    } else {
                        this.stmt(current)
                    }
                });
                this.draft.import_scope = prior;
                // Poison the initializer in its owning scope, not just its
                // first reader. As with success, mark it early and retry the
                // reader, which now sees the poison instead of a new demand.
                return result.or_else(|error| this.recover_statement(current, error));
            }
            if early {
                if let Some((decl, using)) = this.using_constant(current) {
                    let span = this.statement_span(current)?;
                    return this.transaction(|this| {
                        this.promote_declaration(
                            current,
                            decl,
                            this.fragment.using(using),
                            span,
                            None,
                        )
                    });
                }
                return Ok(());
            }
            if let StatementMode::Source(Some(node)) = &mode {
                this.block_switch(current, *node)
            } else {
                this.transaction(|this| this.stmt(current))
            }
        };
        let owner = self.current_block();
        if !owner.has_constants {
            return check(self, stmt);
        }
        let mut stack = SmallVec::<[LocalStmtId; 4]>::new();
        let mut active = FxHashSet::default();
        let mut current = stmt;
        loop {
            let mut result = check(self, current);
            // Detached children cannot borrow this draft. At a wait, service
            // only actual reads in this exact lexical block. The ordinary
            // declaration path owns the initializer, effects and dependencies.
            if matches!(result, Err(CheckError::Wait(..))) && self.draft.local_admission.is_none() {
                for request in self.requested_constants() {
                    let requested = request.site.id;
                    let name = request.name;
                    if request.site.fragment == self.fragment_id
                        && requested != current
                        && !active.contains(&requested)
                        && self.draft.names().is_forward(
                            name,
                            requested,
                            self.draft.local_blocks.len(),
                        )
                    {
                        result = Err(CheckError::Forward {
                            frame: self.frames.len(),
                            block: self.draft.local_blocks.len(),
                            stmt: requested,
                            name,
                        });
                        break;
                    }
                }
            }
            match result {
                Err(CheckError::Forward {
                    frame,
                    block,
                    stmt: needed,
                    name,
                }) if frame == self.frames.len() && block == self.draft.local_blocks.len() => {
                    if needed != stmt && active.insert(needed) {
                        stack.push(current);
                        current = needed;
                        continue;
                    }
                    let cycle = invalid(
                        self.fragment.stmt_span(current),
                        format!("cyclic local constant initializer involving {name}"),
                    )
                    .with_note(jai_core::DiagNote::note(
                        Some((self.fragment.file(), self.fragment.stmt_span(needed))),
                        "constant declared here",
                    ));
                    self.recover_statement(current, cycle)?;
                },
                Ok(()) => {},
                Err(error) => return Err(error),
            }
            let Some(parent) = stack.pop() else {
                return Ok(());
            };
            self.current_block().early.insert(current);
            // Projected work can enter this same loop, but its tail
            // is rolled back rather than committed to the owner.
            if self.draft.progress.len() == self.draft.local_blocks.len()
                && self.frames.is_empty()
                && self.draft.identity.is_some()
                && source_mode
            {
                self.commit_names();
            }
            current = parent;
        }
    }

    /// Only plain blocks from the root own durable cursors. A switch on this
    /// path can retain arms without becoming a local declaration block. Inline
    /// drafts are temporary; nested controls still own one atomic transaction.
    pub(super) fn check_blocks(&mut self, root: jai_ir::List<LocalStmtId>) -> Checked<()> {
        if self.draft.root_block.is_none() {
            self.draft.root_block = Some(self.index_block(self.fragment.list(root), 0, None)?);
        }
        loop {
            let (statements, cursor) = self
                .draft
                .progress
                .last()
                .map_or((root, self.draft.cursor), |block| {
                    (block.statements, block.cursor)
                });
            if let Some(stmt) = self.fragment.list(statements).nth(cursor) {
                let switch = match self.fragment.stmt(stmt) {
                    StmtView::Block { statements } => {
                        let entry = self.draft.checkpoint();
                        self.draft.enter_scope(stmt);
                        let block = match self.index_block(
                            self.fragment.list(statements),
                            entry.blocks + 1,
                            None,
                        ) {
                            Ok(block) => block,
                            Err(error) => {
                                self.draft.rollback(entry);
                                return Err(error);
                            },
                        };
                        self.draft.local_blocks.push(block);
                        self.draft.progress.push(BlockProgress {
                            statements,
                            cursor: 0,
                            entry,
                        });
                        continue;
                    },
                    StmtView::If(node)
                        if node.is_switch
                            && node.phase == EvalPhase::Runtime
                            && self.frames.is_empty() =>
                    {
                        Some(node)
                    },
                    _ => None,
                };
                if let Err(error) = self.block_statement(stmt, switch) {
                    self.resolve_ancestor(error)?;
                    continue;
                }
            } else if let Some(block) = self.draft.progress.pop() {
                self.draft.local_blocks.pop();
                self.draft.leave_scope(block.entry.lexical);
            } else {
                return Ok(());
            }
            if let Some(block) = self.draft.progress.last_mut() {
                block.cursor += 1;
            } else {
                self.draft.cursor += 1;
            }
        }
    }

    /// Re-enter the owning scope before checking an earlier demand. A
    /// successful initializer is skipped at its source position; the parent's
    /// cursor still points at the child, which can resume normally from here.
    fn resolve_ancestor(&mut self, mut error: CheckError) -> Checked<()> {
        loop {
            let (depth, needed) = match error {
                CheckError::Forward {
                    frame, block, stmt, ..
                } if frame == self.frames.len() && block < self.draft.progress.len() => {
                    (block, Some(stmt))
                },
                CheckError::Wait(..) if self.draft.local_admission.is_none() => {
                    let Some(target) = self.requested_ancestor() else {
                        return Err(error);
                    };
                    target
                },
                _ => return Err(error),
            };
            let child = self
                .draft
                .progress
                .drain(depth..)
                .next()
                .expect("active child");
            self.draft.rollback(child.entry);
            let Some(needed) = needed else {
                if let Some(((key, name), end)) = self.requested_prefix() {
                    return self.project_prefix(PrefixDemand::Read(key, name), end);
                }
                return self.requested_procedure();
            };
            if let Some((request, end)) = self.current_selection()
                && request.owner.container.unwrap_or(request.site).id == needed
            {
                match self.project_prefix(PrefixDemand::Constant(request.site), end) {
                    Ok(()) => return Ok(()),
                    Err(next) => {
                        error = next;
                        continue;
                    },
                }
            }
            match self.check_block_statement(needed, StatementMode::Forward) {
                Ok(()) => {
                    self.current_block().early.insert(needed);
                    self.commit_names();
                    return Ok(());
                },
                Err(next) => error = next,
            }
        }
    }

    // A detached reader can request an outer declaration even if an inner
    // declaration now shadows it. Follow the lexical scopes, not just visible.
    fn requested_ancestor(&self) -> Option<(usize, Option<LocalStmtId>)> {
        for &request in self.requests.iter().rev() {
            let LexicalRequest::Prefix(key, _) = request else {
                continue;
            };
            for depth in (0..self.draft.progress.len()).rev() {
                let block = if depth == 0 {
                    self.draft.root_block.as_ref()?
                } else {
                    &self.draft.local_blocks[depth - 1]
                };
                if self.prefix_end(block, key).is_some() {
                    return Some((depth, None));
                }
            }
        }
        for &request in self.requests {
            let LexicalRequest::Procedure(_, owner) = request else {
                continue;
            };
            let Some(container) = owner.container else {
                continue;
            };
            if owner.task != self.consumer || container.fragment != self.fragment_id {
                continue;
            }
            for depth in (0..self.draft.progress.len()).rev() {
                let block = if depth == 0 {
                    self.draft.root_block.as_ref()?
                } else {
                    &self.draft.local_blocks[depth - 1]
                };
                if block.replay_end(container.id).is_some() {
                    return Some((depth, None));
                }
            }
        }
        self.requested_constants().next()?;
        let mut names = self.draft.names();
        for depth in (0..self.draft.progress.len()).rev() {
            names = names.enclosing()?.1;
            let block = if depth == 0 {
                self.draft.root_block.as_ref()?
            } else {
                &self.draft.local_blocks[depth - 1]
            };
            if let Some((request, _)) = self.requested_selection(block) {
                return Some((
                    depth,
                    Some(request.owner.container.unwrap_or(request.site).id),
                ));
            }
            for request in self.requested_constants() {
                if request.site.fragment == self.fragment_id
                    && names.is_forward(request.name, request.site.id, depth)
                {
                    return Some((depth, Some(request.site.id)));
                }
            }
        }
        None
    }

    // The iterative walk and switch arms bypass block_statement for plain
    // nested statements. Give them the same rollback point during checking.
    pub(super) fn nested_statement(&mut self, id: LocalStmtId) -> Checked<()> {
        if self.recovery.is_none() {
            return self.stmt(id);
        }
        self.transaction(|this| this.stmt(id))
            .or_else(|error| self.recover_statement(id, error))
    }

    pub(super) fn statements(&mut self, root: LocalStmtId) -> Checked<()> {
        enum Work {
            Stmt(LocalStmtId),
            Arm { id: LocalStmtId, unreachable: bool },
            LeaveArm { mark: usize, outer: bool },
            LeaveBlock(usize),
        }
        let mut work = SmallVec::<[Work; 12]>::new();
        work.push(Work::Stmt(root));
        while let Some(step) = work.pop() {
            match step {
                Work::Arm { id, unreachable } => {
                    work.push(Work::LeaveArm {
                        mark: self.draft.enter_scope(id),
                        outer: self.unreachable_arm,
                    });
                    self.unreachable_arm |= unreachable;
                    work.push(Work::Stmt(id));
                },
                Work::LeaveArm { mark, outer } => {
                    self.draft.leave_scope(mark);
                    self.unreachable_arm = outer;
                },
                Work::LeaveBlock(mark) => {
                    self.draft.local_blocks.pop();
                    self.draft.leave_scope(mark);
                },
                Work::Stmt(id) => match self.fragment.stmt(id) {
                    StmtView::SuppressCheck { body, .. } => work.push(Work::Stmt(body)),
                    StmtView::Block { statements } => {
                        let mark = self.draft.enter_scope(id);
                        let block = self.index_block(
                            self.fragment.list(statements),
                            self.draft.local_blocks.len() + 1,
                            None,
                        )?;
                        let has_constants = block.has_constants || block.procs.is_some();
                        self.draft.local_blocks.push(block);
                        work.push(Work::LeaveBlock(mark));
                        if has_constants {
                            for stmt in self.fragment.list(statements) {
                                self.block_statement(stmt, None)?;
                            }
                        } else {
                            work.extend(self.fragment.list(statements).rev().map(Work::Stmt));
                        }
                    },
                    StmtView::If(node) if !node.is_switch => {
                        let span = self.fragment.stmt_span(id);
                        if node.phase == EvalPhase::CompileTime {
                            let active = self.static_arm(node, span)?;
                            self.draft
                                .rows
                                .controls
                                .push((id, CheckedControl::StaticBranch(active)));
                            let Some(stmt) = active else { continue };
                            // Only the selected #if arm's own braces are transparent.
                            if let StmtView::Block { statements } = self.fragment.stmt(stmt) {
                                let ir = self.fragment;
                                self.transparent_block(|| ir.list(statements))?;
                            } else if self
                                .indexed_declaration(stmt, self.fragment.stmt(stmt))
                                .is_some()
                                || self.literal_splice(stmt).is_some()
                            {
                                self.transparent_block(|| std::iter::once(stmt))?;
                            } else {
                                work.push(Work::Stmt(stmt));
                            }
                        } else {
                            let cond = node
                                .condition
                                .ok_or_else(|| invalid(span, "missing if condition"))?;
                            let val = match self.transaction(|this| {
                                this.check_expected(cond, ExpectedType::BooleanCondition)
                            }) {
                                Ok(val) => val,
                                Err(error) => {
                                    self.recover_statement(id, error)?;
                                    continue;
                                },
                            };
                            let known = val
                                .known()
                                .and_then(|id| const_eval::truthy(self.pool().const_view(id)));
                            // Check both arms in source order, even when one cannot execute.
                            if let Some(id) = node.no {
                                work.push(Work::Arm {
                                    id,
                                    unreachable: known == Some(true),
                                });
                            }
                            if let Some(id) = node.yes {
                                work.push(Work::Arm {
                                    id,
                                    unreachable: known == Some(false),
                                });
                            }
                        }
                    },
                    _ => self.nested_statement(id)?,
                },
            }
        }
        Ok(())
    }

    pub(super) fn transparent_block<I: Iterator<Item = LocalStmtId>>(
        &mut self,
        statements: impl Fn() -> I,
    ) -> Checked<()> {
        self.with_block(&statements, None, |this, stmt| {
            this.block_statement(stmt, None)
        })
    }

    fn with_block<I: Iterator<Item = LocalStmtId>>(
        &mut self,
        statements: &impl Fn() -> I,
        container: Option<StmtRef>,
        mut check: impl FnMut(&mut Self, LocalStmtId) -> Checked<()>,
    ) -> Checked<()> {
        let block = self.index_block(statements(), self.draft.local_blocks.len() + 1, container)?;
        let start = self.draft.lexical.len();
        let procedures = block.procs.is_some();
        self.draft.local_blocks.push(block);
        let result = statements().try_for_each(|stmt| check(self, stmt));
        self.draft.local_blocks.pop();
        // Transparent statements leave their bindings in the receiving level,
        // but the surrounding syntax index cannot supply their procedures.
        if procedures && result.is_ok() {
            for change in &mut self.draft.lexical[start..] {
                if let LexicalChange::Name(_, _, LocalName::Procedure(_, source)) = change {
                    *source = ProcOrigin::Captured;
                }
            }
        }
        result
    }
}
