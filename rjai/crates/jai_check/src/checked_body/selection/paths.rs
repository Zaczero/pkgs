//! Project source positions in one execution frame onto argument gates.
//! Escaping declarations and Context bindings also need execution order and
//! branch ancestry. Most inline calls need only the gate of each operand.

use jai_core::DenseBitSet;
use jai_ir::StmtView;

use super::*;
use crate::flow::Fallthrough;

#[derive(Default)]
struct Visited {
    exprs: DenseBitSet<LocalExprId>,
    stmts: DenseBitSet<LocalStmtId>,
    decls: DenseBitSet<jai_ir::LocalDeclId>,
    directives: DenseBitSet<jai_ir::LocalDirectiveId>,
}

impl Visited {
    fn insert(&mut self, node: FrameNode) -> bool {
        match node {
            FrameNode::Expr(id) => self.exprs.insert(id),
            FrameNode::Stmt(id) => self.stmts.insert(id),
            FrameNode::Decl(id) => self.decls.insert(id),
            FrameNode::Directive(id) => self.directives.insert(id),
        }
    }
}

/// The two conditional children, if present, and which one must run.
/// A retained ifx test can instead compare or call a predicate on the
/// retained operand. Its raw value is not a proof of which arm executes.
#[derive(Default)]
struct Arms {
    yes: Option<FrameNode>,
    no: Option<FrameNode>,
    taken: Option<bool>,
}

impl Arms {
    fn at(site: FrameNode, ir: &Fragment, body: &CheckedBody, world: &dyn CheckWorld) -> Self {
        use FrameNode::{Expr, Stmt};
        let known = |id| body.constant_condition(world.pool(), id);
        match site {
            Expr(id) => match ir.expr(id) {
                ExprView::If(node) if node.phase == EvalPhase::Runtime => Self {
                    yes: node.yes.map(Expr),
                    no: node.no.map(Expr),
                    taken: node.yes.and_then(|_| known(node.condition)),
                },
                ExprView::Binary {
                    op:
                        op @ (Operator::LogicalAnd
                        | Operator::LogicalOr
                        | Operator::LogicalAndAssign
                        | Operator::LogicalOrAssign),
                    lhs,
                    rhs,
                } if body.call(id).is_none() => Self {
                    yes: Some(Expr(rhs)),
                    no: None,
                    taken: match op {
                        Operator::LogicalAnd => known(lhs),
                        Operator::LogicalOr => known(lhs).map(|test| !test),
                        _ => None, // Compound assignments load the old destination.
                    },
                },
                _ => Self::default(),
            },
            Stmt(id) => match ir.stmt(id) {
                StmtView::If(node) if node.phase == EvalPhase::Runtime => Self {
                    yes: node.yes.map(Stmt),
                    no: node.no.map(Stmt),
                    taken: if node.is_switch {
                        None
                    } else {
                        node.condition.and_then(known)
                    },
                },
                _ => Self::default(),
            },
            _ => Self::default(),
        }
    }
}

/// Stock assertions test the first *formal* before any details, regardless
/// of named-argument order. Only an identity conversion to bool carries a
/// checked constant without further evaluation at the call boundary.
#[derive(Clone, Copy)]
pub(super) struct Assertion {
    test: LocalExprId,
    passes: Option<bool>,
}

impl Assertion {
    pub(super) fn of(
        world: &dyn CheckWorld,
        body: &CheckedBody,
        call: &ResolvedCall,
    ) -> Option<Self> {
        if !matches!(call.target, CallTarget::Direct(proc) if world.is_stock_assertion(proc)) {
            return None;
        }
        let first = call.args.first()?;
        let ArgSource::Actual(test) = first.source else {
            return None;
        };
        let passes = if first.conversion.kind == crate::rules::conversions::Conversion::Identity
            && body.expr_type(test) == TypeId::BOOL
        {
            body.constant_condition(world.pool(), test)
        } else {
            None
        };
        Some(Self { test, passes })
    }
}

#[derive(Clone, Copy)]
pub(super) struct Operand {
    pub(super) gate: usize,
    // All details of the same stock assertion share a failure path.
    pub(super) assertion: Option<(usize, Assertion)>,
}

#[derive(Default)]
pub(super) struct Paths {
    // A gate-only map omits sites under the entry gate. The full walk
    // records every execution site, so a missing site (e.g. a #if label)
    // has no physical execution, including in its checked child frames.
    pub(super) fallback: Scope,
    pub(super) sites: FxHashMap<FrameNode, Scope>,
    pub(super) deferred: IndexVec<DeferredId, Deferred>,
}

impl Paths {
    pub(super) fn sparse(entry: Scope) -> Self {
        Self {
            fallback: Scope {
                deferred: None,
                ..entry
            },
            ..Self::default()
        }
    }
}

#[derive(Clone, Copy)]
enum Boundary {
    Child,
    Scope,
    StaticArm,
    Install,
    // The case marker closes the pending statement range that precedes it.
    Case(usize),
    Header(LocalStmtId),
}

type Pending = Vec<(FrameNode, Scope, Boundary)>;

fn sequence(
    pending: &mut Pending,
    statements: impl IntoIterator<Item = LocalStmtId>,
    mut scope: Scope,
    closed: &DenseBitSet<LocalStmtId>,
) -> bool {
    for stmt in statements {
        pending.push((FrameNode::Stmt(stmt), scope, Boundary::Child));
        if scope.reachable() && closed.contains(stmt) {
            scope.path = Path::AfterExit;
        }
    }
    scope.reachable()
}

// Statement rows are child-first. Compute once per frame, even for nested
// blocks: probing each suffix independently would revisit entire subtrees.
fn terminators(
    ir: &Fragment,
    body: &CheckedBody,
    world: &dyn CheckWorld,
) -> DenseBitSet<LocalStmtId> {
    let mut closed = DenseBitSet::new();
    for id in ir.stmt_ids() {
        if Fallthrough::statement(
            ir,
            id,
            || body.controls.last_for(id).copied(),
            |expr| body.constant_condition(world.pool(), expr),
            |stmt| {
                if closed.contains(stmt) {
                    Fallthrough::Closed
                } else {
                    Fallthrough::Unknown
                }
            },
        ) == Fallthrough::Closed
        {
            closed.insert(id);
        }
    }
    closed
}

impl Graph {
    pub(super) fn arm_start(&self, region: usize) -> usize {
        match self.regions[region].guard {
            Guard::Arm { first, .. } => first,
            _ => region,
        }
    }

    // Different arms can participate in one execution only via #through.
    // Their regions stay distinct: entering an arm directly does not run
    // any predecessor, so its pushes cannot supply a definite binding.
    pub(super) fn exclusive(&self, region: usize, mut reader: usize) -> bool {
        let Guard::Arm { first } = self.regions[region].guard else {
            return false;
        };
        let choice = self.regions[region].parent;
        while reader > choice {
            if let Guard::Arm { first: start } = self.regions[reader].guard
                && self.regions[reader].parent == choice
            {
                return first != start;
            }
            reader = self.regions[reader].parent;
        }
        false
    }

    // Coverage is relative to each *direct* entry, unlike exclusivity:
    // a cut in a #through predecessor can skip the successor only for
    // callers entering at that earlier label.
    pub(super) fn separate_entries(&self, mut a: usize, mut b: usize) -> bool {
        while a != b {
            let x = &self.regions[a];
            let y = &self.regions[b];
            if x.parent == y.parent {
                return matches!(x.guard, Guard::Arm { .. })
                    && matches!(y.guard, Guard::Arm { .. });
            }
            if a > b {
                a = x.parent;
            } else {
                b = y.parent;
            }
        }
        false
    }

    fn switch(
        &mut self,
        ir: &Fragment,
        plan: CheckedSwitch,
        frame: usize,
        scope: Scope,
        closed: &DenseBitSet<LocalStmtId>,
        pending: &mut Pending,
    ) {
        use FrameNode::{Expr, Stmt};
        pending.push((Expr(plan.selector), scope, Boundary::Child));
        let arms: Vec<_> = plan.arms(ir).collect();
        for arm in &arms {
            pending.extend(
                ir.list(arm.labels)
                    .map(|id| (Expr(id), scope, Boundary::Child)),
            );
        }
        self.destinations
            .insert((frame, plan.body), Destination::Switch { end: scope.order });
        // Without a default there is another edge to the continuation.
        let alternatives = arms.len() + usize::from(!arms.iter().any(|arm| arm.labels.is_empty()));
        let choice = self.region(scope.region, Guard::Switch {
            end: scope.order,
            alternatives,
        });
        let mut first = self.regions.len();
        for arm in arms {
            let region = self.region(choice, Guard::Arm { first });
            let mark = pending.len();
            let branch = Scope { region, ..scope };
            let open = sequence(pending, arm.statements, branch, closed);
            pending.push((Stmt(arm.case), branch, Boundary::Case(mark)));
            if !open && frame != 0 && scope.deferred.is_none() {
                self.close_arm(frame, first, scope.order);
            }
            if !arm.through || !open {
                first = self.regions.len();
            }
        }
    }

    /// A frame's node IDs are structural, not byte ranges. Walk it once even
    /// when actuals are nested; stop at detached code and enter only checked
    /// inline frames below. Return defaults root at a signature expression.
    pub(super) fn scopes(
        &mut self,
        ir: &Fragment,
        frame: usize,
        result: Option<LocalExprId>,
        entry: Scope,
        operands: &FxHashMap<LocalExprId, Operand>,
        body: &CheckedBody,
        plans: &[(Inputs, Option<Assertion>)],
        world: &dyn CheckWorld,
        paths: bool,
    ) -> Paths {
        use FrameNode::{Expr, Stmt};
        if !paths && operands.is_empty() {
            return Paths::sparse(entry);
        }
        let root = match result {
            Some(id) => Expr(id),
            None => match ir.root() {
                FragmentRoot::Statement(id) => Stmt(id),
                FragmentRoot::Expression(id) => Expr(id),
                _ => unreachable!("checked execution frame"),
            },
        };
        let mut result = if paths {
            Paths::default()
        } else {
            Paths::sparse(entry)
        };
        let sites = &mut result.sites;
        let mut failures = FxHashMap::default();
        // Only the physical walk reorders named assertion operands. The
        // gate-only path needs neither assertion order nor termination.
        let mut assertions = FxHashMap::default();
        let mut visited = Visited::default();
        let closed = if paths {
            for ((id, _), (_, guard)) in body.expansions.iter().zip(plans) {
                if let Some(guard) = guard {
                    assertions.insert(Expr(*id), Expr(guard.test));
                }
            }
            terminators(ir, body, world)
        } else {
            DenseBitSet::new()
        };
        let mut ordinal = 0;
        let local = Scope {
            deferred: None,
            ..entry
        };
        let mut pending = vec![(root, local, Boundary::Scope)];
        while let Some((site, mut scope, boundary)) = pending.pop() {
            if let Boundary::Header(id) = boundary {
                // Adjacent nested headers must still nest in execution order.
                ordinal += 1;
                self.destinations.insert((frame, id), Destination::Loop {
                    first: ordinal,
                    latch: scope,
                });
                continue;
            }
            if let Boundary::Case(start) = boundary {
                ordinal += 1;
                for (_, item, _) in &mut pending[start..] {
                    item.end = ordinal;
                }
                continue;
            }
            if let Boundary::Install = boundary {
                ordinal += 1;
                scope.order = ordinal;
                sites.insert(site, scope);
                continue;
            }
            if !paths {
                if !visited.insert(site) {
                    continue;
                }
            } else if sites.contains_key(&site) {
                continue;
            }
            // children() emits source order onto a LIFO stack, so the
            // declaration comes out before its initializer, a return before
            // its operands, and a call before its actuals. Larger is earlier.
            if paths {
                ordinal += 1;
                scope.order = ordinal;
                if matches!(boundary, Boundary::Scope)
                    || (!matches!(boundary, Boundary::StaticArm)
                        && matches!(site, Stmt(id) if matches!(ir.stmt(id), StmtView::Block { .. })))
                {
                    scope.end = scope.order;
                }
            }
            if let Expr(expr) = site
                && let Some(operand) = operands.get(&expr)
            {
                self.edges[operand.gate].push(scope.gate);
                scope.gate = operand.gate;
                if paths && let Some((assertion, guard)) = operand.assertion {
                    if guard.test == expr {
                        scope.region = self.region(scope.region, Guard::Assertion(assertion));
                    } else {
                        if guard.passes == Some(true) {
                            scope.path = Path::Skipped;
                        }
                        scope.region = *failures.entry(assertion).or_insert_with(|| {
                            self.region(scope.region, Guard::Failure(assertion))
                        });
                    }
                }
            }
            if !paths {
                if scope.gate != entry.gate {
                    sites.insert(site, scope);
                }
                site.children(ir, |child| pending.push((child, scope, Boundary::Child)));
                continue;
            }
            sites.insert(site, scope);
            match site {
                FrameNode::Decl(id)
                    if ir.declaration(id).kind == jai_ir::DeclarationKind::Constant =>
                {
                    continue;
                },
                Expr(id)
                    if !body.expr_branches.is_empty()
                        && matches!(ir.expr(id), ExprView::If(row) if row.phase == EvalPhase::CompileTime) =>
                {
                    if let Some(&Some(expr)) = body.expr_branches.last_for(id) {
                        pending.push((Expr(expr), scope, Boundary::Child));
                    }
                    continue;
                },
                _ => {},
            }
            // A scoped push executes its source, then installs the binding,
            // then enters its body. A defer contributes only a registration
            // in this sequence. Its body has its own execution order.
            if let Stmt(id) = site {
                match ir.stmt(id) {
                    StmtView::Block { statements } => {
                        sequence(&mut pending, ir.list(statements), scope, &closed);
                        continue;
                    },
                    StmtView::If(node) if node.is_switch => {
                        match body.controls.last_for(id) {
                            Some(&CheckedControl::Switch(plan)) => {
                                self.switch(ir, plan, frame, scope, &closed, &mut pending)
                            },
                            Some(&CheckedControl::StaticCases(cases)) => {
                                let selected =
                                    cases.statements(ir, node.yes.expect("checked switch body"));
                                sequence(&mut pending, selected, scope, &closed);
                            },
                            _ => {}, // an unselected static arm
                        }
                        continue;
                    },
                    StmtView::If(node) if node.phase == EvalPhase::CompileTime => {
                        if let Some(&CheckedControl::StaticBranch(Some(selected))) =
                            body.controls.last_for(id)
                        {
                            pending.push((Stmt(selected), scope, Boundary::StaticArm));
                        }
                        continue;
                    },
                    stmt @ (StmtView::For(_) | StmtView::While { .. }) => {
                        let (test, block) = match stmt {
                            StmtView::For(row) => {
                                if let Some(iter) = row.iteration {
                                    pending.push((Expr(iter), scope, Boundary::Child));
                                }
                                (None, row.body)
                            },
                            StmtView::While { condition, body } => (condition, body),
                            _ => unreachable!(),
                        };
                        let region = self.region(scope.region, Guard::Conditional);
                        let inside = Scope { region, ..scope };
                        pending.push((site, inside, Boundary::Header(id)));
                        if let Some(test) = test {
                            pending.push((Expr(test), scope, Boundary::Child));
                        }
                        if let Some(block) = block {
                            if frame != 0
                                && scope.deferred.is_none()
                                && scope.reachable()
                                && closed.contains(block)
                            {
                                self.close_arm(frame, region, scope.order);
                            }
                            pending.push((Stmt(block), inside, Boundary::Scope));
                        }
                        continue;
                    },
                    StmtView::PushContext {
                        value,
                        body: Some(body),
                        ..
                    } => {
                        if let Some(value) = value {
                            pending.push((Expr(value), scope, Boundary::Child));
                        }
                        let inside = Scope {
                            end: scope.order,
                            ..scope
                        };
                        pending.push((site, inside, Boundary::Install));
                        pending.push((Stmt(body), inside, Boundary::Child));
                        continue;
                    },
                    StmtView::Defer {
                        body: Some(statement),
                        ..
                    } => {
                        let depth = match body.controls.last_for(id) {
                            Some(CheckedControl::ExpandDefer { depth, .. }) => *depth,
                            _ => 0,
                        };
                        let delayed = result.deferred.push(Deferred {
                            registration: scope,
                            depth,
                        });
                        let cleanup = Scope {
                            deferred: Some(delayed),
                            ..scope
                        };
                        pending.push((Stmt(statement), cleanup, Boundary::Scope));
                        continue;
                    },
                    _ => {},
                }
            }
            let arms = Arms::at(site, ir, body, world);
            let test = assertions.get(&site).copied();
            // Push the test first so its subtree receives higher (earlier)
            // execution ordinals. Lexical lookup stays in source order.
            if let Some(test) = test {
                pending.push((test, scope, Boundary::Child));
            }
            let pair = (arms.yes.is_some() && arms.no.is_some() && arms.taken.is_none())
                .then(|| self.region(scope.region, Guard::Pair));
            site.children(ir, |child| {
                if Some(child) == test {
                    return;
                }
                let mut next = scope;
                let yes = arms.yes == Some(child);
                let branch = yes
                    || arms.no == Some(child)
                    || matches!((site, child), (FrameNode::Directive(_), Stmt(_)));
                if branch && arms.taken != Some(yes) {
                    next.region = if let Some(pair) = pair {
                        self.region(pair, Guard::Arm {
                            first: self.regions.len(),
                        })
                    } else {
                        self.region(scope.region, Guard::Conditional)
                    };
                    if arms.taken.is_some() {
                        next.path = Path::Skipped;
                    } else if frame != 0
                        && scope.deferred.is_none()
                        && scope.reachable()
                        && matches!(site, Stmt(_))
                        && let Stmt(arm) = child
                        && closed.contains(arm)
                    {
                        self.close_arm(frame, next.region, scope.order);
                    }
                }
                let boundary = if branch && matches!(child, Stmt(_)) {
                    Boundary::Scope
                } else {
                    Boundary::Child
                };
                pending.push((child, next, boundary));
            });
        }
        if !paths {
            return result;
        }
        // Only the call itself (copy, defaults and body) joins the failure
        // details. Assign its region *after* visiting the operands: explicit
        // overrides also execute on success, without taking a copy.
        for ((id, _), (nodes, assertion)) in body.expansions.iter().zip(plans) {
            if let Some(guard) = assertion
                && let Some(scope) = sites.get_mut(&Expr(*id))
            {
                if guard.passes == Some(true) {
                    scope.path = Path::Skipped;
                }
                scope.region = failures
                    .get(&nodes.values)
                    .copied()
                    .unwrap_or_else(|| self.region(scope.region, Guard::Failure(nodes.values)));
                if guard.passes == Some(false) {
                    // A failing assertion always needs the details, unless
                    // the module has disabled the assertion itself.
                    self.regions[scope.region].guard = Guard::Assertion(nodes.values);
                }
            }
        }
        result
    }
}
