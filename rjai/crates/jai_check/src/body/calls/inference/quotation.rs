//! Prove which runtime parameters are quotations without evaluating a hook.
//! The real #modify invocation alone decides acceptance and concrete types.

use jai_ir::DeclTarget;

use super::visibility::Exports;
use super::*;

// A hook can unconditionally write Code without using the incoming type.
// This is stronger than projecting a particular call's outgoing mode: even
// a type-dependent hook can happen to return Code on all accepted paths.
#[derive(Default)]
struct Access {
    stores: usize,
    opaque: bool,
}

pub(super) struct Hook {
    ir: Fragment,
    scope: ScopeId,
    root: LocalStmtId,
    assigned: FxHashMap<SymId, Access>,
    pub(super) outputs: jai_core::RawBitSet,
}

#[derive(Clone, Copy)]
pub(super) struct Caller<'a> {
    pub call: TemplateCall<'a>,
    pub exports: &'a Exports,
    pub position: usize,
    pub evidence: &'a Evidence,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Value(Option<TypeId>),
    Quote,
    Unknown,
}

impl Mode {
    pub(super) fn of(ty: TypeId) -> Self {
        if ty == TypeId::CODE {
            Self::Quote
        } else {
            Self::Value(Some(ty))
        }
    }

    fn join(left: Option<Self>, right: Option<Self>) -> Option<Self> {
        match (left, right) {
            (None, mode) | (mode, None) => mode,
            (Some(a), Some(b)) if a == b => Some(a),
            (Some(Self::Value(_)), Some(Self::Value(_))) => Some(Self::Value(None)),
            _ => Some(Self::Unknown),
        }
    }
}

impl BodyChecker<'_, '_> {
    pub(super) fn project_hook(
        &mut self,
        decl: DefId,
        header: &ProcedureHeader,
        site: &Arguments<'_>,
        evidence: &mut Evidence,
    ) -> Checked<Option<Box<Hook>>> {
        let pool = self.pool();
        let params = || header.params.iter().chain(header.variadic.iter());
        if !params().any(|p| {
            p.binder == ParameterBinder::Runtime
                && matches!(pool.type_view(p.ty), TypeView::PolymorphicVar(_))
        }) {
            return Ok(None);
        }
        let Some((_, source, proc)) = self.world.procedure_source(decl) else {
            return Ok(None);
        };
        let Some(ir) = proc
            .modify
            .and_then(|anchor| source.lower_syntax_body(anchor))
        else {
            return Ok(None);
        };
        let Some(scope) = self.world.signature_scope(decl) else {
            return Ok(None);
        };
        let FragmentRoot::Statement(root) = ir.root() else {
            return Ok(None);
        };
        let mut assigned = FxHashMap::<SymId, Access>::default();
        for id in ir.expr_ids() {
            match ir.expr(id) {
                ExprView::Binary { op, lhs, .. } if crate::body::expr::assignment(op).is_some() => {
                    let ExprView::Ident {
                        symbol,
                        backticks: 0,
                    } = ir.expr(lhs)
                    else {
                        return Ok(None);
                    };
                    let access = assigned.entry(symbol).or_default();
                    if op == Operator::Assign {
                        access.stores += 1;
                    } else {
                        access.opaque = true;
                    }
                },
                ExprView::Unary {
                    op: Operator::Star, ..
                } => return Ok(None),
                _ if self.hidden_writes(scope, &ir, id)? => return Ok(None),
                _ => {},
            }
        }
        for id in ir.stmt_ids() {
            match ir.stmt(id) {
                StmtView::Decl { decl } => {
                    for target in &ir.declaration(decl).targets {
                        let DeclTarget::Bind { name, .. } = target else {
                            return Ok(None);
                        };
                        assigned.entry(name.symbol).or_default().opaque = true;
                    }
                },
                StmtView::Assembly(_) | StmtView::Using { .. } | StmtView::Directive { .. } => {
                    return Ok(None);
                },
                _ => {},
            }
        }
        for name in header.binders(pool) {
            assigned.entry(name).or_default();
        }
        let mut hook = Box::new(Hook {
            ir,
            scope,
            root,
            assigned,
            outputs: jai_core::RawBitSet::new(),
        });
        // A second source, a restriction or a selected default can need the
        // incoming type even if the hook never reads it (e.g. size_of(T)).
        let mut candidates = FxHashMap::default();
        let mut seen = FxHashSet::default();
        for (index, param) in params().enumerate() {
            if param.binder == ParameterBinder::TypeParameter {
                seen.insert(param.name);
                candidates.remove(&param.name);
            }
            for name in type_binders(pool, param.ty) {
                if !seen.insert(name) {
                    candidates.remove(&name);
                } else if param.binder == ParameterBinder::Runtime
                    && matches!(pool.type_view(param.ty), TypeView::PolymorphicVar(_))
                    && hook
                        .assigned
                        .get(&name)
                        .is_some_and(|a| !a.opaque && a.stores > 0)
                    && match site.fixed.get(index) {
                        Some(actual) => actual.is_some_and(|(_, arg)| !arg.spread),
                        None => !site.extra.iter().any(|(_, arg)| arg.spread),
                    }
                {
                    candidates.insert(name, (index, param, 0usize));
                }
            }
        }
        for (name, _) in header.restrictions() {
            candidates.remove(name);
        }
        if candidates.is_empty() {
            return Ok(Some(hook));
        }
        // Token ownership includes references in type syntax, captures and
        // delayed code, not just value reads in the immediate expression arena.
        for name in hook.ir.lexical_inputs(hook.ir.span()) {
            let Some(name) = name else {
                return Ok(None);
            };
            if let Some((_, _, mentions)) = candidates.get_mut(&name) {
                *mentions += 1;
            }
        }
        let mut required = FxHashSet::default();
        for (param, actual) in header.params.iter().zip(site.fixed) {
            if actual.is_none()
                && let Some(ParameterDefault::Value(source)) = param.default
                && (param.binder != ParameterBinder::Runtime || param.stage.binds)
            {
                let Some(fragment) = self.world.signature_fragment(source.fragment) else {
                    return Ok(Some(hook));
                };
                let span = fragment.expr_span(LocalExprId::from_u32(source.index));
                for name in fragment.lexical_inputs(span) {
                    let Some(name) = name else {
                        return Ok(Some(hook));
                    };
                    required.insert(name);
                }
            }
        }
        for (name, (index, param, mentions)) in candidates {
            if mentions == hook.assigned[&name].stores
                && !required.contains(&name)
                && !required.contains(&param.name)
                && (!param.using || required.is_empty())
                && hook.quotation(self, name, Mode::Unknown, None)? == Mode::Quote
            {
                hook.outputs.insert(index);
                evidence.hook_type_slots.push(name);
            }
        }
        Ok(Some(hook))
    }
}

impl Hook {
    /// Evidence for a diagnostic, not a way to predict execution. Prefer an
    /// immutable input mentioned by the hook to an incidental later read.
    pub(super) fn input_names(&self) -> FxHashSet<SymId> {
        self.ir
            .expr_ids()
            .filter_map(|id| match self.ir.expr(id) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } if self.immutable(symbol) => Some(symbol),
                _ => None,
            })
            .collect()
    }

    fn immutable(&self, name: SymId) -> bool {
        self.assigned
            .get(&name)
            .is_none_or(|a| a.stores == 0 && !a.opaque)
    }

    /// From the incoming Code bit, compute the possible outgoing modes at
    /// accepting returns, or prove quotation if all paths reject. With no
    /// caller, no supplied flag can remove a path.
    pub(super) fn quotation(
        &self,
        checker: &mut BodyChecker<'_, '_>,
        binder: SymId,
        incoming: Mode,
        caller: Option<Caller<'_>>,
    ) -> Checked<Mode> {
        let Some(access) = self.assigned.get(&binder) else {
            return Ok(incoming);
        };
        if access.opaque {
            return Ok(Mode::Unknown);
        }
        if access.stores == 0 {
            return Ok(incoming);
        }
        let mut visited = 0;
        let ir = &self.ir;
        let flag = |checker: &mut BodyChecker<'_, '_>, expr: Option<LocalExprId>| match expr {
            Some(id) => self.hook_flag(checker, id, caller),
            None => Ok(None),
        };
        // Joining at each branch keeps this linear even with many conditions.
        #[derive(Clone, Copy)]
        enum Work {
            Stmt(LocalStmtId),
            Else(Option<Mode>, Option<LocalStmtId>),
            Join(Option<Mode>),
        }
        let mut work = SmallVec::<[_; 8]>::from_slice(&[Work::Stmt(self.root)]);
        let mut flow = Some(incoming);
        let mut exits = None;
        let mut rejected = None;
        while let Some(step) = work.pop() {
            let id = match step {
                Work::Else(before, no) => {
                    work.push(Work::Join(flow));
                    flow = before;
                    if let Some(id) = no {
                        work.push(Work::Stmt(id));
                    }
                    continue;
                },
                Work::Join(other) => {
                    flow = Mode::join(flow, other);
                    continue;
                },
                Work::Stmt(id) => id,
            };
            match ir.stmt(id) {
                StmtView::Block { statements } => {
                    work.extend(ir.list(statements).rev().map(Work::Stmt))
                },
                StmtView::Expr { values } => {
                    for expr in ir.list(values) {
                        let ExprView::Binary {
                            op: Operator::Assign,
                            lhs,
                            rhs,
                        } = ir.expr(expr)
                        else {
                            continue;
                        };
                        if !matches!(ir.expr(lhs), ExprView::Ident {symbol, backticks: 0} if symbol==binder)
                        {
                            continue;
                        }
                        visited += 1;
                        if flow.is_none() {
                            continue;
                        }
                        let ExprView::Ident {
                            symbol,
                            backticks: 0,
                        } = ir.expr(rhs)
                        else {
                            return Ok(Mode::Unknown);
                        };
                        if symbol == binder {
                            continue;
                        }
                        flow = Some(self.rhs_mode(checker, symbol, rhs)?);
                    }
                },
                StmtView::If(branch) if !branch.is_switch => {
                    let guard = if flow.is_some() {
                        flag(checker, branch.condition)?
                    } else {
                        None
                    };
                    work.push(Work::Else(
                        if guard == Some(true) { None } else { flow },
                        branch.no,
                    ));
                    if guard == Some(false) {
                        flow = None;
                    }
                    if let Some(yes) = branch.yes {
                        work.push(Work::Stmt(yes));
                    }
                },
                StmtView::Return { values, .. } => {
                    if flow.is_none() {
                        continue;
                    }
                    let target = if flag(checker, ir.list(values).next())? == Some(false) {
                        &mut rejected
                    } else {
                        &mut exits
                    };
                    *target = Mode::join(*target, flow.take());
                },
                StmtView::Empty | StmtView::Decl { .. } => {},
                _ => return Ok(Mode::Unknown),
            }
        }
        // A store hidden inside another expression isn't a statement transfer.
        if visited != access.stores {
            return Ok(Mode::Unknown);
        }
        // With only rejecting exits, a unanimous quotation still cuts
        // publication dependencies while we collect the hook's inputs.
        // Rejection alone never licenses executing a runtime argument.
        Ok(match Mode::join(exits, flow) {
            Some(mode) => mode,
            None if rejected == Some(Mode::Quote) => Mode::Quote,
            None => Mode::Unknown,
        })
    }

    // A checked header may require running code. Follow only authored name
    // aliases, each in its own lexical scope, even when a header is ready.
    fn rhs_mode(
        &self,
        checker: &mut BodyChecker<'_, '_>,
        mut symbol: SymId,
        rhs: LocalExprId,
    ) -> Checked<Mode> {
        if self.assigned.contains_key(&symbol) {
            return Ok(Mode::Unknown);
        }
        let mut seen = FxHashSet::default();
        let (mut scope, mut ir, mut expr) = (self.scope, &self.ir, rhs);
        loop {
            if checker.world.polymorphic_binding(scope, symbol).is_some() {
                return Ok(Mode::Unknown);
            }
            let site = LookupSite {
                scope,
                syntax: ir.node_context(LocalNode::Expression(expr)),
            };
            let at = ir.expr_span(expr);
            let def = match checker.lookup_at(symbol, 0, site, LookupKind::Single, at)? {
                LookupAnswer::NotFound => {
                    return Ok(checker.builtin_type(symbol).map_or(Mode::Unknown, Mode::of));
                },
                LookupAnswer::Single(hit) => hit.def,
                _ => return Ok(Mode::Unknown),
            };
            if checker.world.is_aggregate_declaration(def) {
                return Ok(Mode::Value(None));
            }
            if !seen.insert(def) {
                return Ok(Mode::Unknown);
            }
            let Some(input) = checker.world.constant_declaration(def) else {
                return Ok(Mode::Unknown);
            };
            let Some((owner, value)) = input.constant_initializer() else {
                return Ok(Mode::Unknown);
            };
            (scope, ir, expr) = (owner, input.fragment(), value);
            let ExprView::Ident {
                symbol: name,
                backticks: 0,
            } = ir.expr(expr)
            else {
                return Ok(Mode::Unknown);
            };
            symbol = name;
        }
    }

    // A caller can prune paths for publication, never for output-slot elision.
    fn hook_flag(
        &self,
        checker: &mut BodyChecker<'_, '_>,
        mut expr: LocalExprId,
        caller: Option<Caller<'_>>,
    ) -> Checked<Option<bool>> {
        let mut negate = false;
        while let ExprView::Unary {
            op: Operator::Bang,
            value,
        } = self.ir.expr(expr)
        {
            negate = !negate;
            expr = value;
        }
        let flag = if let ExprView::Binary {
            op: op @ (Operator::Equal | Operator::NotEqual),
            lhs,
            rhs,
        } = self.ir.expr(expr)
            && let Some(caller) = caller
        {
            // A declared expansion result can settle a type test before
            // any execution of the expansion or its caller lookups.
            let mut ty = |id| {
                let ExprView::Ident {
                    symbol,
                    backticks: 0,
                } = self.ir.expr(id)
                else {
                    return Ok(None);
                };
                if let Some(access) = self.assigned.get(&symbol) {
                    return Ok(match caller.evidence.bindings.get(symbol) {
                        Some(PolyArg::Type(ty)) if access.stores == 0 && !access.opaque => Some(ty),
                        _ => None,
                    });
                }
                Ok::<_, CheckError>(match self.rhs_mode(checker, symbol, id)? {
                    Mode::Quote => Some(TypeId::CODE),
                    Mode::Value(ty) => ty,
                    Mode::Unknown => None,
                })
            };
            ty(lhs)?
                .zip(ty(rhs)?)
                .map(|(a, b)| (a == b) == (op == Operator::Equal))
        } else if let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.ir.expr(expr)
            && let Some(caller) = caller
            && self.immutable(symbol)
        {
            caller.flag(checker, symbol)?
        } else {
            bool_literal(&self.ir, expr)
        };
        Ok(flag.map(|value| value ^ negate))
    }
}

fn bool_literal(ir: &Fragment, id: LocalExprId) -> Option<bool> {
    match ir.expr(id) {
        ExprView::Literal {
            kind: jai_ir::LiteralKind::Bool(value),
            ..
        } => Some(value),
        _ => None,
    }
}

impl Caller<'_> {
    fn flag(self, checker: &mut BodyChecker<'_, '_>, symbol: SymId) -> Checked<Option<bool>> {
        let Self {
            call,
            exports,
            position,
            evidence,
        } = self;
        let Some(index) = call.header.params.iter().position(|p| {
            p.name == symbol && p.binder == ParameterBinder::TypeParameter && p.ty == TypeId::BOOL
        }) else {
            return Ok(None);
        };
        let Some((source, arg)) = call.site.fixed[index] else {
            // Look at syntax only. A name here belongs to the default's
            // declaration scope and can depend on the very prefix in dispute.
            let Some(ParameterDefault::Value(source)) = call.header.params[index].default else {
                return Ok(None);
            };
            return Ok(checker
                .world
                .signature_fragment(source.fragment)
                .and_then(|ir| bool_literal(ir, LocalExprId::from_u32(source.index))));
        };
        let pool = checker.pool();
        let boolean = |value: Option<ConstId>| match pool.const_view(value?) {
            ConstView::Bool(value) => Some(value),
            _ => None,
        };
        let checked = match evidence.slots[index] {
            ArgumentSlot::Checked(val) => Some(val.known()),
            ArgumentSlot::Converted { value, .. } => Some(value),
            _ => None,
        };
        if source < position {
            return Ok(checked.and_then(boolean));
        }
        let ir = checker.fragment;
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = ir.expr(arg.value)
        else {
            return Ok(bool_literal(ir, arg.value));
        };
        if exports.contains((symbol, 0)) {
            return Ok(None);
        }
        for (_, slot) in call
            .site
            .written_from(position + 1)
            .take_while(|&(i, _)| i < source)
            .filter(|&(_, slot)| !call.is_output(slot))
        {
            let id = call.site.supplied(slot).1.value;
            if may_publish(ir, id) && !self.ordinary_call(checker, id)? {
                return Ok(None);
            }
        }
        // A transitive demand may reach an earlier publisher only after
        // the flag and a subsequent shadow have both been processed. The
        // dependency checks above still apply to this forward reference.
        if let Some(value) = checked {
            return Ok(boolean(value));
        }
        if !plain_name(checker, symbol, arg.value, LookupKind::Single) {
            return Ok(None);
        }
        // A live view can hide a storage binding. Reject forward or pending
        // locals before unique_local can demand their declarations.
        let local = checker.probe_local(symbol, 0, Some(arg.value));
        if !matches!(local, inline::LocalRead::Missing) && local.storage().is_none() {
            return Ok(None);
        }
        match checker.unique_local(symbol, 0, Some(arg.value), ir.expr_span(arg.value))? {
            Some(inline::LocalRead::Missing) => {},
            other => {
                return Ok(other
                    .and_then(|local| local.storage())
                    .and_then(|(_, _, val)| boolean(val.constant())));
            },
        }
        let LookupAnswer::Single(hit) = checker.lookup_symbol(
            symbol,
            0,
            ir.node_context(LocalNode::Expression(arg.value)),
            LookupKind::Single,
            ir.expr_span(arg.value),
        )?
        else {
            return Ok(None);
        };
        Ok(checker
            .world
            .constant_declaration(hit.def)
            .and_then(|decl| {
                let (_, value) = decl.constant_initializer()?;
                bool_literal(decl.fragment(), value)
            }))
    }

    // A plain procedure can't publish caller bindings. Its name must itself
    // be independent of the pending producer, as must every preceding call.
    fn ordinary_call(self, checker: &mut BodyChecker<'_, '_>, id: LocalExprId) -> Checked<bool> {
        let ir = checker.fragment;
        let ExprView::Call { callee, args, .. } = ir.expr(id) else {
            return Ok(false);
        };
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = ir.expr(callee)
        else {
            return Ok(false);
        };
        if self.exports.contains((symbol, 0))
            || !checker.plain_callee(callee)
            || ir.list(args).any(|arg| may_publish(ir, arg.value))
        {
            return Ok(false);
        }
        Ok(
            match checker.potential_callees(checker.lexical_scope(), ir, callee)? {
                Some(LookupAnswer::Single(hit)) => !checker.world.may_expand(hit.def),
                Some(LookupAnswer::Overloads(hits)) => {
                    hits.iter().all(|hit| !checker.world.may_expand(hit.def))
                },
                _ => false,
            },
        )
    }
}

impl BodyChecker<'_, '_> {
    pub(super) fn plain_callee(&self, id: LocalExprId) -> bool {
        matches!(self.fragment.expr(id), ExprView::Ident{symbol,backticks:0}
            if plain_name(self, symbol, id, LookupKind::OverloadSet)
                && matches!(self.probe_local(symbol, 0, Some(id)),inline::LocalRead::Missing))
    }
}

// A lookup below the live blocks is not proof if a competing declaration,
// import or polymorphic binding could be selected instead.
fn plain_name(
    checker: &BodyChecker<'_, '_>,
    symbol: SymId,
    id: LocalExprId,
    kind: LookupKind,
) -> bool {
    !checker.draft.type_params.contains_key(&symbol)
        && checker
            .world
            .polymorphic_binding(checker.scope, symbol)
            .is_none()
        && !checker
            .proc_scopes()
            .any(|scope| scope.contains_key(&symbol))
        && checker.layers(symbol, Some(id)).iter().all(|layer| {
            (!kind.is_family() || layer.imports.is_none())
                && checker.layer_procedures(layer, symbol).next().is_none()
        })
}
