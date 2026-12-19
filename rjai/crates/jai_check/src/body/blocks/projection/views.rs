//! Negative evidence for a guarded local view. Its condition need not run for
//! a forward read when even the selected arm cannot introduce that spelling.
//! Never admit an operand or publish the guessed *result* of a condition.

use super::*;

pub(super) struct Probe {
    operand: LocalExprId,
    outputs: SmallVec<[SymId; 1]>,
}

#[derive(Default)]
pub(super) struct GuardedViews {
    probes: FxHashMap<LocalStmtId, Probe>,
    // Unknown once is enough to require the real condition on all replans.
    required: FxHashSet<LocalStmtId>,
    omitted: Omitted,
}

// A skipped producer could itself shadow the operand. Keep only the names
// it could expose, resolved at its own cut, never unscoped child IR handles.
#[derive(Default, Clone)]
struct Omitted {
    bindings: FxHashMap<SymId, Option<FxHashSet<SymId>>>,
    open: Vec<(UsingFilter, Option<ScopeId>)>,
}

impl Omitted {
    fn add(&mut self, symbol: SymId, members: Option<FxHashSet<SymId>>) {
        use std::collections::hash_map::Entry;
        match self.bindings.entry(symbol) {
            Entry::Vacant(slot) => {
                slot.insert(members);
            },
            Entry::Occupied(mut slot) => match (slot.get_mut(), members) {
                (Some(known), Some(additional)) => known.extend(additional),
                (slot, _) => *slot = None,
            },
        }
    }

    fn open_may_bind(&self, checker: &BodyChecker<'_, '_>, site: LocalExprId, name: SymId) -> bool {
        self.open.iter().any(|(filter, exports)| {
            filter.origins(name).into_iter().any(|origin| {
                exports.is_none_or(|scope| {
                    !matches!(
                        checker.view_lookup(site, origin, Some(scope)),
                        Some(LookupAnswer::NotFound)
                    )
                })
            })
        })
    }
}

fn operand(ir: &Fragment, stmt: LocalStmtId) -> Option<LocalExprId> {
    let StmtView::Using { using } = ir.stmt(stmt) else {
        return None;
    };
    let expr = match ir.using(using).operand {
        jai_ir::UsingOperand::Expr(Some(expr)) => expr,
        jai_ir::UsingOperand::Declaration(decl)
            if ir.declaration(decl).kind == DeclarationKind::Constant =>
        {
            let Initializer::Values(list) = ir.declaration(decl).initializer else {
                return None;
            };
            let mut values = ir.list(list);
            if values.len() != 1 {
                return None;
            }
            values.next()?
        },
        _ => return None,
    };
    matches!(ir.expr(expr), ExprView::Ident { backticks: 0, .. }).then_some(expr)
}

// Selector and insertion results cannot be inferred by looking for tokens.
fn declarations(ir: &Fragment) -> Option<impl Iterator<Item = (SymId, jai_ir::LocalDeclId)> + '_> {
    let FragmentRoot::Statement(root) = ir.root() else {
        return None;
    };
    let StmtView::Block { statements } = ir.stmt(root) else {
        return None;
    };
    if ir
        .list(statements)
        .any(|stmt| is_member_selection(ir, stmt))
    {
        return None;
    }
    Some(member_region_declarations(ir, root).flat_map(|(_, decl)| {
        ir.declaration(decl)
            .targets
            .iter()
            .filter_map(move |target| {
                if let jai_ir::DeclTarget::Bind { name, .. } = target {
                    Some((name.symbol, decl))
                } else {
                    None
                }
            })
    }))
}

fn members(ir: &Fragment, decl: jai_ir::LocalDeclId) -> Option<FxHashSet<SymId>> {
    let Initializer::Aggregate(id) = ir.declaration(decl).initializer else {
        return None;
    };
    let aggregate = ir.aggregate(id);
    if aggregate.kind != jai_ir::TypeSyntaxAggregateKind::Struct
        || aggregate.parameters.is_some()
        || aggregate.modify.is_some()
    {
        return None;
    }
    let body = ir.lower_aggregate_body(id)?;
    Some(declarations(&body)?.map(|(name, _)| name).collect())
}

impl GuardedViews {
    pub(super) fn reset(&mut self) {
        self.probes.clear();
        self.omitted.bindings.clear();
        self.omitted.open.clear();
    }

    pub(super) fn inherit(&mut self, parent: &Self) {
        self.omitted.clone_from(&parent.omitted);
    }

    pub(super) fn merge(&mut self, child: &mut Self) {
        self.omitted = std::mem::take(&mut child.omitted);
    }

    pub(super) fn defer(
        &mut self,
        checker: &BodyChecker<'_, '_>,
        guard: LocalStmtId,
        arm: LocalStmtId,
        names: &FxHashSet<SymId>,
        exact: impl Fn(LocalStmtId, StmtView) -> bool,
    ) -> bool {
        if self.required.contains(&guard) {
            return false;
        }
        let ir = checker.fragment;
        let id = match ir.stmt(arm) {
            StmtView::Block { statements } => {
                let mut items = ir.list(statements);
                if items.len() != 1 {
                    return false;
                }
                items.next().expect("one statement")
            },
            _ => arm,
        };
        let Some(operand) = operand(ir, id) else {
            return false;
        };
        let view = ir.stmt(id);
        if exact(id, view) {
            return false;
        }
        let filter = match checker.contribution(view) {
            Contribution::View { filter, .. } => filter,
            Contribution::Declaration(decl, Some(filter)) => {
                for target in &ir.declaration(decl).targets {
                    let jai_ir::DeclTarget::Bind { name, .. } = target else {
                        return false;
                    };
                    if names.contains(&name.symbol) {
                        return false;
                    }
                }
                filter
            },
            _ => return false,
        };
        let outputs = names
            .iter()
            .flat_map(|&name| filter.origins(name))
            .collect();
        self.probes.insert(guard, Probe { operand, outputs });
        true
    }

    pub(super) fn deferred(&self, id: LocalStmtId) -> Option<&Probe> {
        self.probes.get(&id)
    }
    pub(super) fn require(&mut self, id: LocalStmtId) {
        self.required.insert(id);
    }

    pub(super) fn may_shadow(
        &self,
        checker: &BodyChecker<'_, '_>,
        site: LocalExprId,
        name: SymId,
    ) -> bool {
        self.omitted.bindings.contains_key(&name) || self.omitted.open_may_bind(checker, site, name)
    }

    pub(super) fn excludes(&self, checker: &BodyChecker<'_, '_>, probe: &Probe) -> Checked<bool> {
        let ExprView::Ident { symbol, .. } = checker.fragment.expr(probe.operand) else {
            unreachable!()
        };
        if self.omitted.open_may_bind(checker, probe.operand, symbol) {
            return Ok(false);
        }
        if let Some(possible) = self.omitted.bindings.get(&symbol)
            && possible
                .as_ref()
                .is_none_or(|names| probe.outputs.iter().any(|n| names.contains(n)))
        {
            return Ok(false);
        }
        let span = checker.fragment.expr_span(probe.operand);
        Ok(match checker.view_source(probe.operand) {
            Some(Source::Admitting(wait)) => return checker.fact(span, Err(wait)),
            Some(Source::Module(module)) => {
                let scope = checker.fact(span, checker.world.module_export_scope(module))?;
                probe.outputs.iter().all(|&name| {
                    matches!(
                        checker.view_lookup(probe.operand, name, Some(scope)),
                        Some(LookupAnswer::NotFound)
                    )
                })
            },
            Some(Source::Struct(body)) => declarations(body)
                .is_some_and(|mut items| !items.any(|(name, _)| probe.outputs.contains(&name))),
            None => false,
        })
    }

    pub(super) fn omit(&mut self, checker: &BodyChecker<'_, '_>, id: LocalStmtId) {
        let ir = checker.fragment;
        let skipped = &mut self.omitted;
        // any_contribution walks a skipped subtree out of source order.
        // Only a lone producer has this cut: a sibling could shadow its operand.
        let mut producers = SmallVec::<[_; 1]>::new();
        checker.any_contribution(id, ir.stmt(id), |stmt, _| {
            producers.push(stmt);
            false
        });
        let single = producers.len() == 1;
        for stmt in producers {
            let view = ir.stmt(stmt);
            let filter = match checker.contribution(view) {
                Contribution::Declaration(decl, filter) => {
                    for target in &ir.declaration(decl).targets {
                        if let jai_ir::DeclTarget::Bind { name, .. } = target {
                            skipped.add(name.symbol, members(ir, decl));
                        }
                    }
                    let Some(filter) = filter else { continue };
                    filter
                },
                Contribution::View { filter, .. } => filter,
                _ => {
                    skipped.open.push((UsingFilter::All, None));
                    continue;
                },
            };
            let mut exports = None;
            if single
                && let Some(expr) = operand(ir, stmt)
                && let ExprView::Ident { symbol, .. } = ir.expr(expr)
                && !skipped.bindings.contains_key(&symbol)
                && !skipped.open_may_bind(checker, expr, symbol)
            {
                match checker.view_source(expr) {
                    Some(Source::Module(module)) => {
                        // Never wait on omitted work. A pending scope, like a
                        // bypass in view_lookup, gives no negative evidence.
                        exports = checker.world.module_export_scope(module).ok();
                    },
                    Some(Source::Struct(body)) if !matches!(filter, UsingFilter::Mapped(_)) => {
                        if let Some(items) = declarations(body) {
                            for (name, decl) in items {
                                if filter.permits(name) {
                                    skipped.add(name, members(body, decl));
                                }
                            }
                            continue;
                        }
                    },
                    _ => {},
                }
            }
            skipped.open.push((filter, exports));
        }
    }
}

enum Source<'a> {
    Admitting(WaitTarget),
    Module(ModuleInstanceId),
    Struct(&'a Fragment),
}

impl BodyChecker<'_, '_> {
    fn view_lookup(
        &self,
        expr: LocalExprId,
        symbol: SymId,
        namespace: Option<ScopeId>,
    ) -> Option<LookupAnswer> {
        let site = if let Some(scope) = namespace {
            LookupSite {
                scope,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            }
        } else {
            LookupSite {
                scope: self.lexical_scope(),
                syntax: self
                    .fragment
                    .node_context(jai_ir::LocalNode::Expression(expr)),
            }
        };
        let request = LookupRequest {
            site,
            symbol,
            kind: LookupKind::Single,
            backticks: 0,
            type_query: false,
            span: self.fragment.expr_span(expr),
            consumer: self.consumer,
        };
        let mut bypasses = Vec::new();
        let lookup = if namespace.is_some() {
            scope::lookup_namespace
        } else {
            scope::lookup
        };
        let answer = lookup(self.world, request, &mut bypasses).ok()?;
        bypasses.is_empty().then_some(answer)
    }

    // Like unique_local, but never publish a bypass, dependency or demand.
    fn view_source(&self, expr: LocalExprId) -> Option<Source<'_>> {
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.fragment.expr(expr)
        else {
            return None;
        };
        if self.graft(symbol, Some(expr)).is_some()
            || self.draft.type_params.contains_key(&symbol)
            || symbol == SymId::CONTEXT
            || self.builtin_type(symbol).is_some()
        {
            return None;
        }
        let source = |def| match self.world.admitted_module(def, self.consumer) {
            Ok(Some(module)) => Some(Source::Module(module)),
            Ok(None) => self.world.struct_members(def).map(Source::Struct),
            Err(wait) => Some(Source::Admitting(wait)),
        };
        for layer in self.layers(symbol, Some(expr)) {
            let peer = self.layer_bindings(&layer).next();
            if peer.is_some_and(|binding| !self.live_promotion(&layer, binding)) {
                break;
            }
            if let Some(scope) = layer.imports {
                match self.view_lookup(expr, symbol, Some(scope))? {
                    LookupAnswer::NotFound => (),
                    LookupAnswer::Single(hit) if peer.is_none() => return source(hit.def),
                    _ => return None,
                }
            }
            if peer.is_some() {
                break;
            }
        }
        let local = self.probe_local(symbol, 0, Some(expr));
        if let Some(module) = local.stored_module() {
            return Some(Source::Module(module));
        }
        if let Some(def) = local.selected_static() {
            return source(def);
        }
        if matches!(local, inline::LocalRead::Missing)
            && let LookupAnswer::Single(hit) = self.view_lookup(expr, symbol, None)?
        {
            return source(hit.def);
        }
        None
    }
}
