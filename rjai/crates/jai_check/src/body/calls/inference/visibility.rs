//! A runtime argument can publish names to later inputs, unless #modify
//! quotes it. Decide only that dependency here. Never execute a provisional
//! hook: its effects and the values it observed cannot be rolled back.

use jai_ir::{DeclTarget, FrameNode, Length, LocalTypeId, Procedure, TypeArg, TypeExprView};

use super::*;

// All keys are relative to the written call: zero selects its own scope.
// A selected expansion crosses one additional boundary to reach that
// scope. Keep unmarked names inside that body private, not depth zero.
type CallerName = (SymId, u8);

#[derive(Default)]
pub(super) struct Exports {
    names: FxHashSet<CallerName>,
    opaque: bool,
}

impl Exports {
    fn declaration(&mut self, ir: &Fragment, decl: jai_ir::LocalDeclId) {
        for target in &ir.declaration(decl).targets {
            if let DeclTarget::Bind { name, .. } = target
                && let Some(depth) = name.backticks.checked_sub(1)
            {
                self.names.insert((name.symbol, depth));
            }
        }
    }

    pub(super) fn contains(&self, name: CallerName) -> bool {
        self.opaque || self.names.contains(&name)
    }
}

type Reads = SmallVec<[(TextRange, Option<CallerName>); 2]>;

#[derive(Default)]
struct Effects {
    exports: Exports,
    reads: Reads,
    resolves_calls: bool,
    callee_after: Option<usize>,
}

impl Effects {
    fn opaque(&mut self, at: TextRange) {
        self.exports.opaque = true;
        self.reads.push((at, None));
    }

    fn include_reads(&mut self, other: Self) {
        self.reads.extend(other.reads);
        self.resolves_calls |= other.resolves_calls;
        self.callee_after = self.callee_after.max(other.callee_after);
    }
}

/// Publication is a separate demand from deduction. A signature probe can
/// already have supplied an incoming type without executing the expansion.
struct Pending {
    slot: usize,
    effects: Effects,
    probe: Option<(TypeId, Option<TypeId>)>,
}

/// A signature probe reads the written expression, not a macro's body. If
/// that macro must publish, its *selected* body's reads are demanded then.
#[derive(Clone, Copy)]
enum Use<'a> {
    Signature,
    Value,
    Forward(&'a Accesses, &'a Publications, usize),
    Publisher(&'a Publications),
}

#[derive(Clone, Copy)]
enum SyntaxNode {
    Frame(FrameNode),
    Query(FrameNode),
    Type(LocalTypeId),
}

type SyntaxWork = SmallVec<[SyntaxNode; 8]>;

// Header syntax and inferred arrow syntax contribute reads, but effects in
// those detached frames cannot themselves publish to the written call.
#[derive(Clone, Copy)]
enum FrameUse<'a> {
    Operand,
    CallbackHeader,
    Arrow(&'a [SymId]),
    Run,
}

impl FrameUse<'_> {
    fn shadows(self, (symbol, ticks): CallerName) -> bool {
        matches!(self, Self::Arrow(names) if ticks == 0
            && names.binary_search_by_key(&symbol.to_u32(), |name| name.to_u32()).is_ok())
    }
}

fn header_syntax(procedure: &Procedure, work: &mut SyntaxWork) {
    use SyntaxNode::{Frame, Type};
    for param in &procedure.params {
        work.extend(
            param
                .ty
                .into_iter()
                .chain(param.constraint.map(|(_, ty)| ty))
                .map(Type),
        );
        work.extend(param.default.map(|expr| Frame(FrameNode::Expr(expr))));
    }
    for result in &procedure.returns {
        work.extend(result.ty.map(Type));
        work.extend(result.default.map(|expr| Frame(FrameNode::Expr(expr))));
    }
}

fn type_syntax(ir: &Fragment, ty: LocalTypeId, work: &mut SyntaxWork, effects: &mut Effects) {
    use SyntaxNode::{Frame, Type};
    let expr = |id| Frame(FrameNode::Expr(id));
    match ir.ty(ty) {
        TypeExprView::Named { path } => {
            if let Some(name) = ir.list(path).next() {
                effects.reads.push((ir.type_span(ty), Some((name, 0))));
            }
        },
        TypeExprView::Member { base, .. } => work.push(Type(base)),
        TypeExprView::Pointer { pointee } => work.push(Type(pointee)),
        TypeExprView::Reflected { operand }
        | TypeExprView::Value {
            expression: operand,
        } => {
            work.push(expr(operand));
        },
        TypeExprView::FixedArray { length, element } => {
            work.push(Type(element));
            if let Length::Symbolic { expression, .. } | Length::Expression(expression) =
                ir.length(length)
            {
                work.push(expr(expression));
            }
        },
        TypeExprView::ResizableArray { element } | TypeExprView::ArrayView { element } => {
            work.push(Type(element));
        },
        TypeExprView::TypeDirective { inner, .. } => work.push(Type(inner)),
        TypeExprView::InlineTypeSet { types, .. } => work.extend(ir.list(types).map(Type)),
        TypeExprView::Poly(poly) => work.extend(poly.restriction.map(|(_, ty)| Type(ty))),
        TypeExprView::Application(app) => {
            work.push(Type(app.base));
            work.extend(ir.list(app.args).map(|arg| match arg {
                TypeArg::Type { ty, .. } => Type(ty),
                TypeArg::Value { value, .. } => expr(value),
            }));
            work.extend(app.value_expression.map(expr));
            work.extend(
                ir.list(app.member_values)
                    .map(|value| expr(value.expression)),
            );
        },
        TypeExprView::Procedure { header } => header_syntax(ir.procedure(header), work),
        TypeExprView::AnonymousAggregate { .. } => {
            // Its detached member scope isn't needed to classify ordinary
            // type paths. Keep the existing conservative syntax summary.
            let at = ir.type_span(ty);
            effects.reads.extend(
                ir.lexical_names(at)
                    .map(|name| (at, name.map(|n| (n.symbol, n.backticks)))),
            );
        },
        TypeExprView::Invalid { .. } => {},
    }
}

#[derive(Clone, Copy)]
struct Read {
    source: usize,
    slot: usize,
    at: TextRange,
    name: Option<CallerName>,
}

/// Index the last direct signature use once, on the first possible export.
/// Publish at the writer, not at the first read: deciding the mode of an
/// intervening operand can itself require a later Type argument or flag.
#[derive(Default)]
struct Inputs {
    named: FxHashMap<Option<CallerName>, Read>,
    any: Option<Read>,
}

impl Inputs {
    fn consumer(&self, source: usize, exports: &Exports) -> Option<Read> {
        if exports.opaque {
            self.any
        } else {
            exports
                .names
                .iter()
                .filter_map(|&name| self.named.get(&Some(name)))
                .chain(self.named.get(&None))
                .max_by_key(|r| r.source)
                .copied()
        }
        .filter(|r| r.source > source)
    }
}

/// A run counts only actual changes to lookup, not expressions that might
/// publish. Keep storage, checked rows and all references to them in place.
struct Run {
    source: usize,
    names: usize,
    exports: usize,
}

/// The crossed suffix in reverse source order. The lexical log itself must
/// reflect the prefix: quotations walk it directly, not just `visible`.
#[derive(Default)]
struct Suffix {
    runs: Vec<Run>,
    names: Vec<(SymId, LocalName)>,
    exports: Vec<inline::Export>,
}

impl Suffix {
    fn suspend(&mut self, draft: &mut BodyDraft, run: Run) {
        let mark = draft.lexical.len() - run.names;
        // A successful argument supplies a value, never a statement splice.
        // Braced imports have already left scope. Only exported names remain.
        debug_assert!(
            draft.lexical[mark..]
                .iter()
                .all(|change| matches!(change, LexicalChange::Name(..)))
        );
        draft.unwind_scope(mark, |name, binding| self.names.push((name, binding)));
        let exports = &mut draft.pending_exports;
        exports.suspend(exports.len() - run.exports, &mut self.exports);
        self.runs.push(run);
    }

    fn restore(&mut self, draft: &mut BodyDraft, runs: &mut Vec<Run>, before: usize) {
        while let Some(run) = self.runs.pop_if(|run| run.source < before) {
            for _ in 0..run.names {
                let (name, binding) = self.names.pop().expect("suspended name");
                draft.bind_name(name, binding);
            }
            for _ in 0..run.exports {
                draft
                    .pending_exports
                    .resume(self.exports.pop().expect("suspended export"));
            }
            runs.push(run);
        }
    }
}

type Sources = SmallVec<[usize; 1]>;
type Ready = SmallVec<[(usize, (usize, Option<TypeId>)); 2]>;

#[derive(Default)]
struct Accesses {
    // Exclusive end of the inspected written prefix. A blocked operand is
    // not in the index: even its indirect reads depend on the callee lookup.
    frontier: usize,
    blocked_after: Option<usize>,
    peers: FxHashMap<usize, PeerReads>,
    reads: FxHashMap<Option<CallerName>, Sources>,
    writes: FxHashMap<Option<CallerName>, Sources>,
    any_write: Sources,
    // A scheduled writer may itself be waiting for another peer. Keep
    // its names disputed until it has actually reached the ready queue.
    waiting: FxHashMap<CallerName, (usize, usize)>,
    resume: FxHashMap<usize, SmallVec<[(usize, Read); 1]>>,
}

// A Type peer can be a large expression shared by many publications.
// Cache syntax, never a lookup result or a selection-dependent call family.
struct PeerReads {
    names: FxHashSet<CallerName>,
    opaque: bool,
    last_write: Option<usize>,
}

impl Accesses {
    fn last_before(sources: &Sources, source: usize) -> Option<usize> {
        sources[..sources.partition_point(|&s| s < source)]
            .last()
            .copied()
    }

    fn callee_writer(&self, name: CallerName, source: usize) -> Option<usize> {
        [Some(name), None]
            .into_iter()
            .filter_map(|name| Self::last_before(self.writes.get(&name)?, source))
            .max()
    }

    fn peer_reads(&self, source: usize, reads: Reads) -> PeerReads {
        let last = |sources: &Sources| Self::last_before(sources, source);
        let mut names = FxHashSet::default();
        let mut opaque = false;
        for (_, name) in reads {
            if let Some(name) = name {
                names.insert(name);
            } else {
                opaque = true;
            }
        }
        let last_write = if opaque {
            last(&self.any_write)
        } else {
            names
                .iter()
                .filter_map(|&name| self.writes.get(&Some(name)).and_then(last))
                .chain(self.writes.get(&None).and_then(last))
                .max()
        };
        PeerReads {
            names,
            opaque,
            last_write,
        }
    }

    fn visibility(
        &self,
        reads: &PeerReads,
        source: usize,
        exports: Option<&Exports>,
    ) -> Probe<bool> {
        if exports.is_some_and(|exports| {
            reads.opaque
                || (exports.opaque && !reads.names.is_empty())
                || !reads.names.is_disjoint(&exports.names)
        }) {
            return Probe::Now(false);
        }
        // Recheck writers that were themselves postponed when we get there.
        if let Some(after) = reads.last_write.filter(|&s| s > source) {
            return Probe::After(after);
        }
        if !self.waiting.is_empty()
            && let Some(after) = reads
                .names
                .iter()
                .filter_map(|name| self.waiting.get(name).map(|&(_, after)| after))
                .max()
        {
            return Probe::After(after);
        }
        Probe::Now(true)
    }

    fn crosses_read(&self, exports: &Exports, source: usize, through: usize) -> bool {
        let crossed = |sources: &Sources| {
            sources
                .get(sources.partition_point(|&s| s <= source))
                .is_some_and(|&s| s <= through)
        };
        exports.opaque
            || self.reads.get(&None).is_some_and(crossed)
            || exports
                .names
                .iter()
                .any(|&name| self.reads.get(&Some(name)).is_some_and(crossed))
    }

    fn hold(&mut self, exports: &Exports, after: usize) {
        for &name in &exports.names {
            let (count, latest) = self.waiting.entry(name).or_default();
            *count += 1;
            *latest = (*latest).max(after);
        }
    }

    fn release(&mut self, exports: &Exports) {
        for name in &exports.names {
            let (count, _) = self.waiting.get_mut(name).expect("waiting writer");
            *count -= 1;
            if *count == 0 {
                self.waiting.remove(name);
            }
        }
    }
}

/// Only calls with potential caller bindings need a dependency index.
/// `writers` supplies earlier operands for body reads; `access` locates
/// intervening writers for forward context. Neither uses formal order.
#[derive(Default)]
pub(super) struct Publications {
    pub(super) journal: Journal,
    source: usize,
    settled_before: usize,
    access: Option<Box<Accesses>>,
    inputs: Option<Box<Inputs>>,
    entries: Vec<Option<Pending>>,
    writers: FxHashMap<CallerName, SmallVec<[usize; 1]>>,
}

/// A callback can still be waiting for its parameter types when publication
/// discovery ends. Keep the actual lookup changes through those late probes,
/// not the speculative read/write index or the potential writer graph.
#[derive(Default)]
pub(super) struct Journal {
    runs: Vec<Run>,
}

impl Journal {
    pub(super) fn record(&mut self, draft: &BodyDraft, source: usize, before: (usize, usize)) {
        let names = draft.lexical.len() - before.0;
        let exports = draft.pending_exports.len() - before.1;
        if names != 0 || exports != 0 {
            self.runs.push(Run {
                source,
                names,
                exports,
            });
        }
    }

    /// Walk a demand batch in its deduction order. Each check sees exactly
    /// the published runs before its source, including earlier late arrivals.
    /// Sorted batches cross each suffix only once. Restore even on a wait.
    pub(super) fn at_sources<'a, 'd, T>(
        &mut self,
        checker: &mut BodyChecker<'a, 'd>,
        work: impl IntoIterator<Item = (usize, T)>,
        mut check: impl FnMut(&mut BodyChecker<'a, 'd>, usize, T) -> Checked<()>,
    ) -> Checked<()> {
        let mut suffix = Suffix::default();
        let result = work.into_iter().try_for_each(|(source, item)| {
            self.visit(checker, &mut suffix, source, |this| {
                check(this, source, item)
            })
        });
        suffix.restore(checker.draft, &mut self.runs, usize::MAX);
        result
    }

    pub(super) fn at_source<'a, 'd, T>(
        &mut self,
        checker: &mut BodyChecker<'a, 'd>,
        source: usize,
        check: impl FnOnce(&mut BodyChecker<'a, 'd>) -> Checked<T>,
    ) -> Checked<T> {
        let mut suffix = Suffix::default();
        let result = self.visit(checker, &mut suffix, source, check);
        suffix.restore(checker.draft, &mut self.runs, usize::MAX);
        result
    }

    fn visit<'a, 'd, T>(
        &mut self,
        checker: &mut BodyChecker<'a, 'd>,
        suffix: &mut Suffix,
        source: usize,
        check: impl FnOnce(&mut BodyChecker<'a, 'd>) -> Checked<T>,
    ) -> Checked<T> {
        while let Some(run) = self.runs.pop_if(|run| run.source >= source) {
            suffix.suspend(checker.draft, run);
        }
        suffix.restore(checker.draft, &mut self.runs, source);
        let before = (
            checker.draft.lexical.len(),
            checker.draft.pending_exports.len(),
        );
        let result = if suffix.runs.is_empty() {
            check(checker)?
        } else {
            checker.uncached_operand(check)?
        };
        self.record(checker.draft, source, before);
        Ok(result)
    }
}

impl Publications {
    /// A resumed writer can precede operands already checked in their own scope.
    pub(super) fn settled(&self, source: usize) -> bool {
        source < self.settled_before
    }

    fn insert(&mut self, entry: Pending) {
        let exports = &entry.effects.exports;
        if exports.opaque || !exports.names.is_empty() {
            self.entries.push(Some(entry));
        }
    }

    // A read of one exported name settles the whole operand, including
    // names still indexed for other reads. A quotation never enters scope.
    fn pending(&self, name: CallerName) -> bool {
        self.writers
            .get(&name)
            .is_some_and(|writers| writers.iter().rev().any(|&i| self.entries[i].is_some()))
    }

    // Drain only the prefix preceding this reader. A possible write does
    // not kill an earlier one: the nearer operand may be a quotation.
    fn request(
        &mut self,
        source: usize,
        before: usize,
        reader: &Pending,
        work: &mut SmallVec<[(usize, Read); 1]>,
    ) {
        for &(at, name) in &reader.effects.reads {
            let read = Read {
                source,
                slot: reader.slot,
                at,
                name,
            };
            let Some(name) = name else {
                work.extend((0..before).map(|writer| (writer, read)));
                break;
            };
            if let std::collections::hash_map::Entry::Occupied(mut entry) = self.writers.entry(name)
            {
                let writers = entry.get_mut();
                let end = writers.partition_point(|&i| i < before);
                work.extend(writers.drain(..end).map(|writer| (writer, read)));
                if writers.is_empty() {
                    entry.remove();
                }
            }
        }
    }
}

impl BodyChecker<'_, '_> {
    pub(super) fn hook_operand(
        &mut self,
        slot: usize,
        expr: LocalExprId,
        pending: &mut Publications,
        expected: Option<TypeId>,
        check: impl FnOnce(&mut Self) -> Checked<Val>,
    ) -> Checked<Val> {
        let mark = self.draft.checkpoint();
        let value = self.infer_signature(check)?;
        let mut expansions = SmallVec::<[ProcId; 1]>::new();
        self.draft
            .rows
            .expanding_since(mark.rows, self.pool(), &mut expansions);
        if !expansions.is_empty() {
            let mut effects = Effects::default();
            for proc in expansions {
                self.expansion_effects(
                    self.world.expansion_syntax(proc),
                    &mut effects,
                    self.fragment.expr_span(expr),
                )?;
                if effects.exports.opaque {
                    break;
                }
            }
            pending.insert(Pending {
                slot,
                effects,
                probe: Some((value.ty, expected)),
            });
        }
        Ok(value)
    }

    /// Restrict the activation of a direct #run to possible lexical inputs.
    /// A separate syntax arena or opaque lookup can introduce more reads;
    /// keep the full publication context in that case.
    pub(in crate::body) fn run_inputs(
        &mut self,
        id: jai_ir::LocalDirectiveId,
    ) -> Checked<Option<FxHashSet<SymId>>> {
        let ir = self.fragment;
        let directive = ir.directive(id);
        if !matches!(directive.payload, jai_ir::DirectivePayload::Run {
            body: None,
            ..
        }) {
            return Ok(None);
        }
        let work = ir
            .list(directive.arguments)
            .map(|id| SyntaxNode::Frame(FrameNode::Expr(id)))
            .collect();
        let effects = self.syntax_effects(ir, work, Use::Value, FrameUse::Run)?;
        Ok(effects
            .reads
            .into_iter()
            .map(|(_, name)| name.map(|n| n.0))
            .collect())
    }

    /// Estimate effects from syntax, without selecting an overload, running a
    /// hook or asking for the checked header of a potentially quoted call.
    fn operand_effects(&mut self, expr: LocalExprId, usage: Use<'_>) -> Checked<Effects> {
        let mut work = SyntaxWork::new();
        work.push(SyntaxNode::Frame(FrameNode::Expr(expr)));
        self.syntax_effects(self.fragment, work, usage, FrameUse::Operand)
    }

    fn syntax_effects(
        &mut self,
        ir: &Fragment,
        mut work: SyntaxWork,
        usage: Use<'_>,
        frame: FrameUse<'_>,
    ) -> Checked<Effects> {
        let mut effects = Effects::default();
        while let Some(node) = work.pop() {
            let (node, query) = match node {
                SyntaxNode::Frame(node) => (node, false),
                SyntaxNode::Query(node) => (node, true),
                SyntaxNode::Type(ty) => {
                    type_syntax(ir, ty, &mut work, &mut effects);
                    continue;
                },
            };
            match node {
                FrameNode::Expr(id) => match ir.expr(id) {
                    ExprView::Quoted { .. }
                    | ExprView::Procedure { .. }
                    | ExprView::Lambda { .. }
                        if matches!(frame, FrameUse::Run) =>
                    {
                        effects.opaque(ir.expr_span(id))
                    },
                    ExprView::Ident { symbol, backticks } => {
                        effects
                            .reads
                            .push((ir.expr_span(id), Some((symbol, backticks))));
                    },
                    // Field selectors and quoted payloads are not lexical reads.
                    ExprView::Cast { ty: Some(ty), .. }
                    | ExprView::Aggregate { ty: Some(ty), .. }
                    | ExprView::TypeValue { ty } => {
                        if matches!(frame, FrameUse::Operand) {
                            // Ordinary operands keep their existing detached
                            // annotation summary, including its demand cut.
                            let at = ir.type_span(ty);
                            effects.reads.extend(
                                ir.lexical_names(at)
                                    .map(|name| (at, name.map(|n| (n.symbol, n.backticks)))),
                            );
                        } else {
                            work.push(SyntaxNode::Type(ty));
                        }
                    },
                    ExprView::Builtin { kind, .. }
                        if kind.queries_operand() && !matches!(frame, FrameUse::Operand) =>
                    {
                        node.children(ir, |child| work.push(SyntaxNode::Query(child)));
                        continue;
                    },
                    ExprView::Call { callee, .. }
                        if !query
                            && !matches!((usage, frame), (Use::Signature, FrameUse::Operand)) =>
                    {
                        let at = ir.expr_span(callee);
                        effects.resolves_calls = true;
                        if matches!(ir.expr(callee), ExprView::Ident { symbol, backticks }
                            if frame.shadows((symbol, backticks)))
                        {
                            effects.opaque(at);
                        } else {
                            self.call_effects(ir, callee, at, &usage, &mut effects)?;
                        }
                    },
                    _ => {},
                },
                FrameNode::Directive(id) => {
                    let directive = ir.directive(id);
                    if matches!(
                        directive.kind,
                        DirectiveKind::Insert | DirectiveKind::RunAndInsert
                    ) {
                        effects.opaque(directive.span);
                    } else if !matches!(frame, FrameUse::Operand)
                        && let jai_ir::DirectivePayload::Run { body: Some(_), .. } =
                            directive.payload
                    {
                        // An outlined #run block isn't a child in this frame.
                        let at = directive.span;
                        effects.reads.extend(
                            ir.lexical_names(at)
                                .map(|name| (at, name.map(|n| (n.symbol, n.backticks)))),
                        );
                    }
                },
                _ => {},
            }
            node.children(ir, |child| {
                work.push(if query {
                    SyntaxNode::Query(child)
                } else {
                    SyntaxNode::Frame(child)
                })
            });
        }
        if matches!(frame, FrameUse::Arrow(_)) {
            effects
                .reads
                .retain(|read| !read.1.is_some_and(|name| frame.shadows(name)));
        }
        Ok(effects)
    }

    fn call_effects(
        &mut self,
        ir: &Fragment,
        callee: LocalExprId,
        at: TextRange,
        usage: &Use<'_>,
        effects: &mut Effects,
    ) -> Checked<()> {
        let authored = std::ptr::eq(ir, self.fragment);
        if let Use::Forward(access, pending, source) = *usage
            && let ExprView::Ident {
                symbol,
                backticks: 0,
            } = ir.expr(callee)
        {
            let name = (symbol, 0);
            let after = access
                .callee_writer(name, source)
                .filter(|&writer| writer >= pending.settled_before)
                .into_iter()
                .chain(access.waiting.get(&name).map(|&(_, after)| after))
                .max();
            if let Some(after) = after
                && after < source
                && after >= pending.settled_before
            {
                effects.callee_after = effects.callee_after.max(Some(after));
                return Ok(());
            }
            // A writer that has not been demanded (or can't settle before
            // this call) still makes its body an unknown reader and writer.
            if after.is_some() || pending.pending(name) {
                effects.opaque(at);
                return Ok(());
            }
        }
        let Some(answer) = self.potential_callees(self.lexical_scope(), ir, callee)? else {
            if !authored || !self.absent_qualifier(callee)? {
                effects.opaque(at);
            }
            return Ok(());
        };
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = ir.expr(callee)
        else {
            unreachable!("only simple names have a lexical family")
        };
        // A pending expansion can supply even a missing callee. Once settled,
        // inspect the actual local family alongside the outer declarations.
        if let Use::Publisher(p) = usage
            && p.pending((symbol, 0))
        {
            effects.exports.opaque = true;
        }
        // Detached expression indices belong to a different arena. Only
        // the outline lookup above receives its syntax context; the live
        // local frame can be probed by name, not by the detached index.
        let binding = self.probe_local(symbol, 0, authored.then_some(callee));
        let local = self.bound_procedures(binding);
        if (!authored && local.is_none() && !matches!(binding, inline::LocalRead::Missing))
            || (answer == LookupAnswer::NotFound
                && local.is_none()
                && (!authored || !self.plain_callee(callee)))
        {
            effects.opaque(at);
            return Ok(());
        }
        for family in local.into_iter().chain([answer]) {
            let hits = match &family {
                LookupAnswer::Single(hit) => std::slice::from_ref(hit),
                LookupAnswer::Overloads(hits) => hits.as_slice(),
                LookupAnswer::NotFound => continue,
                _ => {
                    effects.opaque(at);
                    break;
                },
            };
            for hit in hits {
                if self.world.may_expand(hit.def) {
                    self.expansion_effects(self.world.expansion_template(hit.def), effects, at)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn peer_visibility(
        &mut self,
        call: TemplateCall<'_>,
        pending: &mut Publications,
        peer: usize,
        kind: PeerKind,
        expr: LocalExprId,
        exports: Option<&Exports>,
    ) -> Checked<Probe<bool>> {
        if let Some(access) = &pending.access
            && let Some(reads) = access.peers.get(&peer)
        {
            return Ok(access.visibility(reads, pending.source, exports));
        }
        let lexical_only =
            kind != PeerKind::Type || matches!(self.fragment.expr(expr), ExprView::Ident { .. });
        let adjacent = pending.access.is_none() && peer <= pending.source + 1;
        if lexical_only && adjacent && exports.is_none() {
            return Ok(Probe::Now(true));
        }
        let lexical = if lexical_only {
            let effects = self.operand_effects(expr, Use::Signature)?;
            if effects.reads.is_empty() {
                return Ok(Probe::Now(true));
            }
            if exports.is_some_and(|exports| {
                effects
                    .reads
                    .iter()
                    .any(|&(_, name)| name.is_none_or(|name| exports.contains(name)))
            }) {
                return Ok(Probe::Now(false));
            }
            if adjacent {
                return Ok(Probe::Now(true));
            }
            Some(effects)
        } else {
            None
        };
        // Scan only as far as the peer currently needed. In particular, a
        // nearby named Type need not classify the rest of a variadic tail.
        let mut access = pending.access.take().unwrap_or_else(|| {
            Box::new(Accesses {
                frontier: pending.source,
                ..Accesses::default()
            })
        });
        let result = self.extend_accesses(call, pending, &mut access, peer);
        pending.access = Some(access);
        if let Some(after) = result? {
            return Ok(Probe::After(after));
        }
        let access = pending.access.as_ref().expect("indexed peer accesses");
        let effects = match lexical {
            Some(effects) => effects,
            None => self.operand_effects(expr, Use::Forward(access, pending, peer))?,
        };
        if let Some(after) = effects.callee_after {
            return Ok(Probe::After(after));
        }
        if effects.reads.is_empty() {
            return Ok(Probe::Now(true));
        }
        let access = pending.access.as_mut().expect("indexed peer accesses");
        let reads = access.peer_reads(peer, effects.reads);
        let decision = access.visibility(&reads, pending.source, exports);
        if !effects.resolves_calls {
            access.peers.insert(peer, reads);
        }
        Ok(decision)
    }

    /// Estimate intervening dependencies without demanding a body. Stop
    /// short of a call whose lookup can change. Resume at the earlier writer,
    /// then classify the call before allowing any publication to cross it.
    fn extend_accesses(
        &mut self,
        call: TemplateCall<'_>,
        pending: &Publications,
        access: &mut Accesses,
        peer: usize,
    ) -> Checked<Option<usize>> {
        if access.frontier >= peer {
            return Ok(None);
        }
        if let Some(after) = access.blocked_after
            && after >= pending.settled_before
        {
            return Ok(Some(after));
        }
        access.blocked_after = None;
        // A resumed writer's previous crossing was already indexed through
        // its barrier. Fresh probes need not inspect gaps in the settled prefix.
        // Include the current operand if it has not passed its own cut yet.
        let first = access.frontier.max(pending.settled_before);
        for (source, slot) in call
            .site
            .written_from(first)
            .take_while(|&(source, _)| source < peer)
            .filter(|&(_, slot)| !call.is_output(slot))
        {
            if slot >= call.header.params.len() && call.header.variadic.is_none() {
                continue;
            }
            let (param, (_, arg)) = call.supplied(self.pool(), slot);
            if param.ty == TypeId::CODE {
                continue;
            }
            let effects = match self.qualified_effects(arg.value, access, pending)? {
                Some(effects) => effects,
                None => {
                    self.argument_effects(&param, arg.value, Use::Forward(access, pending, source))?
                },
            };
            if let Some(after) = effects.callee_after {
                access.frontier = source;
                access.blocked_after = Some(after);
                return Ok(Some(after));
            }
            for (_, name) in effects.reads {
                access.reads.entry(name).or_default().push(source);
            }
            if effects.exports.opaque || !effects.exports.names.is_empty() {
                access.any_write.push(source);
            }
            if effects.exports.opaque {
                access.writes.entry(None).or_default().push(source);
            }
            for name in effects.exports.names {
                access.writes.entry(Some(name)).or_default().push(source);
            }
        }
        access.frontier = peer;
        Ok(None)
    }

    /// A direct struct member needn't become a read and write of every name.
    /// Only inspect closed authored families. Never request a qualifier's
    /// header or instantiate it to classify a possibly quoted expression.
    fn qualified_effects(
        &mut self,
        expr: LocalExprId,
        access: &Accesses,
        pending: &Publications,
    ) -> Checked<Option<Effects>> {
        let ir = self.fragment;
        let ExprView::Call { callee, args, .. } = ir.expr(expr) else {
            return Ok(None);
        };
        let ExprView::Member {
            base: Some(base),
            name,
        } = ir.expr(callee)
        else {
            return Ok(None);
        };
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = ir.expr(base)
        else {
            return Ok(None);
        };
        if access.writes.contains_key(&None)
            || access.writes.contains_key(&Some((symbol, 0)))
            || pending.writers.contains_key(&(symbol, 0))
            || self.graft(symbol, Some(base)).is_some()
            || !self.plain_callee(base)
            || symbol == SymId::CONTEXT
            || self.builtin_type(symbol).is_some()
            || ir.list(args).any(|arg| may_publish(ir, arg.value))
        {
            return Ok(None);
        }
        let Some(LookupAnswer::Single(hit)) =
            self.outline_lookup(self.lexical_scope(), ir, base, LookupKind::Single)?
        else {
            return Ok(None);
        };
        let Some(body) = self.world.struct_members(hit.def) else {
            return Ok(None);
        };
        let FragmentRoot::Statement(root) = body.root() else {
            return Ok(None);
        };
        let StmtView::Block { statements } = body.stmt(root) else {
            return Ok(None);
        };
        let mut found = false;
        let mut effects = self.operand_effects(expr, Use::Signature)?;
        for stmt in body.list(statements) {
            let StmtView::Decl { decl } = body.stmt(stmt) else {
                return Ok(None);
            };
            let declaration = body.declaration(decl);
            let [DeclTarget::Bind { name: target, .. }] = declaration.targets.as_slice() else {
                return Ok(None);
            };
            if target.symbol != name {
                continue;
            }
            let jai_ir::Initializer::Procedure(id) = declaration.initializer else {
                return Ok(None);
            };
            found = true;
            if body
                .procedure(id)
                .modifiers
                .iter()
                .any(|m| m.kind == DirectiveKind::Expand)
            {
                let Some(expansion) = body.lower_procedure_body(id) else {
                    return Ok(None);
                };
                self.body_effects(None, &expansion, &mut effects, ir.expr_span(callee))?;
            }
        }
        Ok(found.then_some(effects))
    }

    pub(super) fn pending_reference(
        &mut self,
        call: TemplateCall<'_>,
        pending: &mut Publications,
        slot: usize,
    ) -> Checked<()> {
        let effects =
            self.operand_effects(call.site.supplied(slot).1.value, Use::Publisher(pending))?;
        pending.insert(Pending {
            slot,
            effects,
            probe: None,
        });
        Ok(())
    }

    /// Classify what a written input can read at its source position. A
    /// callback with explicit annotations only needs its header. A detached
    /// inferred result can require the arrow expression, but not execution.
    fn argument_effects(
        &mut self,
        param: &ParameterHeader,
        expr: LocalExprId,
        usage: Use<'_>,
    ) -> Checked<Effects> {
        let ir = self.fragment;
        let literal = match ir.expr(expr) {
            ExprView::Procedure { header }
            | ExprView::Lambda {
                header: Some(header),
                ..
            } => header,
            _ => return self.operand_effects(expr, usage),
        };
        let mut effects = Effects::default();
        let procedure = ir.procedure(literal);
        let mut work = SyntaxWork::new();
        header_syntax(procedure, &mut work);
        effects.include_reads(self.syntax_effects(ir, work, usage, FrameUse::CallbackHeader)?);
        if procedure.explicit_returns || procedure.body.contextual_result().is_some() {
            return Ok(effects);
        }
        let pool = self.pool();
        let supplies = match pool.type_view(param.ty) {
            TypeView::Procedure(signature) => pool
                .proc_sig(signature)
                .returns
                .iter()
                .any(|&ty| !type_binders(pool, ty).is_empty()),
            TypeView::PolymorphicVar(_) => Self::self_typed_literal(ir, procedure),
            _ => false,
        };
        if supplies
            && matches!(procedure.body, jai_ir::ProcedureBody::Arrow { .. })
            && let Some(body) = ir.lower_procedure_body(literal)
            && let FragmentRoot::Expression(root) = body.root()
        {
            // Index once rather than scan all parameters for every read.
            let mut names: SmallVec<[_; 4]> = procedure
                .params
                .iter()
                .flat_map(|param| &param.bindings)
                .map(|binding| binding.name.symbol)
                .collect();
            names.sort_unstable_by_key(|name| name.to_u32());
            let mut work = SyntaxWork::new();
            work.push(SyntaxNode::Frame(FrameNode::Expr(root)));
            effects.include_reads(self.syntax_effects(
                &body,
                work,
                usage,
                FrameUse::Arrow(&names),
            )?);
        }
        Ok(effects)
    }

    fn signature_inputs(&mut self, call: TemplateCall<'_>, after: usize) -> Checked<Box<Inputs>> {
        let mut inputs = Box::<Inputs>::default();
        for (source, slot) in call.inputs().filter(|&(source, _)| source > after) {
            if slot >= call.header.params.len() && call.header.variadic.is_none() {
                continue;
            }
            let (param, (_, arg)) = call.supplied(self.pool(), slot);
            if param.ty == TypeId::CODE
                || (call.type_prefix(self.pool(), param).is_some()
                    && !call.reads_observer(self.pool(), param, self.fragment, source, arg))
            {
                continue;
            }
            let usage = if call.header.has_modify && param.binder == ParameterBinder::Runtime {
                if self.fragment.contextual_result(arg.value).is_some() {
                    continue;
                }
                Use::Signature
            } else {
                Use::Value
            };
            let effects = self.argument_effects(&param, arg.value, usage)?;
            for (at, name) in effects.reads {
                let read = Read {
                    source,
                    slot,
                    at,
                    name,
                };
                inputs.named.insert(name, read);
                inputs.any = Some(read);
            }
        }
        Ok(inputs)
    }

    fn publication_mode(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        entry: &Pending,
        pending: &mut Publications,
    ) -> Checked<Probe<Mode>> {
        let index = entry.slot;
        let exports = &entry.effects.exports;
        let (param, (source, arg)) = call.supplied(self.pool(), index);
        let binder = match self.pool().type_view(param.ty) {
            TypeView::PolymorphicVar(name) => name,
            TypeView::MemberType { .. } | TypeView::TemplateMember { .. } => {
                return Ok(Probe::Now(Mode::Unknown));
            },
            // A self-typed expansion at a structural destination can
            // publish without instantiating the provisional signature.
            _ if projection_check(call.header, &param) != ProjectionCheck::Now
                && aggregate_destination(self.pool(), param.ty)
                && !contextual_actual(self.fragment, arg.value) =>
            {
                return Ok(Probe::Now(Mode::Value(None)));
            },
            _ if param.stage.projects_slot => return Ok(Probe::Now(Mode::Unknown)),
            _ => {
                return Ok(Probe::Now(Mode::Value(self.generic_hint(
                    param.ty,
                    &evidence.bindings,
                    call.site.span,
                )?)));
            },
        };
        let project = |this: &mut Self, evidence: &Evidence, incoming| match call.hook {
            Some(hook) => hook.quotation(
                this,
                binder,
                incoming,
                Some(quotation::Caller {
                    call,
                    exports,
                    position: source,
                    evidence,
                }),
            ),
            None if !call.header.has_modify => Ok(incoming),
            None => Ok(Mode::Unknown),
        };
        let context = contextual_actual(self.fragment, arg.value)
            || call.type_prefix(self.pool(), param).is_some();
        let incoming = if let Some((ty, _)) = entry.probe {
            Some(ty)
        } else {
            // A definite rewrite can settle publication without pulling an
            // omitted Type default across the very input it depends on.
            if context && call.hook.is_some() {
                let mode = project(self, evidence, Mode::Unknown)?;
                if mode != Mode::Unknown {
                    return Ok(Probe::Now(mode));
                }
            }
            if let Some(owner) = call.header.type_parameter(binder)
                && call.site.fixed[owner].is_none()
            {
                match self.require_type_default(
                    call,
                    evidence,
                    owner,
                    (exports, source, pending),
                )? {
                    Probe::Now(ty) => Some(ty),
                    Probe::After(after) => return Ok(Probe::After(after)),
                }
            } else {
                match self.reference_hint(call, evidence, pending, index, binder, Some(exports))? {
                    Probe::Now((hint, _)) => hint,
                    Probe::After(source) => return Ok(Probe::After(source)),
                }
            }
        };
        let mode = project(self, evidence, incoming.map_or(Mode::Unknown, Mode::of))?;
        Ok(Probe::Now(match mode {
            Mode::Value(_) if let Some((_, expected)) = entry.probe => Mode::Value(expected),
            Mode::Value(_) if !context => Mode::Value(incoming.filter(|&ty| ty != TypeId::CODE)),
            other => other,
        }))
    }

    // The dependency index needs the last use of a name. For a diagnostic,
    // prefer the static input the hook actually mentions, even if another
    // argument reads the same name later. No lookup or activation here.
    fn conflicting_input(
        &mut self,
        call: TemplateCall<'_>,
        source: usize,
        exports: &Exports,
    ) -> Checked<Option<Read>> {
        let Some(hook) = call.hook else {
            return Ok(None);
        };
        let names = hook.input_names();
        for (next, slot) in call.inputs().filter(|&(next, _)| next > source) {
            let Some(param) = call.header.params.get(slot) else {
                continue;
            };
            if !matches!(
                param.binder,
                ParameterBinder::TypeParameter | ParameterBinder::AutoBake
            ) || param.ty == TypeId::CODE
                || !names.contains(&param.name)
            {
                continue;
            }
            let expr = call.site.supplied(slot).1.value;
            for (at, name) in self.argument_effects(param, expr, Use::Signature)?.reads {
                if name.is_some_and(|name| exports.names.contains(&name)) {
                    return Ok(Some(Read {
                        source: next,
                        slot,
                        at,
                        name,
                    }));
                }
            }
        }
        Ok(None)
    }

    /// Start from an actual signature input. Walk back through the publishers
    /// it needs, stopping at quotations, then check those operands in *written*
    /// order. No speculative execution, even through a chain of caller reads.
    pub(super) fn publish_needed(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut Publications,
        slot: usize,
    ) -> Checked<()> {
        let Some(Some(entry)) = pending.entries.last() else {
            return Ok(());
        };
        if entry.slot != slot {
            return Ok(());
        }
        let source = call.site.supplied(slot).0;
        let writer = pending.entries.len() - 1;
        let inputs = match &pending.inputs {
            Some(inputs) => inputs,
            None => pending.inputs.insert(self.signature_inputs(call, source)?),
        };
        // An opaque export is demanded by *any* later read. With none
        // remaining, no later root can demand this writer indirectly either.
        if inputs.any.is_none_or(|read| read.source <= source) {
            pending.entries.pop();
            return Ok(());
        }
        let Some(root) = inputs.consumer(source, &entry.effects.exports) else {
            for &name in &entry.effects.exports.names {
                pending.writers.entry(name).or_default().push(writer);
            }
            return Ok(());
        };
        let mut ready = Ready::new();
        let _ = self.collect_root(call, evidence, pending, (writer, root), &mut ready)?;
        self.publish_ready(call, evidence, pending, ready)?;
        if pending.entries[writer].is_none() {
            pending.entries.pop();
        }
        Ok(())
    }

    pub(super) fn resume_publications(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut Publications,
        source: usize,
    ) -> Checked<()> {
        // Written inputs can skip omitted and output-only slots.
        if pending.access.is_some() {
            let previous = pending.source;
            for after in previous..source {
                pending.source = after;
                pending.settled_before = after + 1;
                if let Some(batch) = pending
                    .access
                    .as_mut()
                    .and_then(|a| a.resume.remove(&after))
                {
                    self.resume_batch(call, evidence, pending, batch)?;
                }
            }
        }
        pending.source = source;
        pending.settled_before = source;
        Ok(())
    }

    /// Share a resolved destination only for a supplied Type name, without
    /// hook projections, hidden reads or transitive demand. Every writer
    /// already passed the individual dispute and intervening-read checks.
    fn shared_type(
        &self,
        call: TemplateCall<'_>,
        pending: &Publications,
        entry: &Pending,
    ) -> Option<usize> {
        if call.header.has_modify
            || entry.probe.is_some()
            || entry
                .effects
                .reads
                .iter()
                .any(|&(_, name)| name.is_none_or(|name| pending.writers.contains_key(&name)))
        {
            return None;
        }
        let (param, _) = call.supplied(self.pool(), entry.slot);
        call.type_prefix(self.pool(), param)?;
        let TypeView::PolymorphicVar(binder) = self.pool().type_view(param.ty) else {
            return None;
        };
        let owner = call.header.type_parameter(binder)?;
        let (source, arg) = call.site.fixed[owner]?;
        matches!(self.fragment.expr(arg.value), ExprView::Ident { .. }).then_some(source)
    }

    fn resume_batch(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut Publications,
        batch: SmallVec<[(usize, Read); 1]>,
    ) -> Checked<()> {
        let mut ready = Ready::new();
        let mut shared = None;
        for (writer, root) in batch {
            let Some(entry) = &pending.entries[writer] else {
                continue;
            };
            let source = call.site.supplied(entry.slot).0;
            let peer = self.shared_type(call, pending, entry);
            if let Some((owner, mode)) = shared
                && peer == Some(owner)
            {
                let access = pending.access.as_mut().expect("scheduled peer");
                access.release(&entry.effects.exports);
                if source >= evidence.next_observer
                    && let Mode::Value(context) = mode
                {
                    ready.push((source, (entry.slot, context)));
                }
                pending.entries[writer] = None;
                continue;
            }
            // A different peer, hook or transitive dependency can observe
            // previous publications. Flush before even deciding its mode.
            if !ready.is_empty() {
                self.publish_ready(call, evidence, pending, std::mem::take(&mut ready))?;
            }
            let entry = pending.entries[writer].as_ref().expect("scheduled writer");
            pending
                .access
                .as_mut()
                .expect("scheduled peer")
                .release(&entry.effects.exports);
            let mode = self.collect_root(call, evidence, pending, (writer, root), &mut ready)?;
            shared = peer.zip(mode);
        }
        self.publish_ready(call, evidence, pending, ready)
    }

    fn collect_root(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut Publications,
        (start, root): (usize, Read),
        ready: &mut Ready,
    ) -> Checked<Option<Mode>> {
        let mut root_mode = None;
        let mut work = SmallVec::from_buf([(start, root)]);
        while let Some((writer, read)) = work.pop() {
            let Some(entry) = pending.entries[writer].take() else {
                continue;
            };
            let index = entry.slot;
            let (param, (source, arg)) = call.supplied(self.pool(), index);
            if !call.header.has_modify && source < evidence.next_observer {
                continue;
            }
            let mode = match self.publication_mode(call, evidence, &entry, pending)? {
                Probe::Now(mode) => mode,
                Probe::After(after) => {
                    let access = pending.access.as_mut().expect("intervening writer");
                    // Only the root can move as a unit. Never pass an operand
                    // that could already need its bindings, even indirectly.
                    if writer == start
                        && after > pending.source
                        && !access.crosses_read(&entry.effects.exports, source, after)
                    {
                        access.hold(&entry.effects.exports, after);
                        pending.entries[writer] = Some(entry);
                        access.resume.entry(after).or_default().push((writer, root));
                        return Ok(None);
                    }
                    Mode::Unknown
                },
            };
            if writer == start {
                root_mode = Some(mode);
            }
            match mode {
                Mode::Quote => continue,
                Mode::Value(context) => {
                    ready.push((source, (index, context)));
                    pending.request(source, writer, &entry, &mut work);
                },
                Mode::Unknown => {
                    // A chain needs both ends: the immediate disputed lookup
                    // and the hook input that made this publication necessary.
                    let (read, input) = if read.source == root.source
                        && let Some(conflict) =
                            self.conflicting_input(call, source, &entry.effects.exports)?
                    {
                        (conflict, conflict)
                    } else {
                        (read, root)
                    };
                    let later = call.supplied(self.pool(), input.slot).0;
                    let next = read.source;
                    let at = read.at;
                    let read = read.name.map_or_else(
                        || "the inserted code".to_owned(),
                        |(symbol, _)| format!("`{symbol}`"),
                    );
                    let producer = (self.fragment.file(), self.fragment.expr_span(arg.value));
                    let cause = if call.header.has_modify {
                        "#modify"
                    } else {
                        "type"
                    };
                    return Err(invalid(at, format!(
                        "circular {cause} dependency: argument {} may read {read} from argument {}",
                        next + 1, source + 1,
                    ))
                    .with_note(jai_core::DiagNote::note(Some(producer), format!(
                        "{} needs `{}` before it can settle whether to quote `{}`",
                        if call.header.has_modify {"#modify"} else {"the call"},
                        later.name, param.name,
                    )))
                    .with_note(jai_core::DiagNote::help(
                        "bind the later input to a fresh name before the call, or quote the earlier argument explicitly with `#code`",
                    )));
                },
            }
        }
        Ok(root_mode)
    }

    fn publish_ready(
        &mut self,
        call: TemplateCall<'_>,
        evidence: &mut Evidence,
        pending: &mut Publications,
        mut ready: Ready,
    ) -> Checked<()> {
        if ready.is_empty() {
            return Ok(());
        }
        ready.sort_unstable_by_key(|&(source, ..)| source);
        pending.journal.at_sources(self, ready, |this, source, (index, context)| {
            if !call.header.has_modify && source < evidence.next_observer {
                return Ok(());
            }
            let (param, (_, arg)) = call.supplied(this.pool(), index);
            let contextual = contextual_actual(this.fragment, arg.value);
            if contextual && context.is_none() {
                if let ExprView::Cast {
                    ty: None, value, ..
                } = this.fragment.expr(arg.value)
                {
                    this.expr(value, ExpectedType::None)?;
                    return Ok(());
                }
                return Err(invalid(
                    this.fragment.expr_span(arg.value),
                    "cannot determine the context of this argument before #modify; provide its type explicitly",
                ));
            }
            let expected = context.map_or(ExpectedType::None, ExpectedType::Concrete);
            let value = this.inference_actual(call, &param, (source, arg), expected)?;
            // A context borrowed from the hook is not incoming type evidence.
            if !contextual || !call.header.has_modify {
                evidence.slots[index] = ArgumentSlot::Checked(value);
            }
            Ok(())
        })
    }

    fn expansion_effects(
        &mut self,
        body: Option<(ScopeId, Fragment)>,
        effects: &mut Effects,
        at: TextRange,
    ) -> Checked<()> {
        let Some((scope, ir)) = body else {
            effects.opaque(at);
            return Ok(());
        };
        self.body_effects(Some(scope), &ir, effects, at)
    }

    fn body_effects(
        &mut self,
        scope: Option<ScopeId>,
        ir: &Fragment,
        effects: &mut Effects,
        at: TextRange,
    ) -> Checked<()> {
        let exports = &mut effects.exports;
        for id in ir.stmt_ids() {
            match ir.stmt(id) {
                StmtView::Decl { decl } => exports.declaration(ir, decl),
                StmtView::Using { using } => {
                    if let jai_ir::UsingOperand::Declaration(decl) = ir.using(using).operand {
                        exports.declaration(ir, decl);
                    }
                },
                StmtView::Directive { directive }
                    if matches!(
                        ir.directive(directive).kind,
                        DirectiveKind::Insert | DirectiveKind::RunAndInsert
                    ) =>
                {
                    effects.opaque(at);
                    return Ok(());
                },
                _ => {},
            }
        }
        for id in ir.expr_ids() {
            // A caller lookup is an expression. A declaration target is
            // not a lookup; quoted syntax belongs to a different fragment.
            if let ExprView::Ident { symbol, backticks } = ir.expr(id)
                && let Some(depth) = backticks.checked_sub(1)
            {
                effects.reads.push((at, Some((symbol, depth))));
            } else if self.may_hide_writes(scope, ir, id)? {
                effects.opaque(at);
                break;
            }
        }
        Ok(())
    }

    /// Ordinary calls cannot capture a lexical slot. A macro can read or
    /// change a caller binding without naming it in any written argument.
    pub(super) fn hidden_writes(
        &mut self,
        scope: ScopeId,
        ir: &Fragment,
        id: LocalExprId,
    ) -> Checked<bool> {
        self.may_hide_writes(Some(scope), ir, id)
    }

    fn may_hide_writes(
        &mut self,
        scope: Option<ScopeId>,
        ir: &Fragment,
        id: LocalExprId,
    ) -> Checked<bool> {
        let callee = match ir.expr(id) {
            ExprView::Call { callee, .. } => callee,
            ExprView::Directive { directive } => {
                return Ok(matches!(
                    ir.directive(directive).kind,
                    DirectiveKind::Insert | DirectiveKind::RunAndInsert
                ));
            },
            _ => return Ok(false),
        };
        // Member syntax alone gives no lookup scope for nested calls.
        let Some(scope) = scope else {
            return Ok(true);
        };
        let answer = self.potential_callees(scope, ir, callee)?;
        Ok(match answer {
            Some(LookupAnswer::Single(hit)) => self.world.may_expand(hit.def),
            Some(LookupAnswer::Overloads(hits)) => {
                hits.iter().any(|hit| self.world.may_expand(hit.def))
            },
            _ => true,
        })
    }

    fn absent_qualifier(&mut self, callee: LocalExprId) -> Checked<bool> {
        let mut head = callee;
        while let ExprView::Member {
            base: Some(base), ..
        } = self.fragment.expr(head)
        {
            head = base;
        }
        if head == callee || !self.plain_callee(head) {
            return Ok(false);
        }
        let ExprView::Ident { symbol, .. } = self.fragment.expr(head) else {
            return Ok(false);
        };
        Ok(self.builtin_type(symbol).is_none()
            && self.outline_lookup(
                self.lexical_scope(),
                self.fragment,
                head,
                LookupKind::Single,
            )? == Some(LookupAnswer::NotFound))
    }

    /// `None` means opaque syntax or an unresolved alias, not a missing name.
    pub(super) fn potential_callees(
        &mut self,
        scope: ScopeId,
        ir: &Fragment,
        callee: LocalExprId,
    ) -> Checked<Option<LookupAnswer>> {
        self.outline_lookup(scope, ir, callee, LookupKind::OverloadSet)
    }

    // Neither an alias nor the type of the qualifier in `item.f()`
    // should be demanded just to estimate the effects of quoted code.
    fn outline_lookup(
        &mut self,
        scope: ScopeId,
        ir: &Fragment,
        callee: LocalExprId,
        kind: LookupKind,
    ) -> Checked<Option<LookupAnswer>> {
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = ir.expr(callee)
        else {
            return Ok(None);
        };
        let site = LookupSite {
            scope,
            syntax: ir.node_context(LocalNode::Expression(callee)),
        };
        let request = LookupRequest {
            symbol,
            site,
            backticks: 0,
            kind,
            span: ir.expr_span(callee),
            type_query: false,
            consumer: self.consumer,
        };
        // An alias might extend an ordinary family. Record uncertainty
        // without requesting the header that could classify the alias.
        #[derive(Default)]
        struct Outline {
            opaque: bool,
        }
        impl scope::LookupProbe for Outline {
            fn alias(&mut self, _: DefId) -> Fact<Option<CallableAlias>> {
                self.opaque = true;
                Ok(None)
            }
            fn nominal(&mut self, _: ReceiverType, _: TextRange) -> Result<bool, LookupError> {
                Err(LookupError::UnclassifiedReceiver)
            }
        }
        let mut outline = Outline::default();
        let answer = scope::lookup_with(
            self.world,
            request,
            &mut self.draft.bypasses,
            Some(&mut outline),
            Search::Lexical,
        );
        if matches!(answer, Err(LookupError::UnclassifiedReceiver)) {
            return Ok(None);
        }
        let answer = self.lookup_result(request.span, answer)?;
        Ok((!outline.opaque).then_some(answer))
    }
}

impl Rows {
    fn expanding_since(
        &self,
        mark: RowMark,
        pool: &InternPool,
        result: &mut SmallVec<[ProcId; 1]>,
    ) {
        for (_, call) in &self.calls[mark.calls..] {
            if let CallTarget::Direct(proc) = call.target
                && pool
                    .proc_sig(call.signature)
                    .flags
                    .contains(ProcFlags::EXPAND)
            {
                result.push(proc);
            }
        }
        for child in &self.children[mark.children..] {
            child.rows.expanding_since(RowMark::default(), pool, result);
        }
    }
}
