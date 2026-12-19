//! Static diagnostics for selected procedure bodies. These checks use resolved
//! storage and conversion facts, never re-check syntax or force a JIR lowering.

use jai_check::rules::conversions::Conversion;
use jai_check::{
    Binding, CheckedControl, CheckedForKind, CheckedOperation, IndexedSource, IterationBinding,
    LocalSlotId, Place, PlaceStep,
};
use jai_core::{DiagNote, DiagSeverity};
use jai_intern::TypeView;
use jai_ir::{ExprView, LocalExprId, LocalStmtId, Operator, StmtView};

use super::*;
use crate::checks::{Check, CheckMode};

impl Workspace {
    pub(super) fn lint(&self, ir: &Fragment, body: &CheckedBody) -> Vec<Diag> {
        let proc = self.procs[body.proc];
        let imported = !self.is_program_file(proc.file);
        let enabled = |id| self.checks.mode(id, imported) != CheckMode::Off;
        let loops = enabled(Check::ForValueMutation) && !body.controls.is_empty();
        let escapes = enabled(Check::ReturnLocalAddress) && !body.locals.is_empty();
        let temp = enabled(Check::TempStorageMisuse) && !body.calls.is_empty();
        let uninitialized = enabled(Check::UninitializedLocalRead) && !body.declarations.is_empty();
        let deferred = enabled(Check::NoEffectStatement) && !body.bindings.is_empty();
        if !(loops || escapes || temp || uninitialized || deferred) {
            return Vec::new();
        }
        let Some(def) = self.authored_definition(proc.origin) else {
            return Vec::new();
        };
        let mut pass = Pass {
            world: self,
            body,
            ir,
            def,
            imported,
            diagnostics: Vec::new(),
            stores: std::cell::OnceCell::new(),
        };
        if loops {
            pass.loops();
        }
        let refs = uninitialized.then(|| pass.first_references()).flatten();
        if escapes || deferred || refs.is_some() {
            pass.statements(escapes, deferred, refs.as_deref());
        }
        if temp {
            pass.temporary();
        }
        pass.diagnostics
    }

    /// @Free designates the first fixed formal, not whichever operand
    /// happens to come first after partial application.
    fn retains_free_argument(
        &self,
        def: DefId,
        selected: Option<&jai_check::ProcedureHeader>,
    ) -> bool {
        self.authored_procedure_header(def)
            .and_then(|source| source.params.iter().find(|p| p.spread.is_none()))
            .is_some_and(|p| {
                let name = p.bindings.first().map_or(SymId::EMPTY, |b| b.name.symbol);
                self.bakes.fixed_captures(def, selected)(name).is_none()
            })
    }

    fn procedure_notes(&self, def: DefId) -> impl Iterator<Item = &[u8]> {
        let decl = self.defs[def];
        let source = self.source(decl.file);
        let notes = decl
            .authored
            .and_then(|id| source.outline_ir().outline().declaration(id))
            .map_or(&[][..], |row| row.notes());
        notes.iter().map(|note| {
            let text = &source.bytes[note.start as usize..note.end as usize];
            text.strip_prefix(b"@").unwrap_or(text)
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Destination {
    Global(DefId),
    Output(LocalSlotId),
}

#[derive(Clone, Copy)]
struct FirstReferences {
    init: LocalExprId,
    first: Option<LocalExprId>,
    second: Option<u32>,
}

struct Pass<'a> {
    world: &'a Workspace,
    ir: &'a Fragment,
    body: &'a CheckedBody,
    def: DefId,
    imported: bool,
    diagnostics: Vec<Diag>,
    stores: std::cell::OnceCell<Map<Destination, Uses>>,
}

fn suppresses(text: &[u8], check: Check) -> bool {
    text == b"NoCheck"
        || text
            .strip_prefix(b"NoCheck(")
            .and_then(|s| s.strip_suffix(b")"))
            .is_some_and(|name| name.trim_ascii() == check.name().as_bytes())
}

impl Pass<'_> {
    fn emit(
        &mut self,
        check: Check,
        expr: LocalExprId,
        message: &str,
        help: &str,
        related: Option<(TextRange, &str)>,
    ) {
        let severity = match self.world.checks.mode(check, self.imported) {
            CheckMode::Off => return,
            CheckMode::Warning => DiagSeverity::Warning,
            CheckMode::Error => DiagSeverity::Error,
        };

        if self
            .world
            .procedure_notes(self.def)
            .any(|note| suppresses(note, check))
        {
            return;
        }
        let file = self.ir.file();
        let mut notes = Vec::new();
        if let Some((span, text)) = related {
            notes.push(DiagNote::note(Some((file, span)), text));
        }
        notes.push(DiagNote::help(help));
        self.diagnostics.push(Diag {
            severity,
            code: check.name(),
            location: Some((file, self.ir.expr_span(expr))),
            message: format!("{message} [{}]", check.name()),
            label: None,
            notes,
        });
    }

    // Only inline storage: a dereference or slice index may designate somebody
    // else's allocation. This also distinguishes it.field from it.ptr.field.
    fn root(&self, mut expr: LocalExprId) -> Option<Binding> {
        loop {
            match self.body.place(expr) {
                None => {
                    let binding = self.body.binding(expr)?;
                    if let Binding::Local(slot) = binding
                        && !self.body.locals[slot].mutable
                    {
                        // A borrowed iterator expires with its source. Only
                        // fixed arrays contain the elements inline.
                        expr = self.body.controls.iter().find_map(|(_, control)| {
                            let CheckedControl::For(plan) = control else {
                                return None;
                            };
                            if plan.value_slot == slot
                                && let CheckedForKind::Indexed {
                                    iteration,
                                    binding: IterationBinding::Alias,
                                    ..
                                } = plan.kind
                            {
                                Some(iteration)
                            } else {
                                None
                            }
                        })?;
                        if !self.fixed(expr) {
                            return None;
                        }
                        continue;
                    }
                    return Some(binding);
                },
                Some(Place::Projection { base, path })
                    if !path.contains(&PlaceStep::Dereference) =>
                {
                    expr = *base
                },
                Some(Place::Index { base, .. }) if self.fixed(*base) => expr = *base,
                Some(Place::GlobalProjection { base, path, .. })
                    if !path.contains(&PlaceStep::Dereference) =>
                {
                    return Some(Binding::Global(*base));
                },
                _ => return None,
            }
        }
    }

    fn fixed(&self, expr: LocalExprId) -> bool {
        matches!(
            self.world.pool.try_type_view(self.body.expr_type(expr)),
            Some(TypeView::FixedArray { .. })
        )
    }

    // If any reference could be hidden from the binding table, do not infer
    // dead stores or stable local initializers from that table alone.
    fn has_hidden_references(&self) -> bool {
        !self.body.assemblies.is_empty() || self.body.children().next().is_some()
    }

    fn sole_uses(&self) -> Option<Vec<Uses>> {
        if self.has_hidden_references() {
            return None;
        }
        let mut uses = vec![Uses::None; self.body.locals.len()];
        for &(_, binding) in &self.body.bindings {
            if let Binding::Local(slot) = binding {
                uses[slot.index()].record();
            }
        }
        for (_, place) in &self.body.places {
            if let Place::LocalProjection { base, .. } = place
                && base.depth == 0
            {
                uses[base.slot.index()] = Uses::Many;
            }
        }
        Some(uses)
    }

    fn loops(&mut self) {
        let mut uses = None;
        for (site, control) in &self.body.controls {
            let CheckedControl::For(plan) = control else {
                continue;
            };
            let CheckedForKind::Indexed {
                iteration,
                source: IndexedSource::FixedArray(_) | IndexedSource::Slice,
                binding: IterationBinding::Copy,
                ..
            } = plan.kind
            else {
                continue;
            };
            let StmtView::For(node) = self.ir.stmt(*site) else {
                continue;
            };
            let Some(block) = node.body else { continue };
            // A top-level assignment executes at most once per copy. A nested
            // loop, even with just one `it += 1`, can read its previous store.
            let ir = self.ir;
            let mut visit = |stmt| {
                let StmtView::Expr { values } = self.ir.stmt(stmt) else {
                    return;
                };
                for expr in self.ir.list(values) {
                    let ExprView::Binary { lhs, op, .. } = self.ir.expr(expr) else {
                        continue;
                    };
                    if (op == Operator::Assign
                        || matches!(
                            self.body.operations.last_for(expr),
                            Some(CheckedOperation::Compound(_))
                        ))
                        && self.body.call(expr).is_none()
                        && self.root(lhs) == Some(Binding::Local(plan.value_slot))
                        && uses
                            .get_or_insert_with(|| self.sole_uses())
                            .as_ref()
                            .is_some_and(|v| v[plan.value_slot.index()] == Uses::One)
                    {
                        self.emit(
                            Check::ForValueMutation,
                            lhs,
                            "this write changes only the loop's copy",
                            if self.body.place(lhs).is_none() {
                                "use `for *` and write through `.*` to change the element"
                            } else {
                                "use `for *` to change the element"
                            },
                            Some((self.ir.expr_span(iteration), "iterated by value here")),
                        );
                    }
                }
            };
            match ir.stmt(block) {
                StmtView::Block { statements } => ir.list(statements).for_each(visit),
                _ => visit(block),
            }
        }
    }

    fn deferred_value(&mut self, stmt: LocalStmtId) {
        let StmtView::Expr { values } = self.ir.stmt(stmt) else {
            return;
        };
        for expr in self.ir.list(values) {
            if let ExprView::Ident { symbol, .. } = self.ir.expr(expr)
                && self.body.call(expr).is_none()
                && matches!(
                    self.body.binding(expr),
                    Some(Binding::ProcValue(_) | Binding::ForeignProcValue(_))
                )
                && let Some(TypeView::Procedure(sig)) =
                    self.world.pool.try_type_view(self.body.expr_type(expr))
                && self.world.pool.proc_sig(sig).params.is_empty()
            {
                self.emit(
                    Check::NoEffectStatement,
                    expr,
                    "deferring a procedure value does not call it",
                    &format!(
                        "use `defer {}();` to call it on scope exit",
                        symbol.as_str()
                    ),
                    None,
                );
            }
        }
    }

    // Track the first two evaluated references, not all writes. An earlier
    // reference of *any* kind (including taking an address) disqualifies a
    // read, as does a second reference in the same statement: source order
    // need not be evaluation order within a statement.
    fn first_references(&self) -> Option<Vec<Option<FirstReferences>>> {
        let mut refs = None;
        for (slot, local) in self.body.locals.iter_enumerated() {
            if let Some(init) = local.initializer
                && matches!(self.ir.expr(init), ExprView::Uninitialized)
            {
                let rows = refs.get_or_insert_with(|| vec![None; self.body.locals.len()]);
                rows[slot.index()] = Some(FirstReferences {
                    init,
                    first: None,
                    second: None,
                });
            }
        }
        let mut refs = refs?;
        if self.has_hidden_references() {
            return None;
        }
        for (_, place) in &self.body.places {
            if let Place::LocalProjection { base, .. } = place
                && base.depth == 0
            {
                refs[base.slot.index()] = None;
            }
        }
        for &(expr, binding) in &self.body.bindings {
            if let Binding::Local(slot) = binding
                && let Some(row) = &mut refs[slot.index()]
            {
                let offset = |id| self.ir.expr_span(id).start;
                let start = offset(expr);
                if row.first.is_none_or(|id| start < offset(id)) {
                    row.second = row.first.replace(expr).map(offset);
                } else if row.second.is_none_or(|pos| start < pos) {
                    row.second = Some(start);
                }
            }
        }
        Some(refs)
    }

    // Look only at direct value consumers in the declaring block. In
    // particular, a deferred read may run after a later assignment.
    fn uninitialized(
        &mut self,
        block: LocalStmtId,
        statements: jai_ir::List<LocalStmtId>,
        refs: &[Option<FirstReferences>],
    ) {
        let ir = self.ir;
        let body = self.body;
        let mut start = ir.stmt_span(block).start;
        for stmt in ir.list(statements) {
            let span = ir.stmt_span(stmt);
            let mut read = |expr| self.check_first_read(refs, start, span, expr);
            match ir.stmt(stmt) {
                StmtView::Decl { decl } => {
                    if let Some(slots) = body.declarations.last_for(decl)
                        && let [slot] = slots.as_ref()
                        && let Some(expr) = body.locals[*slot].initializer
                    {
                        read(expr);
                    }
                },
                StmtView::Return { values, .. } => ir.list(values).for_each(read),
                StmtView::Expr { values } => {
                    for expr in ir.list(values) {
                        match ir.expr(expr) {
                            ExprView::Binary { lhs, op, rhs } if body.call(expr).is_none() => {
                                if matches!(
                                    body.operations.last_for(expr),
                                    Some(CheckedOperation::Compound(_))
                                ) {
                                    read(lhs);
                                    read(rhs);
                                } else if op == Operator::Assign {
                                    read(rhs);
                                }
                            },
                            ExprView::Call { .. } if let Some(call) = body.call(expr) => {
                                for arg in &call.args {
                                    if let jai_check::ArgSource::Actual(value) = arg.source
                                        && arg.conversion.kind == Conversion::Identity
                                    {
                                        read(value);
                                    }
                                }
                            },
                            _ => {},
                        }
                    }
                },
                _ => start = span.end,
            }
        }
    }

    fn check_first_read(
        &mut self,
        refs: &[Option<FirstReferences>],
        start: u32,
        span: TextRange,
        expr: LocalExprId,
    ) {
        let Some(&Binding::Local(slot)) = self.body.bindings.last_for(expr) else {
            return;
        };
        let Some(row) = refs[slot.index()] else {
            return;
        };
        let init = self.ir.expr_span(row.init);
        if row.first != Some(expr)
            || !matches!(self.ir.expr(expr), ExprView::Ident { .. })
            || init.start < start
            || init.end > span.start
            || row.second.is_some_and(|pos| pos < span.end)
            || self
                .body
                .conversions_for(expr)
                .any(|p| matches!(p.kind, Conversion::Slice | Conversion::BoxAny))
        {
            return;
        }
        let local = self.body.locals[slot];
        let pool = &self.world.pool;
        if pool
            .layout_for(local.ty)
            .ok()
            .and_then(|id| pool.layout(id))
            .is_some_and(|layout| layout.size != 0)
        {
            self.emit(
                Check::UninitializedLocalRead,
                expr,
                &format!(
                    "local `{}` is read before it is initialized",
                    local.name.as_str()
                ),
                "assign a value before this read or remove `= ---` to use the default initializer",
                Some((init, "`---` skips initialization here")),
            );
        }
    }

    fn statements(
        &mut self,
        escapes: bool,
        deferred: bool,
        refs: Option<&[Option<FirstReferences>]>,
    ) {
        for stmt in self.ir.stmt_ids() {
            match self.ir.stmt(stmt) {
                StmtView::Defer {
                    body: Some(body), ..
                } if deferred => self.deferred_value(body),
                StmtView::Block { statements } if let Some(refs) = refs => {
                    self.uninitialized(stmt, statements, refs)
                },
                StmtView::Return { values, .. } if escapes => {
                    for expr in self.ir.list(values) {
                        self.escape(expr, None);
                    }
                },
                StmtView::Expr { values } if escapes => {
                    for expr in self.ir.list(values) {
                        if let ExprView::Binary {
                            lhs,
                            op: Operator::Assign,
                            rhs,
                        } = self.ir.expr(expr)
                            && let Some(destination) = self.destination(lhs)
                        {
                            self.escape(rhs, Some(destination));
                        }
                    }
                },
                _ => {},
            }
        }
    }

    fn destination(&self, expr: LocalExprId) -> Option<Destination> {
        if let Some(Binding::Global(def)) = self.root(expr) {
            return Some(Destination::Global(def));
        }
        let base = match self.body.place(expr) {
            Some(Place::Dereference(base)) => base,
            Some(Place::Projection { base, path })
                if path.first() == Some(&PlaceStep::Dereference) =>
            {
                base
            },
            _ => return None,
        };
        let Binding::Local(slot) = self.body.binding(*base)? else {
            return None;
        };
        self.body.locals[slot]
            .parameter
            .map(|_| Destination::Output(slot))
    }

    // A second store (including one in a defer) may restore temporary state.
    // Build these local counts only for a body about to report an escape.
    fn only_store(&self, destination: Destination) -> bool {
        let stores = self.stores.get_or_init(|| {
            let mut stores = Map::<Destination, Uses>::default();
            for id in self.ir.expr_ids() {
                if let ExprView::Binary {
                    lhs,
                    op: Operator::Assign,
                    ..
                } = self.ir.expr(id)
                    && let Some(target) = self.destination(lhs)
                {
                    stores.entry(target).or_default().record();
                }
            }
            stores
        });
        stores.get(&destination) == Some(&Uses::One)
    }

    fn escape(&mut self, expr: LocalExprId, destination: Option<Destination>) {
        if self
            .body
            .conversions_for(expr)
            .any(|p| p.kind == Conversion::ToBool)
        {
            return;
        }
        let (source, what) = match self.ir.expr(expr) {
            ExprView::Unary {
                op: Operator::Star,
                value,
            } => (value, "address"),
            _ if self
                .body
                .conversions_for(expr)
                .any(|p| p.kind == Conversion::BoxAny) =>
            {
                (expr, "`Any`")
            },
            _ if self.fixed(expr)
                && self
                    .body
                    .conversions_for(expr)
                    .any(|p| p.kind == Conversion::Slice) =>
            {
                (expr, "array view")
            },
            _ => return,
        };
        let Some(Binding::Local(slot)) = self.root(source) else {
            return;
        };
        let name = self.body.locals[slot].name;
        let action = match destination {
            Some(target) if !self.only_store(target) => return,
            Some(_) => "stored",
            None => "returned",
        };
        self.emit(
            Check::ReturnLocalAddress,
            expr,
            &format!(
                "{action} {what} refers to local `{}` which expires on return",
                name.as_str()
            ),
            "return a value or use storage owned by the caller",
            None,
        );
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Uses {
    #[default]
    None,
    One,
    Many,
}

impl Uses {
    fn record(&mut self) {
        *self = match *self {
            Self::None => Self::One,
            Self::One | Self::Many => Self::Many,
        };
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StorageOp {
    Allocate,
    Reset,
    Free,
}

impl Pass<'_> {
    fn storage_op(&self, expr: LocalExprId) -> Option<StorageOp> {
        let call = self.body.call(expr)?;
        let jai_check::CallTarget::Direct(proc) = call.target else {
            return None;
        };
        let def = self
            .world
            .authored_definition(self.world.procs[proc].origin)?;
        self.world.procedure_notes(def).find_map(|note| match note {
            b"TemporaryStorage" => Some(StorageOp::Allocate),
            b"ResetTemporaryStorage" => Some(StorageOp::Reset),
            b"Free" => {
                let selected = self.world.projected_provider(proc, call.signature);
                if selected.is_none() && !self.world.bakes.headers.contains_key(&def) {
                    return Some(StorageOp::Free);
                }
                self.world
                    .retains_free_argument(def, selected)
                    .then_some(StorageOp::Free)
            },
            _ => None,
        })
    }

    fn temporary(&mut self) {
        if !self
            .body
            .calls
            .iter()
            .any(|&(id, _)| self.storage_op(id) == Some(StorageOp::Allocate))
        {
            return;
        }
        let unique = self.sole_uses();
        for block in self.ir.stmt_ids() {
            let StmtView::Block { statements } = self.ir.stmt(block) else {
                continue;
            };
            // Only join an allocation and its consumer within one linear block,
            // including the body of one loop iteration. In particular a reset
            // on a conditional edge or in a defer need not precede the use.
            let mut reset = None;
            for stmt in self.ir.list(statements) {
                let StmtView::Expr { values } = self.ir.stmt(stmt) else {
                    continue;
                };
                for expr in self.ir.list(values) {
                    if let ExprView::Binary {
                        lhs,
                        op: Operator::Assign,
                        rhs,
                    } = self.ir.expr(expr)
                        && let Some(Binding::Global(def)) = self.root(lhs)
                        && self.temporary_source(rhs, unique.as_deref()).is_some()
                        && self.only_store(Destination::Global(def))
                    {
                        self.emit(
                            Check::TempStorageMisuse,
                            rhs,
                            "temporary storage saved in a global expires at the next reset",
                            "copy the result into longer-lived storage",
                            None,
                        );
                    }
                    let Some(call) = self.body.call(expr) else {
                        continue;
                    };
                    let op = self.storage_op(expr);
                    if op == Some(StorageOp::Reset) {
                        reset = Some(self.ir.expr_span(expr));
                        continue;
                    }
                    for (i, arg) in call.args.iter().enumerate() {
                        let jai_check::ArgSource::Actual(value) = arg.source else {
                            continue;
                        };
                        let Some(source) = self.temporary_source(value, unique.as_deref()) else {
                            continue;
                        };
                        if op == Some(StorageOp::Free) && i == 0 {
                            self.emit(
                                Check::TempStorageMisuse,
                                value,
                                "temporary storage cannot be freed individually",
                                "remove the free; reset temporary storage after its last use",
                                None,
                            );
                        } else if let Some(span) = reset
                            && source.start >= self.ir.stmt_span(block).start
                            && source.end <= span.start
                        {
                            self.emit(
                                Check::TempStorageMisuse,
                                value,
                                "temporary result used after its storage was reset",
                                "move the reset after the last use or copy the result first",
                                Some((span, "storage reset here")),
                            );
                        }
                    }
                }
            }
        }
    }

    fn temporary_source(&self, expr: LocalExprId, unique: Option<&[Uses]>) -> Option<TextRange> {
        let source = match self.body.binding(expr) {
            Some(Binding::Local(slot)) if unique?[slot.index()] == Uses::One => {
                self.body.locals[slot].initializer?
            },
            _ => expr,
        };
        (self.storage_op(source) == Some(StorageOp::Allocate)).then(|| self.ir.expr_span(source))
    }
}
