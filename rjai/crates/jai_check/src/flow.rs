//! Local fallthrough of checked statements. The return checker needs evidence
//! that execution can reach a closing brace; activation can discard work only
//! with the opposite proof. Opaque operations provide neither.

use jai_ir::{EvalPhase, ExprView, Fragment, LocalExprId, LocalStmtId, StmtView};

use crate::CheckedControl;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Fallthrough {
    Open,
    Closed,
    Unknown,
}

impl Fallthrough {
    fn sequence(
        statements: impl Iterator<Item = LocalStmtId>,
        child: impl Fn(LocalStmtId) -> Self,
    ) -> Self {
        let mut flow = Self::Open;
        for stmt in statements {
            match child(stmt) {
                Self::Closed => return Self::Closed,
                Self::Unknown => flow = Self::Unknown,
                Self::Open => {},
            }
        }
        flow
    }

    pub(super) fn statement(
        ir: &Fragment,
        id: LocalStmtId,
        control: impl FnOnce() -> Option<CheckedControl>,
        known: impl FnOnce(LocalExprId) -> Option<bool>,
        child: impl Fn(LocalStmtId) -> Self,
    ) -> Self {
        use Fallthrough::*;
        match ir.stmt(id) {
            StmtView::Return { .. } => Closed,
            StmtView::Break { .. } | StmtView::Continue { .. } => match control() {
                // An insertion can replace a transfer with a normal statement.
                Some(CheckedControl::LoopHook(_)) => Unknown,
                _ => Closed,
            },
            StmtView::Block { statements } => {
                // Start at the tail: a final return closes the entire block.
                Self::sequence(ir.list(statements).rev(), child)
            },
            StmtView::If(node) if node.is_switch && node.phase == EvalPhase::CompileTime => {
                let Some(CheckedControl::StaticCases(cases)) = control() else {
                    return Unknown;
                };
                Self::sequence(
                    cases.statements(ir, node.yes.expect("checked switch body")),
                    child,
                )
            },
            StmtView::SuppressCheck { body, .. }
            | StmtView::PushContext {
                body: Some(body), ..
            } => child(body),
            StmtView::If(node) if !node.is_switch => {
                let arm = |stmt: Option<LocalStmtId>| stmt.map_or(Open, &child);
                if node.phase == EvalPhase::CompileTime {
                    return match control() {
                        Some(CheckedControl::StaticBranch(selected)) => arm(selected),
                        _ => Unknown,
                    };
                }
                if let Some(taken) = node.condition.and_then(known) {
                    return arm(if taken { node.yes } else { node.no });
                }
                match (arm(node.yes), arm(node.no)) {
                    (Open, _) | (_, Open) => Open,
                    (Closed, Closed) => Closed,
                    _ => Unknown,
                }
            },
            StmtView::If(_) => {
                let Some(CheckedControl::Switch(plan)) = control() else {
                    return Unknown;
                };
                if plan.may_break {
                    return Unknown;
                }
                // Every label can be entered directly. A #through chain need
                // only close at its end, but a trailing #through has no next
                // arm and therefore still needs its own terminator.
                let mut arms = plan.arms(ir).peekable();
                let mut default = false;
                while let Some(arm) = arms.next() {
                    default |= arm.labels.is_empty();
                    if (!arm.through || arms.peek().is_none())
                        && Self::sequence(arm.statements.into_iter().rev(), &child) != Closed
                    {
                        return Unknown;
                    }
                }
                if default { Closed } else { Unknown }
            },
            StmtView::While { .. } | StmtView::Assembly(_) | StmtView::Directive { .. } => Unknown,
            StmtView::Expr { values }
                if ir.list(values).any(|expr| {
                    matches!(
                        ir.expr(expr),
                        ExprView::Call { .. } | ExprView::Directive { .. } | ExprView::Block { .. }
                    )
                }) =>
            {
                Unknown
            },
            _ => Open,
        }
    }
}
