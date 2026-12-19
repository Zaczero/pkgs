//! Structural traversal within one execution frame. A checker or lowerer
//! decides which of these potential uses are actually evaluated.

use crate::{ExprView, Fragment, LocalDirectiveId, LocalExprId, LocalStmtId, StmtView};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum FrameNode {
    Expr(LocalExprId),
    Stmt(LocalStmtId),
    Decl(crate::LocalDeclId),
    Directive(LocalDirectiveId),
}

impl FrameNode {
    /// Visit the direct operands and statements of this node, without
    /// entering a quotation, a procedure body or detached type syntax.
    /// A directive's expression children are operands. Its statement children
    /// are insertion replacements, each conditional on its own transfer.
    pub fn children(self, ir: &Fragment, mut visit: impl FnMut(Self)) {
        use ExprView as E;
        use FrameNode::{Decl, Directive, Expr, Stmt};
        use StmtView as S;

        use crate::{DeclTarget, Initializer, UsingOperand};
        match self {
            Expr(id) => match ir.expr(id) {
                E::Unary { value, .. } | E::Cast { value, .. } => visit(Expr(value)),
                E::Binary { lhs, rhs, .. } => {
                    visit(Expr(lhs));
                    visit(Expr(rhs));
                },
                E::Tuple { values } => ir.list(values).map(Expr).for_each(visit),
                E::Member { base, .. } => base.into_iter().map(Expr).for_each(visit),
                E::Index { base, indices } => {
                    visit(Expr(base));
                    ir.list(indices).map(Expr).for_each(visit);
                },
                E::Call { callee, args, .. } => {
                    visit(Expr(callee));
                    for arg in ir.list(args) {
                        visit(Expr(arg.value));
                    }
                },
                E::Builtin { args, .. }
                | E::Aggregate { fields: args, .. }
                | E::BareBrace { fields: args, .. } => {
                    for arg in ir.list(args) {
                        visit(Expr(arg.value));
                    }
                },
                E::If(row) => {
                    visit(Expr(row.condition));
                    row.yes.into_iter().chain(row.no).map(Expr).for_each(visit);
                },
                E::Directive { directive } => visit(Directive(directive)),
                E::Block { body } => visit(Stmt(body)),
                E::Invalid
                | E::Skipped
                | E::Opaque
                | E::Uninitialized
                | E::Literal { .. }
                | E::Ident { .. }
                | E::TypeValue { .. }
                | E::Procedure { .. }
                | E::Lambda { .. }
                | E::Quoted { .. } => {},
            },
            Stmt(id) => match ir.stmt(id) {
                S::Block { statements } => ir.list(statements).map(Stmt).for_each(visit),
                S::Decl { decl } => visit(Decl(decl)),
                S::Expr { values } | S::Return { values, .. } => {
                    ir.list(values).map(Expr).for_each(visit)
                },
                S::While { condition, body }
                | S::PushContext {
                    value: condition,
                    body,
                    ..
                } => {
                    condition
                        .into_iter()
                        .map(Expr)
                        .chain(body.map(Stmt))
                        .for_each(visit);
                },
                S::Case { values, body } => ir
                    .list(values)
                    .map(Expr)
                    .chain(body.map(Stmt))
                    .for_each(visit),
                S::Defer { body, .. } => body.into_iter().map(Stmt).for_each(visit),
                S::SuppressCheck { body, .. } => visit(Stmt(body)),
                S::Remove { value, .. } => value.into_iter().map(Expr).for_each(visit),
                S::If(row) => row
                    .condition
                    .into_iter()
                    .map(Expr)
                    .chain(row.yes.map(Stmt))
                    .chain(row.no.map(Stmt))
                    .for_each(visit),
                S::For(row) => row
                    .iteration
                    .into_iter()
                    .map(Expr)
                    .chain(row.body.map(Stmt))
                    .for_each(visit),
                S::Directive { directive } => visit(Directive(directive)),
                S::Using { using } => match ir.using(using).operand {
                    UsingOperand::Expr(Some(value)) => visit(Expr(value)),
                    UsingOperand::Declaration(decl) => visit(Decl(decl)),
                    _ => {},
                },
                S::Invalid
                | S::Empty
                | S::EmbeddedAggregate { .. }
                | S::Assembly(_)
                | S::Break { .. }
                | S::Continue { .. } => {},
            },
            Decl(id) => {
                let decl = ir.declaration(id);
                for &target in &decl.targets {
                    if let DeclTarget::AssignPlace(expr) = target {
                        visit(Expr(expr));
                    }
                }
                if let Initializer::Values(values) = decl.initializer {
                    ir.list(values).map(Expr).for_each(visit);
                }
            },
            Directive(id) => {
                let directive = ir.directive(id);
                for argument in ir.list(directive.arguments) {
                    visit(Expr(argument));
                }
                if let crate::DirectivePayload::Insert { options, .. } = &directive.payload {
                    for &(_, hook) in options {
                        // The block expression is a carrier, not an evaluation.
                        if let E::Block { body } = ir.expr(hook) {
                            visit(Stmt(body));
                        }
                    }
                }
            },
        }
    }
}
