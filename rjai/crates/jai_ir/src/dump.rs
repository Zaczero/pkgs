//! Deterministic inspection in parser source order (outline) or local ID
//! order (fragment). Never print hash table order, addresses or symbol IDs.

use std::fmt::Write as _;

use jai_base::TextRange;

use crate::{ExprView, Fragment, IrFile, StmtView, TypeExprView};

pub fn dump_outline(file: &IrFile) -> String {
    let mut out = String::new();
    writeln!(out, "file {}", file.file().0).unwrap();
    let outline = file.outline();
    for (id, decl) in outline.declarations() {
        write!(
            out,
            "  d{} {:?} {:?} {:?} @{}",
            id.index(),
            decl.visibility,
            decl.kind,
            decl.name,
            range(decl.span)
        )
        .unwrap();
        if let Some(branch) = decl.branch {
            write!(out, " branch b{}", branch.index()).unwrap();
        }
        for note in decl.notes() {
            write!(
                out,
                " note {:?}",
                String::from_utf8_lossy(&file.source()[note.start as usize..note.end as usize])
            )
            .unwrap();
        }
        out.push('\n');
    }
    for root in outline.roots() {
        write!(
            out,
            "  root {:?} {:?} @{}",
            root.kind,
            root.visibility,
            range(root.span)
        )
        .unwrap();
        let mut branch = root.branch;
        while let Some(id) = branch {
            let guard = outline.branch(id).expect("outline branch");
            write!(out, " b{}:{:?}", id.index(), guard.when).unwrap();
            branch = guard.parent;
        }
        out.push('\n');
    }
    out
}

pub fn dump_fragment(fragment: &Fragment) -> String {
    let mut out = String::new();
    writeln!(
        out,
        "fragment file {} @{} {:?} {:?}",
        fragment.file().0,
        range(fragment.span()),
        fragment.origin(),
        fragment.root()
    )
    .unwrap();
    for id in fragment.stmt_ids() {
        let view = fragment.stmt(id);
        write!(out, "  s{} @{} ", id.index(), range(fragment.stmt_span(id))).unwrap();
        match view {
            StmtView::Block { statements } => write!(
                out,
                "Block {:?}",
                fragment.list(statements).collect::<Vec<_>>()
            )
            .unwrap(),
            StmtView::Expr { values } => {
                write!(out, "Expr {:?}", fragment.list(values).collect::<Vec<_>>()).unwrap()
            },
            StmtView::Return { values, backticks } => write!(
                out,
                "Return backticks={backticks} {:?}",
                fragment.list(values).collect::<Vec<_>>()
            )
            .unwrap(),
            StmtView::Case { values, body } => write!(
                out,
                "Case {:?} {body:?}",
                fragment.list(values).collect::<Vec<_>>()
            )
            .unwrap(),
            _ => write!(out, "{view:?}").unwrap(),
        }
        out.push('\n');
    }
    for id in fragment.expr_ids() {
        let view = fragment.expr(id);
        write!(out, "  e{} @{} ", id.index(), range(fragment.expr_span(id))).unwrap();
        match view {
            ExprView::Literal { kind, token } => write!(
                out,
                "{kind:?} {:?}",
                String::from_utf8_lossy(fragment.literal_bytes(token))
            )
            .unwrap(),
            ExprView::Call {
                callee,
                args,
                inlining,
            } => write!(
                out,
                "Call {inlining:?} {callee:?} {:?}",
                fragment.list(args).collect::<Vec<_>>()
            )
            .unwrap(),
            ExprView::Builtin { kind, args } => write!(
                out,
                "{kind:?} {:?}",
                fragment.list(args).collect::<Vec<_>>()
            )
            .unwrap(),
            ExprView::Tuple { values } => write!(
                out,
                "{view:?} {:?}",
                fragment.list(values).collect::<Vec<_>>()
            )
            .unwrap(),
            ExprView::BareBrace {
                body,
                fields,
                literal,
            } => write!(
                out,
                "BareBrace {body:?} literal={literal} {:?}",
                fragment.list(fields).collect::<Vec<_>>()
            )
            .unwrap(),
            ExprView::Aggregate {
                is_array,
                ty,
                fields,
            } => write!(
                out,
                "Aggregate array={is_array} {ty:?} {:?}",
                fragment.list(fields).collect::<Vec<_>>()
            )
            .unwrap(),
            _ => write!(out, "{view:?}").unwrap(),
        }
        out.push('\n');
    }
    for id in fragment.type_ids() {
        let ty = fragment.ty(id);
        write!(out, "  t{} @{} ", id.index(), range(fragment.type_span(id))).unwrap();
        match ty {
            TypeExprView::Named { path } => {
                write!(out, "Named {:?}", fragment.list(path).collect::<Vec<_>>()).unwrap()
            },
            TypeExprView::FixedArray { length, element } => {
                write!(out, "FixedArray {:?} {element:?}", fragment.length(length)).unwrap()
            },
            _ => write!(out, "{ty:?}").unwrap(),
        }
        out.push('\n');
    }
    for (id, decl) in fragment.data.decls.iter_enumerated() {
        writeln!(out, "  d{} {decl:?}", id.index()).unwrap();
    }
    for (id, proc) in fragment.data.procs.iter_enumerated() {
        writeln!(out, "  p{} {proc:?}", id.index()).unwrap();
    }
    for (id, agg) in fragment.data.aggregates.iter_enumerated() {
        writeln!(out, "  a{} {agg:?}", id.index()).unwrap();
    }
    for (id, using) in fragment.data.using.iter_enumerated() {
        writeln!(out, "  u{} {using:?}", id.index()).unwrap();
    }
    for (id, dir) in fragment.data.directives.iter_enumerated() {
        writeln!(out, "  #{} {dir:?}", id.index()).unwrap();
    }
    out
}

fn range(span: TextRange) -> impl std::fmt::Display {
    let TextRange { start, end } = span;
    struct ByteRange(u32, u32);
    impl std::fmt::Display for ByteRange {
        fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(out, "{}..{}", self.0, self.1)
        }
    }
    ByteRange(start, end)
}
