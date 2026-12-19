//! Shared protocol and VM fixtures for authored Code captures.

use jai_base::{FileId, TextRange, UnitId};
use jai_ir::{ExprView, Fragment, FragmentOrigin, FragmentRoot};

use crate::{CodeSyntaxContextId, CodeTree, ScopeRef};

fn parse_expression(file: FileId, source: &[u8]) -> Fragment {
    let (fragment, diagnostics) =
        Fragment::parse_generated_expression(file, source.into(), FragmentOrigin::Authored);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    fragment
}

/// Project the payload of a single authored `#code` directive in its original scope.
pub fn captured_code_in_scope(unit: UnitId, file: FileId, source: &[u8], scope: u32) -> CodeTree {
    let fragment = parse_expression(file, source);
    let FragmentRoot::Expression(root) = fragment.root() else {
        panic!("expected a single expression");
    };
    let ExprView::Quoted { syntax } = fragment.expr(root) else {
        panic!("expected a #code directive");
    };
    let payload = fragment
        .lower_quote(syntax)
        .expect("authored #code payload");
    crate::fragment_tree(
        ScopeRef {
            source: unit.into(),
            file,
            scope,
        },
        &payload,
        CodeSyntaxContextId(0),
    )
    .expect("quote projection")
    .expect("capture Code tree")
}

/// Project a standalone expression with no capture scope.
pub fn expression(unit: UnitId, file: FileId, source: &[u8]) -> CodeTree {
    let fragment = parse_expression(file, source);
    let mut tree = crate::fragment_tree(
        ScopeRef {
            source: unit.into(),
            file,
            scope: 0,
        },
        &fragment,
        CodeSyntaxContextId(0),
    )
    .expect("expression projection")
    .expect("test source is one complete expression");
    // These fixtures retain authored syntax but do not claim a capture scope.
    tree.capture_scope = None;
    tree
}

/// Project the only procedure header in the file, checking its admitted note ranges.
pub fn procedure_header(
    unit: UnitId,
    file: FileId,
    source: &[u8],
    note_ranges: &[TextRange],
) -> CodeTree {
    let backing: std::sync::Arc<[u8]> = source.into();
    let ir = jai_ir::IrFile::parse(file, backing.clone());
    assert!(ir.diagnostics().next().is_none());
    let mut declarations = ir.outline().declarations();
    let (id, row) = declarations.next().expect("test procedure declaration");
    assert!(declarations.next().is_none());
    assert_eq!(row.notes(), note_ranges);
    crate::admitted_declaration_tree(
        ScopeRef {
            source: unit.into(),
            file,
            scope: 0,
        },
        backing.into(),
        &ir,
        id,
        CodeSyntaxContextId(0),
        true,
    )
    .expect("procedure-header projection")
    .expect("test source contains a named procedure header")
}
