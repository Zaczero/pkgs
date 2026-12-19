//! Branch width is not nesting depth, including when replaying a deferred body.

use jai_base::FileId;
use jai_parse::{NodeView, TokenKind as K, parse, parse_body_range, parse_outline};

fn long_chain(body: &str) {
    let source = format!(
        "f :: (x: int) {{ {}return -1; }}",
        format!("if x == 0 {body} else ").repeat(5000)
    );
    let outline = parse_outline(FileId(1), source.as_bytes());
    assert_eq!(outline.diagnostics().count(), 0);
    let range = outline
        .tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::DeferredBody { range } => Some(range),
            _ => None,
        })
        .unwrap();
    let tree = parse_body_range(&outline.lexed, range).unwrap();
    assert!(
        tree.diagnostics().is_empty(),
        "{:?}",
        tree.diagnostics().first()
    );
    let NodeView::Block { items } = tree.node(tree.root()) else {
        panic!("procedure body")
    };
    assert_eq!(tree.list(items).len(), 1);
    let mut arm = tree.list(items).next().unwrap();
    let end = tree.span(arm).end;
    for _ in 0..5000 {
        let NodeView::Conditional {
            keyword: K::If,
            branches,
        } = tree.node(arm)
        else {
            panic!("if arm")
        };
        assert_eq!(tree.span(arm).end, end);
        assert_eq!(
            outline
                .lexed
                .span_text(tree.span(branches.yes.unwrap()))
                .unwrap(),
            body.as_bytes()
        );
        arm = branches.no.unwrap();
    }
    assert_eq!(
        outline.lexed.span_text(tree.span(arm)).unwrap(),
        b"return -1;"
    );
}

#[test]
fn long_braced_else_if_chain() {
    long_chain("{ return 1; }");
}

#[test]
fn long_braceless_else_if_chain() {
    long_chain("return 1;");
}

#[test]
fn braceless_else_binds_inside_out_and_skips_switches() {
    let parsed = parse(FileId(1), b"if outer if inner first(); else #if other second(); else if n == { case; third(); } else last();");
    assert_eq!(parsed.diagnostics().count(), 0);
    let tree = &parsed.tree;
    let conditional = |id, expected| {
        let NodeView::Conditional { keyword, branches } = tree.node(id) else {
            panic!("conditional")
        };
        assert_eq!(keyword, expected);
        branches
    };
    let outer = conditional(tree.file_items().unwrap().next().unwrap(), K::If);
    let inner = conditional(outer.yes.unwrap(), K::If);
    let other = conditional(inner.no.unwrap(), K::DirIf);
    let switch = conditional(other.no.unwrap(), K::If);
    assert!(switch.is_switch && switch.no.is_none());
    assert_eq!(
        parsed
            .lexed
            .span_text(tree.span(outer.no.unwrap()))
            .unwrap(),
        b"last();"
    );
}

#[test]
fn nested_calls_still_report_depth_and_a_missing_closer() {
    for missing in [0, 1] {
        let source = format!(
            "f :: () {{ return {}1{}; }} sibling :: 2;",
            "id(".repeat(5000),
            ")".repeat(5000 - missing)
        );
        let parsed = parse(FileId(1), source.as_bytes());
        let mut diagnostics = parsed.diagnostics();
        let depth = diagnostics.next().unwrap();
        assert_eq!(depth.code, "DEPTH");
        assert_eq!(
            parsed.lexed.span_text(depth.location.unwrap().1).unwrap(),
            b"id"
        );
        if missing == 1 {
            let closer = diagnostics.next().unwrap();
            assert_eq!(closer.code, "EXPECTED");
            assert_eq!(
                parsed.lexed.span_text(closer.location.unwrap().1).unwrap(),
                b";"
            );
        }
        assert_eq!(diagnostics.count(), 0);
        let sibling = parsed.tree.file_items().unwrap().nth(1).unwrap();
        assert!(matches!(
            parsed.tree.node(sibling),
            NodeView::Declaration { .. }
        ));
        assert!(
            parsed
                .lexed
                .span_text(parsed.tree.span(sibling))
                .unwrap()
                .starts_with(b"sibling")
        );
    }
}
