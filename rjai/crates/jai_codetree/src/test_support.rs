use jai_base::{FileId, UnitId};

use crate::{CodeNodeId, CodeTree, TypeFingerprint};

pub(crate) fn stamped_expression_tree(source: &[u8], unit: u32) -> CodeTree {
    let mut tree = crate::test_fixtures::expression(UnitId(unit), FileId(unit), source);
    for node in &mut tree.nodes {
        node.type_info_id = Some(jai_base::TypeInfoId::Interned(100 + node.id.0));
        tree.semantic_expression_ids
            .insert(node.id, 200 + node.id.0);
    }
    tree.root_type = Some(TypeFingerprint(300));
    tree
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConditionalView {
    Source,
    Macro,
    Capture,
}

/// Check both parser branches, including the inner statement of each
/// presentation-only inline block. Counts are [runtime, static].
pub(crate) fn assert_conditional_chains(
    tree: &CodeTree,
    parsed: &jai_parse::OwnedParsed,
    view: ConditionalView,
    expected: [usize; 2],
) {
    use jai_parse::{NodeView as V, TokenKind as K};

    use crate::{AuthoredSyntax, CodeChildRole as Role, CodeNodeKind as Kind};

    let check = |node: CodeNodeId, syntax| {
        assert_eq!(
            tree.node(node).unwrap().source.location().unwrap().range,
            parsed.tree.span(syntax)
        );
        if view == ConditionalView::Capture {
            // A detached quote retains its file coordinates, never a replay-local ID.
            assert!(tree.authored_occurrence(node).is_none());
        } else {
            let occurrence = tree
                .authored_occurrence(node)
                .expect("retained conditional syntax");
            assert!(std::ptr::eq(occurrence.parsed(), parsed));
            assert_eq!(occurrence.syntax(), AuthoredSyntax::Node(syntax));
        }
    };
    let mut counts = [0; 2];
    for (owner, syntax) in parsed.tree.nodes() {
        let V::Conditional { keyword, branches } = syntax else {
            continue;
        };
        let is_static = keyword == K::DirIf;
        counts[usize::from(is_static)] += 1;
        let static_as_if = view == ConditionalView::Macro || view == ConditionalView::Capture;
        let (kind, condition, yes, no) = if is_static && !static_as_if {
            (
                Kind::Directive(jai_parse::DirectiveKind::If),
                Role::DirectiveConditionalCondition,
                Role::DirectiveConditionalBody,
                Role::DirectiveConditionalElse,
            )
        } else {
            (
                Kind::If,
                Role::IfCondition,
                Role::IfThenBlock,
                Role::IfElseBlock,
            )
        };
        let mut matches = tree.nodes.iter().filter(|node| {
            node.kind == kind && node.source.location().unwrap().range == parsed.tree.span(owner)
        });
        let node = matches.next().expect("conditional at its parser extent");
        assert!(
            matches.next().is_none(),
            "one Code conditional per occurrence"
        );
        check(node.id, owner);
        check(node.child(condition).unwrap(), branches.condition);
        for (role, body) in [(yes, branches.yes.unwrap()), (no, branches.no.unwrap())] {
            let block = tree.node(node.child(role).unwrap()).unwrap();
            assert_eq!(block.kind, Kind::Block);
            if matches!(parsed.tree.node(body), V::Block { .. }) {
                check(block.id, body);
            } else {
                assert!(tree.authored_occurrence(block.id).is_none());
                assert_eq!(block.child_edges.len(), 1);
                check(block.child(Role::BlockStatement(0)).unwrap(), body);
            }
        }
    }
    assert_eq!(counts, expected);
}
