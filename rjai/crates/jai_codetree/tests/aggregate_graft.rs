//! Rendering the same aggregate in a declaration slot and a type operand.

use jai_base::{FileId, UnitId};
use jai_codetree::{
    CodeChildRole as Role, CodeNodeId, CodePresentation, CodeSyntaxContextId, CodeTree,
    CodeTreeStore, ScopeRef, fragment_tree,
};
use jai_ir::{ExprView, Fragment, FragmentOrigin};

fn capture(file: u32, source: &[u8]) -> CodeTree {
    let (fragment, diagnostics) =
        Fragment::parse_generated_expression(FileId(file), source.into(), FragmentOrigin::Authored);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let quote = fragment
        .expr_ids()
        .find_map(|id| match fragment.expr(id) {
            ExprView::Quoted { syntax } => Some(syntax),
            _ => None,
        })
        .unwrap();
    let payload = fragment.lower_quote(quote).unwrap();
    fragment_tree(
        ScopeRef {
            source: UnitId(file).into(),
            file: FileId(file),
            scope: 0,
        },
        &payload,
        CodeSyntaxContextId(0),
    )
    .unwrap()
    .unwrap()
}

fn join(receiver: CodeTree, donor: CodeTree) -> (CodeTree, CodeNodeId) {
    let mut store = CodeTreeStore::new();
    let receiver = store
        .publish(receiver)
        .unwrap()
        .copy_with_sources()
        .unwrap();
    let donor = store.publish(donor).unwrap().copy_with_sources().unwrap();
    let mut nodes = receiver.nodes;
    let offset = nodes.len() as u32;
    nodes.extend(donor.nodes.into_iter().map(|mut node| {
        node.id.0 += offset;
        for edge in &mut node.child_edges {
            edge.node.0 += offset;
        }
        node
    }));
    (
        CodeTree::from_syntax(receiver.root, nodes).unwrap(),
        CodeNodeId(donor.root.0 + offset),
    )
}

fn child(tree: &CodeTree, parent: CodeNodeId, role: Role) -> CodeNodeId {
    tree.node(parent).unwrap().child(role).unwrap()
}

fn graft(tree: &mut CodeTree, parent: CodeNodeId, role: Role, replacement: CodeNodeId) {
    let mut edges = tree.node(parent).unwrap().child_edges.clone();
    edges
        .iter_mut()
        .find(|edge| edge.role == role)
        .unwrap()
        .node = replacement;
    assert!(tree.set_child_edges(parent, edges).unwrap());
}

fn synthesize(tree: &CodeTree, id: CodeNodeId) -> CodeTree {
    let mut node = tree.node(id).unwrap().clone();
    node.presentation = CodePresentation::Synthesized;
    tree.replace_node(id, node).unwrap()
}

#[test]
fn member_graft_uses_only_the_enum_value_in_a_type_operand() {
    jai_base::run_on_compiler_stack(|| {
        let receiver = capture(1, b"#code Ship\\   _Mode /* bind */ :: /* gap */ enum @retired u32 { OLD; } @receiver_outer");
        let donor = capture(2, b"#code { Spare\\   _Mode /* binder only */ :: enum /* donor type */ @\"donor inner\" Word { READY :: 42; }; @donor_outer }");
        let donor_before = donor.render_bytes(donor.root).unwrap();
        let (mut tree, donor) = join(receiver, donor);
        let ty = child(&tree, tree.root, Role::DeclarationType);
        let member = child(&tree, donor, Role::BlockMember(0));
        graft(&mut tree, ty, Role::TypeValuedExpression, member);
        assert_eq!(tree.render_bytes(donor).unwrap(), donor_before);
        let mut tree = tree.extract_subgraph(tree.root).unwrap();
        tree.validate().unwrap();
        let ty = child(&tree, tree.root, Role::DeclarationType);
        let member = child(&tree, ty, Role::TypeValuedExpression);
        assert_eq!(tree.node_text(member).unwrap(), "Spare_Mode");
        let (rendered, origins) = tree.render_bytes_with_origins(tree.root).unwrap();
        assert_eq!(rendered, b" Ship\\   _Mode /* bind */ :: /* gap */ enum /* donor type */ @\"donor inner\" Word { READY :: 42; } @receiver_outer");
        assert!(origins.names.iter().any(|name| {
            &rendered[name.range.start as usize..name.range.end as usize] == b"Word"
                && tree.identifier_name(name.node).unwrap() == "Word"
        }));

        let inner = child(&tree, member, Role::EnumNote(0));
        let outer = child(&tree, member, Role::EnumNote(1));
        tree.set_text(inner, Some("@edited_inner".into())).unwrap();
        tree.set_text(outer, Some("@edited_outer".into())).unwrap();
        assert_eq!(tree.render_bytes(tree.root).unwrap(), b" Ship\\   _Mode /* bind */ :: /* gap */ enum /* donor type */ @edited_inner Word { READY :: 42; } @receiver_outer");
        assert!(tree.render_node(member).unwrap().ends_with("@edited_outer"));

        let tree = synthesize(&synthesize(&tree, member), ty);
        assert_eq!(tree.render_bytes(tree.root).unwrap(), b" Ship\\   _Mode /* bind */ :: /* gap */ enum @edited_inner Word { READY :: 42; } @receiver_outer");
        assert_eq!(
            tree.render_node(member).unwrap(),
            "Spare_Mode :: enum @edited_inner Word { READY :: 42; } @edited_outer"
        );
    });
}

#[test]
fn bare_value_grafted_into_a_member_slot_does_not_acquire_a_binder() {
    jai_base::run_on_compiler_stack(|| {
        let receiver = capture(1, b"#code { Original :: struct { payload: s32; } }");
        let donor = capture(
            2,
            b"#code Donor :: struct @inner { field: u8; } @donor_outer",
        );
        let (mut tree, donor) = join(receiver, donor);
        let member = child(
            &tree,
            child(&tree, donor, Role::DeclarationType),
            Role::TypeValuedExpression,
        );
        let block = tree.root;
        graft(&mut tree, block, Role::BlockMember(0), member);
        let grafted = tree.extract_subgraph(block).unwrap();
        grafted.validate().unwrap();
        assert_eq!(
            grafted.render_node(grafted.root).unwrap(),
            " struct @inner { field: u8; } "
        );
        assert_eq!(
            tree.render_node(donor).unwrap(),
            " Donor :: struct @inner { field: u8; } @donor_outer"
        );
    });
}
