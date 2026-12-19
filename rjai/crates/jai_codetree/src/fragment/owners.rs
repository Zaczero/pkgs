use super::*;

fn assert_marked(field: &crate::CodeNode) {
    let crate::CodeNodeData::Declaration { flags, .. } = field.metadata else {
        panic!("expected a field")
    };
    assert!(flags.contains(crate::CodeDeclarationFlags::IS_MARKED_AS_AS));
}

#[test]
fn admitted_modifiers_remain_siblings_with_independent_occurrences() {
    let mut tree = admitted_quote("{ #no_reset item := 7; #c_call cb :: () {} }");
    let [reset, item, call] = [0, 1, 2].map(|i| child(&tree, tree.root, Role::BlockStatement(i)));
    let cb = child(&tree, tree.root, Role::BlockMember(0));
    assert_eq!(tree.render_bytes(reset).unwrap(), b"#no_reset");
    assert_eq!(tree.render_bytes(call).unwrap(), b"#c_call");
    tree.set_declaration_name(item, "other".into()).unwrap();
    tree.set_declaration_name(cb, "callback".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" #no_reset other := 7; #c_call callback :: () {} "
    );
}

#[test]
fn admitted_using_has_a_declaration_operand_inside_a_procedure() {
    let mut tree = admitted_quote(r#"{ f :: () { using Lib :: #import "Basic"; } }"#);
    let using = tree
        .nodes
        .iter()
        .find(|node| node.kind == Kind::Using)
        .unwrap()
        .id;
    let declaration = child(&tree, using, Role::UsingExpression);
    let value = child(&tree, declaration, Role::DeclarationExpression);
    assert_eq!(tree.render_bytes(value).unwrap(), br#"#import "Basic""#);
    tree.set_declaration_name(declaration, "Module".into())
        .unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        br#" f :: () { using Module :: #import "Basic"; } "#
    );
}

#[test]
fn admitted_placement_and_using_preserve_the_written_targets() {
    let mut tree = admitted_quote(
        "{ T :: struct { using #as item: X; #overlay(item) y: float; #place item; z: u32; } }",
    );
    let parent = child(&tree, tree.root, Role::BlockMember(0));
    let fields = child(&tree, parent, Role::StructDeclarationBlock);
    let [item, overlay, place] = [0, 1, 2].map(|i| child(&tree, fields, Role::BlockMember(i)));
    assert_marked(tree.node(item).unwrap());
    let target = child(&tree, overlay, Role::DirectiveOverlayTarget);
    let field = child(&tree, overlay, Role::DirectiveOverlayDeclarationOrUsing);
    let resume = child(&tree, place, Role::DirectiveExpression);
    tree.set_declaration_name(item, "base".into()).unwrap();
    tree.set_declaration_name(field, "renamed".into()).unwrap();
    tree.set_identifier_name(target, "base".into()).unwrap();
    tree.set_identifier_name(resume, "base".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" T :: struct { using #as base: X; #overlay(base) renamed: float; #place base; z: u32; } "
    );
}

#[test]
fn admitted_compound_alignment_edits_leave_property_text_and_trivia_in_place() {
    for (source, expected) in [
        ("#align 8 a,b: int = 7,9;", "#align 16 a,b: int = 42,9;"),
        (
            "a,b: int /*t*/ #align 8 /*gap*/ = 7,9;",
            "a,b: int /*t*/ #align 16 /*gap*/ = 42,9;",
        ),
        ("a,b: int = 7,9 #align 8;", "a,b: int = 42,9 #align 16;"),
    ] {
        let mut tree = admitted_quote(&format!("{{ T :: struct {{ {source} }} }}"));
        let pair = tree
            .nodes
            .iter()
            .find(|n| n.kind == Kind::CompoundDeclaration)
            .unwrap()
            .id;
        let alignment = child(&tree, pair, Role::DeclarationAlignment);
        let properties = child(&tree, pair, Role::CompoundProperties);
        let value = child(&tree, properties, Role::DeclarationExpression);
        assert_eq!(tree.render_node(pair).unwrap(), source);
        tree.set_literal_s64(alignment, 16).unwrap();
        tree.set_literal_s64(value, 42).unwrap();
        assert_eq!(tree.render_node(pair).unwrap(), expected);
    }
}

#[test]
fn replacing_interleaved_properties_keeps_the_compounds_own_alignment() {
    let mut tree = admitted_quote("{ a,b: int #align 8 = 7,9; c,d: int = 5,6; }");
    let [first, second] = [0, 1].map(|i| child(&tree, tree.root, Role::BlockStatement(i)));
    let replacement = child(&tree, second, Role::CompoundProperties);
    let mut edges = tree.node(first).unwrap().child_edges.clone();
    edges
        .iter_mut()
        .find(|e| e.role == Role::CompoundProperties)
        .unwrap()
        .node = replacement;
    tree.set_child_edges(first, edges).unwrap();
    assert_eq!(
        tree.render_bytes(first).unwrap(),
        b"a, b: int = 5, 6 #align 8;"
    );
}

#[test]
fn promoted_overlay_fields_expose_the_actual_marked_binder() {
    let mut tree = admitted_quote("{ T :: struct { a: float; #overlay(a) #as item: X; } }");
    let field = tree
        .nodes
        .iter()
        .find(|n| n.text.as_deref() == Some("item"))
        .unwrap();
    assert_marked(field);
    tree.set_declaration_name(field.id, "other".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" T :: struct { a: float; #overlay(a) #as other: X; } "
    );
}

#[test]
fn using_filter_names_are_not_extra_namespace_operands() {
    let mut tree = admitted_quote("{ using,only(one,two) namespace; }");
    let using = child(&tree, tree.root, Role::BlockStatement(0));
    let names = child(&tree, using, Role::UsingFilter(0));
    let second = child(&tree, names, Role::BinaryOperand(1));
    tree.set_identifier_name(second, "other".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" using,only(one,other) namespace; "
    );
}
