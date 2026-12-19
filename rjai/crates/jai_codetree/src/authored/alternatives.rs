//! Syntax alternatives which have the same executable shape but distinct
//! public Code children, source occurrences, or gaps between them.

use super::*;

fn source(text: &str) -> CodeTree {
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(93),
        text.as_bytes().into(),
    ));
    assert!(
        parsed.tree.diagnostics().is_empty(),
        "{:?}",
        parsed.tree.diagnostics()
    );
    let tree = project_source_code(UnitId(93), &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    assert_eq!(tree.render_bytes(tree.root).unwrap(), text.as_bytes());
    tree
}

fn find(tree: &CodeTree, kind: Kind) -> CodeNodeId {
    tree.nodes.iter().find(|node| node.kind == kind).unwrap().id
}

fn child(tree: &CodeTree, id: CodeNodeId, role: Role) -> CodeNodeId {
    tree.node(id).unwrap().child(role).unwrap()
}

#[test]
fn for_conditions_are_distinct_from_the_selector_and_iteration() {
    let mut tree = source("f :: () { for #v2 :looping <=rev, *=ptr, value, index: items { } }");
    let id = find(&tree, Kind::For);
    let origin = tree.authored_occurrence(id).unwrap();
    let AuthoredSyntax::Node(syntax) = origin.syntax() else {
        panic!()
    };
    let V::ForLoop { parts } = origin.parsed().tree.node(syntax) else {
        panic!()
    };
    let pointer = child(&tree, id, Role::ForPointerCondition);
    let reverse = child(&tree, id, Role::ForReverseCondition);
    assert_eq!(
        tree.authored_occurrence(pointer).unwrap().syntax(),
        AuthoredSyntax::Node(parts.pointer_when.unwrap())
    );
    assert_eq!(
        tree.authored_occurrence(reverse).unwrap().syntax(),
        AuthoredSyntax::Node(parts.reverse_when.unwrap())
    );
    assert!(tree.expression_node_ids.starts_with(&[reverse, pointer]));
    tree.set_identifier_name(pointer, "point".into()).unwrap();
    tree.set_identifier_name(reverse, "backward".into())
        .unwrap();
    assert_eq!(
        tree.render_node(id).unwrap(),
        "for #v2 :looping <=backward, *=point, value, index: items { }"
    );
    tree.nodes[id.0 as usize].presentation = crate::CodePresentation::Synthesized;
    assert_eq!(
        tree.render_node(id).unwrap(),
        "for #v2 :looping *=point <=backward value, index: items { }"
    );
}

#[test]
fn mapped_constant_and_list_filters_keep_the_namespace_separate() {
    let mut tree = source("using,only(a,b),map(cb),except EXCLUDED namespace;");
    let using = find(&tree, Kind::Using);
    let mapper = child(&tree, using, Role::UsingFilter(1));
    let excluded = child(&tree, using, Role::UsingFilter(2));
    assert_eq!(
        tree.render_node(child(&tree, using, Role::UsingExpression))
            .unwrap(),
        "namespace"
    );
    assert_ne!(
        tree.authored_occurrence(mapper).unwrap(),
        tree.authored_occurrence(excluded).unwrap()
    );
    tree.set_identifier_name(mapper, "rename".into()).unwrap();
    tree.set_identifier_name(excluded, "SKIP".into()).unwrap();
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "using,only(a,b),map(rename),except SKIP namespace;"
    );
}

#[test]
fn grouped_prefixes_and_non_abi_attributes_survive_signature_edits() {
    let mut tree = source(
        "#program_export #c_call f: Fn : (using,only(x) item: X, using #discard input: int) { return; } callback: (x: int) -> int #no_debug;",
    );
    let header = child(&tree, tree.root, Role::BlockMember(0));
    let argument = child(&tree, header, Role::ProcedureParameter(0));
    tree.set_declaration_name(argument, "data".into()).unwrap();
    let second = child(&tree, header, Role::ProcedureParameter(1));
    tree.set_declaration_name(second, "arg".into()).unwrap();
    tree.set_declaration_name(header, "renamed".into()).unwrap();
    let callback = child(&tree, tree.root, Role::BlockMember(1));
    let ty = child(&tree, callback, Role::DeclarationType);
    let signature = child(&tree, ty, Role::TypeValuedExpression);
    let parameter = child(&tree, signature, Role::ProcedureParameter(0));
    tree.set_declaration_name(parameter, "index".into())
        .unwrap();
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "#program_export #c_call renamed: Fn : (using,only(x) data: X, using #discard arg: int) { return; } callback: (index: int) -> int #no_debug;"
    );
}

#[test]
fn defaults_for_existing_fields_keep_assignment_operands_and_member_order() {
    let input =
        "S :: struct { using #as base: Base; kind = .ITEM; base.x /* gap */ = 7; y: int = 3; }";
    let quote = crate::test_fixtures::captured_code_in_scope(
        UnitId(93),
        FileId(93),
        format!("#code {{{input}}}").as_bytes(),
        0,
    );
    for mut tree in [source(input), quote] {
        let structure = child(&tree, tree.root, Role::BlockMember(0));
        let block = child(&tree, structure, Role::StructDeclarationBlock);
        let [base, kind, assign, y] =
            [0, 1, 2, 3].map(|i| child(&tree, block, Role::BlockMember(i)));
        for field in [base, y] {
            assert_eq!(tree.node(field).unwrap().kind, Kind::Declaration);
        }
        for default in [kind, assign] {
            let node = tree.node(default).unwrap();
            assert_eq!(node.kind, Kind::BinaryOperator);
            assert_eq!(node.operator_type, Some(u32::from(b'=')));
        }
        let path = child(&tree, assign, Role::BinaryLeft);
        let selector = child(&tree, path, Role::BinaryRight);
        let value = child(&tree, assign, Role::BinaryRight);
        tree.set_identifier_name(selector, "z".into()).unwrap();
        tree.set_literal_s64(value, 9).unwrap();
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            input.replace("base.x", "base.z").replace('7', "9")
        );
    }
}

#[test]
fn union_labels_and_anonymous_nested_fields_stay_in_their_written_positions() {
    let mut tree = source(
        "U :: union tag: Tag = .A { .A ,, a: int; .B ,, b: float; } S :: struct { union { x: int; y: float; } } #align 8;",
    );
    let union = find(&tree, Kind::Struct);
    let block = child(&tree, union, Role::StructDeclarationBlock);
    let field = child(&tree, block, Role::BlockMember(0));
    tree.set_declaration_name(field, "changed".into()).unwrap();
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "U :: union tag: Tag = .A { .A ,, changed: int; .B ,, b: float; } S :: struct { union { x: int; y: float; } } #align 8;"
    );
}

#[test]
fn expression_alternatives_keep_operands_editable() {
    for (before, after) in [
        (
            "if #complete ready { return 7; }",
            "if #complete ready { return 42; }",
        ),
        (
            "x := ifx #complete ready then 7 else 0;",
            "x := ifx #complete ready then 42 else 0;",
        ),
        (
            "x := if ready { ifx flag then 7 else 8 } else 9;",
            "x := if ready { ifx flag then 42 else 8 } else 9;",
        ),
        (
            "early :: #run,stallable { x := 7; }",
            "early :: #run,stallable { x := 42; }",
        ),
        ("consume({ a = 7, b = 8 });", "consume({ a = 42, b = 8 });"),
        (
            "consume({ x := 7; f(x); });",
            "consume({ x := 42; f(x); });",
        ),
        ("consume(x => x + 7);", "consume(x => x + 42);"),
        ("consume(a.operator [](7));", "consume(a.operator [](42));"),
        (
            "consume(a.#insert(field(7)));",
            "consume(a.#insert(field(42)));",
        ),
        ("bytes := #bytes .[7, 9];", "bytes := #bytes .[42, 9];"),
        ("a :: #bake_arguments f(7);", "a :: #bake_arguments f(42);"),
        ("`a, `b := pair(7);", "`a, `b := pair(42);"),
    ] {
        let mut tree = source(&format!("f :: () {{ {before} }}"));
        let value = find(&tree, Kind::Literal);
        let value = tree
            .node(value)
            .unwrap()
            .child(Role::ArrayLiteralMember(0))
            .unwrap_or(value);
        assert!(tree.authored_occurrence(value).is_some());
        assert!(tree.set_literal_s64(value, 42).unwrap());
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            format!("f :: () {{ {after} }}")
        );
    }
}

#[test]
fn unknown_directive_reports_its_own_block_not_a_sibling() {
    let text = b"#unknown { value := 7; }";
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(81),
        text.as_slice().into(),
    ));
    let error = project_source_code(UnitId(81), &parsed, b"main.jai").unwrap_err();
    let range = error.source_range();
    let CaptureError::Projection(error) = error else {
        panic!("expected a projection error")
    };
    assert!(matches!(
        *error,
        crate::CodeProjectionError::UnclassifiedDirectiveChild {
            directive: jai_parse::DirectiveKind::Unknown,
            child_kind: Kind::Block,
            ordinal: 0,
            ..
        }
    ));
    assert_eq!(
        &text[range.start as usize..range.end as usize],
        b"{ value := 7; }"
    );
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(81),
        b"#unknown; { value := 7; }".as_slice().into(),
    ));
    assert!(
        project_source_code(UnitId(81), &parsed, b"main.jai")
            .unwrap()
            .is_none()
    );
}

#[test]
fn spread_and_empty_return_list_survive_edits_in_the_same_aggregate() {
    let mut tree = source(
        "S :: struct (types: ..Type) { callback: (*void) -> (); other: (x: int) -> void #c_call; } ",
    );
    let root = find(&tree, Kind::Struct);
    let params = child(&tree, root, Role::StructArgumentsBlock);
    let argument = child(&tree, params, Role::BlockMember(0));
    tree.set_declaration_name(argument, "fields".into())
        .unwrap();
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "S :: struct (fields: ..Type) { callback: (*void) -> (); other: (x: int) -> void #c_call; } "
    );
}

#[test]
fn run_modes_belong_to_the_directive_not_the_payload() {
    for (before, after) in [
        ("a :: #run,host f();", "#run,host f()"),
        ("a :: #run,stallable f();", "#run,stallable f()"),
        (
            "#run_and_insert,host,stallable f();",
            "#run_and_insert,host,stallable f()",
        ),
    ] {
        let mut tree = source(before);
        let id = tree
            .nodes
            .iter()
            .find(|node| matches!(node.metadata, Data::DirectiveRun(_)))
            .unwrap()
            .id;
        tree.nodes[id.0 as usize].presentation = crate::CodePresentation::Synthesized;
        assert_eq!(tree.render_node(id).unwrap(), after);
    }
    let mut tree = source("#run,stallable { value := 7; } S :: struct { using : Parent; }");
    let literal = find(&tree, Kind::Literal);
    tree.set_literal_s64(literal, 42).unwrap();
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "#run,stallable { value := 42; } S :: struct { using : Parent; }"
    );
}

#[test]
fn assertion_owns_its_braced_payload_and_the_following_item_stays_separate() {
    let mut tree = source("#assert { return 7 > 1; } next :: 8;");
    let assertion = child(&tree, tree.root, Role::BlockStatement(0));
    let block = child(&tree, assertion, Role::DirectiveBlock);
    let directive = tree.authored_occurrence(assertion).unwrap();
    let AuthoredSyntax::Node(id) = directive.syntax() else {
        panic!()
    };
    let syntax = &directive.parsed().tree;
    let V::Directive { values, .. } = syntax.node(id) else {
        panic!()
    };
    assert_eq!(
        tree.authored_occurrence(block).unwrap().syntax(),
        AuthoredSyntax::Node(only(syntax.list(values)).unwrap())
    );
    let seven = find(&tree, Kind::Literal);
    tree.set_literal_s64(seven, 42).unwrap();
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "#assert { return 42 > 1; } next :: 8;"
    );
}

#[test]
fn typed_binding_does_not_acquire_an_unowned_block() {
    let parse = |text: &str| {
        let parsed = Arc::new(jai_parse::parse_full_owned(
            FileId(81),
            text.as_bytes().into(),
        ));
        project_source_code(UnitId(81), &parsed, b"main.jai")
    };
    let error = parse("value: s64 { return 7; }").unwrap_err();
    assert_eq!(error.source_range(), TextRange::new(11, 24));
    let CaptureError::Projection(error) = error else {
        panic!()
    };
    assert!(matches!(
        *error,
        crate::CodeProjectionError::UnownedDeclarationBlock { .. }
    ));
    assert!(parse("value: s64; { return 7; }").unwrap().is_none());
}

#[test]
fn contextual_types_are_views_not_second_owners_or_written_literal_prefixes() {
    for (ty, kind) in [("Foo", Kind::Ident), ("struct { field: s32; }", Kind::Type)] {
        let mut tree = source(&format!("value: {ty} = .{{ field = 5 }};"));
        let declaration = child(&tree, tree.root, Role::BlockMember(0));
        let declared = child(&tree, declaration, Role::DeclarationType);
        let literal = child(&tree, declaration, Role::DeclarationExpression);
        let view = child(&tree, literal, Role::StructLiteralTypeExpression);
        assert_eq!(tree.node(view).unwrap().kind, Kind::TypeInstantiation);
        let payload = child(&tree, view, Role::TypeValuedExpression);
        assert_eq!(tree.node(payload).unwrap().kind, kind);
        if kind == Kind::Type {
            assert!(tree.authored_occurrence(payload).is_none());
            assert_eq!(
                tree.nodes.iter().filter(|n| n.kind == Kind::Struct).count(),
                1
            );
        } else {
            assert_eq!(payload, child(&tree, declared, Role::TypeValuedExpression));
        }
        assert_eq!(tree.render_node(view).unwrap(), ty);
        let argument = child(&tree, literal, Role::StructLiteralArgument(0));
        let five = child(&tree, argument, Role::BinaryRight);
        tree.set_literal_s64(five, 42).unwrap();
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            format!("value: {ty} = .{{ field = 42 }};")
        );
        assert_eq!(tree.render_node(literal).unwrap(), ".{ field = 42 }");
    }
}

#[test]
fn compound_context_uses_each_written_type_without_replacing_explicit_literal_types() {
    let tree = source("a,b: Foo, Bar = .{}, .{}; c: Baz = Other.{}; d: [2]u8 = .[3,4];");
    let types: Vec<_> = tree
        .nodes
        .iter()
        .filter_map(|n| {
            n.child(Role::StructLiteralTypeExpression)
                .or_else(|| n.child(Role::ArrayLiteralElementType))
        })
        .map(|ty| tree.render_node(ty).unwrap())
        .collect();
    assert_eq!(types, ["Foo", "Bar", "Other", "u8"]);
}
