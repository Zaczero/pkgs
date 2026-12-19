use super::*;

fn project(source: &[u8], slots: &[&str]) -> CodeTree {
    let (unit, file) = (UnitId(849), FileId(34));
    let parsed = Arc::new(jai_parse::parse_full_owned(file, source.into()));
    assert!(parsed.tree.diagnostics().is_empty());
    let tree = project_source_code(unit, &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    assert_origins(&tree, unit, file, CodeSyntaxContextId(0));
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    // These fixtures visit the expression and then its operands in source
    // order. Match nested starts as well as repeated spellings (x, ptr, 1).
    assert_eq!(tree.expression_node_ids.len(), slots.len());
    let mut start = 0;
    for (&id, spelling) in tree.expression_node_ids.iter().zip(slots) {
        start += source[start..]
            .windows(spelling.len())
            .position(|s| s == spelling.as_bytes())
            .unwrap();
        assert_eq!(
            tree.source_location(id).unwrap().range,
            TextRange::new(start, start + spelling.len()),
            "{spelling}"
        );
    }
    tree
}

#[test]
fn named_call_operands_are_independent_written_occurrences() {
    let mut tree = project(b"result := fetch(-((x /*gap*/ + 1)), x = ..x);\r\n", &[
        "fetch(-((x /*gap*/ + 1)), x = ..x)",
        "fetch",
        "-((x /*gap*/ + 1))",
        "((x /*gap*/ + 1))",
        "x",
        "1",
        "x",
        "..x",
        "x",
    ]);
    let call = tree.node(tree.expression_node_ids[0]).unwrap();
    let name = call.child(Role::CallArgumentName(1)).unwrap();
    let spread = call.child(Role::CallArgumentExpression(1)).unwrap();
    let value = tree
        .node(spread)
        .unwrap()
        .child(Role::UnarySubexpression)
        .unwrap();
    assert!(
        tree.node(spread)
            .unwrap()
            .flags
            .contains(crate::CodeNodeFlags::EXPRESSION_IS_SPREAD)
    );
    let neg = call.child(Role::CallArgumentExpression(0)).unwrap();
    let sum = tree
        .node(neg)
        .unwrap()
        .child(Role::UnarySubexpression)
        .unwrap();
    let origin = tree.authored_occurrence(call.id).unwrap();
    let AuthoredSyntax::Node(id) = origin.syntax() else {
        panic!()
    };
    let syntax = &origin.parsed().tree;
    let V::Call { arguments, .. } = syntax.node(id) else {
        panic!()
    };
    let V::Binary { left, right, .. } = syntax.node(syntax.list(arguments).next_back().unwrap())
    else {
        panic!()
    };
    assert_eq!(
        tree.authored_occurrence(name).unwrap().syntax(),
        AuthoredSyntax::Node(left)
    );
    assert_eq!(
        tree.authored_occurrence(spread).unwrap().syntax(),
        AuthoredSyntax::Node(right)
    );
    assert_ne!(
        tree.authored_occurrence(name),
        tree.authored_occurrence(value)
    );
    tree.set_identifier_name(name, "items".into()).unwrap();
    tree.set_operator_type(sum, u32::from(b'-')).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"result := fetch(-((x /*gap*/ - 1)), items = ..x);\r\n"
    );
    assert_eq!(
        tree.authored_occurrence(name).unwrap().syntax(),
        AuthoredSyntax::Node(left)
    );
    assert!(tree.authored_occurrence(value).is_some());
}

#[test]
fn typed_struct_and_member_operands_support_edits() {
    let mut tree = project(
        b"main :: () { consume(Vector3.{1,2,3}, object.field + 1); }",
        &[
            "consume(Vector3.{1,2,3}, object.field + 1)",
            "consume",
            "Vector3.{1,2,3}",
            "1",
            "2",
            "3",
            "object.field + 1",
            "object.field",
            "object",
            "field",
            "1",
        ],
    );
    let call = tree
        .nodes
        .iter()
        .find(|node| node.kind == Kind::ProcedureCall)
        .unwrap();
    let vector = call.child(Role::CallArgumentExpression(0)).unwrap();
    let second = tree
        .node(vector)
        .unwrap()
        .child(Role::StructLiteralArgument(1))
        .unwrap();
    let sum = call.child(Role::CallArgumentExpression(1)).unwrap();
    let rhs = tree.node(sum).unwrap().child(Role::BinaryRight).unwrap();
    tree.set_literal_s64(second, 9).unwrap();
    tree.set_literal_s64(rhs, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"main :: () { consume(Vector3.{1,9,3}, object.field + 42); }"
    );
}

#[test]
fn dereference_and_shift_use_their_own_operator_roles() {
    use jai_parse::{SyntaxOperator, compiler_operator_type_value, operator_token};
    let tree = project(b"value := <<ptr << ptr.*;", &[
        "<<ptr << ptr.*",
        "<<ptr",
        "ptr",
        "ptr.*",
        "ptr",
    ]);
    let shift = tree.node(tree.expression_node_ids[0]).unwrap();
    let token = operator_token(b"<<").unwrap();
    assert_eq!(shift.kind, Kind::BinaryOperator);
    assert_eq!(
        shift.operator_type,
        compiler_operator_type_value(SyntaxOperator::Infix(token))
    );
    for (role, expected) in [
        (
            Role::BinaryLeft,
            compiler_operator_type_value(SyntaxOperator::Prefix(token)).unwrap(),
        ),
        (
            Role::BinaryRight,
            jai_parse::compiler_postfix_dereference_operator_type(),
        ),
    ] {
        let deref = tree.node(shift.child(role).unwrap()).unwrap();
        assert_eq!(deref.kind, Kind::UnaryOperator);
        assert_eq!(deref.operator_type, Some(expected));
        let value = deref.child(Role::UnarySubexpression).unwrap();
        assert_eq!(tree.render_bytes(value).unwrap(), b"ptr");
    }
}

#[test]
fn dot_star_in_either_position_keeps_its_editable_operand() {
    let mut tree = project(b"f :: () { return (.*) (/*a*/p) + (q).*; }", &[
        "(.*) (/*a*/p) + (q).*",
        "(.*) (/*a*/p)",
        "(/*a*/p)",
        "(q).*",
        "(q)",
    ]);
    let ids = tree.expression_node_ids.clone();
    for (index, replacement) in [(1, "left"), (3, "right")] {
        let deref = tree.node(ids[index]).unwrap();
        assert_eq!(deref.kind, Kind::UnaryOperator);
        assert_eq!(
            deref.operator_type,
            Some(jai_parse::compiler_postfix_dereference_operator_type())
        );
        let operand = deref.child(Role::UnarySubexpression).unwrap();
        assert_eq!(operand, ids[index + 1]);
        tree.set_identifier_name(operand, replacement.into())
            .unwrap();
    }
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"f :: () { return (.*) (/*a*/left) + (right).*; }"
    );
}

#[test]
fn grouped_leaves_expose_the_token_and_keep_their_source_gaps() {
    let source = b"n := f(((42)), (/*id*/word), (\"ok\"));";
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(14),
        source.as_slice().into(),
    ));
    let mut tree = project_source_code(UnitId(1), &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    let call = tree.node(tree.expression_node_ids[0]).unwrap();
    let [number, name, string] =
        [0, 1, 2].map(|i| call.child(Role::CallArgumentExpression(i)).unwrap());
    assert!(matches!(
        tree.node(number).unwrap().literal,
        Some(crate::CodeLiteralValue::Number { s64: Some(42), .. })
    ));
    assert_eq!(tree.node(name).unwrap().text.as_deref(), Some("word"));
    assert_eq!(
        tree.node(string).unwrap().literal,
        Some(crate::CodeLiteralValue::String(b"ok".to_vec()))
    );
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    let mut copy = tree.extract_subgraph(number).unwrap();
    copy.set_literal_s64(copy.root, 9).unwrap();
    assert_eq!(copy.render_bytes(copy.root).unwrap(), b"((9))");
    tree.set_identifier_name(name, "item_name".into()).unwrap();
    let (rendered, origins) = tree.render_bytes_with_origins(tree.root).unwrap();
    assert_eq!(rendered, b"n := f(((42)), (/*id*/item_name), (\"ok\"));");
    let range = origins
        .names
        .iter()
        .find(|origin| origin.node == name)
        .unwrap()
        .range;
    assert_eq!(
        &rendered[range.start as usize..range.end as usize],
        b"item_name"
    );
}

#[test]
fn context_separator_has_one_slot_without_stealing_operand_origins() {
    let mut tree = project(b"result := fetch(first,, arg = 1, rest = 2);", &[
        "fetch(first,, arg = 1, rest = 2)",
        "fetch",
        "first",
        ",,",
        "arg",
        "1",
        "rest",
        "2",
    ]);
    let call = tree.node(tree.expression_node_ids[0]).unwrap();
    let separator = call.child(Role::CallArgumentExpression(1)).unwrap();
    assert_eq!(tree.render_bytes(separator).unwrap(), b",,");
    assert!(tree.authored_occurrence(separator).is_none());
    let name = call.child(Role::CallArgumentName(3)).unwrap();
    assert!(tree.authored_occurrence(name).is_some());
    tree.set_identifier_name(name, "tail".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"result := fetch(first,, arg = 1, tail = 2);"
    );
}
