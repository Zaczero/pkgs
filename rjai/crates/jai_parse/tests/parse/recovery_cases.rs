//! Expression grouping and recovery at operand and item boundaries.

use jai_base::FileId;
use jai_parse::operators::Associativity::{self, Left, Right};
use jai_parse::operators::BINARY_OPERATORS;
use jai_parse::{NodeView as V, parse, parse_body_range, parse_expression_owned, parse_outline};

const FILE: FileId = FileId(42);

fn assert_grouping(first: &str, second: &str, nested_side: Associativity) {
    let source = format!("a {first} b {second} c");
    let parsed = parse_expression_owned(FILE, source.as_bytes().into());
    let tree = &parsed.tree;
    assert!(
        parsed.lex_diagnostics().is_empty(),
        "{source}: {:?}",
        parsed.lex_diagnostics()
    );
    assert!(
        tree.diagnostics().is_empty(),
        "{source}: {:?}",
        tree.diagnostics()
    );
    let V::Binary { op, left, right } = tree.node(tree.root()) else {
        panic!("expected a binary root: {source}")
    };
    let (outer, nested, inner) = match nested_side {
        Left => (second, left, first),
        Right => (first, right, second),
    };
    assert_eq!(op.spelling(), Some(outer), "{source}");
    let V::Binary { op, .. } = tree.node(nested) else {
        panic!("expected a nested {nested_side:?} operand: {source}")
    };
    assert_eq!(op.spelling(), Some(inner), "{source}");
}

#[test]
fn binary_trees_follow_operator_associativity() {
    for entry in BINARY_OPERATORS {
        // The Compiler operator catalogue includes the declaration separator.
        if entry.text != ":=" {
            assert_grouping(entry.text, entry.text, entry.associativity);
        }
    }
}

#[test]
fn mixed_operators_keep_jai_precedence() {
    for (first, second, side) in [
        ("==", "<", Right),
        ("&", "!=", Left),
        ("&", "<", Left),
        ("|", "==", Left),
        ("^", "<", Left),
        ("..", "<<", Right),
        ("<<", "+", Left),
        ("+", "&", Right),
    ] {
        assert_grouping(first, second, side);
    }
}

#[test]
fn incomplete_cast_iterations_leave_the_next_loop_intact() {
    for iteration in [
        "cast value",
        "cast( value",
        "cast(s32, value",
        "cast(s32) cast( value",
    ] {
        let source = format!("for {iteration}; for valid use(valid);");
        let parsed = parse(FILE, source.as_bytes());
        let tree = &parsed.tree;
        let sibling = source.find("for valid").unwrap();
        let errors: Vec<_> = parsed.diagnostics().collect();
        assert!(
            !errors.is_empty()
                && errors
                    .iter()
                    .all(|d| d.location.unwrap().1.end as usize <= sibling),
            "{source}: {errors:?}"
        );
        let mut items = tree.file_items().unwrap();
        assert_eq!(items.len(), 2, "{source}");
        assert!(
            matches!(tree.node(items.next().unwrap()), V::ForLoop { .. }),
            "{source}"
        );
        let next = items.next().unwrap();
        assert_eq!(tree.span(next).start as usize, sibling);
        let V::ForLoop { parts } = tree.node(next) else {
            panic!("expected sibling loop: {source}")
        };
        let span = tree.span(parts.iteration);
        assert_eq!(&source[span.start as usize..span.end as usize], "valid");
        assert!(matches!(tree.node(parts.body), V::ExprStatement { .. }));
    }
}

#[test]
fn stray_identifier_keeps_the_rest_of_a_nested_call() {
    let source = br#"outer(inner("bad"s, next), good)"#;
    let parsed = parse(FILE, source);
    let diagnostics: Vec<_> = parsed.diagnostics().collect();
    let [error] = diagnostics.as_slice() else {
        panic!("{diagnostics:?}")
    };
    assert_eq!(
        parsed.lexed.span_text(error.location.unwrap().1).unwrap(),
        b"s"
    );
    assert!(error.message.contains("unexpected identifier"));

    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    assert_eq!(items.len(), 1);
    let V::ExprStatement { values } = tree.node(items.next().unwrap()) else {
        panic!()
    };
    let text = |id| parsed.lexed.span_text(tree.span(id)).unwrap();
    let mut value = tree.list(values).next().unwrap();
    for last in [b"good", b"next"] {
        let V::Call { arguments, .. } = tree.node(value) else {
            panic!()
        };
        let mut args = tree.list(arguments);
        assert_eq!(args.len(), 2);
        value = args.next().unwrap();
        assert_eq!(text(args.next().unwrap()), last);
    }
    assert_eq!(text(value), br#""bad""#);
}

#[test]
fn unclosed_call_preserves_a_following_grouped_declaration() {
    let parsed = parse(FILE, br#"f("bad"left, right := read_pair();"#);
    let tree = &parsed.tree;
    assert_eq!(parsed.diagnostics().count(), 1);
    let next = tree.file_items().unwrap().nth(1).unwrap();
    assert!(matches!(tree.node(next), V::Declaration { .. }));
    assert_eq!(
        parsed.lexed.span_text(tree.span(next)).unwrap(),
        b"left, right := read_pair();"
    );
}

#[test]
fn malformed_items_report_and_resume_at_the_next_declaration() {
    for (prefix, message) in [
        ("broken :: () { value := 1;", "missing `}`"),
        ("broken :: (x: s32 {", "missing `)`"),
        ("broken :: (x: s32, y: s64 {", "missing `)`"),
        ("broken :: (x: s32 -> s32 {", "missing `)`"),
        ("}", "unexpected closing delimiter"),
        ("#run;", "requires an expression or block payload"),
    ] {
        let source = format!("{prefix}\ngood :: 2;");
        for parsed in [
            parse(FILE, source.as_bytes()),
            parse_outline(FILE, source.as_bytes()),
        ] {
            let tree = &parsed.tree;
            let errors: Vec<_> = parsed.diagnostics().collect();
            assert!(
                errors
                    .iter()
                    .any(|d| d.location.unwrap().0 == FILE && d.message.contains(message)),
                "{source}: {errors:?}"
            );
            let last = tree
                .file_items()
                .unwrap()
                .next_back()
                .expect("surviving declaration");
            assert!(matches!(tree.node(last), V::Declaration { .. }), "{source}");
            assert_eq!(tree.span(last).start as usize, prefix.len() + 1, "{source}");
        }
    }
}

#[test]
fn balanced_bodies_keep_newline_declarations_local() {
    // `xx` can be a name. A cast mode or
    // following operand is needed to interpret it as a coercion.
    let source = b"main :: () {\nxx := 2;\ny := xx;\nlocal :: 3;\nf({1, 2}); f((x: s32) { return x; }); }\nPair :: struct {\nvalue: s32; }\ngood :: Pair.{1};";
    let parsed = parse(FILE, source);
    let errors: Vec<_> = parsed.diagnostics().collect();
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(parsed.tree.file_items().unwrap().len(), 3);
    assert!(
        !parsed
            .tree
            .nodes()
            .any(|(_, node)| matches!(node, V::Cast { .. }))
    );
}

#[test]
fn missing_declaration_values_are_diagnosed_in_their_file() {
    for source in ["broken ::", "x := ;", "X :: ;", "main :: () { x: int = ; }"] {
        let parsed = parse(FILE, source.as_bytes());
        let diagnostics: Vec<_> = parsed.diagnostics().collect();
        let [error] = diagnostics.as_slice() else {
            panic!("{source}: {diagnostics:?}")
        };
        let (file, range) = error.location.unwrap();
        assert_eq!(file, FILE);
        assert_eq!(
            range.start as usize,
            source.find(';').unwrap_or(source.len()),
            "{source}"
        );
    }
}

#[test]
fn missing_operands_report_once_at_the_responsible_token() {
    for (statement, token) in [
        (r#"#run print("%", 1 + );"#, "+"),
        ("a := 1 + ;", "+"),
        ("a := values[i..];", ".."),
        ("b := - ;", "-"),
        ("c := (2 * );", "*"),
        ("d := foo(3 -, 4);", "-"),
        ("x := 1; x += ;", "+="),
        ("f := xx,no_check ;", "xx"),
        ("h := !;", "!"),
        ("z := cast(int) ;", "cast"),
        ("w := cast(u8, );", "cast"),
        ("y := ifx true then 1 else ;", "else"),
        ("y := ifx true then else 2;", "then"),
    ] {
        let source = format!("main :: () {{ {statement} }}");
        let parsed = parse(FILE, source.as_bytes());
        let diagnostics: Vec<_> = parsed.diagnostics().collect();
        let [error] = diagnostics.as_slice() else {
            panic!("{source}: {diagnostics:?}")
        };
        let (file, range) = error.location.unwrap();
        assert_eq!(file, FILE);
        assert_eq!(
            &source[range.start as usize..range.end as usize],
            token,
            "{source}"
        );
        let message = match token {
            "cast" => "missing value to cast".into(),
            "then" | "else" => format!("missing value after `{token}`"),
            _ => format!("missing operand after `{token}`"),
        };
        assert_eq!(error.message, message, "{source}");
    }
}

fn one_error(source: &[u8], token: &[u8], message: &str) {
    let parsed = parse(FILE, source);
    let errors: Vec<_> = parsed.diagnostics().collect();
    let [error] = errors.as_slice() else {
        panic!("{source:?}: {errors:?}")
    };
    assert!(error.message.contains(message), "{error:?}");
    assert_eq!(
        parsed.lexed.span_text(error.location.unwrap().1).unwrap(),
        token,
        "{error:?}"
    );
}

#[test]
fn lexical_failures_keep_their_own_span_and_primary() {
    one_error(b"#oops 123;", b"#oops", "unknown directive `#oops`");
    one_error(b"main :: () { a := \xff; }", b"\xff", "0xFF");
    one_error(
        "\u{feff}main :: () {}".as_bytes(),
        "\u{feff}".as_bytes(),
        "U+FEFF",
    );
    one_error(
        "f :: () {\u{200b}x := 1;}".as_bytes(),
        "\u{200b}".as_bytes(),
        "U+200B",
    );
    one_error(br#"s := "\xG1";"#, br"\xG", "hexadecimal");
    one_error(b"main :: () { /* hi }", b"/*", "unterminated");
    one_error(b"main :: () { s := \"hi }", b"\"", "unterminated");
    one_error(
        b"main :: () { s := #string END\nhi\nSTOP }",
        b"END",
        "unterminated",
    );
}

#[test]
fn unpaired_block_keeps_local_declarations() {
    for source in [
        b"main :: () {\na := 1;\nb := a;".as_slice(),
        b"main :: () {\nx := (1;\n}",
        b"main :: () {\nX :: (1 + 2;\n}",
    ] {
        let parsed = parse_outline(FILE, source);
        assert_eq!(parsed.tree.file_items().unwrap().len(), 1);
        assert_eq!(parsed.diagnostics().count(), 1);
    }
}

#[test]
fn a_missing_boundary_cannot_change_an_outer_variable_or_numeric_type() {
    one_error(
        b"main :: () { x := 1; { int x = 5; } }",
        b"x",
        "declaration",
    );
    one_error(b"main :: () { x := 123u32; }", b"u32", "unexpected suffix");
    one_error(b"main :: () { x := 1.2.3; }", b".", "decimal point");
    one_error(
        b"main :: () { x := 1\n y := 2; }",
        b"",
        "after declaration of `x`",
    );
    let closed = parse(FILE, b"main :: () { if true use(1) else { x := 1 } }");
    assert_eq!(closed.diagnostics().count(), 0);
    one_error(b"main :: () { use(x) y := 2; }", b"", "after statement");
    one_error(b"main :: () { f() g(); }", b"", "after statement");
    let decorated = parse(
        FILE,
        b"A :: struct { a: int; } #no_padding B :: () {} @tag(1) C :: 1;",
    );
    assert_eq!(decorated.diagnostics().count(), 0);
    let range = parse(FILE, b"radius := 2.0; @1.5..7.5\nheight := 9;");
    assert_eq!(range.diagnostics().count(), 0);
    one_error(b"fn main() {}", b"fn", "main ::");
    one_error(b"main :: proc() {}", b"proc", "remove `proc`");
    one_error(b"S :: struct { a int; }", b"int", "field name `a`");
    one_error(b"E :: enum { A = 1; B; }", b"=", "expected `::`");
    let good = parse(FILE, b"fn :: () { for 1..3 { x: float = 1.e-5; } } S :: struct { a,b:int; } E :: enum { A :: 1; B; }");
    assert_eq!(good.diagnostics().count(), 0);
}

#[test]
fn malformed_signatures_recover_into_the_procedure_body() {
    one_error(
        b"f :: (x: int] -> int { return x; }",
        b"]",
        "missing `)` after parameters",
    );
    one_error(
        b"f :: (count int) -> int { return count; }",
        b"int",
        "after parameter name `count`",
    );
    one_error(b"f :: (x: int y: int) {}", b"y", "expected `,`");
    one_error(b"f :: (x: int {}", b"{", "missing `)`");
    one_error(b"f :: () -> {}", b"{", "expected a return type");
    one_error(b"f :: () int { return 1; }", b"int", "expected `->`");
}

#[test]
fn missing_list_punctuation_names_the_expected_token() {
    one_error(b"a := (1 + 2];", b"]", "missing `)`");
    one_error(b"a := x[1);", b")", "expected `]` after index");
    one_error(b"f(1 2);", b"2", "expected `,` between arguments");
    one_error(b"f(g(1);", b";", "expected `)` after arguments");
    one_error(b"x := a[1;", b";", "expected `]` after index");
    one_error(b"f(42u32);", b"u32", "unexpected suffix");
}

#[test]
fn a_call_interrupted_after_a_comma_names_both_continuations() {
    let source = b"main :: () { consume(values[0], ; good := 2; }";
    for parsed in [parse(FILE, source), parse_outline(FILE, source)] {
        let errors: Vec<_> = parsed.diagnostics().collect();
        let [error] = errors.as_slice() else {
            panic!("{errors:?}");
        };
        assert_eq!(error.message, "expected another argument or `)` after `,`");
        assert_eq!(
            parsed.lexed.span_text(error.location.unwrap().1),
            Some(b";".as_slice()),
        );
        let [note] = error.notes.as_slice() else {
            panic!("{error:?}");
        };
        let opener = b"main :: () { consume".len();
        assert_eq!(note.location.unwrap().1.start as usize, opener);
    }
    let valid = parse(FILE, b"main :: () { consume(values[0],); }");
    assert_eq!(valid.diagnostics().count(), 0);
}

#[test]
fn escaped_identifiers_keep_precise_recovery_at_value_boundaries() {
    one_error(
        br"main :: () { x := 123value\    _threshold; }",
        br"value\    _threshold",
        r"unexpected suffix `value\    _threshold` on integer literal",
    );
    one_error(
        br"f(42value\    _threshold, 0);",
        br"value\    _threshold",
        "unexpected suffix",
    );
    one_error(
        br#"f("abc"value\    _threshold, 0);"#,
        br"value\    _threshold",
        "unexpected identifier after value; expected a comma or closing delimiter",
    );
}

#[test]
fn missing_values_and_foreign_operators_identify_their_context() {
    one_error(b"x : int := 5;", b":=", "expected `=`");
    one_error(b"x : ;", b";", "expected a type");
    one_error(b"x := ;", b";", "initializer");
    one_error(b"x :: ;", b";", "constant value");
    one_error(b"f :: (x: int = ) {}", b")", "default value");
    one_error(b"x := a->b;", b"->", "member access");
    one_error(b"x := a ? b : c;", b"?", "ifx");
    one_error(b"++x;", b"++", "prefix");
    one_error(b"if {}", b"{", "condition");
    one_error(b"while {}", b"{", "condition");
    one_error(b"for i: {}", b"{", "range");
    one_error(b"for i in 0..10 {}", b"in", "expected `:`");
    one_error(b"for (i := 0; i < 10; i++) {}", b"(", "three-part");
    one_error(b"if true {} else {} else {}", b"else", "matching `if`");
    one_error(b"using;", b";", "after `using`");
    one_error(b"defer;", b";", "after `defer`");
    let good = parse(
        FILE,
        b"for (things) in(it); if true if false {} else {} else {}",
    );
    assert_eq!(good.diagnostics().count(), 0);
}

#[test]
fn missing_defaults_name_their_owner_without_consuming_the_next_parameter() {
    for (params, count, exposed, message) in [
        (
            "a: int = , b: int = 2",
            2,
            ",",
            "expected a default value after `=`",
        ),
        ("a: int = ", 1, ")", "expected a default value after `=`"),
        (
            "a := , b: int = 2",
            2,
            ",",
            "expected a default value after `:=`",
        ),
        (
            "a : = , b: int = 2",
            2,
            ",",
            "expected a default value after `=`",
        ),
        (
            "a: int = 1 + , b: int = 2",
            2,
            "+",
            "missing operand after `+`",
        ),
    ] {
        let source = format!("f :: ({params}) {{}} good :: 2;");
        for parsed in [
            parse(FILE, source.as_bytes()),
            parse_outline(FILE, source.as_bytes()),
        ] {
            let diagnostics: Vec<_> = parsed.diagnostics().collect();
            let [error] = diagnostics.as_slice() else {
                panic!("{source}: {diagnostics:?}");
            };
            assert_eq!(error.code, "EXPRESSION", "{source}");
            assert_eq!(error.message, message, "{source}");
            assert_eq!(
                parsed.lexed.span_text(error.location.unwrap().1),
                Some(exposed.as_bytes()),
                "{source}",
            );
            let tree = &parsed.tree;
            let mut items = tree.file_items().unwrap();
            let V::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
                panic!("expected a declaration: {source}");
            };
            let value = tree.list(declaration.values).next().unwrap();
            let V::Procedure { signature, .. } = tree.node(value) else {
                panic!("expected a procedure: {source}");
            };
            assert_eq!(tree.list(signature.params).len(), count, "{source}");
            let sibling = items.next().unwrap();
            assert_eq!(
                parsed.lexed.span_text(tree.span(sibling)),
                Some(b"good :: 2;".as_slice()),
                "{source}",
            );
            assert!(items.next().is_none(), "{source}");
        }
    }
    let good = parse(FILE, b"f :: (a: int = 1, b := 2) {}");
    assert_eq!(good.diagnostics().count(), 0);
    one_error(
        b"capture(#code x: int = );",
        b")",
        "expected an initializer after `=`",
    );
}

#[test]
fn unmatched_closers_report_at_item_boundaries_without_creating_items() {
    for closer in [")", "]"] {
        let message = format!("unexpected closing delimiter `{closer}`");
        let file_source = format!("{closer} good :: 2;");
        one_error(file_source.as_bytes(), closer.as_bytes(), &message);
        let file = parse(FILE, file_source.as_bytes());
        assert_eq!(file.tree.file_items().unwrap().len(), 1);

        let body_source = format!("main :: () {{ {closer} good := 2; }}");
        let full = parse(FILE, body_source.as_bytes());
        let full_body = full
            .tree
            .nodes()
            .find_map(|(id, node)| matches!(node, V::Block { .. }).then_some(id))
            .unwrap();
        let outline = parse_outline(FILE, body_source.as_bytes());
        assert_eq!(outline.diagnostics().count(), 0);
        let range = outline
            .tree
            .nodes()
            .find_map(|(_, node)| match node {
                V::DeferredBody { range } => Some(range),
                _ => None,
            })
            .unwrap();
        let replay = parse_body_range(&outline.lexed, range).unwrap();

        for (tree, body) in [(&full.tree, full_body), (&replay, replay.root())] {
            let [error] = tree.diagnostics() else {
                panic!("{body_source}: {:?}", tree.diagnostics());
            };
            assert_eq!(error.code, "UNEXPECTED_CLOSE");
            assert_eq!(error.message, message);
            let (file, range) = error.location.unwrap();
            assert_eq!(file, FILE);
            assert_eq!(full.lexed.span_text(range), Some(closer.as_bytes()));
            let V::Block { items } = tree.node(body) else {
                panic!("expected a block: {body_source}");
            };
            assert_eq!(tree.list(items).len(), 1);
            let item = tree.list(items).next().unwrap();
            assert_eq!(
                full.lexed.span_text(tree.span(item)),
                Some(b"good := 2;".as_slice()),
            );
        }
    }
}

#[test]
fn a_quoted_case_leaves_its_call_or_array_closer_to_the_enclosing_list() {
    for source in [
        b"capture(#code case 1; consume(2);); good :: 2;".as_slice(),
        b"x := .[#code case 1; consume(2);]; good :: 2;",
    ] {
        let parsed = parse(FILE, source);
        let diagnostics: Vec<_> = parsed.diagnostics().collect();
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
        assert_eq!(parsed.tree.file_items().unwrap().len(), 2);
    }
}

#[test]
fn a_stray_closer_keeps_the_rest_of_the_expression() {
    let source = b"a := (1]) + 2; b := 3;";
    for parsed in [parse(FILE, source), parse_outline(FILE, source)] {
        let errors: Vec<_> = parsed.diagnostics().collect();
        let [error] = errors.as_slice() else {
            panic!("{errors:?}");
        };
        assert_eq!(error.message, "unexpected closing delimiter `]`");
        assert_eq!(
            parsed.lexed.span_text(error.location.unwrap().1),
            Some(b"]".as_slice()),
        );
        let [note] = error.notes.as_slice() else {
            panic!("{error:?}");
        };
        assert_eq!(
            parsed.lexed.span_text(note.location.unwrap().1),
            Some(b"(".as_slice()),
        );
        let tree = &parsed.tree;
        let mut items = tree.file_items().unwrap();
        assert_eq!(items.len(), 2);
        let V::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
            panic!("expected a declaration");
        };
        let value = tree.list(declaration.values).next().unwrap();
        assert!(matches!(tree.node(value), V::Binary { .. }));
    }
}

#[test]
fn a_missing_index_close_preserves_the_outer_group_close() {
    let source = b"a := (array[0); b := 2;";
    for parsed in [parse(FILE, source), parse_outline(FILE, source)] {
        let errors: Vec<_> = parsed.diagnostics().collect();
        let [error] = errors.as_slice() else {
            panic!("{errors:?}");
        };
        assert_eq!(error.message, "expected `]` after index");
        assert_eq!(
            parsed.lexed.span_text(error.location.unwrap().1),
            Some(b")".as_slice()),
        );
        let [note] = error.notes.as_slice() else {
            panic!("{error:?}");
        };
        assert_eq!(
            parsed.lexed.span_text(note.location.unwrap().1),
            Some(b"[".as_slice()),
        );
        assert_eq!(parsed.tree.file_items().unwrap().len(), 2);
    }
}

#[test]
fn a_colon_return_separator_does_not_consume_the_next_declaration() {
    let source = b"f :: (x: int): int { return x; } good :: 2;";
    one_error(
        source,
        b":",
        "expected `->` instead of `:` before the return type",
    );
    for parsed in [parse(FILE, source), parse_outline(FILE, source)] {
        assert_eq!(parsed.diagnostics().count(), 1);
        let tree = &parsed.tree;
        let mut items = tree.file_items().unwrap();
        assert_eq!(items.len(), 2);
        let V::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
            panic!("expected a declaration");
        };
        let value = tree.list(declaration.values).next().unwrap();
        assert!(matches!(tree.node(value), V::Error));
        let next = items.next().unwrap();
        assert_eq!(
            parsed.lexed.span_text(tree.span(next)),
            Some(b"good :: 2;".as_slice()),
        );
    }
}

#[test]
fn same_line_run_and_typed_constants_keep_their_owners() {
    let source = b"a :: (#code x := 1;) #run {} F :: #type () -> int; x: F : null;";
    for parsed in [parse(FILE, source), parse_outline(FILE, source)] {
        assert_eq!(parsed.diagnostics().count(), 0);
        let tree = &parsed.tree;
        let mut items = tree.file_items().unwrap();
        assert_eq!(items.len(), 4);
        assert!(matches!(
            tree.node(items.nth(1).unwrap()),
            V::Directive { .. }
        ));
    }
}
