//! Public witnesses for token custody, typed syntax and deferred body replay.

use jai_base::{FileId, Inlining};
use jai_parse::{
    ArrayForm, CastMode, NodeView, ProcForm, TokenFlags, TokenKind as K, lex, parse,
    parse_body_range, parse_outline,
};

#[test]
fn inline_requests_bind_to_calls_not_operands() {
    use Inlining::{Always, Automatic, Never};

    let source = r#"probe :: inline(x: int) -> int {
        if inline enabled = !enabled;
        a := inline(get(3));
        b := inline(x)(5);
        c := inline (x)(5);
        d := no_inline (get(3));
        e := inline (x);
        f := no_inline (x = get(4), y = 2);
        g := inline factory()(x);
        return inline api.get(x).value * no_inline table[index()](x) + 1;
    }"#;
    let outline = parse_outline(FileId(1), source.as_bytes());
    assert_eq!(outline.diagnostics().count(), 0);
    let (header, range) = outline
        .tree
        .nodes()
        .find_map(|(id, node)| {
            let NodeView::Procedure {
                inlining: Always,
                signature,
                ..
            } = node
            else {
                return None;
            };
            let NodeView::DeferredBody { range } = outline.tree.node(signature.body?) else {
                return None;
            };
            Some((id, range))
        })
        .unwrap();
    let span = outline.tree.span(header);
    assert_eq!(
        &source[span.start as usize..span.end as usize],
        source.strip_prefix("probe :: ").unwrap()
    );
    let replay = parse_body_range(&outline.lexed, range).unwrap();
    let full = parse_clean(source.as_bytes());
    for tree in [&full.tree, &replay] {
        assert!(tree.diagnostics().is_empty());
        let text = |id| {
            let span = tree.span(id);
            &source[span.start as usize..span.end as usize]
        };
        let calls: Vec<_> = tree
            .nodes()
            .filter_map(|(id, node)| match node {
                NodeView::Call {
                    inlining, callee, ..
                } => Some((text(id), text(callee), inlining)),
                _ => None,
            })
            .collect();
        assert_eq!(calls, [
            ("get(3)", "get", Automatic),
            ("inline(get(3))", "inline", Automatic),
            ("inline(x)", "inline", Automatic),
            ("inline(x)(5)", "inline(x)", Automatic),
            ("inline (x)(5)", "(x)", Always),
            ("get(3)", "get", Never),
            ("inline (x)", "inline", Automatic),
            ("get(4)", "get", Automatic),
            ("no_inline (x = get(4), y = 2)", "no_inline", Automatic),
            ("factory()", "factory", Automatic),
            ("inline factory()(x)", "factory()", Always),
            ("inline api.get(x)", "api.get", Always),
            ("index()", "index", Automatic),
            ("no_inline table[index()](x)", "table[index()]", Never),
        ]);
        assert!(
            tree.nodes()
                .any(|(id, node)| matches!(node, NodeView::Group { .. })
                    && text(id) == "no_inline (get(3))")
        );
        assert!(
            tree.nodes()
                .any(|(id, node)| matches!(node, NodeView::Member { .. })
                    && text(id) == "inline api.get(x).value")
        );
        assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Conditional { branches, .. } if text(branches.condition) == "inline")));
    }
}

#[test]
fn inlining_requires_one_modifier_and_a_target_on_the_postfix_chain() {
    for (input, message) in [
        (
            "inline x",
            "expected a call or procedure after the inlining modifier",
        ),
        (
            "inline table[index()]",
            "expected a call or procedure after the inlining modifier",
        ),
        ("no_inline inline f()", "duplicate inlining modifier"),
    ] {
        let parsed = jai_parse::parse_expression_owned(FileId(1), input.as_bytes().into());
        let [issue] = parsed.tree.diagnostics() else {
            panic!("{input}")
        };
        assert_eq!(issue.message, message);
        let range = issue.location.unwrap().1;
        assert_eq!(
            &input[range.start as usize..range.end as usize],
            input.split_whitespace().next().unwrap()
        );
    }
}

#[test]
fn code_requires_a_payload_or_the_null_modifier() {
    for (input, message) in [
        ("c :: #code;", "expected a quotation after `#code`"),
        ("c :: #code,value;", "expected `null` after `#code,`"),
    ] {
        let parsed = parse(FileId(1), input.as_bytes());
        assert_eq!(
            parsed.diagnostics().next().unwrap().message,
            message,
            "{input}"
        );
    }
}

#[test]
fn bare_brace_entries_keep_their_syntax_and_the_statement_view() {
    let parsed = parse(
        FileId(1),
        b"f :: () { { g(); } g({ .CODEPOINT, x, }, { 1, y = 2, }, {}, { g(); }); }",
    );
    assert_eq!(parsed.diagnostics().count(), 0);
    let tree = &parsed.tree;
    let braces: Vec<_> = tree
        .nodes()
        .filter_map(|(_, node)| match node {
            NodeView::BareBrace {
                body,
                entries,
                literal,
            } => {
                assert!(matches!(tree.node(body), NodeView::Block { .. }));
                Some((literal, tree.list(entries).collect::<Vec<_>>()))
            },
            _ => None,
        })
        .collect();
    assert_eq!(
        braces
            .iter()
            .map(|(literal, fields)| (*literal, fields.len()))
            .collect::<Vec<_>>(),
        [(true, 2), (true, 2), (true, 0), (false, 0)]
    );
    assert!(matches!(tree.node(braces[0].1[0]), NodeView::Member {
        base: None,
        ..
    }));
    assert!(matches!(tree.node(braces[1].1[1]), NodeView::Binary {
        op: K::Eq,
        ..
    }));
}

#[test]
fn bracket_links_exclude_comments_and_here_strings() {
    let source =
        b"f :: () { /* stray { /* ) */ } */ x := #string,cr END\r\n}]))\r\n END;\n g(a.[1, 2]); }";
    let lexed = lex(FileId(1), source);
    assert!(lexed.diagnostics().is_empty(), "{:?}", lexed.diagnostics());
    let tokens = lexed.tokens();
    let open = tokens
        .ids()
        .find(|&id| tokens.kind(id) == K::LBrace)
        .unwrap();
    let close = tokens.closing(open).unwrap();
    assert_eq!(tokens.kind(close), K::RBrace);
    assert_eq!(tokens.span(close).end as usize, source.len());
    let here = tokens
        .ids()
        .find(|&id| tokens.kind(id) == K::HereString)
        .unwrap();
    assert!(tokens.flags(here).contains(TokenFlags::HEREDOC_CR));
    assert!(tokens.closing(here).is_none());
    let array = tokens
        .ids()
        .find(|&id| tokens.kind(id) == K::DotBracket)
        .unwrap();
    assert_eq!(tokens.kind(tokens.closing(array).unwrap()), K::RBracket);
}

#[test]
fn outline_defers_bodies_and_replays_just_the_selected_range() {
    let source = b"#import \"Basic\"; f :: (a: int) -> int { return a + 1; } g :: () { return 7; }";
    let outline = parse_outline(FileId(2), source);
    assert_eq!(outline.diagnostics().count(), 0);
    let ranges: Vec<_> = outline
        .tree
        .nodes()
        .filter_map(|(_, node)| match node {
            NodeView::DeferredBody { range } => Some(range),
            _ => None,
        })
        .collect();
    assert_eq!(ranges.len(), 2);
    assert!(
        !outline
            .tree
            .nodes()
            .any(|(_, node)| matches!(node, NodeView::Binary { op: K::Plus, .. }))
    );
    let body = parse_body_range(&outline.lexed, ranges[0]).unwrap();
    assert!(body.diagnostics().is_empty());
    assert!(
        body.nodes()
            .any(|(_, node)| matches!(node, NodeView::Binary { op: K::Plus, .. }))
    );
    let full = parse(FileId(2), source);
    assert_eq!(full.diagnostics().count(), 0);
    assert!(full.tree.node_count() > outline.tree.node_count());
    assert!(
        !full
            .tree
            .nodes()
            .any(|(_, node)| matches!(node, NodeView::DeferredBody { .. }))
    );
}

#[test]
fn typed_jai_forms_are_distinct() {
    let parsed = parse(
        FileId(3),
        br#"
        #module_parameters(N := 4);
        #add_context field: int;
        Provider :: #system_library "libc";
        Logger :: #type (message: string, data: *void);
        Kind :: enum u8 #specified { FIRST :: 1; }
        Payload :: union tag: Kind { .FIRST,, field: u8 @Data; }
        copy :: (x: $T, $$k: int) #expand { `defer cleanup(); return x, k; }
        #if true { #load "chosen.jai"; } else { #load "inactive.jai"; }
        #runtime_support helper :: (p: [*]$T) -> [*]T { return p; }
        #program_export "entry"
        main :: () {
            using,only(a, b) module;
            v := #ifx true then x.(u8, no_check) else xx,force y;
            for <* it, idx: values { f(value = idx, ..args,, temp); }
        }
    "#,
    );
    let diagnostics: Vec<_> = parsed.diagnostics().collect();
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let has = |check: fn(NodeView) -> bool| parsed.tree.nodes().any(|(_, node)| check(node));
    assert!(has(|node| matches!(node, NodeView::TaggedField { .. })));
    assert!(has(|node| matches!(node, NodeView::ArrayType {
        form: ArrayForm::ManyPointer,
        element: Some(_),
        extent: None,
    })));
    assert!(has(|node| matches!(node, NodeView::Procedure {
        form: ProcForm::Signature, signature, .. } if !signature.explicit_results && !signature.params.is_empty())));
    let has_modifier = |kind| {
        parsed.tree.nodes().any(|(_, node)| {
            let NodeView::Declaration { declaration, .. } = node else {
                return false;
            };
            parsed.tree.list(declaration.modifiers).any(|modifier| {
                matches!(parsed.tree.node(modifier), NodeView::Directive { token, .. }
                if parsed.lexed.tokens().kind(token) == kind)
            })
        })
    };
    assert!(has_modifier(K::DirProgramExport));
    assert!(has_modifier(K::DirRuntimeSupport));
    assert!(has(|node| matches!(node, NodeView::Cast {
        mode: CastMode::Unchecked,
        ..
    })));
    assert!(has(|node| matches!(node, NodeView::Conditional {
        keyword: K::DirIfx,
        ..
    })));
    assert!(has(|node| matches!(node, NodeView::ContextArgument { .. })));
    assert!(has(
        |node| matches!(node, NodeView::ForLoop { parts } if parts.pointer && parts.reverse)
    ));
    assert!(has(|node| matches!(node, NodeView::Control {
        keyword: K::BacktickDefer,
        ..
    })));
}

#[test]
fn two_thousand_deep_operator_chains_are_iterative() {
    let chain = std::iter::repeat_n("v", 2001)
        .collect::<Vec<_>>()
        .join(" + ");
    let prefixes = "!".repeat(2000);
    let assignments = std::iter::repeat_n("v", 2001)
        .collect::<Vec<_>>()
        .join(" = ");
    let source = format!("f :: () {{ x := {chain}; y := {prefixes}v; z := {assignments}; }}");
    let parsed = parse(FileId(4), source.as_bytes());
    assert_eq!(parsed.diagnostics().count(), 0);
    let count =
        |check: fn(NodeView) -> bool| parsed.tree.nodes().filter(|(_, node)| check(*node)).count();
    assert_eq!(
        count(|node| matches!(node, NodeView::Binary { op: K::Plus, .. })),
        2000
    );
    assert_eq!(
        count(|node| matches!(node, NodeView::Unary { op: K::Bang, .. })),
        2000
    );
    assert_eq!(
        count(|node| matches!(node, NodeView::Binary { op: K::Eq, .. })),
        2000
    );
}

#[test]
fn for_conditions_and_context_block_preserve_their_roles() {
    let source = b"f :: () {\n for *=POINTER, <=REVERSE `it, index: bucket.items {}\n push_context { context.allocator = temp; }\n}";
    let parsed = parse(FileId(5), source);
    assert!(parsed.diagnostics().next().is_none());
    let tree = &parsed.tree;
    let parts = tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::ForLoop { parts } => Some(parts),
            _ => None,
        })
        .unwrap();
    assert!(!parts.pointer && !parts.reverse);
    assert!(parts.pointer_when.is_some() && parts.reverse_when.is_some());
    assert!(matches!(
        tree.node(tree.list(parts.bindings).next().unwrap()),
        NodeView::Name { backticks: 1, .. }
    ));
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Control { keyword: K::PushContext, arguments, body: Some(_) } if arguments.is_empty())));
}

#[test]
fn parameter_prefixes_and_constraints_keep_the_binder_and_type() {
    let source = b"f :: (#discard tag: string, #discard loc := #caller_location, sorted: [] *$T/Base, using m: *$U/interface Shape, remove: u32) {}";
    let parsed = parse(FileId(6), source);
    assert!(parsed.diagnostics().next().is_none());
    let tree = &parsed.tree;
    let is_restriction = |id, requires_interface| {
        matches!(tree.node(id), NodeView::PolyRestriction { interface, binder, .. }
        if interface == requires_interface && matches!(tree.node(binder), NodeView::Unary { op: K::Dollar, .. }))
    };
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::ArrayType { form: ArrayForm::Slice, element: Some(pointer), .. }
        if matches!(tree.node(pointer), NodeView::Unary { op: K::Star, value } if is_restriction(value, false)))));
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Unary { op: K::Star, value } if is_restriction(value, true))));
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Name { token, .. } if parsed.lexed.tokens().kind(token) == K::Remove)));
    let discarded = tree.nodes().filter(|&(_, node)| match node {
        NodeView::Declaration { declaration, .. } => tree.list(declaration.modifiers).any(|id| {
            matches!(tree.node(id), NodeView::Directive { token, .. } if parsed.lexed.tokens().kind(token) == K::DirDiscard)
        }),
        _ => false,
    }).count();
    assert_eq!(discarded, 2);
}

#[test]
fn inserts_assertions_alignment_and_adjacent_strings_keep_their_operands() {
    let source = br#"
        #assert(false, "message");
        S :: struct { field: int #align 8 = 3; }
        f :: () {
            #insert (remove = { visit(); }) body;
            emit("one" "two");
        }
    "#;
    let parsed = parse(FileId(7), source);
    assert!(parsed.diagnostics().next().is_none());
    let tree = &parsed.tree;
    let directive = |kind| {
        tree.nodes()
            .find_map(|(_, node)| match node {
                NodeView::Directive { token, values }
                    if parsed.lexed.tokens().kind(token) == kind =>
                {
                    Some(values)
                },
                _ => None,
            })
            .unwrap()
    };
    assert_eq!(tree.list(directive(K::DirAssert)).len(), 2);
    let insert: Vec<_> = tree
        .list(directive(K::DirInsert))
        .map(|id| tree.node(id))
        .collect();
    assert!(
        matches!(&insert[..], [NodeView::InsertControl { token, .. }, NodeView::Name { .. }] if parsed.lexed.tokens().kind(*token) == K::Remove)
    );
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::StringSequence { segments } if tree.list(segments).len() == 2)));
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Declaration { declaration, .. }
        if tree.list(declaration.values).len() == 1 && tree.list(declaration.modifiers).any(|id| {
            matches!(tree.node(id), NodeView::Directive { token, .. } if parsed.lexed.tokens().kind(token) == K::DirAlign)
        }))));
}

#[test]
fn foreign_symbols_and_library_options_belong_to_their_directives() {
    let source = br#"
        x11 :: #library,system "libX11";
        local :: #foreign_library,no_dll "mylib";
        sys :: #system_library,no_dll "libc";
        call :: () -> s32 #foreign x11 "lookup";
        get :: () -> s32 #intrinsic "inline_get";
    "#;
    let parsed = parse(FileId(8), source);
    assert!(parsed.diagnostics().next().is_none());
    let tree = &parsed.tree;
    assert_eq!(tree.file_items().unwrap().len(), 5);
    let operands = |kind| {
        tree.nodes()
            .find_map(|(_, node)| match node {
                NodeView::Directive { token, values }
                    if parsed.lexed.tokens().kind(token) == kind =>
                {
                    Some(values)
                },
                _ => None,
            })
            .unwrap()
    };
    let text = |id| match tree.node(id) {
        NodeView::Name { token, .. } | NodeView::Literal { token } => parsed.lexed.text(token),
        view => panic!("expected a name or literal, got {view:?}"),
    };
    for (kind, first, second) in [
        (K::DirLibrary, &b"system"[..], &b"\"libX11\""[..]),
        (K::DirForeignLibrary, &b"no_dll"[..], &b"\"mylib\""[..]),
        (K::DirForeignSystemLibrary, &b"no_dll"[..], &b"\"libc\""[..]),
        (K::DirForeign, &b"x11"[..], &b"\"lookup\""[..]),
    ] {
        assert_eq!(tree.list(operands(kind)).map(text).collect::<Vec<_>>(), [
            first, second
        ]);
    }
    assert_eq!(tree.list(operands(K::DirIntrinsic)).len(), 1);
}

#[test]
fn declaration_prefixes_and_contextual_control_keep_structural_roles() {
    let source = b"#entry_point #program_export \"entry\" f :: () {\n for :custom_iter values { `break; ``continue; `remove; }\n if value == {}\n if other == { #insert statements; }\n }\n S :: struct { using : Parent; }";
    let parsed = parse(FileId(9), source);
    assert!(parsed.diagnostics().next().is_none());
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    assert_eq!(items.len(), 2);
    let NodeView::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
        panic!("expected decorated procedure declaration")
    };
    let decorators: Vec<_> = tree
        .list(declaration.modifiers)
        .map(|id| {
            let NodeView::Directive { token, .. } = tree.node(id) else {
                panic!("modifier")
            };
            parsed.lexed.tokens().kind(token)
        })
        .collect();
    assert_eq!(decorators, [K::DirEntryPoint, K::DirProgramExport]);
    let controls: Vec<_> = tree
        .nodes()
        .filter_map(|(_, node)| match node {
            NodeView::Control { keyword, .. } => Some(keyword),
            _ => None,
        })
        .collect();
    assert_eq!(controls, [
        K::BacktickBreak,
        K::BacktickContinue,
        K::BacktickRemove
    ]);
    let selector = tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::ForLoop { parts } => parts.selector,
            _ => None,
        })
        .unwrap();
    let NodeView::Name { token, .. } = tree.node(selector) else {
        panic!("selector")
    };
    assert_eq!(parsed.lexed.text(token), b"custom_iter");
    assert_eq!(tree.nodes().filter(|&(_, view)| matches!(view, NodeView::Conditional { branches, .. } if branches.is_switch)).count(), 2);
    let field = tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::Using { target, .. } => Some(target),
            _ => None,
        })
        .unwrap();
    assert!(
        matches!(tree.node(field), NodeView::Declaration { declaration, .. } if declaration.targets.is_empty() && declaration.ty.is_some())
    );
}

#[test]
fn owned_outline_and_replays_share_file_tokens_not_node_anchors() {
    use std::sync::Arc;

    use jai_base::TextRange;
    use jai_parse::{parse_body_range_from, parse_expression_range, parse_outline_owned};
    let source: Arc<[u8]> =
        Arc::from(&b"outer :: () {\n inner :: () { return 7; }\n outer_value();\n}"[..]);
    let owned = parse_outline_owned(FileId(10), Arc::clone(&source));
    assert!(Arc::ptr_eq(&owned.source, &source));
    assert!(owned.lex_diagnostics().is_empty());
    let deferred = |tree: &jai_parse::SyntaxTree| {
        tree.nodes()
            .find_map(|(_, node)| match node {
                NodeView::DeferredBody { range } => Some(range),
                _ => None,
            })
            .unwrap()
    };
    let range = deferred(&owned.tree);
    assert_eq!(
        owned
            .tokens
            .token_at_byte(owned.tokens.span(range.open()).start),
        Some(range.open())
    );
    assert!(owned.tokens.token_at_byte(5).is_none()); // whitespace after `outer`
    let replay =
        |range| parse_body_range_from(owned.file, &owned.source, &owned.tokens, range).unwrap();
    let nested = {
        let outer = replay(range);
        assert!(outer.diagnostics().is_empty());
        assert!(
            !outer
                .nodes()
                .any(|(_, node)| matches!(node, NodeView::Control {
                    keyword: K::Return,
                    ..
                }))
        );
        deferred(&outer)
    };
    assert!(
        replay(nested)
            .nodes()
            .any(|(_, node)| matches!(node, NodeView::Control {
                keyword: K::Return,
                ..
            }))
    );
    let expression_span = TextRange::new(9, source.len());
    let expression =
        parse_expression_range(owned.file, &owned.source, &owned.tokens, expression_span).unwrap();
    assert!(expression.diagnostics().is_empty());
    assert_eq!(deferred(&expression), range);
}

#[test]
fn eof_and_delimiter_links_keep_zero_based_token_ids() {
    use jai_base::TextRange;
    use jai_parse::{TokenId, parse_expression_owned};

    let first = TokenId::from_u32(0);
    let empty = parse_expression_owned(FileId(1), b"".as_slice().into());
    assert_eq!(empty.tokens.kind(first), K::Eof);
    assert_eq!(
        empty.tree.diagnostics()[0].location,
        Some((FileId(1), TextRange::new(0, 0)))
    );
    assert_eq!(empty.tokens.closing(first), None);

    let lexed = lex(FileId(1), b"()(");
    let tokens = lexed.tokens();
    assert_eq!(tokens.closing(first), Some(TokenId::from_u32(1)));
    assert_eq!(tokens.closing(TokenId::from_u32(2)), None);
    assert_eq!(tokens.closing(TokenId::from_u32(4)), None);
}

#[test]
fn delimiter_links_cross_full_and_empty_blocks() {
    use jai_parse::TokenId;

    // Slots 0..32 are all openers, 32..64 are all closers. Then leave
    // an opener unmatched and nest two different pairs in the same block.
    let source = format!("{}{}( .[ {{ }} ]", "(".repeat(32), ")".repeat(32));
    let lexed = lex(FileId(1), source.as_bytes());
    let tokens = lexed.tokens();
    let id = TokenId::from_u32;
    for slot in 0..32 {
        assert_eq!(tokens.closing(id(slot)), Some(id(63 - slot)));
        assert_eq!(tokens.closing(id(32 + slot)), None);
    }
    assert_eq!(tokens.closing(id(64)), None);
    assert_eq!(tokens.closing(id(65)), Some(id(68)));
    assert_eq!(tokens.closing(id(66)), Some(id(67)));
    assert_eq!(tokens.closing(id(67)), None);
    assert_eq!(tokens.closing(id(95)), None);
    assert_eq!(tokens.closing(id(96)), None);
}

#[test]
fn replay_rejects_split_significant_tokens() {
    use jai_base::TextRange;
    use jai_parse::{parse_expression_range, parse_item_range_from};

    let file = FileId(1);
    let source = b"x next";
    let lexed = lex(file, source);
    let tokens = lexed.tokens();
    let replay =
        |start, end| parse_expression_range(file, source, tokens, TextRange::new(start, end));
    assert!(replay(0, 2).unwrap().diagnostics().is_empty());
    let full = replay(0, 6).unwrap();
    assert_eq!(
        full.diagnostics()[0].location,
        Some((file, TextRange::new(2, 6)))
    );
    assert_eq!(tokens.ids_in(TextRange::new(0, 4)).len(), 1);
    assert!(replay(0, 4).is_none());

    let source = b"next x;";
    let lexed = lex(file, source);
    let item =
        |start| parse_item_range_from(file, source, lexed.tokens(), TextRange::new(start, 7));
    assert!(item(4).unwrap().diagnostics().is_empty());
    assert!(item(1).is_none());
}

#[test]
fn replay_eof_stays_in_the_selected_window() {
    use jai_base::TextRange;
    use jai_parse::{parse_expression_range, parse_item_range_from};

    let file = FileId(1);
    let source = b"x.  next";
    let lexed = lex(file, source);
    for end in [2, 3] {
        let range = TextRange::new(0, end);
        let tree = parse_expression_range(file, source, lexed.tokens(), range).unwrap();
        let [issue] = tree.diagnostics() else {
            panic!("expected one member error")
        };
        assert_eq!(issue.code, "MEMBER");
        assert_eq!(issue.location, Some((file, TextRange::new(end, end))));
    }

    let source = b"case 1:  next;";
    let lexed = lex(file, source);
    let tree = parse_item_range_from(file, source, lexed.tokens(), TextRange::new(0, 7)).unwrap();
    let (missing, _) = tree
        .nodes()
        .find(|(_, node)| matches!(node, NodeView::Missing))
        .unwrap();
    assert_eq!(tree.span(missing), TextRange::new(7, 7));
}

#[test]
fn demanded_literal_values_keep_exact_source_semantics() {
    use jai_parse::literal::{
        IntegerLiteralError, decode_here_string_literal, decode_integer_literal,
        decode_string_literal, normalize_number_literal,
    };
    assert_eq!(
        decode_string_literal(br#""\d065\u03bb\%""#).unwrap(),
        "Aλ\\%".as_bytes()
    );
    assert_eq!(
        decode_here_string_literal(b"#string,cr DONE\nbody\r\nmore\n DONE").as_deref(),
        Some(&b"body\r\nmore\r\n"[..])
    );
    assert_eq!(decode_integer_literal(b"0_Xff_ff", K::HexInt), Ok(65535));
    assert_eq!(
        decode_integer_literal(b"0b102", K::BinInt),
        Err(IntegerLiteralError::Invalid)
    );
    assert_eq!(
        decode_integer_literal(b"18446744073709551616", K::DecInt),
        Err(IntegerLiteralError::OutOfRange)
    );
    assert_eq!(normalize_number_literal(b"1_023"), b"1023");
    let tokens = lex(FileId(11), b"`camel\\ Case @\"Note\\n\" \"plain\"");
    assert_eq!(
        tokens
            .identifier_text(jai_parse::TokenId::from_u32(0))
            .as_deref(),
        Some("camelCase")
    );
    assert_eq!(
        tokens
            .note_text(jai_parse::TokenId::from_u32(1))
            .unwrap()
            .as_ref(),
        b"Note\n"
    );
    assert!(matches!(
        tokens.literal(jai_parse::TokenId::from_u32(2)).unwrap(),
        jai_parse::Literal::Bytes(std::borrow::Cow::Borrowed(b"plain"))
    ));
}

fn parse_clean(source: &[u8]) -> jai_parse::Parsed<'_> {
    let parsed = parse(FileId(12), source);
    let diagnostics: Vec<_> = parsed.diagnostics().collect();
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    parsed
}

#[test]
fn mixed_targets_keep_explicit_mode_and_default_operation() {
    use jai_parse::{DeclForm, TargetMode};

    let parsed = parse_clean(b"success:, ok = foo(); a:, b.c = foo(); a, b= := foo(); resolved_symbol=, dep_module := foo(); bottom_amount: = 3; left, right = foo();");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    for (expected, index, mode) in [
        (DeclForm::Mixed, 0, TargetMode::Declare),
        (DeclForm::Mixed, 0, TargetMode::Declare),
        (DeclForm::Inferred, 1, TargetMode::Assign),
        (DeclForm::Inferred, 0, TargetMode::Assign),
    ] {
        let NodeView::Declaration { form, declaration } = tree.node(items.next().unwrap()) else {
            panic!("expected a mixed declaration")
        };
        assert_eq!(form, expected);
        assert_eq!(tree.list(declaration.values).len(), 1);
        let targets: Vec<_> = tree
            .list(declaration.targets)
            .map(|id| tree.node(id))
            .collect();
        assert_eq!(targets.len(), 2);
        assert!(
            matches!(targets[index], NodeView::Target { mode: actual, place, ty: None } if actual == mode && matches!(tree.node(place), NodeView::Name { .. }))
        );
        assert!(matches!(
            targets[1 - index],
            NodeView::Name { .. } | NodeView::Member { .. }
        ));
    }
    assert!(
        matches!(tree.node(items.next().unwrap()), NodeView::Declaration { form: DeclForm::Inferred, declaration } if declaration.ty.is_none() && tree.list(declaration.values).len() == 1)
    );
    assert!(
        matches!(tree.node(items.next().unwrap()), NodeView::Assignment { op: K::Eq, targets, .. } if tree.list(targets).len() == 2)
    );
    assert!(items.next().is_none());
}

#[test]
fn defer_pop_context_statements_allow_absent_context_and_body() {
    let parsed = parse_clean(
        b"push_context,defer_pop; push_context,defer_pop ctx; push_context ctx { use_context(); }",
    );
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    for (expected, has_body) in [
        (&[&b"defer_pop"[..]][..], false),
        (&[&b"defer_pop"[..], &b"ctx"[..]][..], false),
        (&[&b"ctx"[..]][..], true),
    ] {
        let NodeView::Control {
            keyword: K::PushContext,
            arguments,
            body,
        } = tree.node(items.next().unwrap())
        else {
            panic!("expected push_context")
        };
        let names: Vec<_> = tree
            .list(arguments)
            .map(|id| {
                let NodeView::Name { token, .. } = tree.node(id) else {
                    panic!("expected contextual name")
                };
                parsed.lexed.text(token)
            })
            .collect();
        assert_eq!(names, expected);
        assert_eq!(body.is_some(), has_body);
    }
    assert!(items.next().is_none());
}

#[test]
fn assembly_keeps_isa_names_and_skips_raw_operand_grammar() {
    let parsed =
        parse_clean(b"#asm AVX, AVX2\n{ movdqu.x t0:, [source]; am: vec === 0; }\nafter :: 1;");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Asm { parts } = tree.node(items.next().unwrap()) else {
        panic!("assembly")
    };
    let features: Vec<_> = tree
        .list(parts.features)
        .map(|id| {
            let NodeView::Name { token, .. } = tree.node(id) else {
                panic!("feature name")
            };
            parsed.lexed.text(token)
        })
        .collect();
    assert_eq!(features, [b"AVX".as_slice(), b"AVX2"]);
    let tokens = parsed.lexed.tokens();
    assert_eq!(tokens.kind(parts.head), K::DirAsm);
    assert_eq!(
        tokens.kind(tokens.closing(parts.body.unwrap()).unwrap()),
        K::RBrace
    );
    assert!(matches!(
        tree.node(items.next().unwrap()),
        NodeView::Declaration { .. }
    ));
    assert!(items.next().is_none());
}

#[test]
fn assembly_decodes_names_without_changing_authored_ranges() {
    let source = br"tmp\ _reg: g\ pr === a\ x; mo\ v?Width\    _Type result, [value\    _threshold + of\ fset];";
    let lexed = lex(FileId(1), source);
    assert!(lexed.diagnostics().is_empty());
    let body = jai_base::TextRange::new(0, source.len());
    let lines = lexed.tokens().assembly_lines(source, body).unwrap();
    let [declaration, instruction] = lines.as_slice() else {
        panic!("expected declaration and instruction: {lines:?}");
    };
    let [scratch] = declaration.operands.as_slice() else {
        panic!("expected one scratch operand");
    };
    assert_eq!(scratch.text, "tmp_reg");
    assert_eq!(scratch.declaration.as_deref(), Some("gpr"));
    assert_eq!(scratch.pin.as_deref(), Some("ax"));
    assert_eq!(
        lexed.span_text(scratch.range).unwrap(),
        br"tmp\ _reg: g\ pr === a\ x"
    );

    assert_eq!(instruction.mnemonic, "mov");
    let (at, width) = instruction.width_type.as_ref().unwrap();
    assert_eq!(width, "Width_Type");
    assert_eq!(lexed.span_text(*at).unwrap(), br"Width\    _Type");
    let operand = &instruction.operands[1];
    assert_eq!(operand.text, "[value_threshold + offset]");
    let names = operand
        .names
        .iter()
        .map(|at| &operand.text[at.clone()])
        .collect::<Vec<_>>();
    assert_eq!(names, ["value_threshold", "offset"]);
    assert_eq!(
        lexed.span_text(operand.range).unwrap(),
        br"[value\    _threshold + of\ fset]"
    );
}

#[test]
fn insert_replacements_keep_controls_blocks_and_bare_assert_messages() {
    let parsed = parse_clean(br#"#insert (break = break label, continue = { visit(); }, remove = #assert false "msg") body;"#);
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Directive { values, .. } = tree.node(items.next().unwrap()) else {
        panic!("insertion")
    };
    assert!(items.next().is_none());
    let mut values = tree.list(values);
    for kind in [K::Break, K::Continue, K::Remove] {
        let NodeView::InsertControl { token, value } = tree.node(values.next().unwrap()) else {
            panic!("replacement")
        };
        assert_eq!(parsed.lexed.tokens().kind(token), kind);
        match (kind, tree.node(value)) {
            (
                K::Break,
                NodeView::Control {
                    keyword: K::Break,
                    arguments,
                    body: None,
                },
            ) => {
                assert!(
                    matches!(tree.node(tree.list(arguments).next().unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == b"label")
                );
            },
            (K::Continue, NodeView::Block { items }) => assert_eq!(tree.list(items).len(), 1),
            (K::Remove, NodeView::Directive { token, values }) => {
                assert_eq!(parsed.lexed.tokens().kind(token), K::DirAssert);
                let operands: Vec<_> = tree.list(values).map(|id| tree.node(id)).collect();
                assert!(
                    matches!(operands.as_slice(), [NodeView::Literal { token: cond }, NodeView::Literal { token: msg }]
                    if parsed.lexed.tokens().kind(*cond) == K::False && parsed.lexed.text(*msg) == b"\"msg\"")
                );
            },
            other => panic!("wrong replacement: {other:?}"),
        }
    }
    assert!(
        matches!(tree.node(values.next().unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == b"body")
    );
    assert!(values.next().is_none());
}

#[test]
fn composite_operator_names_keep_their_full_spelling() {
    use jai_parse::OperatorName;

    let source = b"operator []= :: () {}; operator *[] :: () {}; Setter :: Storage.operator []=; Add :: Storage.operator +;";
    let parsed = parse_clean(source);
    let tree = &parsed.tree;
    let names: Vec<_> = tree
        .nodes()
        .filter_map(|(id, node)| match node {
            NodeView::OperatorName { operator } => {
                let span = tree.span(id);
                Some((operator, &source[span.start as usize..span.end as usize]))
            },
            _ => None,
        })
        .collect();
    assert_eq!(names, [
        (OperatorName::IndexAssign, &b"operator []="[..]),
        (OperatorName::PointerIndex, &b"operator *[]"[..]),
        (OperatorName::IndexAssign, &b"operator []="[..]),
        (OperatorName::Token(K::Plus), &b"operator +"[..]),
    ]);
    assert_eq!(
        tree.nodes()
            .filter(|&(_, node)| matches!(node, NodeView::OperatorMember { .. }))
            .count(),
        2
    );
    assert_eq!(tree.file_items().unwrap().len(), 4);
}

#[test]
fn contextual_cast_takes_only_the_bitwise_unit() {
    let source = b"a := xx,no_check read()[i] >> n & mask ^ bit | flag == z;
                   b := weight * xx (x | y) & bits + delta;
                   c := xx part / xx total;
                   d := cast(u64) high << 32;
                   e := (xx first) & second;";
    let parsed = parse_clean(source);
    let tree = &parsed.tree;
    let operands: Vec<_> = tree
        .nodes()
        .filter_map(|(_, node)| {
            let NodeView::Cast { value, .. } = node else {
                return None;
            };
            let span = tree.span(value);
            Some(&source[span.start as usize..span.end as usize])
        })
        .collect();
    assert_eq!(operands, [
        &b"read()[i] >> n & mask ^ bit | flag"[..],
        b"(x | y) & bits",
        b"part",
        b"total",
        b"high",
        b"first",
    ]);
}

#[test]
fn ifx_is_a_cast_operand_and_retains_switch_form() {
    let parsed = parse_clean(b"a := xx ifx cond then a else b; b := cast(T) ifx cond then a else b; y := ifx x == { case 1; return 2; case; return 3; };");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let value = |id| {
        let NodeView::Declaration { declaration, .. } = tree.node(id) else {
            panic!("declaration")
        };
        tree.list(declaration.values).next().unwrap()
    };
    for typed in [false, true] {
        let NodeView::Cast { ty, value, .. } = tree.node(value(items.next().unwrap())) else {
            panic!("cast")
        };
        assert_eq!(ty.is_some(), typed);
        assert!(
            matches!(tree.node(value), NodeView::Conditional { keyword: K::Ifx, branches } if !branches.is_switch && branches.no.is_some())
        );
    }
    let NodeView::Conditional {
        keyword: K::Ifx,
        branches,
    } = tree.node(value(items.next().unwrap()))
    else {
        panic!("expression switch")
    };
    assert!(branches.is_switch);
    assert!(
        matches!(tree.node(branches.yes.unwrap()), NodeView::Block { items } if tree.list(items).len() == 4)
    );
    assert!(items.next().is_none());
}

#[test]
fn ifx_only_owns_cases_at_statement_head() {
    let parsed = parse_clean(
        br"
        f :: () {
            if enabled ifx mode == {case .ON; act();} else fallback();
            ifx flag then yes() else no();
            use({ifx flag then a else b, c});
            use({ifx mode == {case .ON; act();} else b, c});
            ifx mode == {case .ON; act();}.field;
        }
        q :: #code ifx flag then one else two;
        s :: #code ifx mode == {case .ON; act();} else fallback();
    ",
    );
    let tree = &parsed.tree;
    let mut file = tree.file_items().unwrap();
    let initializer = |id| {
        let NodeView::Declaration { declaration, .. } = tree.node(id) else {
            panic!("declaration")
        };
        tree.list(declaration.values).next().unwrap()
    };
    let NodeView::Procedure { signature, .. } = tree.node(initializer(file.next().unwrap())) else {
        panic!("procedure")
    };
    let NodeView::Block { items } = tree.node(signature.body.unwrap()) else {
        panic!("procedure body")
    };
    let mut items = tree.list(items);
    let expr = |id| {
        let NodeView::ExprStatement { values } = tree.node(id) else {
            panic!("expression statement")
        };
        tree.list(values).next().unwrap()
    };
    let NodeView::Conditional {
        keyword: K::If,
        branches,
    } = tree.node(items.next().unwrap())
    else {
        panic!("outer if")
    };
    assert!(matches!(tree.node(branches.yes.unwrap()),
        NodeView::Conditional { keyword: K::Ifx, branches } if branches.is_switch && branches.no.is_none()));
    assert!(matches!(
        tree.node(expr(branches.no.unwrap())),
        NodeView::Call { .. }
    ));
    assert!(matches!(tree.node(expr(items.next().unwrap())),
        NodeView::Conditional { keyword: K::Ifx, branches } if !branches.is_switch && branches.no.is_some()));
    for is_switch in [false, true] {
        let NodeView::Call { arguments, .. } = tree.node(expr(items.next().unwrap())) else {
            panic!("call")
        };
        let NodeView::BareBrace {
            entries,
            literal: true,
            ..
        } = tree.node(tree.list(arguments).next().unwrap())
        else {
            panic!("bare brace literal")
        };
        assert_eq!(tree.list(entries).len(), 2);
        assert!(matches!(tree.node(tree.list(entries).next().unwrap()),
            NodeView::Conditional { keyword: K::Ifx, branches } if branches.is_switch == is_switch && branches.no.is_some()));
    }
    assert!(
        matches!(tree.node(expr(items.next().unwrap())), NodeView::Member { base: Some(base), .. }
        if matches!(tree.node(base), NodeView::Conditional { keyword: K::Ifx, branches } if branches.is_switch))
    );
    assert!(items.next().is_none());
    for is_switch in [false, true] {
        let NodeView::Directive { values, .. } = tree.node(initializer(file.next().unwrap()))
        else {
            panic!("quote")
        };
        assert!(matches!(tree.node(tree.list(values).next().unwrap()),
            NodeView::Conditional { keyword: K::Ifx, branches } if branches.is_switch == is_switch && branches.no.is_some()));
    }
}

#[test]
fn dynamic_member_owns_selector_without_stealing_postfix_chain() {
    let parsed = parse_clean(b"return (*t.#insert ident); return t.#insert (choose_name()).field;");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let returned = |id| {
        let NodeView::Control {
            keyword: K::Return,
            arguments,
            ..
        } = tree.node(id)
        else {
            panic!("return")
        };
        tree.node(tree.list(arguments).next().unwrap())
    };
    let NodeView::Group { inner } = returned(items.next().unwrap()) else {
        panic!("group")
    };
    let NodeView::Unary { op: K::Star, value } = tree.node(inner) else {
        panic!("pointer")
    };
    let NodeView::DynamicMember {
        base: Some(base),
        selector,
    } = tree.node(value)
    else {
        panic!("dynamic member")
    };
    for (id, name) in [(base, b"t".as_slice()), (selector, b"ident")] {
        assert!(
            matches!(tree.node(id), NodeView::Name { token, .. } if parsed.lexed.text(token) == name)
        );
    }
    let NodeView::Member {
        base: Some(base), ..
    } = returned(items.next().unwrap())
    else {
        panic!("postfix member")
    };
    assert!(
        matches!(tree.node(base), NodeView::DynamicMember { selector, .. } if matches!(tree.node(selector), NodeView::Call { .. }))
    );
    assert!(items.next().is_none());
}

#[test]
fn return_lists_belong_to_run_and_field_not_to_nested_formals() {
    use jai_parse::DeclForm;

    let source = b"#run, host -> int, int { return 1, 2; } S :: struct { proc : (string) -> string, string; } f :: (cb: (T) -> R, other: S) {}";
    let parsed = parse_clean(source);
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Directive { values, .. } = tree.node(items.next().unwrap()) else {
        panic!("#run")
    };
    let mut values = tree.list(values);
    assert!(
        matches!(tree.node(values.next().unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == b"host")
    );
    let NodeView::Procedure {
        form: ProcForm::DirectiveBody,
        signature,
        ..
    } = tree.node(values.next().unwrap())
    else {
        panic!("typed run payload")
    };
    assert!(signature.explicit_results);
    assert_eq!(tree.list(signature.results).len(), 2);
    assert!(matches!(
        tree.node(signature.body.unwrap()),
        NodeView::Block { .. }
    ));
    assert!(values.next().is_none());
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Declaration { form: DeclForm::Typed, declaration } if matches!(tree.node(declaration.ty.unwrap()), NodeView::Procedure { form: ProcForm::Signature, signature, .. } if tree.list(signature.results).len() == 2))));
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Procedure { form: ProcForm::Procedure, signature, .. } if tree.list(signature.params).len() == 2)));
    assert_eq!(items.len(), 2);

    let outline = parse_outline(FileId(12), source);
    assert!(outline.diagnostics().next().is_none());
    assert!(outline.tree.nodes().any(|(_, node)| matches!(node, NodeView::Procedure { signature, .. }
        if outline.tree.list(signature.results).len() == 2 && signature.body.is_some_and(|id| matches!(outline.tree.node(id), NodeView::DeferredBody { .. })))));
}

#[test]
fn while_labels_are_separate_from_conditions_and_control_operands() {
    let parsed = parse_clean(
        b"while main_loop := gb.cycles_left >= 0 { break main_loop; } while running tick();",
    );
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::WhileLoop { parts } = tree.node(items.next().unwrap()) else {
        panic!("labeled loop")
    };
    assert!(
        matches!(tree.node(parts.label.unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == b"main_loop")
    );
    assert!(matches!(tree.node(parts.condition), NodeView::Binary {
        op: K::GreaterEq,
        ..
    }));
    let NodeView::Block { items: body } = tree.node(parts.body) else {
        panic!("loop body")
    };
    assert!(
        matches!(tree.node(tree.list(body).next().unwrap()), NodeView::Control { keyword: K::Break, arguments, .. } if tree.list(arguments).len() == 1)
    );
    assert!(
        matches!(tree.node(items.next().unwrap()), NodeView::WhileLoop { parts } if parts.label.is_none())
    );
    assert!(items.next().is_none());
}

#[test]
fn aggregate_notes_attach_before_body_and_enum_backing() {
    let parsed = parse_clean(b"Baked :: struct @Bake {}; Generic :: struct (T: Type, Align := 16) @note #type_info_none {}; Flags :: enum_flags @my_note s32 #specified { A :: 1; }");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    for (expected, notes, backing) in [
        (K::Struct, &b"@Bake"[..], None),
        (K::Struct, &b"@note"[..], Some(K::DirTypeInfoNone)),
        (K::EnumFlags, &b"@my_note"[..], Some(K::DirSpecified)),
    ] {
        let NodeView::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
            panic!("aggregate binding")
        };
        let NodeView::Aggregate { keyword, parts } =
            tree.node(tree.list(declaration.values).next().unwrap())
        else {
            panic!("aggregate")
        };
        assert_eq!(keyword, expected);
        let mut modifiers = tree.list(parts.modifiers);
        assert!(
            matches!(tree.node(modifiers.next().unwrap()), NodeView::Note { token, .. } if parsed.lexed.text(token) == notes)
        );
        if let Some(kind) = backing {
            assert!(
                matches!(tree.node(modifiers.next().unwrap()), NodeView::Directive { token, .. } if parsed.lexed.tokens().kind(token) == kind)
            );
        }
        assert!(modifiers.next().is_none());
        assert_eq!(
            tree.list(parts.params).len(),
            if backing == Some(K::DirTypeInfoNone) {
                2
            } else {
                0
            }
        );
        if keyword == K::EnumFlags {
            assert!(
                matches!(tree.node(parts.tag.unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == b"s32")
            );
        }
        assert!(matches!(tree.node(parts.body), NodeView::Block { .. }));
    }
    assert!(items.next().is_none());
}

#[test]
fn type_directive_return_list_stops_at_field_initializer() {
    use jai_parse::DeclForm;

    let parsed = parse_clean(
        b"API :: struct { open: #type (s: string) -> Connection, bool = null; other: int; }",
    );
    let tree = &parsed.tree;
    let field = tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::Declaration {
                form: DeclForm::TypedInitialized,
                declaration,
            } => Some(declaration),
            _ => None,
        })
        .expect("callback field owns the initializer");
    assert!(
        matches!(tree.node(tree.list(field.values).next().unwrap()), NodeView::Literal { token } if parsed.lexed.tokens().kind(token) == K::Null)
    );
    let NodeView::Directive { token, values } = tree.node(field.ty.unwrap()) else {
        panic!("#type")
    };
    assert_eq!(parsed.lexed.tokens().kind(token), K::DirType);
    let NodeView::Procedure {
        form: ProcForm::Signature,
        signature,
        ..
    } = tree.node(tree.list(values).next().unwrap())
    else {
        panic!("callback signature")
    };
    assert_eq!(tree.list(signature.params).len(), 1);
    let mut results = tree.list(signature.results);
    for expected in [b"Connection".as_slice(), b"bool"] {
        let NodeView::Declaration {
            form: DeclForm::Return,
            declaration,
        } = tree.node(results.next().unwrap())
        else {
            panic!("result slot")
        };
        assert!(declaration.values.is_empty());
        assert!(
            matches!(tree.node(declaration.ty.unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == expected)
        );
    }
    assert!(results.next().is_none());
}

#[test]
fn exists_keeps_wait_for_as_its_second_operand() {
    let parsed = parse_clean(b"Has :: #exists(A, wait_for); #if #exists(Other) {}");
    let tree = &parsed.tree;
    let mut exists = tree.nodes().filter_map(|(_, node)| match node {
        NodeView::Directive { token, values }
            if parsed.lexed.tokens().kind(token) == K::DirExists =>
        {
            Some(values)
        },
        _ => None,
    });
    let mut operands = tree.list(exists.next().unwrap());
    for name in [b"A".as_slice(), b"wait_for"] {
        assert!(
            matches!(tree.node(operands.next().unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == name)
        );
    }
    assert!(operands.next().is_none());
    assert_eq!(tree.list(exists.next().unwrap()).len(), 1);
    assert!(exists.next().is_none());
}

#[test]
fn per_target_types_and_split_constant_separator_keep_declaration_shapes() {
    use jai_parse::DeclForm;

    let parsed = parse_clean(b"a, b: int, float; shared_a, shared_b: int; test: :() {}");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Declaration {
        form: DeclForm::Typed,
        declaration,
    } = tree.node(items.next().unwrap())
    else {
        panic!("per-target types")
    };
    assert_eq!(tree.list(declaration.targets).len(), 2);
    let NodeView::TypeList { types } = tree.node(declaration.ty.unwrap()) else {
        panic!("type list")
    };
    let mut types = tree.list(types);
    for name in [b"int".as_slice(), b"float"] {
        assert!(
            matches!(tree.node(types.next().unwrap()), NodeView::Name { token, .. } if parsed.lexed.text(token) == name)
        );
    }
    assert!(types.next().is_none());
    assert!(
        matches!(tree.node(items.next().unwrap()), NodeView::Declaration { form: DeclForm::Typed, declaration } if matches!(tree.node(declaration.ty.unwrap()), NodeView::Name { .. }))
    );
    let NodeView::Declaration {
        form: DeclForm::Constant,
        declaration,
    } = tree.node(items.next().unwrap())
    else {
        panic!("split constant separator")
    };
    assert!(declaration.ty.is_none());
    assert!(matches!(
        tree.node(tree.list(declaration.values).next().unwrap()),
        NodeView::Procedure {
            form: ProcForm::Procedure,
            ..
        }
    ));
    assert!(items.next().is_none());
}

#[test]
fn quoted_transfers_stop_at_the_call_boundary_and_leave_active_cases_flat() {
    let parsed = parse_clean(b"if n == { case 1; inspect(#code continue, #code defer continue;); inspect(#code defer i += 1;); case; continue; }");
    let tree = &parsed.tree;
    let NodeView::Conditional { branches, .. } =
        tree.node(tree.file_items().unwrap().next().unwrap())
    else {
        panic!()
    };
    let NodeView::Block { items } = tree.node(branches.yes.unwrap()) else {
        panic!()
    };
    let spellings = |items| {
        tree.list(items)
            .map(|id| parsed.lexed.span_text(tree.span(id)).unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(spellings(items), [
        b"case 1;".as_slice(),
        b"inspect(#code continue, #code defer continue;);",
        b"inspect(#code defer i += 1;);",
        b"case;",
        b"continue;"
    ]);
    let mut calls = tree.nodes().filter_map(|(_, node)| match node {
        NodeView::Call { arguments, .. } => Some(spellings(arguments)),
        _ => None,
    });
    assert_eq!(calls.next().unwrap(), [
        b"#code continue".as_slice(),
        b"#code defer continue;"
    ]);
    assert_eq!(calls.next().unwrap(), [b"#code defer i += 1;"]);
}

#[test]
fn quoted_declarations_and_using_keep_their_own_statement_boundaries() {
    let parsed = parse_clean(b"captured :: #code value : int = 1; get(#code fd := open(path), #code using temp;); get(#code return false, Any.{});");
    let tree = &parsed.tree;
    let mut quotes = tree.nodes().filter_map(|(_, node)| match node {
        NodeView::Directive { token, values }
            if parsed.lexed.tokens().kind(token) == K::DirCode =>
        {
            let mut payload = tree.list(values);
            let statement = tree.node(payload.next().unwrap());
            assert!(payload.next().is_none());
            Some(statement)
        },
        _ => None,
    });
    assert!(matches!(
        quotes.next(),
        Some(NodeView::Declaration {
            form: jai_parse::DeclForm::TypedInitialized,
            ..
        })
    ));
    assert!(matches!(
        quotes.next(),
        Some(NodeView::Declaration {
            form: jai_parse::DeclForm::Inferred,
            ..
        })
    ));
    assert!(matches!(quotes.next(), Some(NodeView::Using { .. })));
    assert!(
        matches!(quotes.next(), Some(NodeView::Control { keyword: K::Return, arguments, .. }) if tree.list(arguments).len() == 2)
    );
    assert!(quotes.next().is_none());
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::Call { arguments, .. } if tree.list(arguments).len() == 2)));
    assert_eq!(tree.file_items().unwrap().len(), 3);
}

#[test]
fn assertions_continue_past_a_leading_group_without_losing_messages() {
    let parsed =
        parse_clean(br#"#assert (a || b) && c "bad"; #assert (a).ready; #assert(a, "bad");"#);
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    for (with_message, op) in [(true, Some(K::LogicalAnd)), (false, None), (true, None)] {
        let NodeView::Directive { token, values } = tree.node(items.next().unwrap()) else {
            panic!("assertion")
        };
        assert_eq!(parsed.lexed.tokens().kind(token), K::DirAssert);
        let mut operands = tree.list(values);
        let condition = tree.node(operands.next().unwrap());
        match (condition, op, with_message) {
            (NodeView::Binary { op: actual, .. }, Some(expected), _) => {
                assert_eq!(actual, expected)
            },
            (NodeView::Member { .. }, None, false) | (NodeView::Name { .. }, None, true) => (),
            other => panic!("wrong condition shape: {other:?}"),
        }
        assert_eq!(operands.len(), usize::from(with_message));
        if let Some(message) = operands.next() {
            assert!(
                matches!(tree.node(message), NodeView::Literal { token } if parsed.lexed.text(token) == b"\"bad\"")
            );
        }
    }
    assert!(items.next().is_none());
}

#[test]
fn stacked_cast_modes_use_the_last_mode_without_accepting_trailing_prefix_modes() {
    let parsed = parse_clean(
        b"a := cast,no_check,trunc(T)(arg); b := arg.(T, no_check, force); c := xx,no_check arg;",
    );
    let casts: Vec<_> = parsed
        .tree
        .nodes()
        .filter_map(|(_, node)| match node {
            NodeView::Cast { mode, ty, .. } => Some((mode, ty.is_some())),
            _ => None,
        })
        .collect();
    assert_eq!(casts, [
        (CastMode::Truncate, true),
        (CastMode::Force, true),
        (CastMode::Unchecked, false)
    ]);
    assert!(
        parse(FileId(12), b"a := cast(T, value, trunc);")
            .diagnostics()
            .next()
            .is_some()
    );
}

#[test]
fn split_inferred_default_preserves_anonymous_and_grouped_parameters() {
    for source in [
        b"f :: (Count, flag := true, x, y: int = 7) {}".as_slice(),
        b"f :: (Count, flag: = true, x, y: int = 7) {}",
    ] {
        let parsed = parse_clean(source);
        let tree = &parsed.tree;
        let signature = tree
            .nodes()
            .find_map(|(_, node)| match node {
                NodeView::Procedure { signature, .. } => Some(signature),
                _ => None,
            })
            .expect("procedure");
        let mut params = tree.list(signature.params);
        for (targets, has_type, defaults) in [(0, true, 0), (1, false, 1), (2, true, 1)] {
            let NodeView::Declaration {
                form: jai_parse::DeclForm::Parameter,
                declaration,
            } = tree.node(params.next().unwrap())
            else {
                panic!("expected a formal");
            };
            assert_eq!(tree.list(declaration.targets).len(), targets);
            assert_eq!(declaration.ty.is_some(), has_type);
            assert_eq!(tree.list(declaration.values).len(), defaults);
        }
        assert!(params.next().is_none());
    }
}

#[test]
fn only_procedure_definitions_own_ungrouped_named_result_defaults() {
    let parsed = parse_clean(b"Callback :: #type (s: string) -> conn: Connection, ok: bool; get :: () -> a: int = 1, b: int = 2 { return; }");
    let tree = &parsed.tree;
    assert_eq!(tree.file_items().unwrap().len(), 2);
    let mut procs = tree.nodes().filter_map(|(_, node)| match node {
        NodeView::Procedure {
            form, signature, ..
        } => Some((form, signature)),
        _ => None,
    });
    for (form, defaults) in [(ProcForm::Signature, false), (ProcForm::Procedure, true)] {
        let (actual, signature) = procs.next().unwrap();
        assert_eq!(actual, form);
        assert_eq!(tree.list(signature.results).len(), 2);
        for id in tree.list(signature.results) {
            let NodeView::Declaration {
                form: jai_parse::DeclForm::Return,
                declaration,
            } = tree.node(id)
            else {
                panic!("result")
            };
            assert_eq!(tree.list(declaration.targets).len(), 1);
            assert_eq!(tree.list(declaration.values).len(), usize::from(defaults));
        }
    }
    assert!(procs.next().is_none());
}

#[test]
fn postfix_dereference_keeps_its_star_before_unspaced_assignment() {
    let parsed = parse_clean(b"p.*= value; x *= value;");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Assignment {
        op: K::Eq, targets, ..
    } = tree.node(items.next().unwrap())
    else {
        panic!("dereference assignment")
    };
    assert!(
        matches!(tree.node(tree.list(targets).next().unwrap()), NodeView::Member { name, .. } if parsed.lexed.tokens().kind(name) == K::Star)
    );
    assert!(matches!(
        tree.node(items.next().unwrap()),
        NodeView::Assignment {
            op: K::MulAssign,
            ..
        }
    ));
    assert!(items.next().is_none());
}

#[test]
fn compile_time_procedure_modifier_and_assembly_loop_body_are_distinct() {
    let parsed = parse_clean(b"f :: (n: int) #compile_time { for 1..(1<<n) #asm { pause; } }");
    let tree = &parsed.tree;
    let Some(signature) = tree.nodes().find_map(|(_, node)| match node {
        NodeView::Procedure { signature, .. } => Some(signature),
        _ => None,
    }) else {
        panic!("procedure")
    };
    assert!(
        matches!(tree.node(tree.list(signature.modifiers).next().unwrap()), NodeView::Directive { token, .. } if parsed.lexed.tokens().kind(token) == K::DirCompileTime)
    );
    assert!(tree.nodes().any(|(_, node)| matches!(node, NodeView::ForLoop { parts } if matches!(tree.node(parts.body), NodeView::Asm { .. }))));
}

#[test]
fn add_context_owns_using_binding() {
    let parsed = parse_clean(b"#add_context using base: Context_Base;");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Directive { token, values } = tree.node(items.next().unwrap()) else {
        panic!("context directive")
    };
    assert_eq!(parsed.lexed.tokens().kind(token), K::DirAddContext);
    assert!(
        matches!(tree.node(tree.list(values).next().unwrap()), NodeView::Using { target, .. } if matches!(tree.node(target), NodeView::Declaration { .. }))
    );
    assert!(items.next().is_none());
}

#[test]
fn bare_array_arguments_distinguish_element_types_from_values() {
    let parsed = parse_clean(b"f([N]*T, []T, [..]T, [*]T, [N], [], [{1, 2}, {3, 4}]);");
    let tree = &parsed.tree;
    let arguments = tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::Call { arguments, .. } => Some(arguments),
            _ => None,
        })
        .unwrap();
    let mut args = tree.list(arguments);
    for expected in [
        ArrayForm::Fixed,
        ArrayForm::Slice,
        ArrayForm::Dynamic,
        ArrayForm::ManyPointer,
    ] {
        let NodeView::ArrayType {
            form,
            element: Some(_),
            ..
        } = tree.node(args.next().unwrap())
        else {
            panic!("expected array type");
        };
        assert_eq!(form, expected);
    }
    for count in [1, 0, 2] {
        let NodeView::Brace {
            form: jai_parse::BraceForm::Array,
            ty: None,
            values,
        } = tree.node(args.next().unwrap())
        else {
            panic!("expected inferred array literal");
        };
        assert_eq!(tree.list(values).len(), count);
    }
    assert!(args.next().is_none());

    for malformed in ["v: [1, 2]int;", "f([1 2]);", "f([1, 2]int);"] {
        assert!(
            parse(FileId(1), malformed.as_bytes())
                .diagnostics()
                .next()
                .is_some(),
            "{malformed}"
        );
    }
}

#[test]
fn typed_array_literal_keeps_the_complete_element_type() {
    let source = b"rows :: [2] s32.[s32.[1, 2], s32.[3, 4]];";
    let parsed = parse_clean(source);
    let tree = &parsed.tree;
    let item = tree.file_items().unwrap().next().unwrap();
    let NodeView::Declaration { declaration, .. } = tree.node(item) else {
        panic!("rows declaration");
    };
    let initializer = tree.list(declaration.values).next().unwrap();
    let NodeView::Brace {
        form: jai_parse::BraceForm::Array,
        ty: Some(ty),
        values,
    } = tree.node(initializer)
    else {
        panic!("typed array literal");
    };
    assert_eq!(tree.list(values).len(), 2);
    let NodeView::ArrayType {
        form: ArrayForm::Fixed,
        extent: Some(extent),
        element: Some(element),
    } = tree.node(ty)
    else {
        panic!("fixed array element type");
    };
    assert!(
        matches!(tree.node(extent), NodeView::Literal { token } if parsed.lexed.text(token) == b"2")
    );
    assert!(
        matches!(tree.node(element), NodeView::Name { token, .. } if parsed.lexed.text(token) == b"s32")
    );
}

#[test]
fn case_colon_owns_the_arm_and_semicolon_stays_a_label() {
    let parsed = parse_clean(b"if n == { case 4, 8: { return 40; } case; return 0; }");
    let tree = &parsed.tree;
    let NodeView::Conditional { branches, .. } =
        tree.node(tree.file_items().unwrap().next().unwrap())
    else {
        panic!("switch");
    };
    let NodeView::Block { items } = tree.node(branches.yes.unwrap()) else {
        panic!("switch block");
    };
    let statements: Vec<_> = tree.list(items).map(|id| tree.node(id)).collect();
    assert!(matches!(statements.as_slice(), [
        NodeView::Control { keyword: K::Case, arguments, body: Some(body) },
        NodeView::Control { keyword: K::Case, arguments: default, body: None },
        NodeView::Control { keyword: K::Return, .. },
    ] if tree.list(*arguments).len() == 2 && default.is_empty() && matches!(tree.node(*body), NodeView::Block { .. })));
}

#[test]
fn char_operand_does_not_consume_the_surrounding_condition() {
    let parsed = parse_clean(br#"if c == #char "\\" && next == #char "%" { return; }"#);
    let tree = &parsed.tree;
    let NodeView::Conditional { branches, .. } =
        tree.node(tree.file_items().unwrap().next().unwrap())
    else {
        panic!("condition");
    };
    let NodeView::Binary {
        op: K::LogicalAnd,
        left,
        right,
    } = tree.node(branches.condition)
    else {
        panic!("both comparisons are outside #char");
    };
    for id in [left, right] {
        let NodeView::Binary {
            op: K::EqEq, right, ..
        } = tree.node(id)
        else {
            panic!("comparison")
        };
        let NodeView::Directive { token, values } = tree.node(right) else {
            panic!("#char")
        };
        assert_eq!(parsed.lexed.tokens().kind(token), K::DirChar);
        assert_eq!(tree.list(values).len(), 1);
        assert!(matches!(
            tree.node(tree.list(values).next().unwrap()),
            NodeView::Literal { .. }
        ));
    }
}

#[test]
fn unterminated_here_string_names_its_closing_delimiter() {
    let tokens = lex(FileId(1), b"#string,cr GLSL\nbody\nGSL");
    let [error] = tokens.diagnostics() else {
        panic!("expected a single lexical diagnostic")
    };
    assert_eq!(error.code, "HERE_STRING");
    assert!(error.message.contains("closing delimiter `GLSL`"));
}

#[test]
fn poke_name_owns_both_operands_with_or_without_comma() {
    for input in [
        b"#poke_name Target supplied;".as_slice(),
        b"#poke_name Target, supplied;",
    ] {
        let parsed = parse_clean(input);
        let tree = &parsed.tree;
        let mut items = tree.file_items().unwrap();
        assert_eq!(items.len(), 1);
        let NodeView::Directive { values, .. } = tree.node(items.next().unwrap()) else {
            panic!()
        };
        let names = tree
            .list(values)
            .map(|id| {
                let NodeView::Name { token, .. } = tree.node(id) else {
                    panic!()
                };
                parsed.lexed.text(token)
            })
            .collect::<Vec<_>>();
        assert_eq!(names, [b"Target".as_slice(), b"supplied"]);
    }
}

#[test]
fn poke_name_accepts_operator_operands_with_or_without_comma() {
    use jai_parse::OperatorName;

    for (input, expected) in [
        (
            b"#poke_name Target operator==;".as_slice(),
            OperatorName::Token(K::EqEq),
        ),
        (b"#poke_name Target operator[]=;", OperatorName::IndexAssign),
        (
            b"#poke_name Target, operator *[];",
            OperatorName::PointerIndex,
        ),
    ] {
        let parsed = parse_clean(input);
        let tree = &parsed.tree;
        let mut items = tree.file_items().unwrap();
        assert_eq!(items.len(), 1);
        let NodeView::Directive { values, .. } = tree.node(items.next().unwrap()) else {
            panic!()
        };
        let mut operands = tree.list(values);
        assert_eq!(operands.len(), 2);
        assert!(
            matches!(tree.node(operands.next().unwrap()), NodeView::Name { token, .. }
                if parsed.lexed.text(token) == b"Target")
        );
        assert!(
            matches!(tree.node(operands.next().unwrap()), NodeView::OperatorName { operator }
                if operator == expected)
        );
    }
}

#[test]
fn dump_modifier_does_not_consume_the_body_or_the_next_modifier() {
    let parsed = parse_clean(b"f :: () #dump #no_debug { return; }");
    let tree = &parsed.tree;
    assert_eq!(tree.file_items().unwrap().len(), 1);
    let signature = tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::Procedure {
                form: ProcForm::Procedure,
                signature,
                ..
            } => Some(signature),
            _ => None,
        })
        .unwrap();
    assert_eq!(tree.list(signature.modifiers).len(), 2);
    assert!(matches!(
        tree.node(signature.body.unwrap()),
        NodeView::Block { .. }
    ));
}

#[test]
fn unknown_directive_recovery_keeps_only_an_attached_block() {
    let parsed = parse(
        FileId(7),
        b"#unknown /* gap */ { value := 7; } #unknown; { separate(); }",
    );
    let tree = &parsed.tree;
    assert_eq!(
        parsed
            .diagnostics()
            .map(|diag| diag.code)
            .collect::<Vec<_>>(),
        ["DIRECTIVE", "DIRECTIVE"]
    );
    let items = tree.file_items().unwrap().collect::<Vec<_>>();
    let [attached, detached, separate] = *items.as_slice() else {
        panic!("expected two directives and a separate statement block: {items:?}");
    };
    let operands = |id| {
        let NodeView::Directive { token, values } = tree.node(id) else {
            panic!("expected a directive");
        };
        assert_eq!(parsed.lexed.tokens().kind(token), K::DirUnknown);
        tree.list(values)
    };
    let mut attached = operands(attached);
    let child = attached.next().unwrap();
    assert!(matches!(tree.node(child), NodeView::Block { .. }));
    assert_eq!(
        parsed.lexed.span_text(tree.span(child)).unwrap(),
        b"{ value := 7; }"
    );
    assert!(attached.next().is_none());
    assert_eq!(operands(detached).count(), 0);
    assert!(matches!(tree.node(separate), NodeView::Block { .. }));

    let modified = parse(FileId(8), b"Record :: struct #unknown { field: int; }");
    assert_eq!(modified.diagnostics().count(), 1);
    let body = modified
        .tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::Aggregate { parts, .. } => Some(parts.body),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        modified.lexed.span_text(modified.tree.span(body)).unwrap(),
        b"{ field: int; }"
    );
}

#[test]
fn selected_body_replay_keeps_nested_quote_token_custody() {
    let source = b"f :: () {\n outer :: #code {\n first :: #code { value := 17; };\n second :: #code other := 23;\n };\n }\n cold :: () { x := cast,audit_typo(s32) 3; }";
    let outline = parse_outline(FileId(83), source);
    assert_eq!(outline.diagnostics().count(), 0);
    let bodies: Vec<_> = outline
        .tree
        .nodes()
        .filter_map(|(_, node)| match node {
            NodeView::DeferredBody { range } => Some(range),
            NodeView::Directive { token, .. }
                if outline.lexed.tokens().kind(token) == K::DirCode =>
            {
                panic!("a cold outline must not have visited the selected body yet")
            },
            _ => None,
        })
        .collect();
    let [selected, cold] = *bodies.as_slice() else {
        panic!("expected two procedure continuations");
    };
    let collect = |body: &jai_parse::SyntaxTree| {
        let mut quotes: Vec<_> = body
            .nodes()
            .filter_map(|(_, node)| {
                let NodeView::Directive { token, values } = node else {
                    return None;
                };
                if outline.lexed.tokens().kind(token) != K::DirCode {
                    return None;
                }
                let mut items = body.list(values);
                let payload = items.next().expect("one quoted payload");
                assert!(items.next().is_none());
                let is_block = match body.node(payload) {
                    NodeView::Block { .. } => true,
                    NodeView::Declaration { .. } => false,
                    node => panic!("expected block or bare declaration, got {node:?}"),
                };
                Some((token, body.span(payload), is_block))
            })
            .collect();
        quotes.sort_unstable_by_key(|(token, ..)| outline.lexed.tokens().span(*token).start);
        quotes
    };
    let first = parse_body_range(&outline.lexed, selected).unwrap();
    let second = parse_body_range(&outline.lexed, selected).unwrap();
    assert!(first.diagnostics().is_empty());
    assert!(second.diagnostics().is_empty());
    let occurrences = collect(&first);
    assert_eq!(occurrences, collect(&second));
    let [outer, nested_block, nested_declaration] = occurrences.as_slice() else {
        panic!("expected the three authored quote directives")
    };
    for (quote, expected) in [
        (nested_block, b"{ value := 17; }".as_slice()),
        (nested_declaration, b"other := 23;"),
    ] {
        assert_eq!(outline.lexed.text(quote.0), b"#code");
        assert_eq!(outline.lexed.span_text(quote.1), Some(expected));
        let head = outline.lexed.tokens().span(quote.0);
        assert!(outer.1.start < head.start && head.end < outer.1.end);
    }
    assert_ne!(outer.0, nested_block.0);
    assert_ne!(nested_block.0, nested_declaration.0);
    assert!(nested_block.2 && !nested_declaration.2);
    let cold = parse_body_range(&outline.lexed, cold).unwrap();
    assert_eq!(cold.diagnostics()[0].code, "CAST_MODE");
}

#[test]
fn interleaved_types_own_only_outer_commas_and_keep_exact_target_spans() {
    use jai_parse::{DeclForm, TargetMode};
    let source = b"f: (a:s32, b:float); one: [2]s32, two: /*type*/ *u8, three: float = x, y, z;";
    let parsed = parse_clean(source);
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
        panic!()
    };
    assert_eq!(tree.list(declaration.targets).len(), 1);
    assert!(
        matches!(tree.node(declaration.ty.unwrap()), NodeView::Procedure { signature, .. } if tree.list(signature.params).len() == 2)
    );
    let NodeView::Declaration {
        form: DeclForm::TypedInitialized,
        declaration,
    } = tree.node(items.next().unwrap())
    else {
        panic!()
    };
    assert!(items.next().is_none());
    assert_eq!(tree.list(declaration.values).len(), 3);
    assert!(declaration.ty.is_none());
    let text = |id| {
        let range = tree.span(id);
        &source[range.start as usize..range.end as usize]
    };
    let mut targets = tree.list(declaration.targets);
    for (name, annotation, whole) in [
        ("one", "[2]s32", "one: [2]s32"),
        ("two", "*u8", "two: /*type*/ *u8"),
        ("three", "float", "three: float"),
    ] {
        let id = targets.next().unwrap();
        let NodeView::Target {
            mode: TargetMode::Declare,
            place,
            ty: Some(ty),
        } = tree.node(id)
        else {
            panic!()
        };
        assert_eq!(text(place), name.as_bytes());
        assert_eq!(text(ty), annotation.as_bytes());
        assert_eq!(text(id), whole.as_bytes());
    }
    assert!(targets.next().is_none());
    assert!(
        parse(FileId(12), b"one: s32, two: ;")
            .diagnostics()
            .next()
            .is_some()
    );
}

#[test]
fn overlay_using_requires_a_field_not_a_namespace() {
    let parsed = parse(
        FileId(1),
        b"Record :: struct { base: View; #overlay(base) using View; }",
    );
    assert!(parsed.diagnostics().any(|d| d.code == "OVERLAY"));
}

#[test]
fn alignment_after_an_initializer_stops_at_the_statement_boundary() {
    let source =
        b"a: int = 7 #align 8; #align 4 b: u32; c := 3\n#align 2; f :: () {} #align 2 d: u16;";
    let parsed = parse(FileId(7), source);
    assert!(parsed.diagnostics().next().is_none());
    let tree = &parsed.tree;
    let items = tree
        .file_items()
        .unwrap()
        .map(|id| {
            let NodeView::Declaration { declaration, .. } = tree.node(id) else {
                panic!("expected a declaration")
            };
            let span = tree.span(id);
            (
                &source[span.start as usize..span.end as usize],
                tree.list(declaration.modifiers).len(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(items, [
        (b"a: int = 7 #align 8;".as_slice(), 1),
        (b"#align 4 b: u32;", 1),
        (b"c := 3\n#align 2;", 1),
        (b"f :: () {}", 0),
        (b"#align 2 d: u16;", 1)
    ]);
}

#[test]
fn alignment_prefix_needs_a_declaration_operator_after_grouped_names() {
    let input = b"#align 8 a,b,c: int; #align 8 x,y;";
    let parsed = parse(FileId(7), input);
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
        panic!("expected a single grouped declaration")
    };
    assert_eq!(tree.list(declaration.targets).len(), 3);
    assert_eq!(tree.list(declaration.modifiers).len(), 1);
    // A comma alone is not evidence that the directive owns a declaration.
    assert!(matches!(
        tree.node(items.next().unwrap()),
        NodeView::Directive { .. }
    ));
    assert!(matches!(
        tree.node(items.next().unwrap()),
        NodeView::ExprStatement { .. }
    ));
    assert_eq!(items.len(), 0);
}

#[test]
fn tagged_payloads_do_not_steal_multiline_selectors() {
    let parsed = parse_outline(
        FileId(1),
        br#"
        Payload :: union tag: Kind {
            .A,, a: struct { x: int; }
            .B,, b: struct { y: int; };
            Kind.C,, c: struct { Inner :: int; }
                .Inner;
        }
        result := consume(value
            .item,, context_arg);
    "#,
    );
    let diagnostics: Vec<_> = parsed.diagnostics().collect();
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let tree = &parsed.tree;
    let types: Vec<_> = tree
        .nodes()
        .filter_map(|(_, node)| {
            let NodeView::TaggedField { field, .. } = node else {
                return None;
            };
            let NodeView::Declaration { declaration, .. } = tree.node(field) else {
                panic!()
            };
            Some(tree.node(declaration.ty.unwrap()))
        })
        .collect();
    assert!(matches!(types.as_slice(), [
        NodeView::Aggregate { .. },
        NodeView::Aggregate { .. },
        NodeView::Member { base: Some(_), .. }
    ]));
    assert!(tree.nodes().any(|(_, node)| matches!(node,
        NodeView::TaggedField { tag, .. }
        if matches!(tree.node(tag), NodeView::Member { base: Some(_), .. })
            && parsed.lexed.span_text(tree.span(tag)).unwrap() == b"Kind.C"
    )));
    let args = tree
        .nodes()
        .find_map(|(_, node)| match node {
            NodeView::Call { arguments, .. } => Some(tree.list(arguments)),
            _ => None,
        })
        .unwrap();
    let args: Vec<_> = args.map(|id| tree.node(id)).collect();
    assert!(matches!(args.as_slice(), [
        NodeView::Member { base: Some(_), .. },
        NodeView::ContextArgument { .. }
    ]));
}

#[test]
fn type_directive_array_literal_owns_the_constant_initializer() {
    let parsed = parse_clean(b"readers :: #type (n: int) -> int, bool.[classify];");
    let tree = &parsed.tree;
    let mut items = tree.file_items().unwrap();
    let NodeView::Declaration { declaration, .. } = tree.node(items.next().unwrap()) else {
        panic!("readers declaration");
    };
    assert!(items.next().is_none());
    let mut initializers = tree.list(declaration.values);
    let NodeView::Brace {
        form: jai_parse::BraceForm::Array,
        ty: Some(ty),
        values,
    } = tree.node(initializers.next().unwrap())
    else {
        panic!("typed array initializer");
    };
    assert!(initializers.next().is_none());
    assert_eq!(tree.list(values).len(), 1);
    let NodeView::Directive { token, values } = tree.node(ty) else {
        panic!("#type element");
    };
    assert_eq!(parsed.lexed.tokens().kind(token), K::DirType);
    let NodeView::Procedure {
        form: ProcForm::Signature,
        signature,
        ..
    } = tree.node(tree.list(values).next().unwrap())
    else {
        panic!("element procedure type");
    };
    assert_eq!(tree.list(signature.params).len(), 1);
    assert_eq!(tree.list(signature.results).len(), 2);
}

#[test]
fn pointer_array_literal_keeps_the_pointer_inside_the_element_type() {
    let parsed = parse_clean(
        b"
        indexed := **u16.[p][0];
        grouped := (*u16).[q];
        address := *(u16.[3, 5]);
    ",
    );
    let tree = &parsed.tree;
    let mut initializers = tree.file_items().unwrap().map(|item| {
        let NodeView::Declaration { declaration, .. } = tree.node(item) else {
            panic!("declaration");
        };
        tree.list(declaration.values).next().unwrap()
    });
    let NodeView::Index { base, .. } = tree.node(initializers.next().unwrap()) else {
        panic!("subscript of the literal");
    };
    let array_element = |node| {
        let NodeView::Brace {
            form: jai_parse::BraceForm::Array,
            ty: Some(ty),
            ..
        } = tree.node(node)
        else {
            panic!("typed array literal");
        };
        ty
    };
    let pointee = |node| {
        let NodeView::Unary { op: K::Star, value } = tree.node(node) else {
            panic!("star prefix");
        };
        value
    };
    assert!(matches!(
        tree.node(pointee(pointee(array_element(base)))),
        NodeView::Name { token, .. } if parsed.lexed.text(token) == b"u16"
    ));
    assert!(matches!(
        tree.node(array_element(initializers.next().unwrap())),
        NodeView::Group { inner } if matches!(tree.node(inner), NodeView::Unary { op: K::Star, .. })
    ));
    let address = initializers.next().unwrap();
    let NodeView::Group { inner } = tree.node(pointee(address)) else {
        panic!("address of the grouped literal");
    };
    assert!(matches!(
        tree.node(array_element(inner)),
        NodeView::Name { .. }
    ));
    assert!(initializers.next().is_none());
}

#[test]
fn typed_array_literals_distinguish_signatures_from_groups() {
    let parsed = parse(
        FileId(1),
        br#"
        handlers := (_:u32).[foo, bar];
        empty := ().[run];
        values := ($T).[x];
        nested := (TypeOf(f(a, b))).[y];
    "#,
    );
    let diagnostics: Vec<_> = parsed.diagnostics().collect();
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let tree = &parsed.tree;
    let arrays: Vec<_> = tree
        .nodes()
        .filter_map(|(_, node)| match node {
            NodeView::Brace {
                ty: Some(ty),
                values,
                ..
            } => Some((tree.node(ty), tree.list(values).len())),
            _ => None,
        })
        .collect();
    assert!(matches!(arrays.as_slice(), [
        (NodeView::Procedure { form: ProcForm::Signature, signature, .. }, 2),
        (NodeView::Procedure { form: ProcForm::Signature, .. }, 1),
        (NodeView::Group { .. }, 1),
        (NodeView::Group { .. }, 1),
    ] if tree.list(signature.params).len() == 1));
}
