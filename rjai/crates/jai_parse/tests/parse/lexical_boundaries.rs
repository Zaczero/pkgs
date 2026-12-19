//! Boundaries between raw source, decoded tokens and the enclosing syntax.

use jai_base::{FileId, TextRange};
use jai_parse::{
    Literal, LiteralError, NodeView as V, TokenFlags, TokenKind as K, decode_note_text, lex, parse,
};

#[test]
fn note_spelling_excludes_payload_but_the_node_and_full_text_include_it() {
    for (spelling, payload, decoded) in [
        ("@plain", "", "plain"),
        ("@a:b:c", "", "a:b:c"),
        ("@Serialize", "(1)", "Serialize"),
        ("@opts", "(must_exist=false)", "opts"),
        ("@selector", "(resize:toSize:)", "selector"),
        ("@Slider", ",-2,2,0.1", "Slider"),
        ("@", "(0,1)", ""),
        (r#"@"csv:Label""#, "", "csv:Label"),
        (r#"@"""#, "", ""),
        (r#"@"a\"b\\c\n\t""#, "", "a\"b\\c\n\t"),
        ("@\"first\nsecond\"", "", "first\nsecond"),
    ] {
        let source = format!("value: int; {spelling}{payload}\nnext :: 1;");
        let parsed = parse(FileId(1), source.as_bytes());
        assert!(parsed.diagnostics().next().is_none(), "{source}");
        let tree = &parsed.tree;
        let V::Declaration { declaration, .. } =
            tree.node(tree.file_items().unwrap().next().unwrap())
        else {
            panic!()
        };
        let mut notes = tree.declaration_notes(declaration);
        let note = notes.next().unwrap();
        assert!(notes.next().is_none());
        let V::Note {
            token,
            payload: args,
        } = tree.node(note)
        else {
            panic!()
        };
        let suffix = args.map_or(&[][..], |first| {
            let start = parsed.lexed.tokens().span(first).start;
            parsed
                .lexed
                .span_text(TextRange {
                    start,
                    end: tree.span(note).end,
                })
                .unwrap()
        });
        assert_eq!(suffix, payload.as_bytes());
        assert_eq!(parsed.lexed.text(token), spelling.as_bytes());
        assert_eq!(
            parsed.lexed.note_text(token).unwrap().as_ref(),
            decoded.as_bytes()
        );
        let raw = parsed.lexed.span_text(tree.span(note)).unwrap();
        assert_eq!(raw, format!("{spelling}{payload}").as_bytes());
        assert_eq!(
            decode_note_text(raw).unwrap(),
            format!("{decoded}{payload}").as_bytes()
        );
    }
}

#[test]
fn note_payloads_stop_before_enclosing_punctuation() {
    let source = b"f :: (x: int @tag,y: int @selector(set:)) {} @a(1, 2);\nS :: struct { gain: float; @range,0,1.0,0.25}\nscale := 2.0; @1.5..7.5\n(#assert true);";
    let parsed = parse(FileId(1), source);
    assert!(parsed.diagnostics().next().is_none());
    let tree = &parsed.tree;
    let notes = tree
        .nodes()
        .filter(|(_, node)| matches!(node, V::Note { .. }))
        .map(|(id, _)| parsed.lexed.span_text(tree.span(id)).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(notes, [
        b"@tag".as_slice(),
        b"@selector(set:)",
        b"@a(1, 2)",
        b"@range,0,1.0,0.25",
        b"@1.5..7.5"
    ]);
}

#[test]
fn malformed_quoted_notes_keep_the_token_and_locate_the_error() {
    for (note, code, range) in [
        (r#"@"\q""#, "STRING_ESCAPE", TextRange::new(14, 16)),
        (r#"@"unfinished"#, "STRING", TextRange::new(13, 14)),
    ] {
        let source = format!("value: int; {note}");
        let parsed = parse(FileId(903), source.as_bytes());
        let lexed = &parsed.lexed;
        let [error] = lexed.diagnostics() else {
            panic!("{:?}", lexed.diagnostics())
        };
        assert_eq!(error.location, Some((FileId(903), range)));
        assert_eq!(error.code, code);
        let token = lexed.tokens().token_at_byte(12).unwrap();
        assert_eq!(lexed.tokens().kind(token), K::Note);
        assert_eq!(lexed.text(token), note.as_bytes());
        assert_eq!(lexed.note_text(token), Err(LiteralError::Malformed));
        assert!(decode_note_text(lexed.text(token)).is_err());
    }
}

#[test]
fn initial_shebang_preserves_source_coordinates() {
    let parsed = parse(FileId(1), b"#!/usr/bin/env jai\r\nmain :: () {}");
    assert!(parsed.diagnostics().next().is_none());
    let tokens = parsed.lexed.tokens();
    let first = tokens.ids().next().unwrap();
    assert_eq!(parsed.lexed.text(first), b"main");
    assert_eq!(tokens.span(first), TextRange::new(20, 24));
    assert!(tokens.flags(first).contains(TokenFlags::NEWLINE_BEFORE));

    let only = lex(FileId(1), b"#!jai");
    assert_eq!(only.tokens().kinds(), [K::Eof]);
    assert_eq!(
        only.tokens().span(only.tokens().ids().next().unwrap()),
        TextRange::new(5, 5)
    );
}

#[test]
fn noninitial_shebang_still_diagnoses_an_unknown_directive() {
    for source in [" #!jai", "#!jai\n#!jai"] {
        let parsed = parse(FileId(1), source.as_bytes());
        let hash = source.rfind('#').unwrap();
        let error = parsed.diagnostics().next().unwrap();
        assert_eq!(error.code, "DIRECTIVE");
        assert_eq!(
            error.location,
            Some((FileId(1), TextRange::new(hash, hash + 1)))
        );
    }
}

#[test]
fn directive_heads_cross_horizontal_space_only() {
    let lexed = lex(
        FileId(1),
        b"# run #\trun #  insert # import\n#\nrun # mystery\n# string END\ntext\nEND\n#",
    );
    assert!(lexed.diagnostics().is_empty());
    let tokens = lexed.tokens();
    let actual = tokens
        .ids()
        .map(|id| (tokens.kind(id), lexed.text(id)))
        .collect::<Vec<_>>();
    assert_eq!(actual, [
        (K::DirRun, b"# run".as_slice()),
        (K::DirRun, b"#\trun"),
        (K::DirInsert, b"#  insert"),
        (K::DirImport, b"# import"),
        (K::DirUnknown, b"#"),
        (K::Ident, b"run"),
        (K::DirUnknown, b"# mystery"),
        (K::HereString, b"# string END\ntext\nEND"),
        (K::DirUnknown, b"#"),
        (K::Eof, b""),
    ]);
}

#[test]
fn arbitrary_bytes_in_strings_do_not_require_utf8() {
    let lexed = lex(FileId(1), b"\"\xfe\x80\0\"");
    assert!(lexed.diagnostics().is_empty());
    assert_eq!(lexed.tokens().kinds(), [K::String, K::Eof]);
    let id = lexed.tokens().ids().next().unwrap();
    let Literal::Bytes(bytes) = lexed.literal(id).unwrap() else {
        panic!()
    };
    assert_eq!(bytes.as_ref(), b"\xfe\x80\0");

    let malformed = lex(FileId(1), b"'\xff\n");
    assert_eq!(malformed.tokens().kinds(), [K::Char, K::Eof]);
    assert_eq!(malformed.diagnostics()[0].code, "STRING");
}

#[test]
fn utf8_failures_do_not_invalidate_preceding_scalars_or_whitespace() {
    let lexed = lex(FileId(1), b"\xcf\x80\xc2\xa0x\xff");
    assert_eq!(lexed.tokens().kinds(), [
        K::Ident,
        K::Ident,
        K::Invalid,
        K::Eof
    ]);
    let mut ids = lexed.tokens().ids();
    assert_eq!(lexed.text(ids.next().unwrap()), "π".as_bytes());
    assert_eq!(lexed.text(ids.next().unwrap()), b"x");
    let [error] = lexed.diagnostics() else {
        panic!()
    };
    assert_eq!(
        (error.code, error.location.unwrap().1),
        ("INVALID_UTF8", TextRange::new(5, 6))
    );
    for source in [b"x\0y".as_slice(), b"x\xffy", b"x\xc2", b"x\xe2\x82"] {
        let invalid = lex(FileId(1), source);
        assert_eq!(invalid.diagnostics()[0].location.unwrap().1.start, 1);
        assert!(
            invalid
                .diagnostics()
                .iter()
                .all(|d| d.code == "INVALID_UTF8")
        );
    }
}

#[test]
fn combining_marks_continue_but_do_not_start_names() {
    let lexed = lex(FileId(1), "π_value a\u{301} \u{301}name".as_bytes());
    let names = lexed
        .tokens()
        .ids()
        .filter_map(|id| lexed.identifier_text(id))
        .collect::<Vec<_>>();
    assert_eq!(names, ["π_value", "a\u{301}", "name"]);
}

#[test]
fn name_continuations_stop_before_punctuation_and_line_breaks() {
    let lexed = lex(FileId(1), b"foo\\bar\\ \t  baz\\ \t,foo\\\nbar");
    assert!(lexed.diagnostics().is_empty());
    let tokens = lexed.tokens();
    assert_eq!(tokens.kinds(), [
        K::EscapedIdent,
        K::Comma,
        K::EscapedIdent,
        K::Ident,
        K::Eof
    ]);
    let mut ids = tokens.ids();
    let first = ids.next().unwrap();
    assert_eq!(lexed.text(first), b"foo\\bar\\ \t  baz\\ \t");
    assert_eq!(lexed.identifier_text(first).as_deref(), Some("foobarbaz"));
    let second = ids.nth(1).unwrap();
    assert_eq!(lexed.text(second), b"foo\\");
    assert_eq!(lexed.identifier_text(second).as_deref(), Some("foo"));
    let last = ids.next().unwrap();
    assert!(tokens.flags(last).contains(TokenFlags::NEWLINE_BEFORE));
    assert_eq!(lexed.text(last), b"bar");
}

#[test]
fn here_strings_end_before_siblings_and_call_punctuation() {
    let source = br#"f :: () {
    if condition {
        value = #string ASSIGN
line #not_a_directive
ASSIGN
        sibling := 1;
        declaration := #string,cr DECL
declared
  DECL;
    }
    if outer {
        if inner {
            nested := #string,\% NEST
100%
NEST
        }
    }
    value = consume(#string SQL
select 1
SQL, #string END
body
END);
    after := 1;
}"#;
    let parsed = parse(FileId(1), source);
    assert!(
        parsed.diagnostics().next().is_none(),
        "{:?}",
        parsed.diagnostics().collect::<Vec<_>>()
    );
    let tree = &parsed.tree;
    let text = |id| parsed.lexed.span_text(tree.span(id)).unwrap();
    let mut controls = 0;
    let mut assignments = 0;
    let mut declarations = Vec::new();
    for (id, node) in tree.nodes() {
        match node {
            V::Conditional {
                keyword: K::If,
                branches,
            } => {
                assert!(matches!(tree.node(branches.yes.unwrap()), V::Block { .. }));
                controls += 1;
            },
            V::Assignment {
                op: K::Eq, values, ..
            } => {
                let mut rhs = tree.list(values);
                assert_eq!(rhs.len(), 1);
                let value = rhs.next().unwrap();
                match tree.node(value) {
                    V::Literal { .. } => assert_eq!(
                        text(id),
                        b"value = #string ASSIGN\nline #not_a_directive\nASSIGN"
                    ),
                    V::Call { arguments, .. } => {
                        assert_eq!(
                            text(value),
                            b"consume(#string SQL\nselect 1\nSQL, #string END\nbody\nEND)"
                        );
                        assert_eq!(tree.list(arguments).len(), 2);
                    },
                    _ => panic!(),
                }
                assignments += 1;
            },
            V::Declaration { declaration, .. } => {
                let value = tree.list(declaration.values).next().unwrap();
                if matches!(tree.node(value), V::Literal { .. }) {
                    declarations.push(text(value));
                }
            },
            _ => {},
        }
    }
    assert_eq!((controls, assignments), (3, 2));
    assert_eq!(declarations, [
        b"1".as_slice(),
        b"#string,cr DECL\ndeclared\n  DECL",
        b"#string,\\% NEST\n100%\nNEST",
        b"1"
    ]);
}

#[test]
fn interior_delimiter_is_not_a_closer() {
    let source = b"f :: () { if condition { value = #string END\nbody END\n } sibling := 1; }";
    let parsed = parse(FileId(1), source);
    assert_eq!(parsed.diagnostics().next().unwrap().code, "HERE_STRING");
    let lexed = &parsed.lexed;
    let [error] = lexed.diagnostics() else {
        panic!()
    };
    assert_eq!(error.code, "HERE_STRING");
    assert_eq!(lexed.span_text(error.location.unwrap().1).unwrap(), b"END");
}
