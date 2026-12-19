use super::*;

#[test]
fn typed_procedure_and_call_choose_from_the_same_local_overloads() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        "pick :: (x: int) -> int #no_context { return 4; }",
    );
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "Provider.jai";
read :: () -> int #no_context {
    pick :: (x: string) -> int #no_context { return 3; }
    using M;
    p: (int) -> int #no_context = pick;
    return p(1) + pick(1) + pick("s");
}
near :: () -> int #no_context {
    pick :: (x: int) -> int #no_context { return 3; }
    using M;
    p: (int) -> int #no_context = pick;
    {
        using M;
        q: (int) -> int #no_context = pick;
        return 10*p(1) + q(1);
    }
}
#assert #run read() == 11;
#assert #run near() == 34;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_local_constant_alias_extends_the_peer_import_family() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "pick :: (x: int) -> int #no_context { return 4; }");
    scratch.file(
        "B.jai",
        "pick :: (x: string) -> int #no_context { return 6; }",
    );
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "A.jai";
read :: () -> int #no_context {
    B :: #import,file "B.jai";
    pick :: B.pick;
    using M;
    return pick(1) + pick("s");
}
#assert #run read() == 10;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn live_nonprocedures_block_farther_overloads() {
    let scratch = Scratch::new();
    for (body, message) in [
        (
            "S :: struct { flag: int; } s: S; using s; return flag();",
            "callee is not a procedure",
        ),
        (
            "S :: struct { flag :: 8; } using S; return flag();",
            "callee is not a procedure",
        ),
        (
            "flag := 8; { flag :: (x: string) -> int #no_context { return 7; } return flag(); }",
            "missing argument",
        ),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
read :: () -> int #no_context {{
    flag :: () -> int #no_context {{ return 3; }}
    {{ {body} }}
}}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(message)),
            "{body}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn local_overload_family_keeps_implicit_preload_a_fallback() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    scratch.file(
        "Preload.jai",
        "choose :: (n: s32) -> int #no_context { return 1; }",
    );
    let source = scratch.file(
        "client.jai",
        r#"
read :: () -> int #no_context {
    choose :: (n: s64) -> int #no_context { return 2; }
    n: s32 = 8;
    return choose(n);
}
#assert #run read() == 2;
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn local_expand_borrows_live_slots_but_only_its_definition_imports() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "v :: 4;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "Provider.jai";
read :: () -> int #no_context {
    v :: 3;
    {
        before :: () -> int #expand #no_context { return v; }
        using M;
        after :: () #expand #no_context { saved = v; }
        saved: int;
        {
            v :: 9;
            after();
            return 10*before() + saved;
        }
    }
}
#assert #run read() == 34;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn insertion_scope_ranks_borrowed_views_without_rebinding_the_target() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        "v :: 4; pick :: (x: int) -> int #no_context { return 4; }",
    );
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "Provider.jai";
read :: () -> int #no_context {
    v :: 3;
    pick :: (x: int) -> int #no_context { return 3; }
    q :: #code v;
    call :: #code pick(1);
    {
        using M;
        return 100*(#insert,scope(q) q) + 10*(#insert,scope() q) + (#insert,scope() call);
    }
}
#assert #run read() == 344;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn reexport_length_does_not_break_ties_between_peer_promotions() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        "pick :: (n: int) -> int #no_context {return 4;}",
    );
    scratch.file(
        "Mirror.jai",
        r#"using,only(pick) P :: #import,file "Provider.jai";"#,
    );
    scratch.file(
        "Other.jai",
        "pick :: (n: int) -> int #no_context {return 7;}",
    );
    for (provider, expression, expected) in [
        ("Provider", "return pick(1);", None),
        ("Other", "return pick(1);", Some("call is ambiguous")),
        (
            "Other",
            "p: (n:int) -> int #no_context = pick; return p(1);",
            Some("no unique pick overload"),
        ),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
A :: #import,file "Mirror.jai";
B :: #import,file "{provider}.jai";
read :: () -> int #no_context {{ using A; using B; {expression} }}
#assert #run read() == 4;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        if let Some(message) = expected {
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains(message)),
                "{:?}",
                checked.diagnostics()
            );
        } else {
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        }
    }
}

#[test]
fn for_selector_ranks_local_forward_and_imported_overloads() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", r#"
A :: struct { x: int; }
B :: struct { y: int; }
for_expansion :: (a: *A, body: Code, flags: For_Flags) #expand { `it := 1; `it_index := 0; #insert body; }
for_expansion :: (b: *B, body: Code, flags: For_Flags) #expand { `it := 2; `it_index := 0; #insert body; }
"#);
    let source = scratch.file("client.jai", r#"
visit :: () -> int {
    #import,file "Provider.jai";
    a: A;
    b: B;
    n: int = 0;
    for a { n += it; }
    {
        for a { n += 10*it; }
        for_expansion :: (a: *A, body: Code, flags: For_Flags) #expand { `it := 3; `it_index := 0; #insert body; }
        for b { n += 100*it; }
    }
    return n;
}
#assert #run visit() == 231;
"#);
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let source = scratch.file(
        "shadow.jai",
        r#"
#import,file "Provider.jai";
visit :: () { for_expansion := 5; a: A; for a {} }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("no applicable for expansion")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn baked_struct_fields_quote_syntax_and_forward_existing_code() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
Rule :: struct { left: Code; right: Code; extra: Code; }
get :: ($r: Rule) -> int #expand { return (#insert r.left) * 10 + (#insert r.right); }
width :: ($r: Rule) -> int #expand { return size_of(#insert r.left) + size_of(#insert r.right); }
visit :: () -> int {
    v := 5;
    q :: #code 8;
    other :: Rule.{(#code 1), (#code 2), (#code 3)};
    a := get({4, (#code 7), not_selected});
    if get({4, 7, item => unknown_predicate(item)}) != 47 return -1;
    b := get({right = q, left = v + 1, extra = 0});
    c := get({other.extra, 9, 0});
    return a + b + c + width({int, u8, 0});
}
#assert #run visit() == 163;
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_runtime_code_variable_is_not_a_baked_field_constant() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
Rule :: struct { a: Code; }
consume :: ($rule: Rule) #expand {}
main :: () { v := #code 4; consume({v}); }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(
        checked.diagnostics().iter().any(|d| d
            .message
            .contains("compile-time parameter requires a constant")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn ignored_code_does_not_resolve_ambiguous_promoted_fields() {
    let scratch = Scratch::new();
    let program = r#"A :: struct { n: int; }
B :: struct { n: int; }
Pair :: struct { using a: A; using b: B; }
ignore :: ($q: Code) #expand {}
main :: () { x: Pair; ignore(x.n); }
"#;
    let ignored = scratch.file("ignore.jai", program);
    let read = scratch.file("read.jai", &program.replace("ignore(x.n);", "_ := x.n;"));
    let config = stock_metaprogram_config();
    let checked = check_entry(&ignored, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    let checked = check_entry(&read, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("ambiguous promoted field")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn code_actual_preserves_lexical_code_fields_and_unchecked_syntax() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
Rule :: struct { capture: Code; n: int; }
Outer :: struct { inner: Rule; }
unwrap :: ($c: Code) -> int #expand { return #insert c; }
ignore :: ($c: Code) #expand {}
visit :: () -> int {
    v := 5;
    other :: Outer.{Rule.{(#code v + 1), 7}};
    ignore(no_such_call().field);
    ignore(other.no_such_field);
    { v := 10; return unwrap(other.inner.capture) * 10 + unwrap(other.inner.n); }
}
#assert #run visit() == 67;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn code_actual_quotes_an_overload_but_forwards_imported_code() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
C :: #code 42;
ov :: (x: int) {}
ov :: (x: string) {}
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "Provider.jai";
quote_only :: (c: Code) -> int #expand { return 1; }
take_code :: (c: Code) -> int #expand { return #insert c; }
visit :: () -> int { using M; return quote_only(ov) + take_code(C); }
#assert #run visit() == 43;
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn assembly_registers_do_not_require_unique_imported_values() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
ov :: (x: int) {}
ov :: (x: string) {}
rax :: (x: int) {}
rax :: (x: string) {}
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
visit :: () { #import,file "Provider.jai"; #asm { ov: gpr; mov.q ov, rax; } }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn reflected_results_give_literal_constants_a_concrete_signature() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
K :: 42;
read :: () -> type_of(K) #no_context { return K; }
probe :: () -> int #no_context {
    r := f();
    #insert "N :: 7; g :: () -> type_of(N) #no_context { return N; }";
    f :: () -> type_of(g()) #no_context { return g(); }
    return r;
}
#assert type_of(read()) == int;
#assert #run read() == 42;
#assert #run probe() == 7;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}
