use super::*;

#[test]
fn early_expansion_reads_only_the_spliced_root_namespace() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4;");
    for (text, expected) in [
        ("x := first; using M;", 44),
        ("v :: 4;", 44),
        ("#if true { v :: 4; }", 44),
        ("#if true { flag :: 8; } #if flag == 8 { using M; }", 44),
        ("{ using M; }", 22),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
v :: 2;
read :: () -> int #no_context {{
    first := g();
    if v != 2 return -1;
    #insert "{text}";
    g :: () -> int #no_context #expand {{ return v; }}
    return first*10 + v;
}}
#assert #run read() == {expected};
main :: () {{}}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{text}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_generated_guard_demands_only_the_preceding_views_it_reads() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; flag :: 8;");
    for (local, text, expected) in [
        ("", "using,only(v) M;", 123),
        ("flag :: 7;", "#if flag == 7 {using,only(v) M;}", 123),
        ("", "#if flag == 8 {using,only(v) M;}", 213),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
v :: 2;
trace: int;
touch :: (n:int)->bool #no_context {{trace=trace*10+n; return true;}}
record :: ()->int #no_context {{return trace;}}
read :: () -> int #no_context {{
    {local}
    first := g();
    #run touch(1);
    #if #run touch(2) {{using,only(flag) M;}}
    #insert "{text}";
    #run touch(3);
    #assert (#run record()) == {expected};
    g :: () -> int #no_context #expand {{return v;}}
    return first*10 + v;
}}
#assert #run read() == 44;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{text}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_generated_guard_sees_selected_direct_names_before_prior_promotions() {
    let scratch = Scratch::new();
    scratch.file("N.jai", "flag :: 1;");
    scratch.file("M.jai", "v :: 4; flag :: 8;");
    for (before, after) in [("using N;", ""), ("", "using N;")] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r##"
N :: #import,file "N.jai";
M :: #import,file "M.jai";
v :: 2;
read :: () -> int #no_context {{
    {before}
    first := g();
    {after}
    #if true {{flag :: 8;}}
    #insert "#if flag == 8 {{using,only(v) M;}}";
    g :: () -> int #no_context #expand {{return v;}}
    return first*10 + v;
}}
#assert #run read() == 44;
"##
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{before}/{after}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn a_selected_or_revisited_insert_runs_its_guard_once() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; flag :: 8;");
    for (open, close, before, after) in [
        ("", "", "first := K + g();", ""),
        ("#if true {", "}", "first := K + g();", ""),
        ("", "", "first := a;", "g();"),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r##"
M :: #import,file "M.jai";
v :: 2;
count: int;
touch :: ()->bool #no_context {{count+=1;return true;}}
record :: ()->int #no_context {{return count;}}
read :: () -> int #no_context {{
    a := h(); {before}
    {open} using,only(flag) M; {after}
    #insert "#if #run touch() {{using,only(v) M;}}"; {close}
    K :: 0;
    h :: () -> int #no_context #expand {{return v;}}
    g :: () -> int #no_context #expand {{return v;}}
    #assert (#run record()) == 1;
    return a*100 + first*10 + v;
}}
#assert #run read() == 444;
"##
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{open}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_temporary_statement_index_retains_its_local_procedures() {
    let scratch = Scratch::new();
    for provider in [
        r#"#insert "helper :: () -> int #no_context {return 4;}";"#,
        "#if true {helper :: () -> int #no_context {return 4;}}",
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
helper :: () -> int #no_context {{return 2;}}
read :: () -> int #no_context {{
    first :: #run g();
    {provider}
    g :: () -> int #no_context {{return helper();}}
    return first*10 + helper();
}}
#assert #run read() == 44;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{provider}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_forward_type_query_observes_the_local_aggregate() {
    let scratch = Scratch::new();
    for provider in [
        "T :: struct { inner: u64; }",
        "#if true { T :: struct { inner: u64; } }",
        r#"#insert "T :: struct { inner: u64; }";"#,
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
T :: struct {{ outer: u8; }}
probe :: () -> int #no_context {{
    r := #run f();
    {provider}
    f :: () -> int #no_context {{ return size_of(T); }}
    return r;
}}
#assert (#run probe()) == 8;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{provider}: {:?}", checked.diagnostics());
    }
}

#[test]
fn an_inserted_condition_can_read_a_name_absent_from_its_tokens() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r##"
flag :: false;
V :: struct { flag :: true; }
K :: 999;
probe :: () -> int #no_context {
    r := #run f();
    using,only(flag) V;
    #if #insert "flag" { K :: 1; }
    f :: () -> int #no_context { return K; }
    return r;
}
#assert (#run probe()) == 1;
"##,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_projected_sibling_can_demand_another_after_its_block_is_gone() {
    let scratch = Scratch::new();
    let body =
        "g :: () -> type_of(h()) #no_context {return h();} h :: () -> int #no_context {return 42;}";
    for provider in [
        format!("#if true {{ {body} }}"),
        format!(r#"#insert "{body}";"#),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
h :: () -> int #no_context {{return 999;}}
probe :: () -> int #no_context {{
    r := f();
    {provider}
    #if size_of(type_of(r)) == 0 {{ h :: () -> int #no_context {{return 777;}} }}
    f :: () -> type_of(g()) #no_context {{return g();}}
    return r;
}}
#assert #run probe() == 42;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{provider}: {:?}", checked.diagnostics());
    }
}

#[test]
fn selected_signature_does_not_read_the_procedure_body() {
    let scratch = Scratch::new();
    let body = "g :: () -> int #no_context {return v;}";
    for provider in [
        format!("#if true {{ {body} }}"),
        format!("#if true {body}"),
        format!(r#"#if true {{ #insert "{body}"; }}"#),
        format!(r#"#insert "{body}";"#),
        format!(r#"#insert "using,only(v) M; {body}";"#),
    ] {
        scratch.file("M.jai", "v :: 999;");
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
read :: () -> int #no_context {{
    first := f();
    #if size_of(type_of(first)) == 8 {{v :: 42;}}
    {provider}
    f :: () -> type_of(g()) #no_context {{return 1;}}
    return first + g();
}}
#assert #run read() == 43;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{provider}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_direct_sibling_request_does_not_open_a_provider_of_its_name() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "h :: () -> u8 #no_context {return 0;}");
    let body =
        "g :: () -> type_of(h) #no_context {return h;} h :: () -> int #no_context {return 42;}";
    for provider in [
        format!("#if true {{ {body} }}"),
        format!(r#"#insert "{body}";"#),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
probe :: () -> int #no_context {{
    r := f();
    #if size_of(type_of(r)) == 8 {{using,only(h) M;}}
    {provider}
    f :: () -> type_of(g()()) #no_context {{return 1;}}
    return r + g()();
}}
#assert #run probe() == 43;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{provider}: {:?}", checked.diagnostics());
    }
}

#[test]
fn projected_declarations_read_annotations_but_not_field_labels() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "h :: u8; v :: 11; T :: int;");
    let body = "g :: () -> h #no_context {return .{K};} h :: struct {v:int;} K : T : 42;";
    for provider in [
        format!("#if true {{ {body} }}"),
        format!(r#"#insert "{body}";"#),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
probe :: () -> int #no_context {{
    r := f();
    #if size_of(type_of(r)) == 8 {{using,only(h,v) M;}}
    using,only(T) M;
    {provider}
    f :: () -> type_of(g().v + K) #no_context {{return 1;}}
    return r + g().v;
}}
#assert #run probe() == 43;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{provider}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_projected_using_declaration_reads_its_own_predecessor() {
    let scratch = Scratch::new();
    scratch.file("Types.jai", "T :: int;");
    let body =
        "using,only(T) Types; using h :: struct {v:T;} g :: () -> h #no_context {return .{42};}";
    for provider in [
        format!("#if true {{ {body} }}"),
        format!(r#"#insert "{body}";"#),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
Types :: #import,file "Types.jai";
probe :: () -> int #no_context {{
    r := f();
    {provider}
    f :: () -> type_of(g().v) #no_context {{return 1;}}
    return r + g().v;
}}
#assert #run probe() == 43;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{provider}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_targeted_insertion_publishes_its_initial_declaration_position() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r#"
x :: 42;
probe :: () -> int #no_context {
    q :: #code x;
    r := f();
    #insert,scope(q) "g :: () -> int #no_context {return x;}";
    f :: () -> type_of(g()) #no_context {return 1;}
    return r + g();
}
#assert #run probe() == 43;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}
