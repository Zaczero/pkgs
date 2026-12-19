//! A forward declaration sees the views at its definition, not at its first reader.

use super::*;

#[test]
fn forward_expansion_demands_selected_imports_without_advancing_its_caller() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42; other :: 1;");
    for (view, expected) in [
        ("using M;", 42),
        ("using,only(other) M;", 3),
        ("#if false { #import,file \"missing.jai\"; }", 3),
        ("#if true { using M; }", 42),
        ("M: S; using M;", 3),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "A.jai";
v :: 3;
S :: struct {{ field: int; }}
read :: () -> int #no_context {{
    first := g();
    if v != 3 return -1;
    {view}
    g :: () -> int #no_context #expand {{ return v; }}
    return first;
}}
#assert #run read() == {expected};
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{view}: {:?}", checked.diagnostics());
    }
}

#[test]
fn forward_defaults_and_headers_demand_only_the_declaring_level() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42; Box :: struct { value: int; }");
    let source = scratch.file(
        "client.jai",
        r#"
read :: () -> int #no_context {
    v :: 3;
    {
        first := g();
        if v != 3 return -1;
        using,only(v,Box) M :: #import,file "A.jai";
        g :: (x: int = v) -> Box #no_context { return .{x}; }
        return first.value;
    }
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn forward_header_admission_does_not_force_an_intervening_guard() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "A.jai";
v :: 3;
read :: () -> int #no_context {
    first := g();
    #if size_of(type_of(first)) == 8 { using M; }
    g :: () -> int #no_context { return v; }
    return first;
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn forward_constants_and_import_actuals_use_their_own_predecessor() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42;");
    scratch.file("P.jai", "#module_parameters(n: int); result :: n;");
    let source = scratch.file(
        "client.jai",
        r#"
v :: 3;
read :: () -> int #no_context {
    first := K;
    second := P.result;
    if v != 3 return -1;
    #import,file "A.jai";
    K :: v;
    P :: #import,file "P.jai"(v);
    return 100*first + second;
}
#assert #run read() == 4242;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn detached_calls_demand_siblings_in_their_defining_block() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42;");
    for (before, after) in [
        ("first := #run g();", ""),
        ("w := g(); first := #run g();", ""),
        ("first: int; { first = #run g(); }", ""),
        ("#if true { first := #run g(); }", ""),
        (
            "f :: () -> int #no_context { return g(); } first := #run f();",
            "",
        ),
        ("", "first := #run g();"),
        ("", "q :: #code g(); first := #insert q;"),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "A.jai";
v :: 3;
g :: () -> int #no_context {{ return 7; }}
read :: () -> int #no_context {{
    {before}
    if v != 3 return -1;
    using M;
    g :: () -> int #no_context {{ return v; }}
    unused :: () -> int #no_context {{ return unknown; }}
    {after}
    return first;
}}
#assert #run read() == 42;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{before}{after}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn forward_guard_runs_once_when_source_traversal_adds_an_unrelated_view() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; flag :: 8;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "M.jai";
v :: 2;
trace: int;
touch :: (n: int) -> bool #no_context { trace = trace*10 + n; return true; }
record :: () -> int #no_context { return trace; }
truth :: () -> bool #no_context { return true; }
read :: () -> int #no_context {
    digit :: 1;
    first := g();
    #if #run touch(2) { using,only(flag) M; }
    #if #run touch(digit) { using,only(v) M; }
    g :: () -> int #no_context #expand { return v; }
    #assert truth() && (#run touch(3));
    #assert (#run record()) == 123;
    return first;
}
#assert #run read() == 4;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn indexed_procedure_values_use_the_nearest_live_level() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
pick :: () -> int #no_context { return 11; }
read :: () -> int #no_context {
    first := pick;
    { nested :: pick; if nested() != 42 return -1; }
    { pick := 3; if pick != 3 return -2; }
    pick :: () -> int #no_context { return 42; }
    return first();
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn inferred_storage_cannot_select_an_arbitrary_indexed_overload() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
read :: () -> int #no_context {
    pick :: () -> int #no_context { return 42; }
    pick :: (x: int) -> int #no_context { return x; }
    first := pick;
    return first(3);
}
#assert #run read() == 3;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("`pick` is overloaded")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn local_aliases_retain_ranked_overloads_before_and_after_declaration() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
pick :: () -> int #no_context { return 11; }
read :: () -> int #no_context {
    before :: pick;
    pick :: () -> int #no_context { return 42; }
    pick :: (x: int) -> int #no_context { return x; }
    after :: pick;
    ptr: #type () -> int #no_context = after;
    if ptr() != 42 || after(13) != 13 return -1;
    return before(before());
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn detached_readers_share_the_family_across_forward_publication() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
read :: () -> int #no_context {
    early :: () -> int #no_context { return alias(); }
    saved := #run early();
    alias :: pick;
    pick :: () -> int #no_context { return 42; }
    pick :: (x: int) -> int #no_context { return x; }
    late :: () -> int #no_context { return alias(7); }
    if late() != 7 return -1;
    return saved;
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn forward_builtin_fallback_cannot_hide_a_selected_shadow() {
    let scratch = Scratch::new();
    for (guard, expected) in [("true", 2), ("size_of(type_of(first)) == 8", 8)] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
S :: struct {{ int :: u16; }}
read :: () -> int #no_context {{
    first := g();
    #if {guard} {{ using S; }}
    g :: () -> int #no_context {{ return 1; }}
    return size_of(type_of(first));
}}
#assert #run read() == {expected};
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        if guard == "true" {
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        } else {
            assert!(
                checked.diagnostics().iter().any(|d| d
                    .message
                    .contains("cannot read a runtime value before its declaration: first")),
                "{:?}",
                checked.diagnostics()
            );
        }
    }
}
