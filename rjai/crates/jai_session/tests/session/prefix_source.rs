//! A producer reads the lexical contributions of selected source, not merely
//! the import syntax or the bindings visible when the consumer first parked.

use super::*;

#[test]
fn selected_branch_provides_its_alias_constant_and_promotion() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42;");
    for (mode, value) in [("", "M.v"), ("", "x"), ("#expand", "v"), ("#expand", "x")] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
v :: 3;
read :: () -> int #no_context {{
    first := g();
    if v != 3 return -1;
    #if true {{ x :: 42; using M :: #import,file "A.jai"; }}
    g :: () -> int #no_context {mode} {{ return {value}; }}
    return first;
}}
#assert #run read() == 42;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{mode} {value}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn selected_constants_govern_nested_import_selection() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r#"
enabled :: true;
v :: 3;
read :: () -> int #no_context {
    first := g();
    #if true { enabled :: false; #if enabled { #import,file "never.jai"; } }
    g :: () -> int #no_context #expand { return v; }
    return first;
}
#assert #run read() == 3;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 1);
}

#[test]
fn early_import_actual_respects_later_runtime_storage_and_its_declared_type() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(n: int); result :: n;");
    for (storage, argument, valid) in [
        ("seed := 42;", "seed", false),
        ("seed: u16;", "size_of(seed)", true),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
seed :: 3;
main :: () {{
    value := P.result;
    {storage}
    P :: #import,file "P.jai"({argument});
    #assert P.result == 2;
}}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        if valid {
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        } else {
            assert!(
                checked.diagnostics().iter().any(|d| d
                    .message
                    .contains("module argument cannot read a runtime value")),
                "{:?}",
                checked.diagnostics()
            );
        }
    }
}

#[test]
fn a_later_selection_can_demand_an_earlier_selected_constant() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r#"
enabled :: true;
v :: 3;
read :: () -> int #no_context {
    first := g();
    #if true { enabled :: false; }
    #if enabled { #import,file "never.jai"; }
    g :: () -> int #no_context #expand { return v; }
    return first;
}
#assert #run read() == 3;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 1);
}

#[test]
fn an_early_promoted_import_cannot_capture_an_outer_constant_through_storage() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(n: int); result :: n;");
    let source = scratch.file(
        "main.jai",
        r#"
seed :: 3;
read :: () -> int #no_context {
    first := g();
    seed := 42;
    using P :: #import,file "P.jai"(seed);
    g :: () -> int #no_context #expand {return result;}
    return first;
}
#assert #run read() == 3;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked.diagnostics().iter().any(|d| d
            .message
            .contains("module argument cannot read a runtime value")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn forward_procedures_observe_promoted_static_declarations() {
    let scratch = Scratch::new();
    for (mode, view) in [
        ("", "U: S; using U;"),
        ("#expand", "U: S; using U;"),
        ("#expand", "using S;"),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
S :: struct {{v :: 50;}}
v :: 3;
read :: () -> int #no_context {{
    first := g();
    {view}
    g :: () -> int #no_context {mode} {{return v;}}
    return first;
}}
#assert #run read() == 50;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{mode} {view}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn forward_using_projects_declared_storage_before_its_initializer() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "S :: struct {v :: 4;}");
    for view in [
        "U: S = .{}; using U;",
        "using U: S;",
        "U: *S; using U;",
        "using,only(v) U: *S;",
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
v :: 2;
read :: () -> int #no_context {{
    first := g();
    using,only(S) M;
    {view}
    g :: () -> int #no_context #expand {{return v;}}
    return first*10 + v;
}}
#assert #run read() == 44;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{view}: {:?}", checked.diagnostics());
    }
}

#[test]
fn projected_storage_shadows_outer_values_but_only_supplies_a_type() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4;");
    for (outer, storage, condition, valid) in [
        ("x: u8;", "x: u16;", "size_of(x) == 2", true),
        ("x :: true;", "x: bool;", "x", false),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
{outer}
v :: 2;
read :: () -> int #no_context {{
    first := g();
    {storage}
    #if {condition} {{using,only(v) M;}}
    g :: () -> int #no_context #expand {{return v;}}
    return first*10 + v;
}}
#assert #run read() == 44;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        if valid {
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        } else {
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains("cannot read a runtime value")),
                "{:?}",
                checked.diagnostics()
            );
        }
    }
}

#[test]
fn early_expansion_queries_definition_storage_without_borrowing_a_future_slot() {
    let scratch = Scratch::new();
    for prefix in ["x: u8 = 1;", "using V; x: u8 = 1;", "x: u8 = 1; using V;"] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
x: u64;
V :: struct {{ A :: 3; }}
main :: () {{
    f();
    {prefix}
    f :: () #expand {{ #assert size_of(x) == 1; }}
    f();
}}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{prefix}: {:?}", checked.diagnostics());
    }
    let source = scratch.file(
        "main.jai",
        r#"
x :: 5;
main :: () {
    f();
    x: u8 = 1;
    f :: () #expand { copy := x; }
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("cannot read a runtime value")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn a_detached_reader_can_demand_a_later_constant_in_the_projected_splice() {
    let scratch = Scratch::new();
    for (splice, result, value) in [
        (
            "g :: () -> type_of(K) #no_context {return K;} K :: cast(int) 42;",
            "type_of(g())",
            "g()",
        ),
        ("C :: #code K; K :: cast(int) 42;", "C.type", "42"),
        (
            "g :: () -> T #no_context {return .{42};} T :: struct {x: int;}",
            "type_of(g().x)",
            "g().x",
        ),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r##"
K :: false;
probe :: () -> int #no_context {{
    r := f();
    #insert "#if false {{ K :: missing; }} dormant :: () -> type_of(missing) #no_context {{return missing;}}";
    #insert "{splice}";
    f :: () -> {result} #no_context {{return {value};}}
    return r;
}}
#assert #run probe() == 42;
"##
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{splice}: {:?}", checked.diagnostics());
    }
}

#[test]
fn forward_guard_queries_cast_type_without_advancing_runtime_initializer() {
    let scratch = Scratch::new();
    for initializer in [
        "other: u8 = tick(*order);",
        "other := cast(u8) tick(*order);",
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
S :: struct {{ int :: u16; }}
tick :: (order: *s64) -> u8 #no_context {{
    order.* = order.* * 10 + 2;
    return 7;
}}
read :: () -> s64 #no_context {{
    order: s64;
    first := g(*order);
    {initializer}
    #if size_of(type_of(other)) == 1 {{ using S; }}
    g :: (order: *s64) -> int #no_context {{
        order.* = order.* * 10 + 1;
        return 1;
    }}
    return size_of(type_of(first))*1000 + order*10 + cast(s64) other;
}}
#assert #run read() == 2127;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{initializer}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn forward_guard_queries_cast_type_without_advancing_initializer_directive() {
    let scratch = Scratch::new();
    for initializer in [
        "other: u8 = #run init();",
        "other := cast(u8) (#run init());",
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
S :: struct {{ int :: u16; }}
order: s64;
init :: () -> u8 #no_context {{ order = order*10 + 2; return 7; }}
guard :: () -> bool #no_context {{ order = order*10 + 1; return true; }}
read :: () -> s64 #no_context {{
    first := g();
    {initializer}
    #if size_of(type_of(other)) == 1 && #run guard() {{ using S; }}
    g :: () -> int #no_context {{ return 1; }}
    return size_of(type_of(first))*1000 + order*10 + cast(s64) other;
}}
#assert #run read() == 2127;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{initializer}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn failed_import_reports_the_argument_once_even_with_a_parked_header() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(n: int); result :: n;");
    let program = r#"seed :: 3;
read :: () -> int #no_context {
    first := g();
    seed := 42;
    using P :: #import,file "P.jai"(seed);
    g :: () -> int #no_context #expand {return result;}
    return first;
}
#assert #run read() == 3;
"#;
    let source = scratch.file("main.jai", program);
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let [error] = checked.diagnostics() else {
        panic!("{:?}", checked.diagnostics());
    };
    assert!(
        error
            .message
            .contains("module argument cannot read a runtime value")
    );
    let (file, range) = error.location.unwrap();
    let start = program.rfind("seed").unwrap();
    assert_eq!(checked.source_path(file), Some(source.as_path()));
    assert_eq!(range, jai_base::TextRange::new(start, start + 4));
}
