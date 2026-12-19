//! A filtered view cannot force its own guard through an unrelated name.

use super::*;

#[test]
fn excluded_forward_reads_keep_the_already_open_view() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42; other :: 1;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "A.jai";
v :: 3;
read :: () -> int #no_context {
    using,only(v) M;
    first := K;
    #if size_of(type_of(first)) == 8 { using,except(v) M; }
    K :: v;
    return first + other;
}
expand_read :: () -> int #no_context {
    first := g();
    #if size_of(type_of(first)) == 8 { using,only(other) M; }
    else { using,only(missing) M; }
    g :: () -> int #no_context #expand { return v; }
    return first + other;
}
default_read :: () -> int #no_context {
    first := g();
    #if size_of(type_of(first)) == 8 { using,only(other) M; }
    g :: (x: int = v) -> int #no_context { return x + other; }
    return first;
}
#assert #run read() == 43;
#assert #run expand_read() == 4;
#assert #run default_read() == 4;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn an_import_argument_excluded_by_its_own_view_does_not_depend_on_it() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(n: int); result :: n;");
    let source = scratch.file(
        "client.jai",
        r#"
seed :: 42;
main :: () {
    using,only(result) P;
    P :: #import,file "P.jai"(seed);
    #assert P.result == 42;
    #assert result == 42;
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn an_excluded_read_does_not_skip_filter_validation() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "A.jai";
v :: 3;
main :: () {
    first := K;
    #if size_of(type_of(first)) == 8 { using,only(missing) M; }
    K :: v;
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("does not export missing")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn a_view_excluded_by_name_cannot_advance_a_shared_effect() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; flag :: 8;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "M.jai";
v :: 2;
trace: int;
touch :: (n:int)->bool #no_context {trace=trace*10+n; return true;}
record :: ()->int #no_context {return trace;}
read :: () -> int #no_context {
    first := g();
    using M;
    #run touch(1);
    #if #run touch(2) {using,only(flag) M;}
    #run touch(3);
    #assert (#run record()) == 123;
    g :: () -> int #no_context #expand {return v;}
    return first*10 + v;
}
#assert #run read() == 44;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_splice_has_one_identity_across_early_and_ordinary_reads() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; flag :: 8;");
    let source = scratch.file(
        "client.jai",
        r##"
M :: #import,file "M.jai";
count: int;
touch :: ()->bool #no_context {count+=1;return true;}
record :: ()->int #no_context {return count;}
read :: () -> int #no_context {
    first := g();
    using,only(flag) M;
    #insert "#if #run touch() {using,only(v) M;}";
    g :: () -> int #no_context #expand {return v;}
    #assert (#run record()) == 1;
    return first*10 + v;
}
#assert #run read() == 44;
"##,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn only_the_selected_arms_lexical_inputs_can_advance_a_guard() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; flag :: 8;");
    let arms = "{using,except(flag) M;} else {#if flag == 8 {using,only(v) M;}}";
    let cases = "== {
        case 1; using,only(v) M;
        case 2; #through;
        case; #if flag == 8 {using,only(v) M;}
    }";
    for (guard, body, trace) in [
        ("M.flag == 8", arms, 123),
        ("take", arms, 123),
        ("!take", arms, 213),
        ("1", cases, 123),
        ("2", cases, 213),
        ("3", cases, 213),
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
    take :: true;
    first := g();
    #run touch(1);
    #if #run touch(2) {{using,only(flag) M;}}
    #if {guard} {body}
    #run touch(3);
    #assert (#run record()) == {trace};
    g :: () -> int #no_context #expand {{return v;}}
    return first*10 + v;
}}
#assert #run read() == 44;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{guard}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_using_declaration_contributes_both_the_binding_and_its_filtered_view() {
    let scratch = Scratch::new();
    for (view, read, expected) in [
        ("using Alias :: S;", "v", 44),
        ("using Alias :: struct { v :: 4; }", "v", 44),
        (
            "#if true { using,only(other) Alias :: S; }",
            "Alias.v + v",
            62,
        ),
        (
            "#if size_of(type_of(first)) == 8 { using,except(v) Alias :: S; }",
            "v",
            22,
        ),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
S :: struct {{ v :: 4; other :: 1; }}
v :: 2;
read :: () -> int #no_context {{
    first := g();
    {view}
    g :: () -> int #no_context #expand {{ return {read}; }}
    return first*10 + v;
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
fn demanding_the_alias_does_not_open_its_view_or_repeat_its_initializer() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
S :: struct(n: int) { v :: n; }
v :: 2;
count: int;
once :: () -> int #no_context { count += 1; return 4; }
record :: () -> int #no_context { return count; }
read :: () -> int #no_context {
    first := Alias.v;
    if v != 2 return -1;
    second := g();
    using,only(v) Alias :: S(#run once());
    g :: () -> int #no_context #expand { return v; }
    #assert (#run record()) == 1;
    return first*100 + second*10 + v;
}
#assert #run read() == 444;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_later_insertion_demands_its_operand_and_generated_guard_from_an_earlier_one() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r##"
probe :: () -> int #no_context {
    r := f();
    #insert "enabled :: true; C :: \"#if enabled { g :: () -> int #no_context {return 42;} }\";";
    #insert C;
    f :: () -> type_of(g()) #no_context {return g();}
    return r;
}
#assert #run probe() == 42;
main :: () {}
"##,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_guarded_view_depends_on_actual_exports_at_its_own_cut() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42;");
    for (before, width, value) in [
        ("using S;", 2, 42),
        ("#if true { int :: u16; }", 2, 42),
        (r#"#insert "int :: u16;";"#, 2, 42),
        (r#"#insert "M :: struct { v :: 43; }";"#, 8, 43),
        ("using,only(M) Providers;", 8, 43),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "A.jai";
Providers :: struct {{ M :: struct {{ v :: 43; }} }}
S :: struct {{ int :: u16; }}
read :: () -> int #no_context {{
    first := g();
    {before}
    #if size_of(type_of(first)) == {width} {{ using M; }}
    g :: () -> int #no_context {{ return 1; }}
    return size_of(type_of(first)) + v;
}}
#assert #run read() == {width} + {value};
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{before}: {:?}", checked.diagnostics());
    }
}

#[test]
fn an_open_view_with_no_matching_exports_does_not_advance_the_guard() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4;");
    for arm in ["using M;", "using,except(v) Alias :: S;"] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "M.jai";
S :: struct {{ v :: 4; other :: 1; }}
trace: int;
touch :: (n:int)->bool #no_context {{trace=trace*10+n; return true;}}
record :: ()->int #no_context {{return trace;}}
read :: () -> int #no_context {{
    first := g();
    #run touch(1);
    #if #run touch(2) {{ {arm} }}
    #run touch(3);
    #assert (#run record()) == 123;
    g :: () -> int #no_context {{return 1;}}
    return first;
}}
#assert #run read() == 1;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{arm}: {:?}", checked.diagnostics());
    }
}

#[test]
fn a_guard_reads_the_binding_at_its_own_position() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "int :: u16;");
    for middle in ["using,only(FLAG) Flags;", "#if true { FLAG :: true; }"] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "A.jai";
FLAG :: false;
Flags :: struct {{ FLAG :: true; }}
read :: () -> int #no_context {{
    first := g();
    #if FLAG {{ using M; }}
    {middle}
    #if FLAG {{ using M; }}
    g :: () -> int #no_context {{ return 1; }}
    return size_of(type_of(first));
}}
#assert #run read() == 2;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{middle}: {:?}", checked.diagnostics());
    }
}

#[test]
fn consecutive_unrelated_views_leave_both_effects_in_source_order() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 42;");
    scratch.file("B.jai", "other :: 5;");
    let source = scratch.file(
        "client.jai",
        r#"
A :: #import,file "A.jai";
B :: #import,file "B.jai";
trace: int;
touch :: (n:int)->bool #no_context {trace=trace*10+n; return true;}
record :: ()->int #no_context {return trace;}
read :: () -> int #no_context {
    first := g();
    #run touch(1);
    #if #run touch(2) {using A;}
    #if #run touch(3) {using B;}
    #run touch(4);
    #assert (#run record()) == 1234;
    g :: () -> int #no_context {return 1;}
    return first;
}
#assert #run read() == 1;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn an_import_argument_depends_only_on_a_selected_view_of_its_own_module() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "#module_parameters(n := 3)\nN :: n;");
    for guard in ["false", "OFF", "#run disabled()", "true"] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "A.jai"(n=#run read());
OFF :: false;
disabled :: () -> bool #no_context {{ return false; }}
read :: () -> s64 #no_context {{
    first := g();
    #if {guard} {{ using M; }}
    g :: () -> int #no_context {{return 1;}}
    return size_of(type_of(first));
}}
#assert M.N == 8;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        if guard == "true" {
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains("dependency cycle")),
                "{:?}",
                checked.diagnostics()
            );
        } else {
            assert!(checked.is_ok(), "{guard}: {:?}", checked.diagnostics());
        }
    }
}
