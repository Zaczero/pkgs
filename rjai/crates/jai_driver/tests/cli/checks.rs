//! Static check policy crosses the same Compiler boundary as real build files.
use super::*;

fn check_unused(root: &TestRoot, setting: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .env("JAI_CHECK_UNUSED", setting)
        .args(["check", "main.jai", "--color=never"])
        .output()
        .unwrap()
}

#[test]
fn check_unused_follows_nested_program_declarations() {
    let root = TestRoot::new("unused-nested");
    fs::write(
        root.join("main.jai"),
        "#load \"helpers.jai\"; main :: () {}\n",
    )
    .unwrap();
    for source in [
        "outer :: () { #if true { bad :: () { missing_nested(); } } }",
        "S :: struct { #if true { T :: struct { bad :: () { missing_nested(); } } } }",
        "outer :: () { S :: struct { bad :: () { missing_nested(); } } }",
        "S :: struct { p: *struct { bad :: () { missing_nested(); } }; }",
        "outer :: (p: *struct { bad :: () { missing_nested(); } }) {}",
        "P :: *struct { bad :: () { missing_nested(); } };",
        "outer :: () { f := () { bad :: () { missing_nested(); } }; }",
    ] {
        fs::write(root.join("helpers.jai"), source).unwrap();
        assert_success(&check_unused(&root, "0"));
        let output = check_unused(&root, "1");
        let err = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{source}: {err}");
        assert!(
            err.contains("undeclared name missing_nested"),
            "{source}: {err}"
        );
    }
}

#[test]
fn check_unused_respects_selection_templates_and_imports() {
    let root = TestRoot::new("unused-selection");
    fs::write(
        root.join("unused.jai"),
        r#"
Broken :: struct { bad :: () { missing_library(); } }
selected :: () { v: Broken; bad :: () { missing_library(); } }
"#,
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
M :: #import,file "unused.jai";
S :: struct {
    #if false { bad :: () { inactive(); } }
    generic :: (x: $T) { dependent(x); }
}
Box :: struct(N: int) { data: [N]u8; deferred :: () { not_selected(); } }
main :: () {
    v: Box(2);
    #if false { bad :: () { inactive(); } }
    generic :: (x: $T) { dependent(x); }
    early :: () { later(); }
    later :: () {}
    M.selected();
}
"#,
    )
    .unwrap();
    assert_success(&check_unused(&root, "1"));
}

#[test]
fn check_unused_does_not_follow_descendants_of_specializations() {
    let root = TestRoot::new("unused-specialization");
    // Force the inner shapes and nested callable bodies by ordinary use. An
    // unwanted demand would fail an assertion here; a recursive call using
    // N + 1 in its place could produce an unbounded chain of specializations.
    fs::write(
        root.join("main.jai"),
        r#"
Box :: struct(N: int) {
    Inner :: struct { unused :: () { #assert N != 0; } }
    item: Inner;
    p: *struct { unused :: () { #assert N != 0; } };
}
foo :: ($N: int) {
    Inner :: struct { unused :: () { #assert N != 0; } }
    x := size_of(Inner);
    used :: () { unused :: () { #assert N != 0; } }
    used();
    callback := () { unused :: () { #assert N != 0; } };
}
main :: () { x := size_of(Box(0)); foo(0); }
"#,
    )
    .unwrap();
    assert_success(&check_unused(&root, "1"));
}

#[test]
fn static_check_policy_is_workspace_local() {
    let root = TestRoot::new("static-check-policy");
    fs::write(root.join("build.jai"),r#"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    if compiler_get_check_mode(w, "format_string") != .ERROR compiler_report("wrong default");
    if compiler_get_check_mode(w, "format_string", true) != .OFF compiler_report("checked imports");
    compiler_set_check_mode(w, "format_string", .WARNING, true);
    if compiler_get_check_mode(w, "format_string", true) != .WARNING compiler_report("ignored imported_modules");
    compiler_set_check_mode(w, "return_local_address", .OFF);
    if compiler_get_check_mode(w, "return_local_address") != .OFF compiler_report("ignored mode");
    if compiler_get_check_mode(0, "return_local_address") != .WARNING compiler_report("changed parent");
    compiler_destroy_workspace(w);
}
"#).unwrap();
    assert_success(&jai(&root, &[
        "check",
        "build.jai",
        "-check",
        "format_string=error",
    ]));
    let error = jai(&root, &["check", "build.jai", "-check", "typo=error"]);
    assert!(!error.status.success());
    assert!(String::from_utf8_lossy(&error.stderr).contains("unknown check `typo`"));
}

#[test]
fn checked_calls_retain_selected_signature_sorted_actuals_and_typed_nodes() {
    let root = TestRoot::new("checked-call");
    fs::write(root.join("build.jai"),r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o,w);
    compiler_begin_intercept(w, Intercept_Flags.SKIP_IMPORTS | .SKIP_PROCEDURE_HEADERS | .SKIP_STRUCTS | .SKIP_OTHERS | .BATCH_TYPECHECKED);
    add_build_string(#string CODE
sink :: (a: int) {}
sink :: (fmt: string, args: ..Any, log := false) {} @PrintLike
main :: () {
    sink("%", 1);
    sink("%", 2, log=true);
}
CODE
    , w);
    count := 0;
    while true {
        m := compiler_wait_for_message();
        if m.kind == .COMPLETE break;
        if m.kind != .TYPECHECKED continue;
        tc := cast(*Message_Typechecked)m;
        if tc.procedure_headers.count != 0 compiler_report("unexpected header event");
        for entry: tc.all {
            n := entry.expression;
            if n.kind != .PROCEDURE_CALL continue;
            c := cast(*Code_Procedure_Call)n;
            h := cast(*Code_Procedure_Header)c.resolved_procedure_expression;
            if !h || h.name != "sink" || h.notes.count != 1 || h.notes[0].text != "PrintLike" compiler_report("wrong callee");
            if !h.type || !h.arguments[0].type_inst.result || h.arguments[0].type_inst.result.type != .STRING compiler_report("untyped header");
            if c.arguments_sorted.count != 3 || c.arguments_sorted[0] != c.arguments_unsorted[0].expression || c.arguments_sorted[1] || !c.arguments_sorted[2] compiler_report("wrong argument order");
            if !c.arguments_sorted[0].type || c.arguments_sorted[0].type.type != .STRING compiler_report("untyped actual");
            if count == 0 && c.arguments_sorted[2] != h.arguments[2].expression compiler_report("lost default");
            if count == 1 && c.arguments_sorted[2] != c.arguments_unsorted[2].expression compiler_report("lost named argument");
            count += 1;
        }
    }
    compiler_end_intercept(w);
    if count != 2 compiler_report("missing or duplicated calls");
}
"##).unwrap();
    assert_success(&jai(&root, &["meta", "build.jai"]));
}

#[test]
fn checked_calls_project_only_the_captured_formals_of_the_selected_provider() {
    let root = TestRoot::new("checked-provider");
    fs::write(
        root.join("callback.jai"),
        r#"Callback :: #type (key: int, message: string = "annotation");
Report :: #type (n: int, total: int = n + 1, loc: Source_Code_Location = #caller_location,
                 call: Code = #caller_code);"#,
    )
    .unwrap();
    fs::write(
        root.join("build.jai"),
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o,w);
    compiler_begin_intercept(w, Intercept_Flags.SKIP_IMPORTS | .SKIP_PROCEDURE_HEADERS | .SKIP_STRUCTS | .SKIP_OTHERS | .BATCH_TYPECHECKED);
    add_build_file("callback.jai", w);
    add_build_string(#string CODE
emit :: ($$left: int, $$right: int, text: string = "default") {} @Marker
receive :: (value: int, sum: int, source: Source_Code_Location, body: Code) {}
apply :: (f: $Procedure) {}
identity :: (x: $T) -> T { return x; }
baked :: #bake_arguments emit(left = 1);
discard :: ($$_: string, a: int, b: int, _: string = "survivor", n: int = 0) {} @Free
partial :: #bake_arguments discard(a = 1);
trimmed :: #bake_arguments partial(b = 2);
main :: () {
    key: int = 3;
    emit(1, key);
    baked(key);
    one : Callback : #procedure_of_call(emit(1, key, "sample"));
    two : Callback : #procedure_of_call(emit(key, 2, "sample"));
    alias :: one;
    alias(message = "first", key = key);
    two(message = "second", key = key);
    alias(key = key);
    report : Report : receive;
    report(key);
    apply(identity);
    reduced :: #procedure_of_call(trimmed("captured", "sample", key));
    reduced("actual");
}
CODE
    , w);
    seen := 0;
    while true {
        m := compiler_wait_for_message();
        if m.kind == .COMPLETE break;
        if m.kind != .TYPECHECKED continue;
        tc := cast(*Message_Typechecked)m;
        for entry: tc.all {
            n := entry.expression;
            if n.kind != .PROCEDURE_CALL continue;
            c := cast(*Code_Procedure_Call)n;
            if c.arguments_unsorted.count == 3 continue; // unevaluated samples
            if !c.procedure_expression || c.procedure_expression.kind != .IDENT compiler_report("missing callee");
            name := (cast(*Code_Ident)c.procedure_expression).name;
            h := cast(*Code_Procedure_Header)c.resolved_procedure_expression;
            if name == "reduced" {
                if !h || h.name != "discard" || h.arguments.count != 2 compiler_report("lost reduced header");
                if h.notes.count != 0 compiler_report("retargeted Free");
                value := h.arguments[0].expression;
                if !value || (cast(*Code_Literal)value)._string != "survivor" compiler_report("wrong discarded formal");
                seen |= 128;
                continue;
            }
            if name == "apply" {
                if !h || h.name != "apply" || c.arguments_sorted.count != 1 || c.arguments_sorted[0] != c.arguments_unsorted[0].expression compiler_report("lost template actual");
                seen |= 16;
                continue;
            }
            if name == "report" {
                if !h || h.name != "receive" || c.arguments_sorted.count != 4 compiler_report("lost annotated call");
                total := c.arguments_sorted[1];
                loc := c.arguments_sorted[2];
                if !total || total.kind != .BINARY_OPERATOR || !loc || loc.kind != .DIRECTIVE_LOCATION compiler_report("lost annotated recipe or caller location");
                if !(cast(*Code_Directive_Location)loc).is_caller_location compiler_report("wrong location directive");
                code := c.arguments_sorted[3];
                if !code || !code.enclosing_load || code.enclosing_load.from_a_string || code.l0 != loc.l0 + 1 compiler_report("lost caller code syntax");
                seen |= 32;
                continue;
            }
            if !h || h.name != "emit" || h.notes.count != 1 || h.notes[0].text != "Marker" compiler_report("lost provider");
            width := ifx name == "emit" then 3 else 2;
            if !h.type || (cast(*Type_Info_Procedure)h.type).argument_types.count != width compiler_report("wrong signature");
            if h.arguments.count != width || c.arguments_sorted.count != width compiler_report("wrong formal count");
            text := h.arguments[width - 1];
            if text.name != "text" || !text.type_inst.result || text.type_inst.result.type != .STRING compiler_report("descriptor on wrong formal");
            first := ifx (name == "emit" || name == "two") then "left" else "right";
            if h.arguments[0].name != first compiler_report("wrong capture mask");
            if name == "emit" || name == "baked" {
                if !text.expression || c.arguments_sorted[width - 1] != text.expression compiler_report("lost default");
                for i: 0..width - 2 if c.arguments_sorted[i] != c.arguments_unsorted[i].expression compiler_report("shifted actual");
                if name == "emit" seen |= 1; else seen |= 2;
            } else if name == "alias" && c.arguments_unsorted.count == 1 {
                selected := c.arguments_sorted[1];
                if !selected || selected == text.expression || selected.kind != .LITERAL compiler_report("wrong annotation default");
                if !text.expression || (cast(*Code_Literal)text.expression)._string != "default" compiler_report("rewrote provider");
                literal := cast(*Code_Literal) selected;
                if literal.value_type != .STRING || literal._string != "annotation" compiler_report("lost annotation syntax");
                if !selected.enclosing_load || selected.enclosing_load.workspace != w || selected.enclosing_load.from_a_string compiler_report("wrong default origin");
                seen |= 64;
            } else {
                if c.arguments_sorted[0] != c.arguments_unsorted[1].expression || c.arguments_sorted[1] != c.arguments_unsorted[0].expression compiler_report("wrong named actuals");
                if name == "alias" seen |= 4; else if name == "two" seen |= 8;
            }
        }
    }
    compiler_end_intercept(w);
    if seen != 255 compiler_report("missing call");
}
"##,
    )
    .unwrap();
    assert_success(&jai(&root, &["meta", "build.jai"]));
}

#[test]
fn stock_check_uses_workspace_policy_and_authored_sites() {
    let root = TestRoot::new("stock-check");
    fs::write(
        root.join("build.jai"),
        r##"
#import "Compiler";
Check :: #import "Check";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o,w);
    checker := Check.check_options(w);
    compiler_begin_intercept(w, Check.check_intercept_flags(w, *checker));
    add_build_file("main.jai",w);
    while true {
        m := compiler_wait_for_message();
        if m.kind == .COMPLETE break;
        Check.check_message(w, *checker, m);
    }
    compiler_end_intercept(w);
}
"##,
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
Flags :: enum_flags { NONE :: 0; A; }
skip_one :: () { print("%3",1); if true defer print("hello"); } @NoCheck(format_string)
skip_all :: () { print("%3",1); if true defer print("hello"); } @NoCheck
main :: () {
    skip_one(); skip_all();
    if true { defer print("ok"); }
    f := Flags.A;
    if f & .NONE print("bad");
    if f & .A print("ok");
    if f & 0 print("bad");
    if 0 & f print("bad");
    while Flags.NONE & f break;
    while f & Flags.NONE break;
    while f & Flags.A break;
    n := 1;
    if n & 0 print("not flags");
    print("%%",1);
    print("%3",1);
    print("%1 %1",1);
    print("%2 %1",1,2);
    print("\\%");
    print("%",1,to_standard_error=true);
    print("%",1,2);
    x:=tprint("%3",1); @NoCheck(format_string)
}
"#,
    )
    .unwrap();
    let output = jai(&root, &["meta", "build.jai", "-no_color"]);
    assert_success(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    for (name, count) in [
        ("[format_string]", 3),
        ("[immediate_defer]", 1),
        ("[enum_flags_zero_mask]", 5),
    ] {
        assert_eq!(stderr.matches(name).count(), count, "{stderr}");
    }
    for part in [
        "literal percent",
        "references argument 3",
        "requires 1 argument, got 2",
        "main.jai:10,12:",
    ] {
        assert!(stderr.contains(part), "{stderr}");
    }
}

#[test]
fn explicit_check_overrides_program_mode() {
    let root = TestRoot::new("check-overrides");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic"; main :: () { if true defer print("%3", 1); }"#,
    )
    .unwrap();
    let output = jai(&root, &[
        "build",
        "main.jai",
        "-check",
        "immediate_defer=error",
        "+Check",
        "immediate_defer=off",
        "format_string=error",
    ]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && stderr.contains("[format_string]")
            && !stderr.contains("[immediate_defer]"),
        "{stderr}"
    );
}

#[test]
fn static_checks_use_resolved_storage_and_selected_conversions() {
    let root = TestRoot::new("static-check-warnings");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
S :: struct { x: int; }
loops :: () {
    ys: [2]int;
    for ys it += 1;
}
f :: () -> *int { x := 1; return *x; }
a :: () -> Any { x := 1; return x; }
v :: () -> []int { x: [2]int; return x; }
g: *int;
outp :: (p: **int) { x := 1; g = *x; p.* = *x; }
gs: string;
main :: () {
    s := tprint("hi %",1);
    reset_temporary_storage();
    print("%",s);
    gs = tprint("hi %",1);
    free(tprint("hi %",1));
}
"#,
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai", "--diagnostics-jsonl-v1"]);
    assert_success(&output);
    let json = String::from_utf8(output.stdout).unwrap();
    for (name, count) in [
        ("for_value_mutation", 1),
        ("return_local_address", 5),
        ("temp_storage_misuse", 3),
    ] {
        let actual = json
            .lines()
            .filter(|line| {
                line.contains("\"role\":\"primary\"")
                    && line.contains(&format!("\"code\":\"{name}\""))
                    && line.contains("\"severity\":\"warning\"")
            })
            .count();
        assert_eq!(actual, count, "{name}: {json}");
    }
    assert!(json.contains("iterated by value here"), "{json}");
    let output = jai(&root, &[
        "check",
        "main.jai",
        "-check",
        "return_local_address=error",
        "-check",
        "temp_storage_misuse=off",
    ]);
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("returned array view"), "{error}");
    assert!(!error.contains("temporary result"), "{error}");
}

#[test]
fn static_checks_respect_notes_pointees_and_observable_writes() {
    let root = TestRoot::new("static-check-clean");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
S :: struct { x: int; }
loops :: () {
    xs: [2]S;
    for * xs { it.x = 1; }
    ys: [2]int;
    for ys { it += 1; print("%",it); }
    for ys { defer print("%", it); it = 1; }
    ps: [2]*S;
    for ps { it.x = 1; }
    for xs { p := *it; p.x = 1; print("%",it.x); }
}
f :: () -> *int { x := 1; return *x; } @NoCheck(return_local_address)
v :: () -> []int { x: [2]int;
    return x;
} @NoCheck
saved: *int;
saved_text: string;
scoped :: () {
    x := 1;
    saved = *x;
    defer saved = null;
    saved_text = tprint("%", x);
    defer saved_text = "";
}
g: int;
main :: () {
    s := tprint("hi %",1);
    print("%",s);
    reset_temporary_storage();
    s = tprint("again");
    print("%",s);
    free(copy_string(s));
}
pass :: (p:*S) -> *int {return *p.x;}
pass2 :: () -> *int {return *g;}
pass3 :: () -> string {return tprint("%",1);}
"#,
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai"]);
    assert_success(&output);
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn static_check_warnings_survive_no_output_child_completion() {
    let root = TestRoot::new("no-output-child-checks");
    fs::create_dir_all(root.join("modules/Test")).unwrap();
    fs::write(
        root.join("modules/Test/module.jai"),
        "f :: () -> *int {x:=1; return *x;} g :: () -> int { y: int = ---; return y; }",
    )
    .unwrap();
    fs::write(
        root.join("build.jai"),
        r##"
#import "Compiler";
#run {
    for 0..1 {
        w := compiler_create_workspace();
        options := get_build_options(w);
        options.output_type = .NO_OUTPUT;
        set_build_options(options, w);
        if it == 1 {
            compiler_set_check_mode(w,"return_local_address",.WARNING,true);
            compiler_set_check_mode(w,"uninitialized_local_read",.WARNING,true);
        }
        add_build_string("#import \"Test\"; main :: () { f(); g(); }",w);
    }
}
"##,
    )
    .unwrap();
    let output = jai(&root, &["meta", "build.jai", "--no-color"]);
    assert_success(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(stderr.matches("returned address").count(), 1, "{stderr}");
    assert_eq!(
        stderr.matches("[uninitialized_local_read]").count(),
        1,
        "{stderr}"
    );
    let source = ["modules", "Test", "module.jai"].join(std::path::MAIN_SEPARATOR_STR);
    assert!(stderr.contains(&source), "{stderr}");
}

#[test]
fn first_reads_and_deferred_procedure_values_use_compiler_check_policy() {
    let root = TestRoot::new("first-reads");
    fs::write(
        root.join("main.jai"),
        r#"S :: struct { x: int; }
make :: () -> S { item: S = ---; return item; }
sink :: (x: int) {}
cleanup :: () {}
skip_read :: () -> int { x: int = ---; return x; } @NoCheck(uninitialized_local_read)
skip_defer :: () { defer cleanup; } @NoCheck(no_effect_statement)
main :: () {
    total: int = ---;
    total += 1;
    sink(total);
    value: int = ---;
    sink(value);
    defer cleanup;
}
"#,
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai", "-no_color", "-no_check"]);
    assert_success(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stderr.matches("[uninitialized_local_read]").count(),
        3,
        "{stderr}"
    );
    assert_eq!(
        stderr.matches("[no_effect_statement]").count(),
        1,
        "{stderr}"
    );
    for part in [
        "main.jai:9,5:",
        "main.jai:8,18:",
        "local `item`",
        "local `value`",
        "`---` skips initialization",
        "use `defer cleanup();`",
    ] {
        assert!(stderr.contains(part), "{part}: {stderr}");
    }
    let output = jai(&root, &[
        "check",
        "main.jai",
        "-check",
        "uninitialized_local_read=error",
        "-check",
        "no_effect_statement=off",
    ]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("[uninitialized_local_read]"), "{stderr}");
    assert!(!stderr.contains("[no_effect_statement]"), "{stderr}");
}

#[test]
fn first_reads_exclude_borrows_deferred_uses_and_partial_writes() {
    let root = TestRoot::new("first-reads-clean");
    fs::write(root.join("main.jai"), r#"
#import "Basic";
S :: struct { x: int; }
Empty :: struct {}
cleanup :: () {}
sink :: (x: int) {}
fill :: (xs: []int) { xs[0] = 4; }
set :: (p: *int) { p.* = 1; }
make :: () -> int, int { return 1, 2; }
empty :: () -> Empty { e: Empty = ---; return e; }
copy :: () -> S { s: S = ---; s.x = 2; return s; }
partial :: () { using s: S = ---; x = 1; t := s; }
multi :: () { x,y: int = ---; x,y = make(); sink(x); sink(y); }
alias :: () { x: int = ---; set(*x); sink(x); }
unread :: () { x: int = ---; y := type_of(x); z := size_of(x); }
deferred :: () { x: int = ---; defer sink(x); x = 1; }
views :: () { xs: [2]int = ---; fill(xs); sink(xs[0]); ys: [2]int = ---; set(ys.data); sink(ys[0]); }
boxes :: () { x: int = ---; a: Any = x; }
main :: () { cleanup; defer cleanup(); }
"#).unwrap();
    let output = jai(&root, &["check", "main.jai"]);
    assert_success(&output);
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn stock_candidates_preserve_isolated_sites_and_their_source_ranges() {
    let root = TestRoot::new("stock-sites");
    // Isolate each selector. In mixed, the format warning already selects
    // the body, but the projected traversal must also include the IF node.
    fs::write(
        root.join("main.jai"),
        r#"Bits :: enum_flags { NONE :: 0; A; }
sink :: (fmt:string,args:..Any){} @"Print\x4cike"
noop :: () {}
branch :: () { if false noop(); else defer noop(); }
test_if :: () { b:=Bits.A; if b & .NONE noop(); }
test_while :: () { b:=Bits.A; while Bits.NONE & b break; }
single :: () -> int { b:=Bits.A; return ifx b & .NONE then 1 else 2; }
mixed :: () -> int { b:=Bits.A; sink("%"); return if Bits.NONE & b then 1 else 2; }
literal :: () { b:=Bits.A; if 0 & b noop(); }
escaped :: () { sink("\\%", 1); }
missing :: () { sink("% and %", 1); }
#insert "generated :: () { sink(\"%2\",1); }";
main :: () { branch(); test_if(); test_while(); single(); mixed(); literal(); escaped(); missing(); generated(); }
"#,
    )
    .unwrap();
    let automatic = jai(&root, &["check", "main.jai", "-quiet", "-no_color"]);
    let explicit = jai(&root, &[
        "build",
        "main.jai",
        "-quiet",
        "-no_color",
        "+Check",
    ]);
    assert_success(&automatic);
    assert_success(&explicit);
    let warnings = String::from_utf8(automatic.stderr).unwrap();
    assert_eq!(warnings, String::from_utf8(explicit.stderr).unwrap());
    assert_eq!(warnings.matches("[enum_flags_zero_mask]").count(), 5);
    assert!(warnings.contains("[immediate_defer]"));
    assert_eq!(warnings.matches("[format_string]").count(), 4);
    assert!(warnings.contains("generated by #insert"));
}

#[test]
fn flag_zero_mask_does_not_confuse_wide_masks_with_zero() {
    let root = TestRoot::new("wide-flag-zero-mask");
    fs::write(
        root.join("main.jai"),
        r#"Wide :: enum_flags u128 { NONE :: 0; LOW :: 1; HIGH :: 1 << 64; TOP :: 1 << 127; }
Narrow :: enum_flags u64 { NONE :: 0; TOP :: 1 << 63; }
hit :: (p: *int) { p.* += 1; }
wide_high_name :: (b: Wide, p: *int) { if b & .HIGH hit(p); }
wide_top_name :: (b: Wide, p: *int) { if Wide.TOP & b hit(p); }
wide_high_literal :: (b: Wide, p: *int) { if b & 0x10000000000000000 hit(p); }
wide_top_literal :: (b: Wide, p: *int) { if 0x80000000000000000000000000000000 & b hit(p); }
wide_zero_name :: (b: Wide, p: *int) { if b & .NONE hit(p); }
wide_zero_literal :: (b: Wide, p: *int) { if b & 0x0 hit(p); }
narrow_top_name :: (b: Narrow, p: *int) { if b & .TOP hit(p); }
narrow_top_literal :: (b: Narrow, p: *int) { if b & 0x8000000000000000 hit(p); }
narrow_zero_name :: (b: Narrow, p: *int) { if b & .NONE hit(p); }
narrow_zero_literal :: (b: Narrow, p: *int) { if b & 0 hit(p); }
mixed :: (b: Wide, p: *int) {
    if b & .HIGH hit(p);
    if b & 0x10000000000000000 hit(p);
    if b & 0b0 hit(p);
}
#import "Basic";
main :: () {
    sum := 0;
    wide_high_name(Wide.HIGH, *sum); wide_top_name(Wide.TOP, *sum);
    wide_high_literal(Wide.HIGH, *sum); wide_top_literal(Wide.TOP, *sum);
    wide_zero_name(Wide.TOP, *sum); wide_zero_literal(Wide.TOP, *sum);
    narrow_top_name(Narrow.TOP, *sum); narrow_top_literal(Narrow.TOP, *sum);
    narrow_zero_name(Narrow.TOP, *sum); narrow_zero_literal(Narrow.TOP, *sum);
    mixed(Wide.HIGH, *sum);
    assert(sum == 8);
    print("nonzero branches taken: %\n", sum);
}
"#,
    )
    .unwrap();
    let automatic = jai(&root, &["check", "main.jai", "-quiet", "-no_color"]);
    let explicit = jai(&root, &[
        "build",
        "main.jai",
        "-quiet",
        "-no_color",
        "+Check",
    ]);
    assert_success(&automatic);
    assert_success(&explicit);
    let warnings = String::from_utf8(automatic.stderr).unwrap();
    assert_eq!(warnings, String::from_utf8(explicit.stderr).unwrap());
    let sites: Vec<_> = warnings
        .lines()
        .filter(|line| line.starts_with("main.jai:") && line.ends_with("[enum_flags_zero_mask]"))
        .map(|line| line.split(':').nth(1).unwrap())
        .collect();
    assert_eq!(sites, ["9,50", "12,51", "13,54", "17,12"], "{warnings}");
    let execution = jai(&root, &[
        "run",
        "main.jai",
        "-quiet",
        "-no_color",
        "-no_check",
    ]);
    assert_success(&execution);
    assert_eq!(execution.stdout, b"nonzero branches taken: 8\n");
    assert!(execution.stderr.is_empty());
}

#[test]
fn check_help_lists_the_registry_by_host() {
    use jai_session::checks::{Check, CheckHost};
    let root = TestRoot::new("check-help");
    let general = jai(&root, &["--help"]);
    assert_success(&general);
    let general = String::from_utf8(general.stdout).unwrap();
    assert!(general.contains("jai help check"));
    let output = jai(&root, &["help", "check"]);
    assert_success(&output);
    let page = String::from_utf8(output.stdout).unwrap();
    assert!(page.contains("@NoCheck(NAME)"));
    let (_, checks) = page.split_once("Stock Check module").unwrap();
    let (observer, compiler) = checks.split_once("Compiler (still active").unwrap();
    for &check in Check::ALL {
        assert!(!general.contains(check.name()));
        let group = if CheckHost::Observer.checks().contains(&check) {
            observer
        } else {
            compiler
        };
        let line = group
            .lines()
            .find(|line| line.split_whitespace().next() == Some(check.name()))
            .unwrap_or_else(|| panic!("missing {}: {page}", check.name()));
        assert!(!check.description().is_empty() && line.contains(check.description()));
    }
}
#[test]
fn format_counts_typed_directives_but_not_context_overrides() {
    let root = TestRoot::new("format-directives");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
#add_context indent: int;
main :: () {
    print("% and %", #file, #line);
    print("%", #char "a");
    print("%", #file,, indent = 1, context.allocator);
    print("%", #line, #file);
    print("% %", #char "a",, indent = 1, context.allocator);
}
"#,
    )
    .unwrap();
    for args in [&["check", "main.jai", "-quiet", "-no_color"][..], &[
        "build",
        "main.jai",
        "-quiet",
        "-no_color",
        "+Check",
    ]] {
        let output = jai(&root, args);
        assert_success(&output);
        let text = String::from_utf8_lossy(&output.stderr);
        assert_eq!(text.matches("[format_string]").count(), 2, "{text}");
        assert!(text.contains("requires 1 argument, got 2"), "{text}");
        assert!(text.contains("requires 2 arguments, got 1"), "{text}");
    }
}

#[test]
fn failed_targets_skip_deferred_checks_with_or_without_a_build_guest() {
    let root = TestRoot::new("failed-target-check");
    fs::write(
        root.join("main.jai"),
        r#"
sink :: (fmt:string,args:..Any){} @PrintLike
other :: () { sink("%"); }
bad :: () { x: int = "bad"; }
main :: () { other(); bad(); }
"#,
    )
    .unwrap();
    for args in [&["build", "main.jai", "-quiet"][..], &[
        "build", "main.jai", "-quiet", "-add", "X :: 1;",
    ]] {
        let output = jai(&root, args);
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("cannot convert `string`"), "{stderr}");
        assert!(!stderr.contains("[format_string]"), "{stderr}");
    }
}

#[test]
fn stock_checks_observe_the_final_body_while_the_editor_sees_both_revisions() {
    let root = TestRoot::new("check-edit");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(
        root.join("modules/Peer.jai"),
        r#"
#import "Compiler";
#import "Basic";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {
    state.message = observe;
    state.before_intercept = select;
    return *state;
}
select :: (p:*Metaprogram_Plugin, flags:*Intercept_Flags) {
    flags.* = .SKIP_PROCEDURE_HEADERS | .SKIP_IMPORTS | .SKIP_OTHERS | .SKIP_STRUCTS;
}
recipient, donor: *Code_Procedure_Body;
edited := false;
observe :: (p:*Metaprogram_Plugin, m:*Message) {
    if m.kind != .TYPECHECKED return;
    tc := cast(*Message_Typechecked)m;
    for tc.procedure_bodies {
        b := it.expression;
        if b.header.name == "main" { recipient = b; print("main\n"); }
        if b.header.name == "donor" donor = b;
    }
    if recipient && donor && !edited {
        recipient.block = donor.block;
        compiler_modify_procedure(p.workspace, recipient);
        edited = true;
    }
}
"#,
    )
    .unwrap();
    let build = |body: &str| {
        fs::write(
            root.join("main.jai"),
            format!(
                r#"sink :: (fmt:string,args:..Any){{}} @PrintLike
donor :: () {{
    {body}
}} @NoCheck
main :: () {{ sink("%"); }}
"#
            ),
        )
        .unwrap();
        let output = jai(&root, &[
            "build",
            "main.jai",
            "-quiet",
            "-no_color",
            "-check",
            "format_string=error",
            "+Peer",
        ]);
        assert_eq!(output.stdout, b"main\nmain\n", "{output:?}");
        output
    };
    let fixed = build(r#"sink("%", 1);"#);
    assert_success(&fixed);
    assert!(fixed.stderr.is_empty(), "{fixed:?}");
    // The donor's suppression does not travel with the block. The retained
    // and new calls must each report exactly once, in the edited source.
    let revised = build("sink(\"%\");\n    sink(\"%3\",1);");
    assert_eq!(revised.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&revised.stderr);
    assert_eq!(stderr.matches("[format_string]").count(), 2, "{stderr}");
    assert!(stderr.contains(":2,10: Error: sink requires"), "{stderr}");
    assert!(stderr.contains(":3,10: Error: sink references"), "{stderr}");
    assert!(stderr.contains("compiler_modify_procedure"), "{stderr}");
}

#[test]
fn empty_compile_time_frames_cannot_recurse_forever() {
    let root = TestRoot::new("ctfe-empty-frame");
    fs::write(root.join("main.jai"), "f :: () { f(); } #run f();").unwrap();
    let output = jai(&root, &["check", "main.jai", "-no_color"]);
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{error}");
    assert!(error.contains("compile-time stack overflow"), "{error}");
}

#[test]
fn loaded_file_insert_generates_declarations_once() {
    let root = TestRoot::new("file-insert-generator");
    fs::write(
        root.join("main.jai"),
        "#load \"gen.jai\"; #assert Answer == 42; main :: () {}",
    )
    .unwrap();
    fs::write(
        root.join("gen.jai"),
        r#"#import "Basic";
#insert -> string { print("generated\n"); return emit(); }
emit :: () -> string { return "Answer :: 42;"; }
"#,
    )
    .unwrap();
    let out = jai(&root, &["check", "main.jai", "-quiet"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"generated\n");
}

#[test]
fn recursive_file_insert_reports_the_original_directive() {
    let root = TestRoot::new("recursive-file-insert");
    fs::write(
        root.join("main.jai"),
        r##"source :: "#insert source;";
#insert source;"##,
    )
    .unwrap();
    let output = jai(&root, &["check", "main.jai", "-no_color"]);
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{error}");
    assert!(
        error.contains("main.jai:2,1: Error: file #insert nesting exceeds"),
        "{error}"
    );
}

#[test]
fn compile_time_limits_are_opt_in_and_diagnose_exhaustion() {
    let root = TestRoot::new("ctfe-limits");
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
#import "Compiler";
#run {
    w := compiler_create_workspace();
    compiler_destroy_workspace(w);
    print("resumed\n");
    n := 0;
    while n < 10000 n += 1;
}"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["check", "main.jai"]));
    for (flag, value, kind) in [
        ("--ctfe-instructions", "20000", "instruction"),
        ("--ctfe-timeout-ms", "0", "time"),
    ] {
        let output = jai(&root, &["check", "main.jai", flag, value]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{error}");
        if flag == "--ctfe-instructions" {
            assert_eq!(output.stdout, b"resumed\n");
        }
        assert!(
            error.contains(&format!(
                "compile-time execution exceeded the configured {kind} limit"
            )),
            "{error}"
        );
        let invalid = jai(&root, &["check", "main.jai", flag, "-1"]);
        assert_eq!(invalid.status.code(), Some(2));
    }
}

#[test]
fn insert_origin_paths_follow_invocation_source_spelling() {
    let root = TestRoot::new("insert-path-spelling");
    fs::create_dir(root.join("project")).unwrap();
    fs::write(
        root.join("project/main.jai"),
        r#"#insert "value :: missing;";"#,
    )
    .unwrap();
    let absolute = root.join("project/main.jai");
    let absolute = absolute.to_str().unwrap();
    let relative = "project/main.jai";
    for (flag, suffix) in [("-no_color", ":1,1: Note"), ("-msvc_format", "(1,1): note")] {
        for path in [relative, absolute] {
            let output = jai(&root, &["check", path, flag]);
            let error = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{error}");
            assert!(
                error.contains(&format!("\n{path}{suffix}: generated by #insert here")),
                "{error}"
            );
        }
    }
}

#[test]
fn absolute_invocation_includes_explicit_metaprograms_and_eval_loads() {
    let root = TestRoot::new("diagnostic-operands");
    let file = root.join("build.jai");
    fs::write(&file, "answer :: missing_name;").unwrap();
    let absolute = file.to_str().unwrap();
    for path in [absolute, "build.jai"] {
        for args in [
            &["-meta", path][..],
            &["---", "meta", path],
            &["meta", path],
            &["eval", "--load", path, "answer"],
        ] {
            let output = jai(&root, args);
            let error = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{args:?}: {error}");
            assert!(
                error
                    .lines()
                    .any(|line| line.starts_with(&format!("{path}:1,"))),
                "{args:?}: {error}"
            );
        }
    }
}

#[test]
fn absolute_invocation_keeps_loaded_source_locations_in_human_diagnostics() {
    let root = TestRoot::new("absolute-loaded-path");
    fs::create_dir(root.join("project")).unwrap();
    fs::write(
        root.join("project/main.jai"),
        "#load \"helper.jai\"; main :: () -> s32 { return value(); }",
    )
    .unwrap();
    fs::write(
        root.join("project/helper.jai"),
        "value :: () -> s32 { return true; }",
    )
    .unwrap();
    let abs_entry = fs::canonicalize(root.join("project/main.jai")).unwrap();
    let abs_helper = fs::canonicalize(root.join("project/helper.jai")).unwrap();
    let absolute = abs_entry.to_str().unwrap();
    let relative = "project/main.jai";
    let mut machine = Vec::new();
    let relative_helper = "project/helper.jai";
    fs::write(root.join("sibling.jai"), "sibling :: 12;").unwrap();
    for (entries, helper) in [
        (&[relative][..], relative_helper),
        (&[absolute][..], abs_helper.to_str().unwrap()),
        (&[absolute, "sibling.jai"][..], relative_helper),
    ] {
        let mut args = entries.to_vec();
        args.extend(["-quiet", "-no_color"]);
        let output = jai(&root, &args);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.starts_with(&format!(
                "{helper}:1,29: Error: cannot convert `bool` to `s32`"
            )),
            "{error}"
        );
        assert!(
            error.contains(&format!("\n{helper}:1,16: Note: result type declared here")),
            "{error}"
        );
        if entries.len() != 1 {
            continue;
        }
        let output = jai(&root, &[entries[0], "-quiet", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stderr.is_empty());
        machine.push(output.stdout);
    }
    assert!(!machine[0].is_empty());
    assert_eq!(machine[0], machine[1]);
}

#[test]
fn escaped_name_diagnostics_underline_the_authored_token() {
    let root = TestRoot::new("escaped-name-spans");
    let escaped = r"value\    _threshold".len();
    let plain = "value_threshold".len();
    for (source, message, line, column, width, note) in [
        (
            "S :: struct { value_threshol: int; }\nmain :: () {\n    s: S;\n    x := s.value\\    _threshold;\n}\n",
            "unknown struct field value_threshold",
            4,
            12,
            escaped,
            None,
        ),
        (
            "E :: enum { value_threshol; }\nmain :: () {\n    x := E.value\\    _threshold;\n}\n",
            "unknown enum member value_threshold",
            3,
            12,
            escaped,
            None,
        ),
        (
            "E :: enum { value_threshol; }\nmain :: () {\n    x: E = .value\\    _threshold;\n}\n",
            "unknown enum member value_threshold",
            3,
            13,
            escaped,
            None,
        ),
        (
            "f :: (value_threshol: int) {}\nmain :: () {\n    f(value\\    _threshold = 1);\n}\n",
            "unknown argument `value_threshold`",
            3,
            7,
            escaped,
            None,
        ),
        (
            "f :: (value_threshold: int) {}\nmain :: () {\n    f(value_threshold = 1, value\\    _threshold = 2);\n}\n",
            "argument `value_threshold` supplied twice",
            3,
            28,
            escaped,
            Some((3, 7, plain, "first supplied here")),
        ),
        (
            "g :: (value_threshold, value\\    _threshold: int) {}\nmain :: () { g(1, 2); }\n",
            "duplicate parameter `value_threshold`",
            1,
            24,
            escaped,
            Some((1, 7, plain, "first declared here")),
        ),
        (
            "g :: (value\\    _threshold: int, value_threshold: int) {}\nmain :: () { g(1, 2); }\n",
            "duplicate parameter `value_threshold`",
            1,
            34,
            plain,
            Some((1, 7, escaped, "first declared here")),
        ),
        (
            "g :: (`aa, a\\    a, aa: int) {}\nmain :: () { g(1, 2, 3); }\n",
            "duplicate parameter `aa`",
            1,
            21,
            2,
            Some((1, 12, 7, "first declared here")),
        ),
    ] {
        fs::write(root.join("main.jai"), source).unwrap();
        let output = jai(&root, &["check", "main.jai", "-j", "1", "--color=never"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{source}: {stderr}");
        let assert_span = |headline: &str, column: usize, width: usize| {
            let excerpt = stderr.split_once(headline).unwrap_or_else(|| {
                panic!("expected {headline:?}: {stderr}");
            });
            let caret = format!("\n  | {}{}\n", " ".repeat(column - 1), "^".repeat(width));
            assert!(
                excerpt
                    .1
                    .lines()
                    .take(4)
                    .any(|line| line == caret.trim_matches('\n')),
                "expected {caret:?} after {headline:?}: {stderr}"
            );
        };
        assert_span(
            &format!("main.jai:{line},{column}: Error: {message}"),
            column,
            width,
        );
        if let Some((line, column, width, message)) = note {
            assert_span(
                &format!("main.jai:{line},{column}: Note: {message}"),
                column,
                width,
            );
        }
    }
}

#[test]
fn escaped_case_typo_in_entry_highlights_the_whole_name() {
    let root = TestRoot::new("escaped-entry-name-span");
    for (name, width) in [("Main", 4), (r"Ma\    in", 9)] {
        fs::write(root.join("main.jai"), format!("{name} :: () {{}}\n")).unwrap();
        let output = jai(&root, &["build", "main.jai", "-j", "1", "--color=never"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("main.jai:1,1: Error: no entry procedure named `main`"),
            "{stderr}"
        );
        assert!(
            stderr.contains(&format!("\n  | {}\n", "^".repeat(width))),
            "{stderr}"
        );
        assert!(stderr.contains("Help: rename `Main` to `main`"), "{stderr}");
    }
}
