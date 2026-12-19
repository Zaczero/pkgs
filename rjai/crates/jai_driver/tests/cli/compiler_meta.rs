//! Guest-side witnesses for compiler operations. The metaprogram consumes the
//! artifact before returning, not after the CLI has finished.

use std::fs;
use std::process::Command;

use jai_test_support::TestRoot;

fn invoke(root: &TestRoot, source: &str, args: &[&str]) -> std::process::Output {
    fs::write(root.join("build.jai"), source).unwrap();
    Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .args([args[0], "build.jai", "-no_color", "-j", "1"])
        .args(&args[1..])
        .output()
        .unwrap()
}
fn success(output: std::process::Output) {
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn project_platform_does_not_replace_stock_host_tags() {
    let root = TestRoot::new("project-platform");
    fs::create_dir_all(root.join("modules")).unwrap();
    fs::write(root.join("modules/Platform.jai"), "APP_ID :: 1234;").unwrap();
    success(invoke(
        &root,
        r#"#import "Basic";
App :: #import "Platform";
Toolchain :: #import "macos/Toolchain";
#assert App.APP_ID == 1234;
main :: () {
    path, ok := Toolchain.get_macos_sdk_path();
    if ok free(path.data);
    print("ok");
}
"#,
        &["check"],
    ));
}

#[test]
fn platform_tags_distinguish_direct_cross_check_from_host_metaprogram() {
    let root = TestRoot::new("platform-tags");
    let (os, cpu) = jai_semantic_model::Target::HOST.public_tag_names();
    success(invoke(
        &root,
        &format!(
            r##"
Platform :: #import "Platform";
#assert !#exists(__host_os) && !#exists(__host_cpu);
#assert !#exists(HOST_OS) && !#exists(HOST_CPU) && !#exists(IS_CROSS);
#assert OS == .WASM && CPU == .CUSTOM;
#assert type_of(Platform.HOST_OS) == type_of(OS);
#assert type_of(Platform.HOST_CPU) == type_of(CPU);
#assert Platform.HOST_OS == .{os} && Platform.HOST_CPU == .{cpu};
#if Platform.IS_CROSS {{
    main :: () {{
        HOST_OS :: 17;
        #assert HOST_OS == 17 && Platform.HOST_OS == .{os};
    }}
}} else {{ #assert false; }}
"##
        ),
        &["check", "-target", "wasm64"],
    ));
    success(invoke(
        &root,
        r##"
Platform :: #import "Platform";
#assert !Platform.IS_CROSS && Platform.HOST_OS == OS && Platform.HOST_CPU == CPU;
"##,
        &["meta", "-target", "wasm64"],
    ));
}

#[test]
fn unregistered_compiler_call_points_to_the_use_and_declaration() {
    let root = TestRoot::new("unregistered-compiler");
    for (mode, params, call, entry) in [
        ("build", "", "service()", "main :: () { probe(); }"),
        ("check", "value: $T", "service(1)", "#run probe();"),
    ] {
        let declaration = format!("service :: ({params}) #no_context #compiler;");
        fs::write(root.join("decl.jai"), &declaration).unwrap();
        let source = format!("#load \"decl.jai\";\nprobe :: () {{ {call}; }}\n{entry}\n");
        let output = invoke(&root, &source, &[mode, "-quiet", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(1));
        let rows: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let mut diagnostics = rows.iter().filter(|row| row["record_type"] == "diagnostic");
        let primary = diagnostics.next().unwrap();
        assert_eq!(primary["code"], "UNREGISTERED_COMPILER_CALL", "{rows:?}");
        assert_eq!(
            primary["message"],
            "no compiler operation is registered for `service`"
        );
        let note = diagnostics.next().unwrap();
        assert_eq!(note["message"], "declared with #compiler here");
        for (row, path, text, marked) in [
            (primary, "build.jai", &source, call),
            (note, "decl.jai", &declaration, declaration.as_str()),
        ] {
            let file = rows
                .iter()
                .find(|f| f["reference"] == row["source_ref"])
                .unwrap();
            assert!(file["path"].as_str().unwrap().ends_with(path));
            let range = &row["range"];
            assert_eq!(
                &text[range["start"].as_u64().unwrap() as usize
                    ..range["end"].as_u64().unwrap() as usize],
                marked
            );
        }
        assert!(
            diagnostics.next().unwrap()["message"]
                .as_str()
                .unwrap()
                .contains("import the module")
        );
    }
}

#[test]
fn native_compiler_call_points_to_the_selected_call_in_an_imported_generic() {
    let root = TestRoot::new("native-compiler-call");
    let source = r#"Probe :: #import,file "probe.jai";
main :: () { Probe.matches(1); }
"#;
    let call = "get_current_workspace()";
    let body = r#"#import "Compiler";
matches :: (value: $T) -> bool {
    if value == 0 return true;
    workspace := get_current_workspace();
    return workspace == get_current_workspace();
}
"#;
    fs::write(root.join("probe.jai"), body).unwrap();
    let output = invoke(&root, source, &[
        "build",
        "-quiet",
        "--diagnostics-jsonl-v1",
    ]);
    assert_eq!(output.status.code(), Some(1));
    let rows: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let primary = rows
        .iter()
        .find(|row| row["record_type"] == "diagnostic" && row["severity"] == "error")
        .unwrap();
    assert_eq!(primary["code"], "NATIVE_COMPILER_CALL", "{rows:?}");
    assert_eq!(
        primary["message"],
        "`get_current_workspace` is only available during compile-time execution"
    );
    let file = rows
        .iter()
        .find(|row| row["reference"] == primary["source_ref"])
        .unwrap();
    assert!(file["path"].as_str().unwrap().ends_with("probe.jai"));
    let start = body.find(call).unwrap();
    assert_eq!(
        primary["range"],
        serde_json::json!({"start": start, "end": start + call.len()})
    );

    let guarded = body.replace(
        "    if value == 0 return true;",
        "    if !#compile_time return true;",
    );
    fs::write(root.join("probe.jai"), guarded).unwrap();
    let source = format!("{source}\n#assert #run Probe.matches(1);\n");
    success(invoke(&root, &source, &["build", "-quiet"]));
}

#[test]
fn ctfe_fault_names_active_generic_bindings_after_compiler_wait() {
    let root = TestRoot::new("ctfe-instance");
    let output = invoke(
        &root,
        r#"#import "Compiler";
leaf :: (p: *$T, $n: int) -> T {
    opts := get_build_options(get_current_workspace());
    return p.*;
}
outer :: (arg: *$U) -> U { return leaf(arg, 42); }
probe :: () -> int {
    ok: u8 = 7;
    first := leaf(*ok, 11);
    p: *int;
    return outer(p);
}
observed :: #run probe();
"#,
        &["check", "-quiet"],
    );
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("Null pointer check failed"), "{error}");
    assert!(
        error.contains("called `leaf` here (`$T = s64`, `$n = 42`)"),
        "{error}"
    );
    assert!(
        error.contains("called `outer` here (`$U = s64`)"),
        "{error}"
    );
    assert!(
        error
            .lines()
            .any(|line| line.ends_with("called `probe` while evaluating this `#run`")),
        "{error}"
    );
}

#[test]
fn exists_observes_type_members_without_demanding_their_bodies() {
    let root = TestRoot::new("type-member-exists");
    success(invoke(
        &root,
        r#"
Record :: struct {
    present :: () { missing_symbol(); }
    count: int;
}
Alias :: Record;
absent :: 1;
probe :: ($T: Type) -> bool {
    #if #exists(T.present) return true;
    else return false;
}
#assert #exists(Record.present) && #exists(Alias.count);
#assert !#exists(Record.absent);
#assert #run probe(Record);
"#,
        &["check"],
    ));
}

#[test]
fn run_modifiers_are_checked_before_effects_only_on_active_paths() {
    let out = super::run_jai(
        r#"
#if false { #run,assert false; }
#insert #run,host -> string { return "added :: 42;"; }
get :: () -> int { return added; }
answer :: #run,host,stallable get();
main :: () {
    #if false { #run,unknown missing(); }
    local :: #run,stallable,host /* not a modifier, */ get();
    #assert local == 42 && answer == 42;
}
"#,
        "run-modifiers",
    );
    super::assert_success(&out);

    for (source, error) in [
        ("#run,assert false;", "unsupported #run modifier `assert`"),
        (
            r#"v :: #run,typo -> int { print("ran"); return 0; }"#,
            "unsupported #run modifier `typo`",
        ),
        (
            r#"#run,host,bad { #import "not-present"; }"#,
            "unsupported #run modifier `bad`",
        ),
        ("#run, false;", "expected `host` or `stallable`"),
        (
            "probe :: () { #run,assert false; }",
            "unsupported #run modifier `assert`",
        ),
        (
            r#"#insert #run,assert "added :: 1;";"#,
            "unsupported #run modifier `assert`",
        ),
    ] {
        let source = format!("#import \"Basic\";\n{source}\nmain :: () {{}}");
        let out = super::run_jai(&source, "invalid-run-modifier");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(error),
            "{source}: {out:?}"
        );
        assert!(out.stdout.is_empty(), "{out:?}");
        assert_eq!(err.matches("Error:").count(), 1, "{err}");
    }
}

#[test]
fn insertion_generators_use_lexical_constants_once_per_expansion() {
    let output = super::run_jai(
        r##"
#import "Basic";
number :: (n: s32) -> string {
    if n == 4 return "4";
    return "7";
}
apply :: (n: s32, body: Code) #expand {
    count :: n + 1;
    #insert -> string {
        print("generated\n");
        if count == 4 return "{ `it: s32 = #insert #run number(count); #insert body; #insert body; }";
        return "{ `it: s32 = #insert #run number(count); #insert body; }";
    }
}
probe :: () -> s32 {
    result: s32;
    it: s32 = 9;
    n :: 4;
    apply(3, #code { defer result = result * 10 + it; });
    apply(6, #code {
        result = result * 10 + it;
        result = result * 10 + (#insert #run number(n));
    });
    return result * 10 + it;
}
#assert #run probe() == 44749;
main :: () -> s32 { return probe() - 44749; }
"##,
        "insert-generator",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"generated\ngenerated\n");
}

#[test]
fn insertion_generators_iterate_baked_type_packs_per_expansion() {
    let output = super::run_jai(
        r##"
#import "Basic";
visit :: (body: Code, $types: ..Type) #expand {
    #insert -> string {
        print("generated:%\n", types.count);
        builder: String_Builder;
        for types print_to_builder(*builder, "{ T :: %1; #insert,scope() body; }", it);
        return builder_to_string(*builder);
    }
}
forward :: (q: Code, $types: ..Type) #expand { visit(q, ..types); }
main :: () {
    q :: #code { t: T; print("%\n", type_of(t)); };
    visit(q, bool, int);
    forward(q, string);
    visit(q);
}
"##,
        "insert-type-pack",
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"generated:2\ngenerated:1\ngenerated:0\nbool\ns64\nstring\n"
    );
}

#[test]
fn insertion_generators_see_baked_packs_in_nonexpanding_procedures() {
    let root = TestRoot::new("baked-generator-pack");
    success(invoke(
        &root,
        r##"
#import "Basic";
Tag :: struct { payload: Code; }
count :: ($tags: ..Tag) -> int #compile_time {
    n: int;
    #insert -> string { return tprint("n = %;", tags.count); }
    return n;
}
width :: ($types: ..Type) -> int #compile_time {
    n: int;
    #insert -> string { return tprint("n = %;", types.count); }
    return n;
}
#assert #run count({#code 31}, {#code 42}) == 2;
#assert #run count() == 0;
#assert #run width(string, bool) == 2;
#assert #run width(int) == 1;
main :: () {}
"##,
        &["check"],
    ));
}

#[test]
fn baked_packs_preserve_substitution_and_forwarded_element_order() {
    let root = TestRoot::new("baked-forwarded-values");
    success(invoke(
        &root,
        r##"
#import "Basic";
visit :: ($values: ..int) -> int #expand {
    n: int;
    #insert -> string {
        sum := 0;
        for values sum = sum * 10 + it;
        return tprint("n = %;", sum);
    }
    return n;
}
forward :: ($values: ..int) -> int #expand { return visit(1, ..values, 4); }
#assert #run forward(2, 3) == 1234;
#assert #run forward(3, 2) == 1324;
#assert #run forward() == 14;
values : []int : .[2, 3];
#assert #run visit(1, ..values, 4) == 1234;
count :: (first: $T, $rest: ..T) -> int #compile_time {
    n: int;
    #insert -> string { return tprint("n = %;", rest.count); }
    return n;
}
#assert #run count(1, 2, 3) == 2;
#assert #run count(true) == 0;
main :: () {}
"##,
        &["check"],
    ));
}

#[test]
fn baked_code_pack_spreads_literal_view_initializer_in_element_order() {
    let root = TestRoot::new("baked-code-view");
    success(invoke(
        &root,
        r#"
C : []Code : .[#code 5, #code 8];
encode :: ($items: ..Code) -> int #expand {
    #assert items.count == 2;
    return (#insert items[0]) * 10 + (#insert items[1]);
}
#assert #run encode(..C) == 58;
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn baked_packs_reject_runtime_values_and_unsupported_boxing() {
    let constant = "compile-time pack requires constant arguments";
    for (source, diagnostic) in [
        (
            r#"
width :: ($items: ..int) -> int { return items.count; }
main :: () { xs: [2]int; _ := width(..xs); }
"#,
            constant,
        ),
        (
            r#"
width :: ($types: ..Type) -> int { return types.count; }
main :: () { t := bool; _ := width(t); }
"#,
            constant,
        ),
        (
            r#"
width :: ($items: ..int) -> int { return items.count; }
main :: () { n := 2; _ := width(1, n, 3); }
"#,
            constant,
        ),
        (
            r#"
width :: ($items: ..Any) -> int { return items.count; }
main :: () { n := 2; _ := width(true, n, "a"); }
"#,
            "compile-time pack requires a typed Jai variadic parameter other than Any",
        ),
    ] {
        let root = TestRoot::new("runtime-baked-pack");
        let output = invoke(&root, source, &["check"]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(diagnostic),
            "{source}: {error}"
        );
    }
}

#[test]
fn baked_type_pack_rejects_runtime_values() {
    let root = TestRoot::new("runtime-type-pack");
    let output = invoke(
        &root,
        r#"
visit :: ($types: ..Type) #expand {}
main :: () { t := bool; visit(t); }
"#,
        &["check"],
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && error.contains("compile-time pack requires constant arguments"),
        "{error}"
    );
}

#[test]
fn insertion_generators_keep_code_identity_and_live_places() {
    let root = TestRoot::new("insert-code");
    fs::write(
        root.join("origin.jai"),
        "quote :: () -> Code { return #code amount; }\n#scope_file\namount :: 41;",
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
#import "Basic";
Origin :: #import,file "origin.jai";
amount :: 2;
Snippet :: Code;
probe :: () -> s32 {
    x: s32 = 3;
    #insert -> Snippet {
        print("generated\n");
        return #code x = x * 10 + 1;
    }
    (#insert #run -> Code { return #code x; }) += 1;
    n: s32 = #insert #run Origin.quote();
    #insert #run { return "x += 1;"; }
    return x + n;
}
#assert #run probe() == 74;
main :: () -> s32 { return probe() - 74; }
"#,
        &["run", "--quiet"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"generated\n");
}

#[test]
fn text_splices_count_expansions_not_insertions_for_caller_names() {
    let root = TestRoot::new("text-splice-escapes");
    fs::write(
        root.join("bridge.jai"),
        r#"
#scope_export
collect :: () #expand {
    #insert,scope() "`total += measure(`Width, `read);";
    #insert "relay();";
}
#scope_module
Width :: u8;
read :: () -> int { return 100; }
measure :: ($T: Type, $get: $F) -> int { return size_of(T) + get(); }
relay :: () #expand { ``total += ``read(); }
"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r#"
#import,file "bridge.jai";
Width :: u16;
read :: () -> int { return 3; }
total :: 99;
probe :: () -> int { total := 1; collect(); return total; }
#assert #run probe() == 9;
"#,
        &["meta"],
    ));
}

#[test]
fn text_does_not_add_an_escape_and_rebound_code_is_not_text() {
    let root = TestRoot::new("invalid-splice-escapes");
    for source in [
        r#"
Width :: u16;
probe :: () #expand { #insert "v := size_of(``Width);"; }
#run probe();
"#,
        r#"
Width :: u16;
probe :: () #expand { #insert,scope() #code { v := size_of(`Width); }; }
#run probe();
"#,
        r#"
probe :: () #expand {
    n := 3;
    #insert,scope() #code { v := `n; };
}
#run probe();
"#,
    ] {
        let output = invoke(&root, source, &["meta"]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success()
                && error.contains("backtick escapes more expansions than are active"),
            "{error}"
        );
    }
}

#[test]
fn backticks_select_the_callers_live_import_levels() {
    let root = TestRoot::new("caller-import-levels");
    fs::create_dir_all(root.join("modules")).unwrap();
    fs::write(
        root.join("modules/Lens.jai"),
        r#"
Item :: u16;
Width :: 6;
value :: () -> int { return 7; }
"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r#"
Item :: u32;
value :: () -> int { return 1; }
size :: () -> int #expand { return size_of(`Item); }
relay :: () -> int #expand { return size_of(``Item); }
wrap :: () -> int #expand { Item :: u64; return relay(); }
read :: () -> int {
    sum := size();
    {
        Item :: u8;
        {
            using,only(Width) M :: #import "Lens";
            sum = sum * 10 + size();
        }
        {
            #import "Lens";
            sum = sum * 10 + size();
            sum = sum * 10 + wrap();
            { Item :: u64; sum = sum * 10 + size(); }
        }
    }
    return sum * 10 + size();
}
#assert #run read() == 412284;
live :: () -> int #expand {
    if !#exists(`Width) return -1;
    p: () -> int = `value;
    return 100*`Lens.Width + 10*`value() + p();
}
check_family :: () -> int {
    #import "Lens";
    return live();
}
#assert #run check_family() == 677;
qualified :: ($Lens: Type) -> int #expand {
    if !#exists(`Lens.Width) return -1;
    return 10*`Lens.Width + `Lens.value();
}
check_qualifier :: () -> int { #import "Lens"; return qualified(u8); }
#assert #run check_qualifier() == 67;
"#,
        &["meta"],
    ));
}

#[test]
fn backticks_resolve_the_callers_forward_siblings() {
    let root = TestRoot::new("caller-siblings");
    fs::create_dir_all(root.join("modules")).unwrap();
    fs::write(
        root.join("modules/Lens.jai"),
        "value :: () -> int { return 7; } Width :: 6;",
    )
    .unwrap();
    success(invoke(
        &root,
        r#"
read :: () -> int #expand {
    if !#exists(`hidden) return -1;
    p: () -> int = `value;
    q := `value;
    return 100*`value() + 10*p() + q();
}
probe :: () -> int {
    #import "Lens";
    before := read();
    value :: () -> int { return 3; }
    hidden :: () -> int { return 4; }
    return 1000*before + read();
}
#assert #run probe() == 333333;
"#,
        &["meta"],
    ));
    let rejected = invoke(
        &root,
        r#"
read :: () -> int #expand { return `Lens.Width; }
probe :: () -> int {
    #import "Lens";
    before := read();
    Lens :: () -> int { return 3; }
    return before;
}
#run probe();
"#,
        &["meta"],
    );
    let message = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        !rejected.status.success() && message.contains("procedure Lens is not a module or type"),
        "{message}"
    );
}

#[test]
fn backticks_select_the_lexical_receiver_of_a_text_caller() {
    let root = TestRoot::new("text-caller-levels");
    fs::create_dir_all(root.join("modules")).unwrap();
    fs::write(root.join("modules/Lens.jai"), "Item :: u16; Width :: 6;").unwrap();
    success(invoke(
        &root,
        r#"
Item :: u32;
n :: 9;
Width :: 1;

one :: () -> int #expand { return 100*`n + 10*size_of(`Item) + `Width; }
two :: () -> int #expand { return 100*``n + 10*size_of(``Item) + ``Width; }
wrap :: () -> int #expand {
    n := 7;
    Item :: u64;
    Width :: 4;
    x := 0;
    #insert "x = two();";
    return x;
}
probe :: () -> int {
    n := 3;
    #import "Lens";
    x := 0;
    #insert "x = one();";
    return 1000*x + wrap();
}
#assert #run probe() == 326326;

read :: () -> int #expand { return 100*`n + `Width; }
definition :: () -> int {
    n := 3;
    before :: () -> int #expand { return read(); }
    #import "Lens";
    after :: () -> int #expand { return read(); }
    { n := 7; return 1000*before() + after(); }
}
#assert #run definition() == 301306;
"#,
        &["meta"],
    ));
}

#[test]
fn backticks_respect_the_code_callers_selected_scope() {
    let root = TestRoot::new("quoted-caller-levels");
    fs::create_dir_all(root.join("modules")).unwrap();
    fs::write(root.join("modules/Lens.jai"), "Item :: u16;").unwrap();
    success(invoke(
        &root,
        r#"
Item :: u32;
n :: 9;
read :: () -> int #expand { return 10*size_of(`Item) + `n; }
probe :: () -> int {
    Item :: u8;
    n := 1;
    q :: #code (read());
    n = 3;
    {
        n := 7;
        #import "Lens";
        return 10000*(#insert q) + 100*(#insert,scope(q) q) + (#insert,scope() q);
    }
}
#assert #run probe() == 131327;
"#,
        &["meta"],
    ));
}

#[test]
fn backticks_follow_the_quoted_donor_through_borrowed_blocks() {
    let root = TestRoot::new("quoted-borrowed-blocks");
    success(invoke(
        &root,
        r#"
n :: 9;
read :: () -> int #expand { return `n; }
probe :: () -> int {
    n := 1;
    x := 0;
    y := 0;
    q :: #code {
        wrap :: () -> int #expand { return read(); }
        #insert "x = read(); { n := 5; x = 10*x + read(); }";
        x = 10*x + wrap();
        #insert "y = n;";
    };
    n = 3;
    { n := 7; #insert q; }
    return 10*x + y;
}
#assert #run probe() == 3533;
"#,
        &["meta"],
    ));
}

#[test]
fn pending_overloads_share_a_destination_before_and_after_return() {
    let root = TestRoot::new("pending-overloads");
    success(invoke(
        &root,
        r#"
inner :: () -> int #expand {
    ``pick :: (flag: bool) -> int #expand { if flag return 7; return 0; }
    return 10*``pick(true) + ``pick(2);
}
outer :: () -> int #expand {
    `pick :: (x: int) -> int #expand { return x; }
    before := inner();
    return 100*before + 10*`pick(true) + `pick(2);
}
probe :: () -> int { return outer(); }
#assert #run probe() == 7272;
"#,
        &["meta"],
    ));
}

#[test]
fn inserted_expansions_keep_quoted_imports_but_backticks_select_the_caller() {
    let root = TestRoot::new("inserted-expansion");
    fs::write(
        root.join("origin.jai"),
        r#"
#import "Basic";
packet :: () -> Code {
    return #code {
        ordinary :: () { print(label); }
        emit :: () #expand { print(label); print(`label); }
        call :: () #expand { label := "!"; emit(); }
        ordinary();
        call();
    };
}
#scope_file
label :: "A";
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
Origin :: #import,file "origin.jai";
label :: "B";
probe :: () { #insert #run Origin.packet(); }
#run { probe(); }
main :: () { probe(); }
"#,
        &["run", "--quiet"],
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"AA!AA!");
}

#[test]
fn exported_expansions_keep_their_lexical_storage_and_overloads() {
    let root = TestRoot::new("escaped-expansions");
    let output = invoke(
        &root,
        r#"
#import "Basic";
Counter :: struct { n: int; }
probe :: () #expand { ``increment_counter(2); }
install :: (start: int) #expand {
    `state: Counter;
    state.n = start;
    `count := *state;
    step :: (amount: int) #expand { state.n += amount; }
    `increment_counter :: (amount: int) #expand { step(amount); }
    `increment_counter :: (flag: bool) #expand { if flag state.n += 1; }
    `tail := 41;
    probe();
}
exercise :: (start: int) -> int {
    assert(!#exists(increment_counter));
    install(start);
    assert(#exists(increment_counter));
    assert(tail == 41);
    {
        state := 100;
        increment_counter(true);
        {
            install(30);
            increment_counter(4);
            assert(count.n == 36);
        }
        increment_counter(3);
        assert(state == 100);
    }
    return count.n;
}
#run { assert(exercise(7) == 13); }
main :: () { assert(exercise(10) == 16); }
"#,
        &["run", "--quiet"],
    );
    super::assert_success(&output);
}

#[test]
fn exported_callback_value_keeps_its_definition_scope() {
    let root = TestRoot::new("escaped-callback");
    let output = invoke(
        &root,
        r#"
install :: () #expand {
    value :: 11;
    read :: () -> int { return value; }
    `next :: read;
}
exercise :: () -> int {
    install();
    value := 5;
    f := next;
    return f() + next() + value;
}
#assert #run exercise() == 27;
main :: () {}
"#,
        &["check"],
    );
    super::assert_success(&output);
}

#[test]
fn escaping_a_declaration_does_not_create_a_closure() {
    let root = TestRoot::new("escaped-lifetime");
    for (body, usage, expected) in [
        (
            "`read :: () -> int { return 7; }",
            "n := read();",
            "only `#expand` procedure declarations can escape",
        ),
        (
            "`read :: () -> int #expand { return 7; }",
            "p := read;",
            "requires a direct call",
        ),
        (
            "`read :: () -> int #expand { return caller_only; }",
            "caller_only := 7; x := read();",
            "undeclared name caller_only",
        ),
        (
            "n := 7; `read :: () -> int #expand { return n; }",
            "n := 100; x := read();",
            "expansion local `n` is no longer in scope",
        ),
    ] {
        let source =
            format!("install :: () #expand {{ {body} }} main :: () {{ install(); {usage} }}");
        let result = invoke(&root, &source, &["check"]);
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && error.contains(expected),
            "{error}"
        );
    }
}

#[test]
fn quoted_forward_module_keeps_its_qualified_namespace() {
    let root = TestRoot::new("quoted-forward-module");
    fs::write(
        root.join("answer.jai"),
        r#"
get :: () -> int { return 40; }
#scope_module
Number :: s32;
offset :: 2;
#scope_file
secret :: 7;
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
main :: () -> s32 {
    call :: #code M.get();
    value :: #code cast(M.Number) M.offset;
    visible :: #code #exists(M.offset);
    exported :: #code #exists(M.get);
    alias :: #code #exists(M);
    M :: #import,file "answer.jai";
    late :: #code M.get();
    x: int = #insert call;
    y: int = #insert late;
    z: s32 = #insert value;
    exposed: bool = #insert visible;
    found: bool = #insert exported;
    valid: bool = #insert alias;
    if !valid || !found || exposed || x != y return 1;
    return cast(s32) x + z - 42;
}
"#,
        &["run", "--quiet"],
    );
    super::assert_success(&output);

    // Neither the private declaration nor the shadowed outer alias can supply it.
    fs::write(root.join("outer.jai"), "secret :: 99;").unwrap();
    let invalid = invoke(
        &root,
        r#"
M :: #import,file "outer.jai";
main :: () {
    q :: #code M.secret;
    M :: #import,file "answer.jai";
    x: int = #insert q;
}
"#,
        &["check"],
    );
    assert_eq!(invalid.status.code(), Some(1));
    let message = String::from_utf8_lossy(&invalid.stderr);
    assert!(
        message.contains("unknown module member secret"),
        "{message}"
    );
}

#[test]
fn ambiguous_member_receiver_reports_the_promoted_field() {
    let root = TestRoot::new("ambiguous-member-receiver");
    let output = invoke(
        &root,
        r#"
Item :: struct { field: int; }
Box :: struct { value: Item; }
main :: () {
    using a: Box;
    using b: Box;
    x := value.field;
}
"#,
        &["check"],
    );
    assert_eq!(output.status.code(), Some(1));
    let message = String::from_utf8_lossy(&output.stderr);
    assert!(
        message.contains("ambiguous promoted field `value`"),
        "{message}"
    );
}

#[test]
fn expanded_module_alias_survives_quotation_but_is_not_a_runtime_value() {
    let root = TestRoot::new("expanded-module-alias");
    fs::write(
        root.join("answer.jai"),
        "constant :: 42; get :: () -> int { return constant; }",
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
install :: () #expand { `M :: #import,file "answer.jai"; }
probe :: () -> int {
    install();
    n: int = #insert #code M.constant;
    return n + M.get() + #run M.get();
}
#assert #run probe() == 126;
main :: () -> s32 { return cast(s32) (probe() - 126); }
"#,
        &["run", "--quiet"],
    );
    super::assert_success(&output);

    let invalid = invoke(
        &root,
        r#"
main :: () {
    M :: #import,file "answer.jai";
    other := M;
}
"#,
        &["check"],
    );
    assert_eq!(invalid.status.code(), Some(1));
    let message = String::from_utf8_lossy(&invalid.stderr);
    assert!(
        message.contains("declaration is not a runtime value"),
        "{message}"
    );
}

#[test]
fn inserted_expansions_resolve_imported_overloads_in_a_bucket_iterator() {
    let output = super::run_jai(
        r#"
#import "Bucket_Array";
using,except(byte_swap_in_place) _ :: #import "Bit_Operations";
Triple :: struct { a, b, c: u8; }
byte_swap :: (v: Triple) -> Triple { return .{v.c, v.b, v.a}; }
Marker :: enum u16 { SMALL :: 1; LARGE :: 256; }
probe :: () -> s32 {
    records: Bucket_Array(u16, 2);
    defer uninit(*records);
    bucket_array_add(*records, 1);
    result: s32;
    for *record: records {
        read :: ($T: Type) -> T #expand {
            defer cursor += size_of(T);
            return byte_swap((cast(*T) cursor).*);
        }
        values := u16.[record.*, 0x1234];
        cursor := cast(*u8) values.data;
        if read(Marker) == .LARGE result += 1;
        if read(u16) == 0x3412 result += 2;
    }
    return result;
}
#assert #run probe() == 3;
main :: () -> s32 { return probe() - 3; }
"#,
        "inserted-reader",
    );
    super::assert_success(&output);
}

#[test]
fn nested_iterator_captures_outer_storage_and_keeps_helper_index_lexical() {
    let output = super::run_jai(
        r#"
#import "Basic";
Series :: struct { last: int; }
for_expansion :: (s: *Series, body: Code, flags: For_Flags) #expand {
    for value: 1..s.last {
        `it := value;
        `it_index := value - 1;
        #insert body;
        print("[%]", it);
    }
}
visit :: () {
    for packet: Series.{2} {
        show :: () #expand { print("%/%;", packet, it_index); }
        for other: Series.{2} {
            packet += other;
            show();
        }
    }
}
#run { visit(); }
main :: () { visit(); }
"#,
        "nested-iterator-bindings",
    );
    super::assert_success(&output);
    let visit = b"2/0;[1]4/0;[2][4]3/1;[1]5/1;[2][5]";
    assert_eq!(output.stdout, visit.repeat(2));
}

#[test]
fn grouped_data_projects_one_run_per_site_and_only_demands_selected_inputs() {
    let root = TestRoot::new("grouped-data");
    fs::write(
        root.join("module.jai"),
        r#"
#import "Basic";
pair :: () -> s64, bool { print("module\n"); return 71, true; }
first, second :: #run pair();
unread, read : s64 = missing, 17;
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
#import "Basic";
M :: #import,file "module.jai";
pair :: (site: string) -> s64, s64 { print("%\n", site); return 10, 20; }
x, y : s64 = #run pair("global");
_, B :: #run pair("constant");
S :: struct {
    a, b : s64 = #run pair("field");
    c, d : s64 = 3;
    E, F :: #run pair("member");
}
main :: () {
    s: S;
    #assert M.second && B == 20 && S.F == 20;
    print("% % % % % % % % %\n", x, y, s.a, s.b, s.c, s.d, S.E, S.F, M.read);
}
"#,
        &["run", "--quiet"],
    );
    super::assert_success(&output);
    let mut lines: Vec<_> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .collect();
    lines.sort_unstable();
    assert_eq!(lines, [
        "10 20 10 20 3 3 10 20 17",
        "constant",
        "field",
        "global",
        "member",
        "module"
    ]);
}

#[test]
fn grouped_data_template_reflects_closed_result_types_without_running() {
    let output = super::run_jai(
        r#"
#import "Basic";
pair :: () -> s64, bool { print("activated"); return 10, true; }
S :: struct(T: Type) {
    a,b := #run pair();
    deferred, also_deferred := #run missing(T);
    item: T;
}
main :: () -> s32 {
    src := cast(*Type_Info_Struct) S;
    if src.members.count != 3 return 1;
    if src.members[0].type != type_info(s64) return 2;
    if src.members[1].type != type_info(bool) return 3;
    return 0;
}
"#,
        "grouped-template",
    );
    super::assert_success(&output);
    assert!(output.stdout.is_empty(), "{output:?}");
}

#[test]
fn grouped_data_does_not_zero_fill_or_ignore_mismatched_results() {
    for (fields, error) in [
        (
            "a,b,c: s64 = #run pair();",
            "more assignment targets than #run results",
        ),
        ("a,b: s64 = #run pair();", "cannot convert `bool` to `s64`"),
        ("a,b: s64 = 1,2,3;", "one value per target"),
    ] {
        let source = format!(
            "pair :: () -> s64, bool {{ return 1, true; }} S :: struct {{ {fields} }} main :: () {{ s: S; }}"
        );
        let out = super::run_jai(&source, "grouped-data-invalid");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(error),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn insert_in_a_file_initializer_runs_only_for_its_binding() {
    let root = TestRoot::new("initializer-insert");
    fs::write(
        root.join("module.jai"),
        r#"
#import "Basic";
make :: () -> Code { print("generated\n"); return #code 42; }
unused, value: s32 = cast(s32) (#insert #run make()), 30;
make_extent :: () -> Code { print("size\n"); return #code 3; }
left, right : [#insert #run make_extent()]u8 = missing, also_missing;
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
M :: #import,file "module.jai";
text :: #insert -> string { return "2;"; };
code :: #insert -> Code { return #code 12; };
#insert "offset :: 44;";
main :: () -> s32 { return M.value + text + code - offset; }
"#,
        &["run", "--quiet"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut lines: Vec<_> = output
        .stdout
        .split_inclusive(|&byte| byte == b'\n')
        .collect();
    lines.sort_unstable();
    assert_eq!(lines, [b"generated\n".as_slice(), b"size\n"]);
}

#[test]
fn generated_expansions_reuse_the_definition_not_the_generator() {
    let output = super::run_jai(
        r#"
#import "Basic";
visit :: () -> int {
    #insert -> string {
        print("generated\n");
        return #string END
    base :: 40;
    offset :: (x: int) -> int #expand { return base + x; }
    return offset(1) + offset(2) + offset(3);
END;
    }
}
#run { print("%\n", visit()); }
main :: () { print("%\n", visit()); }
"#,
        "generated-expansion",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"generated\n126\n126\n");
}

#[test]
fn generated_local_bodies_use_their_own_tokens() {
    let output = super::run_jai(
        r#"main :: () -> s32 {
    #insert #string END
    #run { x := 1; }
    identity :: (value: $T) -> T #modify { return true; } { return value; }
    answer := () -> s32 { return 42; };
    return identity(answer()) - 42;
END;
}
"#,
        "generated-bodies",
    );
    super::assert_success(&output);
}

#[test]
fn generated_expansions_reject_caller_only_names_at_the_definition() {
    let root = TestRoot::new("generated-expansion-origin");
    let output = invoke(
        &root,
        r#"main :: () {
    #insert "example :: () #expand { bad = 1; } call :: () #expand { bad := 0; example(); } call();";
}
"#,
        &["check"],
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && error.contains("undeclared name bad")
            && error.contains("<insert>/")
            && error.contains(".jai:1,25")
            && error.matches("Note: expanded here").count() == 2
            && error.contains("Note: inserted here")
            && error.contains("build.jai:2,5"),
        "{error}"
    );
}

#[test]
fn generated_quotes_keep_their_own_syntax_and_live_places() {
    let root = TestRoot::new("generated-quotes");
    success(invoke(
        &root,
        r##"main :: () -> s32 {
    #insert "n:s32 = 4; q :: #code n;";
    #insert "#insert \"update :: #code { n += 2; };\";";
    #insert update;
    (#insert q) += 1;
    return n - 7;
}"##,
        &["run", "-quiet"],
    ));
}

#[test]
fn generated_siblings_share_the_promoted_place_across_shadows() {
    let root = TestRoot::new("generated-quote-siblings");
    success(invoke(
        &root,
        r##"probe :: () -> s32 {
    #insert "#insert \"n:s32 = 4; q :: #code n;\"; update :: #code { (#insert q) += 2; };";
    {
        n: s32 = 8;
        #insert update;
        (#insert q) += 1;
        if n != 8 return 1;
    }
    return n - 7;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }"##,
        &["run", "-quiet"],
    ));
}

#[test]
fn generated_quote_diagnostics_retain_the_payload_and_insertion_sites() {
    let root = TestRoot::new("generated-quote-origin");
    let output = invoke(
        &root,
        r#"main :: () {
    #insert "bad :: #code missing;";
    x := #insert bad;
}"#,
        &["check"],
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && error.contains("undeclared name missing")
            && error.contains("<insert>/")
            && error.contains(".jai:1,14")
            && error.contains("Note: inserted here")
            && error.contains("build.jai:3,10"),
        "{error}"
    );
}

#[test]
fn insertion_generator_diagnostics_retain_the_quote_and_insertion_sites() {
    let root = TestRoot::new("insert-origin");
    fs::write(
        root.join("quote.jai"),
        "bad :: () -> Code {\n    return #code missing;\n}",
    )
    .unwrap();
    let output = invoke(
        &root,
        "#load \"quote.jai\";\nmain :: () {\n    x := #insert #run bad();\n}",
        &["check"],
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && error.contains("undeclared name missing")
            && error.contains("quote.jai:2,")
            && error.contains("build.jai:3,")
            && error.contains("inserted here"),
        "{error}"
    );
}

#[test]
fn insert_does_not_replace_a_dead_capture_with_an_unrelated_local() {
    let root = TestRoot::new("dead-capture");
    let output = invoke(
        &root,
        r#"make :: () -> Code { n: s32 = 9; return #code n; }
main :: () -> s32 { n: s32 = 2; return #insert #run make(); }"#,
        &["check"],
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && error.contains("captured local `n` is no longer in scope")
            && error.contains("inserted here"),
        "{error}"
    );
}

#[test]
fn insert_rejects_unrequested_execution_and_invalid_generator_signatures() {
    let root = TestRoot::new("invalid-generator");
    for (generator, expected) in [
        ("make()", "#insert operand is not a constant"),
        ("#run bad()", "must return exactly one string or Code"),
        ("#run raw()", "must return exactly one string or Code"),
        (
            "-> Code { return \"0\"; }",
            "cannot convert `string` to `Code`",
        ),
    ] {
        let output = invoke(
            &root,
            &format!(
                r#"
#import "Basic";
make :: () -> Code {{ print("unexpected"); return #code 1; }}
bad :: () -> Code, int {{ print("unexpected"); return #code 1, 2; }}
raw :: () -> *void {{ print("unexpected"); return null; }}
main :: () {{ x := #insert {generator}; }}
"#
            ),
            &["check"],
        );
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(expected),
            "{generator}: {error}"
        );
        assert!(output.stdout.is_empty(), "{generator}: {:?}", output.stdout);
    }
}

#[test]
fn insertion_generators_and_ordinary_procedures_do_not_capture_runtime_locals() {
    let root = TestRoot::new("no-runtime-capture");
    for source in [
        r#"
apply :: (hidden: s32) -> s32 #expand {
    return #insert -> string { if hidden == 0 return "0"; return "1"; };
}
main :: () -> s32 { value: s32; return apply(value); }
"#,
        r#"
apply :: (hidden: ..Type) #expand {
    #insert -> string { for hidden {} return ""; }
}
main :: () { apply(bool); }
"#,
        r#"
main :: () -> s32 {
    hidden: s32;
    local :: () -> s32 { return hidden; }
    return local();
}
"#,
        r#"
main :: () {
    #insert #code {
        hidden: s32;
        local :: () { hidden += 1; }
        local();
    }
}
"#,
    ] {
        let output = invoke(&root, source, &["check"]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains("undeclared name hidden"),
            "{source}: {error}"
        );
    }
}

#[test]
fn inserted_statement_lists_share_storage_and_cleanup_order_with_siblings() {
    let root = TestRoot::new("inserted-list");
    success(invoke(
        &root,
        r##"
probe :: () -> s32 {
    result: s32;
    base: s32 = 1;
    {
        header :: "count: s32 = base; step :: 2; defer result = result * 10 + count;";
        #insert "#insert header;";
        count += 1;
        for 1..2 { #insert "count += step;"; }
        #insert "{ count: s32 = 3; defer result = count; }";
        if result != 3 return 1;
        defer result = result * 10 + 4;
        #insert "count += 1;";
    }
    return result;
}
#assert #run probe() == 347;
main :: () -> s32 { return probe() - 347; }
"##,
        &["run"],
    ));
}

#[test]
fn inserted_declarations_do_not_escape_real_blocks() {
    let root = TestRoot::new("inserted-block");
    for insertion in [
        r#"#insert "{ hidden: s32; }";"#,
        r#"{ #insert "hidden: s32;"; }"#,
        "block :: #code { hidden: s32; }; #insert block;",
    ] {
        let output = invoke(
            &root,
            &format!("main :: () -> s32 {{ {insertion} return hidden; }}"),
            &["check"],
        );
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains("undeclared name hidden"),
            "{insertion}: {error}"
        );
    }
}

#[test]
fn workspace_input_fault_points_to_the_failing_call_before_and_after_a_yield() {
    for target in ["0", "compiler_create_workspace(\"child\")"] {
        let source = format!(
            r#"#import "Compiler";
submit :: () {{
    bytes: [12]u8 = ---;
    text := string.{{12, bytes.data}};
    add_build_string(text, {target});
}}
#run submit();
main :: () {{}}
"#
        );
        let output = super::run_jai(&source, "workspace-input-fault");
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(err.contains("is not initialized"), "{err}");
        assert!(err.contains("main.jai:5,5"), "{err}");
        assert!(err.contains("main.jai:7,1"), "{err}");
    }
}

#[test]
fn compiler_type_table_observes_each_selected_workspace() {
    let root = TestRoot::new("compiler-type-tables");
    success(invoke(
        &root,
        r##"
#import "Compiler";
Current_Only :: struct { payload: s64; }

canonical_caller :: (w: Workspace) -> bool {
    for get_type_table(w) if it == type_info(Current_Only) return true;
    return false;
}

member_offset :: (table: [] *Type_Info, name: string) -> int {
    for table {
        if it.type != .STRUCT continue;
        info := cast(*Type_Info_Struct) it;
        if info.name != name continue;
        for member: info.members if member.name == "payload" return member.offset_in_bytes;
    }
    return -1;
}

#run {
    if size_of(Current_Only) != 8 compiler_report("wrong current layout");
    a := compiler_create_workspace("first");
    b := compiler_create_workspace("second");
    for .[a, b] {
        options := get_build_options(it);
        options.output_type = .NO_OUTPUT;
        set_build_options(options, it);
        compiler_begin_intercept(it);
    }
    // An inferred null formal must have a concrete, reflectable signature.
    add_build_string("notify :: (user_data := null) {}", a);
    add_build_string("First_Only :: struct { prefix: u8; payload: s64; }", a);
    add_build_string("Second_Only :: struct { prefix: [16] u8; payload: s64; }", b);
    finished := 0;
    while finished < 2 {
        message := compiler_wait_for_message();
        if !message compiler_report("lost child");
        if message.kind == .PHASE && (cast(*Message_Phase) message).phase == .TYPECHECKED_ALL_WE_CAN {
            if message.workspace == a && member_offset(get_type_table(a), "First_Only") != 8
                compiler_report("active first workspace was not reflected");
            if message.workspace == b && member_offset(get_type_table(b), "Second_Only") != 16
                compiler_report("active second workspace was not reflected");
        }
        if message.kind != .COMPLETE continue;
        if (cast(*Message_Complete) message).error_code != .NONE compiler_report("child failed");
        compiler_end_intercept(message.workspace);
        finished += 1;
    }
    first_table := get_type_table(a);
    second_table := get_type_table(w = b);
    if member_offset(first_table, "First_Only") != 8 || member_offset(first_table, "Second_Only") != -1
        compiler_report("wrong first workspace type table");
    if member_offset(second_table, "Second_Only") != 16 || member_offset(second_table, "First_Only") != -1
        compiler_report("wrong second workspace type table");
    current := get_type_table();
    if member_offset(current, "Current_Only") != 0 || member_offset(current, "First_Only") != -1
        compiler_report("omitted workspace did not select the caller");
    canonical := false;
    for current if it == type_info(Current_Only) canonical = true;
    if !canonical compiler_report("the caller's Type_Info lost its canonical identity");
    if !canonical_caller(-1) compiler_report("-1 did not select the canonical caller descriptor");
    if !canonical_caller(0) compiler_report("0 did not select the canonical caller descriptor");
    if !canonical_caller(get_current_workspace()) compiler_report("the current handle lost descriptor identity");
    compiler_destroy_workspace(a);
    compiler_destroy_workspace(b);
}
"##,
        &["meta"],
    ));
}

#[test]
fn typechecked_loads_follow_the_scoped_file_not_its_path() {
    // One physical source, both in the program and nested under an import.
    let root = TestRoot::new("checked-loads");
    fs::write(
        root.join("shared.jai"),
        r##"loaded :: () -> int {
    local := 7;
    return local;
} @watch
"##,
    )
    .unwrap();
    fs::write(
        root.join("imported.jai"),
        r##"#load "shared.jai";
"##,
    )
    .unwrap();
    fs::write(
        root.join("child.jai"),
        r##"#load "shared.jai";
M :: #import,file "imported.jai";
main :: () { a := loaded() + M.loaded(); } @watch
"##,
    )
    .unwrap();
    success(invoke(
        &root,
        r##"#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_file("child.jai", w);
    add_build_string("generated :: () {} @watch", w);
    imported: string;
    direct, nested: *Message_File;
    generated := false;
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w compiler_report("lost child");
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete) m).error_code != .NONE compiler_report("child failed");
            break;
        }
        if m.kind == .IMPORT {
            i := cast(*Message_Import) m;
            if i.module_name == "imported.jai" imported = i.fully_pathed_filename;
        }
        if m.kind != .TYPECHECKED continue;
        code := cast(*Message_Typechecked) m;
        for code.declarations {
            if it.expression.enclosing_load != code.all[0].expression.enclosing_load compiler_report("split declaration provenance");
        }
        for code.all {
            x := it.expression;
            f := x.enclosing_load;
            if !f || f.kind != .FILE || f.workspace != w compiler_report("wrong source file");
            i := f.enclosing_import;
            if !i || i.kind != .IMPORT || i.workspace != w compiler_report("wrong module owner");
            loc := make_location(x);
            if !f.fully_pathed_filename || f.fully_pathed_filename != loc.fully_pathed_filename compiler_report("wrong child path");
            if f.from_a_string && i.module_type == .MAIN_PROGRAM generated = true;
            if x.kind != .DECLARATION || (cast(*Code_Declaration) x).name != "local" continue;
            if loc.line_number != 2 || loc.character_number != 5 || f.from_a_string compiler_report("wrong local span");
            if i.module_type == .MAIN_PROGRAM direct = f;
            if i.module_type == .FILE && i.module_name == "imported.jai" && i.fully_pathed_filename == imported nested = f;
        }
    }
    if !generated || !direct || !nested || direct == nested || !imported compiler_report("missing distinct loads");
    if direct.fully_pathed_filename != nested.fully_pathed_filename || direct.fully_pathed_filename == imported compiler_report("lost #load path");
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
"##,
        &["check"],
    ));
}

#[test]
fn typechecked_module_parameter_common_code_has_file_without_import() {
    let root = TestRoot::new("checked-common-code");
    fs::write(
        root.join("Witness.jai"),
        r#"#module_parameters(N := 1) {
    Common :: struct { member: s64; } @watch
}
thing :: () -> s64 { c: Common; return c.member + N; } @watch
"#,
    )
    .unwrap();
    fs::write(
        root.join("child.jai"),
        r#"M :: #import "Witness";
#assert #run M.thing() == 1;
"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
inspect :: (skip_imports: bool) {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.import_path = .["."];
    set_build_options(o, w);
    flags: Intercept_Flags = .SKIP_EXPRESSIONS_WITHOUT_NOTES;
    if skip_imports flags |= .SKIP_IMPORTS;
    compiler_begin_intercept(w, flags);
    add_build_file("child.jai", w);
    imported, common_path: string;
    common, selected := 0, 0;
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w compiler_report("lost child workspace");
        if m.kind == .COMPLETE {
            assert(m.(*Message_Complete).error_code == .NONE);
            break;
        }
        if m.kind == .IMPORT {
            i := m.(*Message_Import);
            if i.module_name == "Witness" {
                assert(i.module_type == .FILE);
                imported = i.fully_pathed_filename;
            }
        }
        if m.kind != .TYPECHECKED continue;
        code := m.(*Message_Typechecked);
        for code.structs {
            s := it.expression;
            if s.name != "Common" continue;
            common += 1;
            loc := make_location(s);
            assert(loc.line_number == 2 && loc.character_number == 5);
            common_path = loc.fully_pathed_filename;
            f := s.node.enclosing_load;
            assert(f && f.kind == .FILE && f.workspace == w && !f.from_a_string);
            assert(f.fully_pathed_filename == common_path);
            assert(f.enclosing_import == null);
            assert(s.defined_type && s.node.type == cast(*Type_Info)s.defined_type);
            assert(s.defined_type.runtime_size == 8 && s.defined_type.members.count == 1);
            assert(s.defined_type.members[0].name == "member");
        }
        for code.procedure_headers {
            p := it.expression;
            if p.name != "thing" continue;
            selected += 1;
            f := p.node.enclosing_load;
            assert(f && f.workspace == w && !f.from_a_string);
            i := f.enclosing_import;
            assert(i && i.workspace == w && i.module_type == .FILE && i.module_name == "Witness");
            assert(f.fully_pathed_filename == i.fully_pathed_filename);
        }
    }
    assert(imported != "");
    if skip_imports assert(common == 0 && selected == 0);
    else assert(common == 1 && selected == 1 && common_path == imported);
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}

#run { inspect(false); inspect(true); }
"#,
        &["check"],
    ));
}

#[test]
fn typechecked_loads_do_not_grant_source_attachment() {
    let root = TestRoot::new("checked-load-attachment");
    let output = invoke(
        &root,
        r##"#import "Compiler";
#run {
    w := compiler_create_workspace();
    compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_string("sample :: () {} @watch", w);
    while true {
        m := compiler_wait_for_message();
        if !m || m.kind == .COMPLETE compiler_report("missing declaration");
        if m.kind != .TYPECHECKED continue;
        code := cast(*Message_Typechecked) m;
        f := code.all[0].expression.enclosing_load;
        if !f compiler_report("missing load");
        add_build_string("unexpected :: 7;", w, f);
        compiler_report("unexpected attachment grant");
    }
}
"##,
        &["check"],
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && error.contains("add_build_string target is not an issued compiler message"),
        "{error}"
    );
}

#[test]
fn typechecked_descriptors_follow_the_checked_root_and_workspace() {
    let root = TestRoot::new("checked-root-descriptors");
    // The pointer signature checks without the pointee shape. Publication
    // must not request the invalid pointee or an unrelated unused body.
    fs::write(
        root.join("latent.jai"),
        r##"Opaque :: struct { field: Missing; } @never
unused :: () { missing(); } @never
"##,
    )
    .unwrap();
    fs::write(
        root.join("child.jai"),
        r##"Api :: struct @selected(21) { prefix: u8; payload: s64; } @tail
send :: (item: Api) -> s32 { return 7; } @call(42) @selector(send:to:)
generic :: (item: $T) {} @template
#import,file "latent.jai";
opaque :: (unused: *Opaque) {} @opaque
"##,
    )
    .unwrap();
    success(invoke(
        &root,
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_file("child.jai", w);
    other := compiler_create_workspace();
    set_build_options(options, other);
    compiler_begin_intercept(other, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_string("Api :: struct { prefix: [16]u8; payload: s64; } @sibling", other);
    sibling: *Code_Struct;
    api: *Code_Struct;
    send: *Code_Procedure_Header;
    unknown := 0;
    finished := 0;
    while finished < 2 {
        m := compiler_wait_for_message();
        if !m || (m.workspace != w && m.workspace != other) compiler_report("lost child");
        if m.kind == .TYPECHECKED {
            typed := cast(*Message_Typechecked) m;
            for typed.structs {
                s := it.expression;
                if m.workspace == other {
                    if sibling || s.name != "Api" || s.notes[0].text != "sibling" compiler_report("wrong sibling");
                    sibling = s;
                    continue;
                }
                if api || s.name != "Api" || s.location.l0 != 1 || s.notes.count != 2 || s.notes[0].text != "selected(21)" || s.notes[1].text != "tail" compiler_report("wrong struct event");
                if !s.defined_type || cast(*Type_Info) s.defined_type != s.node.type || s.defined_type.type != .STRUCT compiler_report("missing struct descriptor");
                if s.defined_type.notes.count != 2 || s.defined_type.notes[0] != s.notes[0].text || s.defined_type.notes[1] != s.notes[1].text compiler_report("struct notes disagree with descriptor");
                api = s;
            }
            for typed.procedure_headers {
                h := it.expression;
                if h.name == "generic" || h.name == "opaque" {
                    if h.node.type compiler_report("fabricated type for incomplete signature");
                    unknown += 1;
                    continue;
                }
                if send || h.name != "send" || h.location.l0 != 2 || h.notes.count != 2 || h.notes[0].text != "call(42)" || h.notes[1].text != "selector(send:to:)" compiler_report("wrong procedure event");
                if !h.node.type || h.node.type.type != .PROCEDURE compiler_report("missing procedure descriptor");
                send = h;
            }
        }
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete) m).error_code != .NONE compiler_report("child failed");
            finished += 1;
        }
    }
    if !api || !send || unknown != 2 compiler_report("missing events");
    if !sibling || !sibling.defined_type || sibling.defined_type == api.defined_type compiler_report("lost sibling ownership");
    if (cast(*Type_Info_Struct) sibling.defined_type).members[1].offset_in_bytes != 16 compiler_report("wrong sibling layout");
    info := cast(*Type_Info_Struct) api.defined_type;
    if info.name != "Api" || info.runtime_size != 16 || info.members.count != 2 compiler_report("wrong struct layout");
    field := info.members[1];
    if field.name != "payload" || field.offset_in_bytes != 8 || field.type.runtime_size != 8 compiler_report("wrong member layout");
    proc := cast(*Type_Info_Procedure) send.node.type;
    if proc.argument_types.count != 1 || proc.argument_types[0] != api.node.type compiler_report("wrong argument type");
    if proc.return_types.count != 1 || proc.return_types[0].type != .INTEGER || proc.return_types[0].runtime_size != 4 compiler_report("wrong return type");
    compiler_end_intercept(other);
    saved := compiler_get_code(cast(*Code_Node) sibling);
    compiler_destroy_workspace(other);
    // Only the captured syntax survives for other. The first child's checked view is still live.
    root := compiler_get_nodes(saved);
    if !root || root.kind != .STRUCT compiler_report("lost captured struct");
    restored := cast(*Code_Struct) root;
    if restored.name != "Api" || restored.notes.count != 1 || restored.notes[0].text != "sibling" compiler_report("lost captured syntax");
    if api.notes[0].text != "selected(21)" || api.defined_type.members[1].offset_in_bytes != 8 compiler_report("retired the live sibling");
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
"##,
        &["meta"],
    ));
}

#[test]
fn typechecked_type_application_retains_an_arrow_callback() {
    let root = TestRoot::new("checked-type-application-arrow");
    // This demand checks the concrete type; the unrelated body stays lazy.
    fs::write(
        root.join("child.jai"),
        r#"Box :: struct (cb: (s64) -> s64) { member: s64; }
witness: Box(cb = x => x + 1);
#assert size_of(type_of(witness)) == 8;
unused :: () { missing_symbol(); }
"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    options.dead_code_elimination = .ALL;
    set_build_options(options, w);
    compiler_begin_intercept(w);
    add_build_file("child.jai", w);
    seen := false;
    while true {
        m := compiler_wait_for_message();
        assert(m != null && m.workspace == w);
        if m.kind == .COMPLETE {
            assert(m.(*Message_Complete).error_code == .NONE);
            break;
        }
        if m.kind != .TYPECHECKED continue;
        for m.(*Message_Typechecked).declarations {
            decl := it.expression;
            if decl.name != "witness" continue;
            assert(!seen);
            seen = true;
            assert(decl.type_inst && decl.type_inst.type_valued_expression);
            node := decl.type_inst.type_valued_expression;
            assert(node.kind == .PROCEDURE_CALL);
            call := cast(*Code_Procedure_Call) node;
            assert(call.arguments_unsorted.count == 1);
            arg := call.arguments_unsorted[0];
            assert(arg.name && arg.name.kind == .IDENT);
            assert(arg.expression && arg.expression.kind == .PROCEDURE_HEADER);
            lambda := cast(*Code_Procedure_Header) arg.expression;
            assert(lambda.arguments.count == 1 && lambda.arguments[0].name == "x");
            assert(lambda.body_or_null != null);
            loc := make_location(arg.expression);
            assert(loc.line_number == 2 && loc.character_number == 19);
        }
    }
    assert(seen);
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
"#,
        &["check"],
    ));
}

#[test]
fn typechecked_declarations_use_only_selected_local_types() {
    let root = TestRoot::new("checked-locals");
    // The local pointer needs neither the invalid pointee nor its layout.
    fs::write(
        root.join("latent.jai"),
        "Opaque :: struct { field: Missing; }",
    )
    .unwrap();
    fs::write(
        root.join("child.jai"),
        r##"#import,file "latent.jai";
root: *int; @selected
Handler :: #type (n: s32) #c_call #no_context; @selected
inspect :: () {
    Alias :: Handler;
    a: *int;
    b := *a;
    c: ***int;
    latent: *Opaque;
    #if false { incidental: *int; }
} @selected
"##,
    )
    .unwrap();
    success(invoke(
        &root,
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_file("child.jai", w);
    root, a, b, c, alias: *Type_Info;
    headers, skipped := 0, 0;
    seen := 0;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete) m).error_code != .NONE compiler_report("child failed");
            break;
        }
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .TYPECHECKED_ALL_WE_CAN {
            for get_type_table(w) if it == a || it == b || it == c seen += 1;
        }
        if m.kind != .TYPECHECKED continue;
        tc := cast(*Message_Typechecked) m;
        for tc.declarations {
            d := cast(*Code_Declaration) it.expression;
            if d.name == "root" root = d.type;
            if d.name == "inspect" || d.name == "Handler" {
                if !d.type || d.type.type != .PROCEDURE || d.type != tc.all[0].expression.type
                    compiler_report("lost header identity");
                headers += 1;
            }
        }
        for expr: tc.all for expr.subexpressions {
            if it.kind != .DECLARATION continue;
            d := cast(*Code_Declaration) it;
            if d.name == "Alias" alias = d.type;
            if d.name == "a" a = d.type;
            if d.name == "b" b = d.type;
            if d.name == "c" c = d.type;
            if d.name == "incidental" || d.name == "latent" {
                if d.type compiler_report("typed an unavailable declaration");
                skipped += 1;
            }
        }
    }
    if !alias || alias.type != .TYPE compiler_report("missing local callback alias type");
    if seen != 3 compiler_report("lost canonical pointer types");
    if headers != 2 || skipped != 2 compiler_report("missing declarations");
    if !a || !b || !c || a != root compiler_report("missing or inconsistent local types");
    if a.type != .POINTER || (cast(*Type_Info_Pointer) a).pointer_to.type != .INTEGER compiler_report("wrong a");
    if b.type != .POINTER || (cast(*Type_Info_Pointer) b).pointer_to != a compiler_report("wrong b");
    if c.type != .POINTER || (cast(*Type_Info_Pointer) c).pointer_to != b compiler_report("wrong c");
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
"##,
        &["meta"],
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn workspace_query_reuses_callbacks_but_cannot_load_them() {
    // The sibling checks the template. The field type also checks the bound
    // Child_Ops type without asking the VM to initialize its array.
    let child = r#"
libc :: #system_library "c";
magnitude :: (n: s32) -> s32 #foreign libc "abs";
Op :: #type (n: s32) -> s32 #c_call;
ops : []Op : .[magnitude];
Token :: struct(T: Type, Child_Ops: T) { x: type_of(Child_Ops); }
#assert size_of(Token([]Op, ops)) == size_of([]Op);
#run { td := type_info(Token(int, 7)); }
"#;
    let query = r#"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("child.jai", w);
    seen := false;
    while true {
        m := compiler_wait_for_message();
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete)m).error_code != .NONE compiler_report("child failed");
            break;
        }
        if m.kind != .PHASE || (cast(*Message_Phase)m).phase != .TYPECHECKED_ALL_WE_CAN continue;
        for get_type_table(w) {
            if it.type != .STRUCT continue;
            td := cast(*Type_Info_Struct)it;
            for p: td.specified_parameters if p.name == "Child_Ops" && p.type.type == .ARRAY seen = true;
        }
    }
    if !seen compiler_report("missing child operations");
    compiler_end_intercept(w);
}
"#;
    let root = TestRoot::new("descriptor-callback");
    fs::write(root.join("child.jai"), child).unwrap();
    let cold = invoke(&root, query, &["meta"]);
    let stderr = String::from_utf8_lossy(&cold.stderr);
    assert!(!cold.status.success(), "{cold:?}");
    assert!(
        stderr.contains("cannot initialize foreign procedure `abs` during a read-only query")
            && stderr.contains("get_type_table(w)")
            && !stderr.contains("Internal compiler error"),
        "{stderr}"
    );
    fs::write(
        root.join("child.jai"),
        format!("{child}#assert #run ops[0](-42) == 42;\n"),
    )
    .unwrap();
    success(invoke(&root, query, &["meta"]));
}

#[test]
fn workspace_descriptor_initializer_survives_intercept_turnover() {
    let root = TestRoot::new("descriptor-initializer-turnover");
    success(invoke(
        &root,
        r##"
#import "Compiler";
Observed_Layout :: struct { payload: s64; }
find_struct :: (w: Workspace, name: string) -> *Type_Info_Struct {
    for get_type_table(w) {
        if it.type != .STRUCT continue;
        info := cast(*Type_Info_Struct) it;
        if info.name == name return info;
    }
    return null;
}
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("Observed :: struct { payload: s64 = 37; }", w);
    saved: *Type_Info_Struct;
    later_seen := false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost workspace");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .TYPECHECKED_ALL_WE_CAN {
            now := find_struct(w, "Observed");
            if !now || !now.initializer compiler_report("missing reflected initializer");
            if !saved {
                saved = now;
                if find_struct(w, "Observed") != saved compiler_report("unstable descriptor");
                compiler_end_intercept(w);
                compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
                add_build_string("Later :: struct { other: s64; } @new_wave", w);
            } else if saved != now compiler_report("old descriptor lost across frontier");
        }
        if m.kind == .TYPECHECKED {
            for (cast(*Message_Typechecked)m).structs {
                if it.expression.notes.count && it.expression.notes[0].text == "new_wave" {
                    ty := it.expression.defined_type;
                    if !ty || ty == saved || ty.name != "Later" compiler_report("wrong checked wave descriptor");
                    later_seen = true;
                }
            }
        }
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete)m).error_code != .NONE compiler_report("child failed");
            break;
        }
    }
    if !saved || !later_seen || find_struct(w, "Observed") != saved compiler_report("missing wave");
    out: Observed_Layout;
    saved.initializer(*out);
    if out.payload != 37 compiler_report("wrong reflected initializer result");
    compiler_end_intercept(w);
}
"##,
        &["meta"],
    ));
}

#[test]
fn workspace_descriptor_requests_keep_the_shared_instruction_budget() {
    let root = TestRoot::new("descriptor-instruction-budget");
    let source = r##"
#import "Basic";
#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("Observed :: struct { payload: s64; }", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost workspace");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .TYPECHECKED_ALL_WE_CAN {
            for i: 1..8192 {
                table := get_type_table(w);
                if !table.count compiler_report("missing table");
                if i == 16 print("16 reads\n");
            }
        }
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
}
"##;
    success(invoke(&root, source, &["meta"]));
    let output = invoke(&root, source, &["meta", "--ctfe-instructions", "20000"]);
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{error}");
    assert_eq!(output.stdout, b"16 reads\n");
    assert!(
        error.contains("compile-time execution exceeded the configured instruction limit"),
        "{error}"
    );
}

#[test]
fn typechecked_descriptors_share_identity_with_later_observations() {
    let root = TestRoot::new("checked-descriptor-snapshots");
    // Stock startup seals Context. Use the existing freestanding runtime so
    // later source can legally extend it between two observed tables.
    let modules = root.join("modules");
    fs::create_dir_all(modules.join("Runtime_Support")).unwrap();
    fs::create_dir_all(modules.join("Preload")).unwrap();
    fs::write(
        modules.join("Runtime_Support/module.jai"),
        include_bytes!("../fixtures/coff_efi_runtime_support.jai"),
    )
    .unwrap();
    fs::write(
        modules.join("Preload/module.jai"),
        include_bytes!("../../../../modules/Preload/module.jai"),
    )
    .unwrap();
    fs::write(root.join("build.jai"), r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_string("Api :: struct { prefix: u8; payload: s64; } @selected", w);
    add_build_string("#import \"Compiler\"; Holder :: struct { ctx: *Context; } Defaults :: struct { info := type_info(Context); }", w);
    check_default :: "#run { h: Defaults; if h.info != type_info(Context) compiler_report(\"stale default\"); }";
    add_build_string(check_default, w);
    previous: *Type_Info_Struct;
    api, local: *Type_Info;
    old: [] *Type_Info;
    fn_type: *Type_Info;
    phase := 0;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost workspace");
        if m.kind == .TYPECHECKED {
            typed := cast(*Message_Typechecked) m;
            for typed.structs {
                if it.expression.notes[0].text == "different" {
                    local = it.expression.node.type;
                    if !local || local == api || local.runtime_size != 4 compiler_report("same name is not same declaration");
                    continue;
                }
                if api compiler_report("replayed event");
                api = cast(*Type_Info) it.expression.defined_type;
            }
            for typed.procedure_headers {
                fn_type = it.expression.node.type;
                if !fn_type || fn_type.type != .PROCEDURE compiler_report("missing procedure");
                p := cast(*Type_Info_Procedure) fn_type;
                if p.argument_types.count != 1 || p.argument_types[0] != api compiler_report("argument across waves");
            }
        }
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .TYPECHECKED_ALL_WE_CAN {
            table := get_type_table(w);
            seen := 0;
            current: *Type_Info_Struct;
            for table {
                if it.type == .STRUCT && (cast(*Type_Info_Struct) it).name == "Holder" {
                    member := (cast(*Type_Info_Struct) it).members[0];
                    current = cast(*Type_Info_Struct) (cast(*Type_Info_Pointer) member.type).pointer_to;
                }
                if it == api seen += 1;
                if fn_type && it == fn_type seen += 1;
                if local && it == local seen += 1;
            }
            if seen != phase * 2 + 1 compiler_report("noncanonical table");
            if !current || current.name != "Context" compiler_report("missing Context");
            if phase == 0 {
                previous = current;
                old = table;
                add_build_string("#scope_file\nApi :: struct { payload: s32; } @different", w);
                add_build_string("#add_context extra: s64; send :: (item: Api) -> s32 { return 7; } @call", w);
                add_build_string(check_default, w);
            } else {
                if current == previous || current.members.count != previous.members.count + 1 compiler_report("stale Context");
            }
            phase += 1;
        }
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete) m).error_code != .NONE compiler_report("child failed");
            break;
        }
    }
    if !api || !local || !fn_type || phase != 2 compiler_report("missing types");
    if old.count >= get_type_table(w).count compiler_report("old view changed");
    for old if it == local || it == fn_type compiler_report("old contents changed");
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
"##).unwrap();
    success(
        Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(root.join("."))
            .env("JAI_MODULES_DIR", modules)
            .args(["meta", "build.jai", "-no_color", "-j", "1"])
            .output()
            .unwrap(),
    );
}

#[test]
fn typechecked_posix_pthread_headers_publish_linux_x64_signatures() {
    let root = TestRoot::new("checked-posix-pthread-signatures");
    success(invoke(
        &root,
        r##"
#import "Compiler";
#import "Basic";

check_pointer :: (t: *Type_Info, byte_size: int) {
    if !t || t.type != .POINTER compiler_report("expected pthread pointer argument");
    pointee := (cast(*Type_Info_Pointer) t).pointer_to;
    if !pointee || pointee.type != .STRUCT || pointee.runtime_size != byte_size
        compiler_report("wrong pthread pointee layout");
}

#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.os_target = .LINUX;
    o.cpu_target = .X64;
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .NONE;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_PROCEDURE_BODIES | .SKIP_STRUCTS | .SKIP_OTHERS);
    add_build_string("#assert OS == .LINUX && CPU == .X64; #import \"POSIX\"; #import \"Basic\";", w);
    names :: string.["pthread_mutex_lock", "pthread_mutex_trylock", "pthread_mutex_unlock", "pthread_cond_wait"];
    delivered: [4] *Type_Info_Procedure;
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w compiler_report("lost pthread workspace");
        if m.kind == .TYPECHECKED {
            for (cast(*Message_Typechecked) m).procedure_headers {
                h := it.expression;
                for name, i: names if h.name == name {
                    // Read the original header, without a later type-table request.
                    if delivered[i] || !h.node.type || h.node.type.type != .PROCEDURE
                        compiler_report("missing or duplicate pthread procedure descriptor");
                    p := cast(*Type_Info_Procedure) h.node.type;
                    if p.return_types.count != 1 || p.return_types[0].type != .INTEGER || p.return_types[0].runtime_size != 4
                        compiler_report("wrong pthread return type");
                    if p.argument_types.count != ifx i == 3 then 2 else 1
                        compiler_report("wrong pthread argument count");
                    check_pointer(p.argument_types[p.argument_types.count - 1], 40);
                    if i == 3 check_pointer(p.argument_types[0], 48);
                    delivered[i] = p;
                }
            }
        }
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete) m).error_code != .NONE compiler_report("pthread workspace failed");
            break;
        }
    }
    for delivered if !it compiler_report("missing pthread header event");
    if delivered[0] != delivered[1] || delivered[0] != delivered[2]
        compiler_report("mutex procedure descriptors do not share identity");
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
"##,
        &["meta"],
    ));
}

#[test]
fn type_table_request_preserves_prior_child_error() {
    let root = TestRoot::new("failed-type-table");
    // A type-table query alone does not demand an unused constant's value.
    fs::write(
        root.join("child.jai"),
        "invalid_constant: string : ---;\n#assert invalid_constant.count == 0;\n",
    )
    .unwrap();
    let output = invoke(
        &root,
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("child.jai", w);
    while true {
        message := compiler_wait_for_message();
        if !message compiler_report("lost child");
        if message.kind == .PHASE && (cast(*Message_Phase) message).phase == .TYPECHECKED_ALL_WE_CAN {
            get_type_table(w);
            compiler_report("failed-workspace reflection unexpectedly returned");
        }
        if message.kind == .COMPLETE compiler_report("missing checked phase");
    }
}
"##,
        &["meta"],
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("get_type_table cannot observe a workspace with compilation errors"),
        "{stderr}"
    );
    assert!(stderr.contains("child.jai:1,"), "{stderr}");
    assert!(
        stderr.contains("expression is not a compile-time constant"),
        "{stderr}"
    );
    assert!(!stderr.contains("workspace reflection ABI"), "{stderr}");
}

#[test]
fn first_type_table_request_after_completion_is_not_an_empty_table() {
    let root = TestRoot::new("closed-type-table");
    let output = invoke(
        &root,
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("Unobserved :: struct { x: s64; }", w);
    while true {
        message := compiler_wait_for_message();
        if !message compiler_report("lost child");
        if message.kind == .COMPLETE break;
    }
    get_type_table(w);
}
"##,
        &["meta"],
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("before workspace completion"), "{stderr}");
}

#[test]
fn empty_workspace_inspection_leaves_only_the_outer_program_to_run() {
    let root = TestRoot::new("empty-workspace-inspection");
    let output = invoke(
        &root,
        r#"
#import "Compiler";
#run {
    outer := get_current_workspace();
    child := compiler_create_workspace();
    if !child || child == outer || !get_build_options(child).do_output compiler_report("invalid child");
    watched := compiler_create_workspace("watched");
    compiler_begin_intercept(watched, .SKIP_ALL);
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != watched compiler_report("missing child");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .ALL_TARGET_CODE_BUILT compiler_report("unexpected output");
        if m.kind != .COMPLETE continue;
        if (cast(*Message_Complete)m).error_code != .NONE compiler_report("inspection failed");
        break;
    }
    compiler_end_intercept(watched);
}
main :: () -> s32 { return 7; }
"#,
        &["run", "-o", "outer"],
    );
    assert_eq!(output.status.code(), Some(7), "{output:?}");
}

#[test]
fn empty_workspace_with_a_requested_executable_still_needs_an_entry() {
    for request in [
        r#"add_build_string("", w);"#,
        "set_build_options(get_build_options(w), w);",
        "set_build_options_dc(.{do_output=true}, w);",
    ] {
        let root = TestRoot::new("empty-workspace-output");
        let output = invoke(
            &root,
            &format!(
                r#"#import "Compiler"; #run {{ w := compiler_create_workspace(); {request} }}"#
            ),
            &["meta"],
        );
        assert_eq!(output.status.code(), Some(1), "{request}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("no entry procedure named `main`"),
            "{request}: {output:?}"
        );
    }
}

#[test]
fn optimization_presets_edit_only_the_local_policy() {
    let root = TestRoot::new("meta-optimization");
    success(invoke(
        &root,
        r#"#import "Compiler";

check_preset :: (mode: Optimization_Type, level: u8, preserve: bool) {
    o := get_build_options();
    marker := "unchanged";
    o.llvm_options.target_system_cpu = marker;
    o.llvm_options.code_gen_size_level = 2;
    o.stack_trace = preserve;
    o.backtrace_on_crash = .OFF;
    o.array_bounds_check = .ALWAYS;
    o.cast_bounds_check = .NONFATAL;
    o.arithmetic_overflow_check = .FATAL;
    o.math_bounds_check = .OFF;
    o.null_pointer_check = .OFF;
    o.emit_debug_info = .DWARF;
    apply: #type (*Build_Options, Optimization_Type, bool) #no_context = set_optimization;
    apply(*o, mode, preserve);
    if o.optimization_level != level ||
       o.llvm_options.code_gen_optimization_level != level || o.llvm_options.code_gen_size_level != 0
        compiler_report("wrong codegen levels");
    if o.enable_frame_pointers != (level == 0 || preserve) || o.enable_bytecode_inliner != (level != 0)
        compiler_report("wrong frame/inliner policy");
    if o.stack_trace != preserve || o.backtrace_on_crash != .OFF || o.llvm_options.target_system_cpu.data != marker.data
        compiler_report("unrelated option changed");
    if level == 0 {
        if o.emit_debug_info != .DEFAULT compiler_report("debug format was not reset");
        if o.array_bounds_check != .ON || o.cast_bounds_check != .FATAL || o.arithmetic_overflow_check != .NONFATAL ||
           o.math_bounds_check != .NONFATAL || o.null_pointer_check != .ON
            compiler_report("debug checks not restored");
    } else {
        if preserve && o.emit_debug_info != .DWARF compiler_report("lost explicit DWARF");
        if !preserve && o.emit_debug_info != .NONE compiler_report("unexpected debug info");
        if o.array_bounds_check != .OFF || o.cast_bounds_check != .OFF || o.arithmetic_overflow_check != .OFF ||
           o.math_bounds_check != .OFF || o.null_pointer_check != .OFF
            compiler_report("optimized checks not disabled");
    }
}

#run {
    for preserve: bool.[false, true] {
        check_preset(.DEBUG, 0, preserve);
        check_preset(.VERY_DEBUG, 0, preserve);
        check_preset(.OPTIMIZED, 2, preserve);
        check_preset(.VERY_OPTIMIZED, 3, preserve);
    }
    o := get_build_options();
    before := o.optimization_level;
    o.emit_debug_info = .NONE;
    set_optimization(*o, .VERY_OPTIMIZED, true);
    if o.emit_debug_info != .DEFAULT compiler_report("missing default for unset");
    set_optimization(*o, .VERY_OPTIMIZED, true);
    if o.emit_debug_info != .DEFAULT compiler_report("lost default");
    o.emit_debug_info = .CODEVIEW;
    set_optimization(*o, .VERY_OPTIMIZED, preserve_debug_info = true);
    if o.emit_debug_info != .CODEVIEW compiler_report("lost explicit CodeView");
    o.os_target = .WINDOWS;
    o.output_type = .OBJECT_FILE;
    o.emit_debug_info = .DWARF;
    set_optimization(*o, .OPTIMIZED, true);
    if o.emit_debug_info != .DWARF compiler_report("lost explicit DWARF for Windows object");
    if get_build_options().optimization_level != before compiler_report("preset published implicitly");
}
"#,
        &["meta", "-release"],
    ));
}

#[test]
fn optimization_presets_report_invalid_inputs_at_the_call() {
    let root = TestRoot::new("meta-invalid-optimization");
    for (statement, diagnostic) in [
        (
            "set_optimization(null, .DEBUG);",
            "Null pointer check failed: cannot dereference a null pointer.",
        ),
        (
            "copy_commonly_propagated_fields(dst.*, null);",
            "Null pointer check failed: cannot dereference a null pointer.",
        ),
        (
            "set_optimization(dst, cast(Optimization_Type) 99);",
            "set_optimization: invalid Optimization_Type; received 99",
        ),
        (
            "set_optimization(dst, cast(Optimization_Type) -1);",
            "set_optimization: invalid Optimization_Type; received -1",
        ),
        (
            "set_optimization(dst, .DEBUG);",
            "invalid options passed to set_optimization: invalid emit_debug_info; received 4294967295",
        ),
        (
            "compiler_report(\"unexpected\", mode = cast(Report) 99);",
            "compiler_report mode is not a Report value",
        ),
    ] {
        let source = format!(
            r#"#import "Compiler";
apply :: (dst: *Build_Options) #expand {{
    {statement}
    write_string("continued");
}}
configure :: () {{
    o := get_build_options();
    o.emit_debug_info = cast(type_of(o.emit_debug_info)) 4294967295;
    apply(*o);
}}
#run {{
    configure();
    write_string("continued");
}}
"#
        );
        let output = invoke(&root, &source, &["meta", "-release"]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && output.stdout.is_empty(),
            "{output:?}"
        );
        assert_eq!(error.matches("Error:").count(), 1, "{error}");
        assert_eq!(error.matches("Note:").count(), 3, "{error}");
        let primary = format!("build.jai:3,5: Error: {diagnostic}");
        for expected in [
            primary.as_str(),
            "build.jai:9,5: Note: expanded here",
            "build.jai:12,5: Note: called `configure` here",
            "build.jai:11,1: Note: while evaluating this `#run`",
        ] {
            assert!(
                error.lines().any(|line| line.ends_with(expected)),
                "{error}"
            );
        }
    }
}

#[test]
fn copying_build_options_only_propagates_common_fields() {
    let root = TestRoot::new("meta-copy-options");
    success(invoke(
        &root,
        r#"#import "Compiler";
#run {
    parent := get_build_options();
    parent.machine_options[255] = 17;
    parent.llvm_options.target_system_cpu = "znver3";
    child: Build_Options;
    child.output_path = "bin";
    child.user_data_u64 = 42;
    copy_commonly_propagated_fields(parent, *child);
    parent.machine_options[255] = 0;
    if child.machine_options[255] != 17 || child.llvm_options.target_system_cpu.data != parent.llvm_options.target_system_cpu.data
        compiler_report("lost common options or changed string storage");
    if child.output_path != "bin" || child.user_data_u64 != 42
        compiler_report("overwrote workspace-local options");
}
"#,
        &["meta"],
    ));
}

#[test]
fn complete_publishes_fresh_artifact_and_no_output_needs_no_entry() {
    let root = TestRoot::new("meta-workspaces");
    // Make the stale artifact a real host executable even on Windows.
    success(invoke(&root, "main :: () -> s32 { return 7; }", &[
        "build",
        "-o",
        &super::host_executable("child"),
    ]));
    assert_eq!(
        Command::new(root.join(super::host_executable("child")))
            .status()
            .unwrap()
            .code(),
        Some(7)
    );
    success(invoke(
        &root,
        r##"
#import "Compiler"; #import "Autorun";
#run {
    a := compiler_create_workspace(); b := compiler_create_workspace();
    o := get_build_options(a); o.output_type = .NO_OUTPUT; o.output_executable_name="no-file"; set_build_options(o,a);
    p := get_build_options(b); p.output_executable_name="child"; p.output_path="."; set_build_options(p,b);
    set_build_options_dc(.{do_output=true},b);
    compiler_begin_intercept(a,.SKIP_ALL); compiler_begin_intercept(b,.SKIP_ALL);
    add_build_string("X :: 1;",a); add_build_string("#program_export \"main\" main :: () -> s32 #c_call { return 0; }",b);
    completed := 0;
    while completed < 2 {
        m := compiler_wait_for_message(); if !m compiler_report("lost child");
        if m.workspace == a && m.kind == .PHASE && (cast(*Message_Phase)m).phase == .ALL_TARGET_CODE_BUILT compiler_report("no-output target emitted code");
        if m.kind != .COMPLETE continue;
        if (cast(*Message_Complete)m).error_code != .NONE compiler_report("child failed");
        compiler_end_intercept(m.workspace);
        if m.workspace == b run_build_result_of_workspace(b);
        compiler_destroy_workspace(m.workspace); completed += 1;
    }
}
"##,
        &["meta"],
    ));
    assert!(!root.join("no-file").try_exists().unwrap());
}

#[test]
fn legacy_x64_requests_publish_the_real_backend() {
    let root = TestRoot::new("legacy-backend");
    let source = r##"#import "Compiler";
#run {
    w := compiler_create_workspace("child");
    o := get_build_options(w);
    o.backend = .X64;
    o.output_executable_name = "pending";
    set_build_options(o, w);
    if get_build_options(w).backend != .LLVM compiler_report("wrong backend");
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("#import \"Compiler\"; #run { if get_build_options().backend != .LLVM compiler_report(\"wrong published backend\"); } main :: () -> s32 { return 73; }", w);
    while true {
        m := compiler_wait_for_message();
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .ALL_TARGET_CODE_BUILT {
            o.output_executable_name = "selected";
            set_build_options(o, w);
        }
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
}
"##;
    let output = invoke(&root, source, &["meta"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(stderr.contains("build.jai:7,"), "{stderr}");
    assert_eq!(
        stderr.matches("using LLVM for the X64").count(),
        1,
        "{stderr}"
    );
    assert_eq!(
        Command::new(root.join("selected")).status().unwrap().code(),
        Some(73)
    );
    for option in [
        "cpu_target = .ARM64",
        "x64_options.enable_register_allocation = true",
    ] {
        let source = source.replace(
            "o.backend = .X64;",
            &format!("o.backend = .X64; o.{option};"),
        );
        let out = invoke(&root, &source, &["meta"]);
        assert_eq!(out.status.code(), Some(1));
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(error.contains("backend X64 is unavailable"), "{error}");
    }
}

#[test]
fn metaprogram_is_host_while_workspace_owns_wasm_target() {
    let root = TestRoot::new("meta-host-child");
    let (os, cpu) = jai_semantic_model::Target::HOST.public_tag_names();
    success(invoke(
        &root,
        &format!(
            r##"
#import "Compiler"; #assert OS == .{os}; #assert CPU == .{cpu};
#run {{ w:=compiler_create_workspace(); o:=get_build_options(w); o.output_executable_name="guest.wasm"; set_build_options(o,w);
       add_build_string("#assert OS == .WASM; #assert CPU == .CUSTOM; main :: () {{}}",w); }}
"##
        ),
        &["meta", "-target", "wasm64"],
    ));
    assert!(
        fs::read(root.join("guest.wasm"))
            .unwrap()
            .starts_with(b"\0asm")
    );
}

#[test]
fn object_has_no_hosted_main_and_is_not_an_executable() {
    let root = TestRoot::new("meta-object");
    success(invoke(
        &root,
        r##"
#import "Compiler";
#run { w:=compiler_create_workspace(); o:=get_build_options(w); o.output_type=.OBJECT_FILE; o.os_target=.LINUX; o.cpu_target=.ARM64; o.output_executable_name="part.o"; set_build_options(o,w);
 add_build_string("#assert CPU == .ARM64; #program_export \"number\" number :: () -> s32 #c_call {return 19;}",w); }
"##,
        &["meta"],
    ));
    let bytes = fs::read(root.join("part.o")).unwrap();
    assert_eq!(&bytes[..4], b"\x7fELF");
    assert_eq!(u16::from_le_bytes(bytes[16..18].try_into().unwrap()), 1);
    assert_eq!(u16::from_le_bytes(bytes[18..20].try_into().unwrap()), 183);
}

#[test]
fn grouped_imports_bind_only_their_own_initializers() {
    let root = TestRoot::new("grouped-imports");
    fs::write(root.join("one.jai"), "one :: 11;").unwrap();
    fs::write(root.join("two.jai"), "two :: 22;").unwrap();
    fs::write(
        root.join("provider.jai"),
        r#"
#if true {
    A, B :: #import,file "one.jai", #import,file "two.jai";
    C, n :: (#import,file "one.jai"), 22;
    D, E :: #import,file "one.jai";
}
"#,
    )
    .unwrap();
    // Demand only the scalar in a lazy module. It must not acquire C's namespace.
    let invalid = invoke(
        &root,
        r#"#import,file "provider.jai"; #assert n.one == 11;"#,
        &["check"],
    );
    assert_eq!(invalid.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&invalid.stderr).contains("unknown member one"),
        "{invalid:?}"
    );
    success(invoke(
        &root,
        r#"
#import,file "provider.jai";
#assert B.two == 22 && A.one == 11;
#assert n == 22 && C.one == 11;
#assert E.one == 11 && D.one == 11;
"#,
        &["check"],
    ));
    for source in [
        r#"n, m :: 1, (#import,file "one.jai").one; #assert m.one == 11;"#,
        r#"(#import,file "one.jai").ignored; #assert one == 11;"#,
        r#"foo(#import,file "one.jai");"#,
        r#"1, #import,file "one.jai";"#,
    ] {
        let nested = invoke(&root, source, &["check"]);
        assert_eq!(nested.status.code(), Some(1));
        assert!(
            String::from_utf8_lossy(&nested.stderr).contains("bind the module separately"),
            "{nested:?}"
        );
    }
}

#[test]
fn import_aliases_cannot_skip_declaration_checks_in_lazy_modules() {
    let root = TestRoot::new("invalid-import-aliases");
    fs::write(root.join("one.jai"), "one :: 11;").unwrap();
    for (source, message) in [
        (
            r#"A: int : #import,file "one.jai";"#,
            "unannotated constant",
        ),
        (
            r#"A, B := #import,file "one.jai", 22;"#,
            "unannotated constant",
        ),
        (
            r#"A, B: int : #import,file "one.jai";"#,
            "unannotated constant",
        ),
        (
            r#"A :: #import,file "one.jai", 22;"#,
            "one initializer per name",
        ),
        (
            r#"A, B, C :: #import,file "one.jai", 22;"#,
            "one initializer per name",
        ),
    ] {
        fs::write(root.join("provider.jai"), source).unwrap();
        let result = invoke(
            &root,
            r#"M :: #import,file "provider.jai"; #assert M.A.one == 11;"#,
            &["check"],
        );
        assert_eq!(result.status.code(), Some(1), "{source}");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains(message),
            "{source}: {result:?}"
        );
    }
}

#[test]
fn program_export_publishes_lazy_global_storage_to_native_readers() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("global-exports");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(root.join("provider/Runtime_Support.jai"), r#"
#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool, DEFINE_INITIALIZATION: bool);
#assert !DEFINE_SYSTEM_ENTRY_POINT;
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
"#).unwrap();
    // No instruction references `slot`; the export alone must demand it.
    fs::write(
        root.join("provider/Data.jai"),
        r#"
#program_export slot: *int;
#program_export left, right: s32;
#align 8 #program_export first, second: s32;
#no_reset #program_export saved_x, saved_y: s32;
#run { saved_x = 31; saved_y = 32; }
#program_export "shared_counter" count: s32 = 41;
#program_export read_counter :: () -> s32 #c_call { return count; }
"#,
    )
    .unwrap();
    for (kind, output) in [("OBJECT_FILE", "part.o"), ("LLVM_IR", "part.ll")] {
        success(invoke(
            &root,
            &format!(
                r##"
#import "Compiler";
#run {{
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "{output}";
    o.output_type = .{kind};
    o.import_path = .["provider"];
    set_build_options(o, w);
    add_build_string("#import \"Data\";", w);
}}
"##
            ),
            &["meta"],
        ));
    }
    let ir = fs::read_to_string(root.join("part.ll")).unwrap();
    assert!(ir.contains("@slot = alias ptr,"), "{ir}");
    assert!(ir.contains("@shared_counter = alias i32,"), "{ir}");
    let bytes = fs::read(root.join("part.o")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    assert_eq!(image.kind(), object::ObjectKind::Relocatable);
    for name in ["slot", "shared_counter", "left", "right", "first", "second"] {
        let symbol = image.symbol_by_name(name).unwrap();
        assert!(symbol.is_definition());
        assert_eq!(symbol.kind(), object::SymbolKind::Data);
        assert_eq!(symbol.scope(), object::SymbolScope::Dynamic);
    }
    assert!(image.symbol_by_name("count").is_none());
    assert!(image.symbol_by_name("main").is_none());
    fs::write(
        root.join("host.c"),
        r#"
#include <stdint.h>
extern int64_t *slot;
extern int32_t shared_counter, read_counter(void), saved_x, saved_y;
int main(void) {
    if (slot || shared_counter != 41 || saved_x != 31 || saved_y != 32) return 1;
    shared_counter = 42;
    return read_counter() == 42 ? 0 : 2;
}
"#,
    )
    .unwrap();
    success(
        Command::new("cc")
            .current_dir(root.join("."))
            .args(["-no-pie", "host.c", "part.o", "-o", "host"])
            .output()
            .unwrap(),
    );
    success(Command::new(root.join("host")).output().unwrap());
}

#[test]
fn program_export_of_a_runtime_check_publishes_only_the_requested_name() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("runtime-check-alias");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(root.join("provider/Runtime_Support.jai"), r#"
#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool, DEFINE_INITIALIZATION: bool);
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
#program_export "provider_report" #runtime_support
__array_bounds_check_fail :: (index: s64, limit: s64, line: s64, file: *u8) #no_context {}
__null_pointer_check_fail :: () { not_selected(); }
#runtime_support unrelated :: () { not_selected(); }
"#).unwrap();
    success(invoke(
        &root,
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "part.o";
    o.output_type = .OBJECT_FILE;
    o.import_path = .["provider"];
    set_build_options(o, w);
    add_build_string("#program_export read_index :: (i: int) -> int #c_call { a: [2]int; return a[i]; }", w);
}
"##,
        &["meta"],
    ));
    let bytes = fs::read(root.join("part.o")).unwrap();
    let file = object::File::parse(&*bytes).unwrap();
    let public = file.symbol_by_name("provider_report").unwrap();
    let implementation = file.symbol_by_name("__array_bounds_check_fail").unwrap();
    assert_eq!(public.scope(), object::SymbolScope::Dynamic);
    assert!(implementation.is_local());
    assert_eq!(public.section_index(), implementation.section_index());
    assert_eq!(public.address(), implementation.address());
}

#[test]
fn check_hook_requires_a_concrete_native_body() {
    let root = TestRoot::new("runtime-check-body");
    let result = invoke(
        &root,
        r#"
#program_export "__array_bounds_check_fail" normal :: (index: s64, limit: s64, line: s64, file: *u8) #c_call #foreign;
main :: () {}
"#,
        &["build"],
    );
    assert!(!result.status.success());
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        error.contains("`__array_bounds_check_fail` requires a concrete procedure body"),
        "{error}"
    );
}

#[test]
fn program_export_rejects_non_storage_collisions_and_data_entry_points() {
    let root = TestRoot::new("invalid-global-exports");
    for (source, message) in [
        (
            "#entry_point slot: int;",
            "#entry_point requires a procedure",
        ),
        (
            r#"#program_export "alias" a, b: int;"#,
            "requires a single binding",
        ),
        (
            r#"#no_reset #program_export "alias" a, b: int;"#,
            "requires a single binding",
        ),
        (
            "#no_debug #entry_point a, b :: () {}, () {};",
            "requires a single binding",
        ),
        ("#no_reset #program_export;", "must decorate a declaration"),
        (
            r#"#program_export "main" slot: int;"#,
            "main must be a #c_call procedure",
        ),
        (
            r#"#program_export "__array_bounds_check_fail" slot: int;"#,
            "runtime check hook `__array_bounds_check_fail` must be a procedure",
        ),
        (
            "#program_export slot :: 42;",
            "requires a procedure or mutable global",
        ),
        (
            "#program_export slot: int #elsewhere;",
            "cannot define #elsewhere storage",
        ),
        (r#"#program_export "" slot: int;"#, "invalid empty"),
        (
            r#"#program_export slot: int; #program_export "slot" other :: () {}"#,
            "duplicate native export",
        ),
        (
            r#"#program_export slot: int; #program_export "slot" other: int;"#,
            "duplicate native export",
        ),
    ] {
        let result = invoke(&root, source, &["check"]);
        assert!(!result.status.success(), "{source}");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains(message),
            "{result:?}"
        );
    }
}

#[test]
fn program_export_reserves_external_context_definitions() {
    let root = TestRoot::new("context-exports");
    for args in [&["check"][..], &["check", "--target", "wasm64"]] {
        for source in [
            "#program_export jai_current_context: int;",
            r#"#program_export "jai_runtime_push_context" push :: () {}"#,
            r#"#program_export "jai-runtime-pop-context" pop :: () {}"#,
        ] {
            let result = invoke(&root, source, args);
            assert!(!result.status.success(), "{args:?}: {source}");
            assert!(
                String::from_utf8_lossy(&result.stderr).contains("reserved for Context startup"),
                "{result:?}"
            );
        }
    }
    success(invoke(
        &root,
        "#program_export jai_context_stack: int; #program_export jai_context_depth: int;",
        &["check", "--target", "wasm64"],
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn optimized_shared_library_folds_private_calls_but_not_exported_calls() {
    let root = TestRoot::new("optimized-shared-library");
    fs::write(
        root.join("library.jai"),
        r#"#program_export "shared_answer" shared_answer :: (x: s32) -> s32 #c_call {
    return private_seed(7) + published_seed(5) + x;
}

#program_export "published_seed" published_seed :: (x: s32) -> s32 #no_context {
    return x * 2;
}

#scope_file
private_seed :: (x: s32) -> s32 #no_context {
    return x * 3 + 9;
}
"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r#"#import "Compiler";
#run {
    library := compiler_create_workspace();
    options := get_build_options(library);
    options.output_type = .DYNAMIC_LIBRARY;
    options.output_executable_name = "shared";
    options.llvm_options.output_llvm_ir_before_optimizations = true;
    set_build_options(options, library);
    add_build_file("library.jai", library);
    set_build_options_dc(.{do_output=false});
}
"#,
        &["meta", "--release"],
    ));
    fs::write(
        root.join("host.c"),
        r#"#include <stdint.h>
extern int32_t shared_answer(int32_t);
int main(void) {
    return !(shared_answer(2) == 42 && shared_answer(-50) == -10);
}
"#,
    )
    .unwrap();
    success(
        Command::new(jai_test_support::require_host_tool("cc"))
            .current_dir(root.join("."))
            .args(["-o", "host", "host.c", "./shared.so"])
            .output()
            .unwrap(),
    );
    success(
        Command::new(root.join("host"))
            .current_dir(root.join("."))
            .output()
            .unwrap(),
    );

    let mut ir_paths = fs::read_dir(root.path())
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().unwrap().is_dir())
        .map(|entry| entry.path().join("module.before.ll"))
        .filter(|path| path.try_exists().unwrap());
    let ir = fs::read_to_string(ir_paths.next().expect("retained LLVM module")).unwrap();
    assert!(ir_paths.next().is_none());
    let implementation = |export: &str| {
        let prefix = format!("@{export} = alias ");
        ir.lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .and_then(|alias| alias.split_once(", ptr @"))
            .map(|(_, symbol)| symbol)
            .expect("named export alias")
    };
    let entry = format!("@{}(", implementation("shared_answer"));
    let body: Vec<_> = ir
        .lines()
        .skip_while(|line| !(line.starts_with("define ") && line.contains(&entry)))
        .take_while(|line| *line != "}")
        .collect();
    let calls: Vec<_> = body
        .iter()
        .filter_map(|line| line.split_once("call ").map(|(_, call)| call))
        .collect();
    let exported_call = format!("@{}(", implementation("published_seed"));
    // Inspect before LLVM can inline either ordinary helper. Their only
    // relevant difference here is the published alias on the second one.
    assert!(
        matches!(calls.as_slice(), [call] if call.contains(&exported_call)),
        "expected only the call to published_seed: {}",
        body.join("\n")
    );
}

#[test]
fn runtime_output_belongs_to_the_compiler_only_during_run() {
    let root = TestRoot::new("replacement-output");
    fs::create_dir(root.join("replace")).unwrap();
    fs::write(root.join("replace/Runtime_Support.jai"), r#"
#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool, DEFINE_INITIALIZATION: bool);
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
seen: s64;
write_string :: (s: string, to_standard_error := false) #no_context #compiler { seen += s.count; }
write_strings :: (strings: ..string, to_standard_error := false) #no_context #compiler {
    seen += 100;
    for strings write_string(it, to_standard_error);
}
"#).unwrap();
    fs::write(
        root.join("worker.jai"),
        r#"
#run {
    args := string.["x", "y"];
    write_string("start-");
    write_strings("one", "two");
    write_strings(..args, to_standard_error = true);
}
#program_export
count :: () -> s64 #c_call {
    write_string("123");
    write_strings("456", "78");
    return seen;
}
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r##"#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    w := compiler_create_workspace("object");
    options := get_build_options(w);
    options.output_type = .OBJECT_FILE;
    options.output_executable_name = "api.o";
    options.import_path = .["replace"];
    options.entry_point_name = "";
    set_build_options(options, w);
    add_build_file("worker.jai", w);
}"##,
        &["build"],
    );
    assert_eq!(output.stdout, b"start-onetwo", "{output:?}");
    assert!(output.stderr.starts_with(b"xy"), "{output:?}");
    success(output);
    fs::write(
        root.join("peer.c"),
        "extern long count(void); int main(void) { return count() != 108; }",
    )
    .unwrap();
    success(
        Command::new("cc")
            .current_dir(root.join("."))
            .args(["-no-pie", "peer.c", "api.o", "-o", "peer"])
            .output()
            .unwrap(),
    );
    success(Command::new(root.join("peer")).output().unwrap());
}

#[test]
fn a_missing_runtime_does_not_make_a_returning_procedure_a_direct_entry() {
    let root = TestRoot::new("missing-runtime");
    let modules = root.join("mini");
    fs::create_dir(&modules).unwrap();
    fs::write(modules.join("Preload.jai"), "").unwrap();
    let invoke = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(root.join("."))
            .env("JAI_MODULES_DIR", &modules)
            .args(args)
            .args(["-j", "1", "-no_color", "-no_check"])
            .output()
            .unwrap()
    };
    fs::write(
        root.join("main.jai"),
        "main :: () -> s32 #no_context { return 37; }",
    )
    .unwrap();
    let build = &["build", "main.jai"][..];
    let output = invoke(build);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("hosted startup requires Runtime_Support"),
        "{output:?}"
    );
    for format in ["asm", "ir"] {
        let output = invoke(&["inspect", format, "main.jai", "main"]);
        assert!(!output.stdout.is_empty(), "{output:?}");
        success(output);
    }
    assert!(!root.join("main").try_exists().unwrap());
    fs::write(root.join("main.jai"), r#"#program_export "main" main :: (argc: s32, argv: **u8) -> s32 #c_call { return argc+36; }"#).unwrap();
    success(invoke(build));
    assert_eq!(
        Command::new(root.join("main")).status().unwrap().code(),
        Some(37)
    );
}

#[test]
fn hosted_runtime_calls_the_selected_entry_with_its_active_context() {
    let root = TestRoot::new("hosted-runtime-call");
    fs::create_dir(root.join("provider")).unwrap();
    let provider = r#"#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool);
#assert DEFINE_SYSTEM_ENTRY_POINT;
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
#add_context launches: s32;
#if DEFINE_SYSTEM_ENTRY_POINT {
    #program_export "main" launch :: (argc: s32, argv: **u8) -> s32 #c_call {
        state: #Context;
        state.launches = 36;
        push_context state {
            start :: () #entry_point;
            no_inline start();
            return context.launches;
        }
    }
}
"#;
    let build = r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.import_path = .["provider"];
    options.output_executable_name = "image";
    set_build_options(options, w);
    add_build_file("main.jai", w);
}
"#;
    let run = |runtime: &str, program: &str, options: &str| {
        fs::write(root.join("provider/Runtime_Support.jai"), runtime).unwrap();
        fs::write(root.join("main.jai"), program).unwrap();
        success(invoke(
            &root,
            &build.replace("set_build_options", &format!("{options} set_build_options")),
            &["build"],
        ));
        let result = Command::new(root.join("image")).output().unwrap();
        assert_eq!(result.status.code(), Some(37), "{result:?}");
    };
    run(provider, "main :: () { context.launches += 1; }", "");
    run(
        &provider
            .replace("() #entry_point", "() -> s32 #entry_point")
            .replace("no_inline start();", "context.launches += start();"),
        "main :: () -> s32 { return 12; } worker :: () -> s32 { return context.launches - 35; }",
        r#"options.entry_point_name = "worker";"#,
    );
    let no_launch = provider
        .split_once("#if DEFINE_SYSTEM_ENTRY_POINT")
        .unwrap()
        .0;
    run(
        no_launch,
        r#"#program_export "main" #entry_point other :: (argc: s32, argv: **u8) -> s32 #c_call { return argc + 36; }"#,
        "",
    );
    let reject = |runtime: &str, program: &str, expected: &str| {
        fs::write(root.join("provider/Runtime_Support.jai"), runtime).unwrap();
        fs::write(root.join("main.jai"), program).unwrap();
        let output = invoke(&root, build, &["build"]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{output:?}"
        );
    };
    let main = "main :: () -> s32 { return 37; }";
    reject(no_launch, main, "hosted startup requires Runtime_Support");
    reject(
        provider,
        r#"#program_export "main" main :: () -> s32 #c_call { return 8; }
#entry_point other :: () -> s32 { return 37; }"#,
        "another procedure exports `main`",
    );
    reject(
        provider,
        "other :: () {} #run {}",
        "no entry procedure named `main`",
    );
    reject(
        &format!(
            "{provider}\n{}",
            r#"probe :: () -> s32 { start :: () -> s32 #entry_point; return start(); }
#run { push_context { probe(); } }"#
        ),
        main,
        "postfix #entry_point requires hosted native startup",
    );
    let bad = provider.replace("() #entry_point", "() -> u64 #entry_point");
    fs::write(root.join("provider/Runtime_Support.jai"), bad).unwrap();
    let invalid = invoke(&root, build, &["build"]);
    assert_eq!(invalid.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&invalid.stderr).contains("postfix #entry_point returns"),
        "{invalid:?}"
    );
}

#[test]
fn direct_entry_uses_replacement_initialization_and_preload_storage() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("direct-runtime");
    fs::create_dir(root.join("replacement")).unwrap();
    fs::write(
        root.join("replacement/Runtime_Support.jai"),
        r#"#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool, DEFINE_INITIALIZATION: bool);
#assert !DEFINE_SYSTEM_ENTRY_POINT;
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool {
    return false;
}
#if DEFINE_INITIALIZATION {
    buffer: [TEMPORARY_STORAGE_SIZE] u8 #align 64;
    #assert size_of(type_of(buffer)) == 5120;
    #program_export
    __jai_runtime_init :: (argc: s32, argv: **u8) #c_call {
        __command_line_arguments.count = argc;
        __command_line_arguments.data = argv;
    }
}"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r##"#import "Compiler";
#run {
    w := compiler_create_workspace("direct");
    options := get_build_options(w);
    options.entry_point_name = "worker";
    options.additional_linker_arguments = .["-eworker"];
    options.import_path = .["replacement"];
    options.temporary_storage_size = 5120;
    options.output_executable_name = "image";
    set_build_options(options, w);
    add_build_string("#program_export worker :: () #no_context { __jai_runtime_init(0, null); }", w);
}"##,
        &["build"],
    ));
    let bytes = fs::read(root.join("image")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    assert_eq!(image.format(), object::BinaryFormat::Elf);
    assert_ne!(image.entry(), 0);
    assert_eq!(
        image.entry(),
        image.symbol_by_name("worker").unwrap().address()
    );
    for symbol in ["main", "_start", "__jai_entry_point", "__libc_start_main"] {
        assert!(image.symbol_by_name(symbol).is_none(), "{symbol}");
    }
}

#[test]
fn direct_entry_accepts_a_high_link_address_after_code_emission() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("direct-high");
    // Outside both unsigned and sign-extended 32-bit address ranges.
    fs::write(
        root.join("link.ld"),
        "SECTIONS { . = 0xffff800000000000; .text : { *(.text*) } .rodata : { *(.rodata*) } }",
    )
    .unwrap();
    success(invoke(
        &root,
        r##"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.entry_point_name = "worker";
    o.additional_linker_arguments = .["-eworker"];
    o.output_executable_name = "image";
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string(#string END
#program_export
worker :: (n: s64) -> string #c_call { return ifx n == 0 then "zero" else "other"; }
END
    , w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .ALL_TARGET_CODE_BUILT {
            o.additional_linker_arguments = .["-eworker", "-Tlink.ld"];
            set_build_options(o, w);
        }
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
}"##,
        &["build"],
    ));
    let bytes = fs::read(root.join("image")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    assert_eq!(image.kind(), object::ObjectKind::Executable);
    assert!(image.entry() >= 0xFFFF_8000_0000_0000);
    assert_eq!(
        image.entry(),
        image.symbol_by_name("worker").unwrap().address()
    );
}

#[test]
fn direct_entry_uses_only_lexical_context_unless_the_runtime_observes_it() {
    use object::read::elf::{ElfFile64, ProgramHeader};
    use object::{Object, ObjectSymbol};
    for (observe, needs_tls, expected) in [
        (
            "observe :: () -> s32 { return context.sample; }",
            false,
            (6, 42),
        ),
        (
            "query := jai_runtime_current_context; observe :: () -> s32 { return cast(s32) (query() == *context); }",
            true,
            (1, 1),
        ),
    ] {
        let root = TestRoot::new("direct-context");
        fs::create_dir(root.join("provider")).unwrap();
        fs::write(
            root.join("provider/Runtime_Support.jai"),
            r#"#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool);
#assert !DEFINE_SYSTEM_ENTRY_POINT;
#scope_export
Context_Base :: struct { stack_trace: *Stack_Trace_Node; }
"#,
        )
        .unwrap();
        fs::write(
            root.join("worker.jai"),
            format!(
                r#"
#add_context sample: s32 = 42;
jai_runtime_current_context :: () -> *Context #c_call #foreign;
{observe}
#program_export
callback :: (value: s32) -> s32 #c_call {{
    push_context,defer_pop;
    context.sample = value;
    return observe();
}}
call_back := callback;
#program_export
exercise :: () -> s32 #c_call {{
    push_context {{
        if call_back(6) != {} return 1;
        if observe() != {} return 2;
        return 0;
    }}
}}
#program_export
worker :: () #no_context {{ exercise(); }}
"#,
                expected.0, expected.1
            ),
        )
        .unwrap();
        success(invoke(
            &root,
            r#"#import "Compiler";
#run {
    w := compiler_create_workspace("direct");
    options := get_build_options(w);
    options.llvm_options.output_llvm_ir = true;
    options.entry_point_name = "worker";
    options.additional_linker_arguments = .["-eworker"];
    options.import_path = .["provider"];
    options.output_executable_name = "image";
    set_build_options(options, w);
    add_build_file("worker.jai", w);
}"#,
            &["build"],
        ));
        let bytes = fs::read(root.join("image")).unwrap();
        let image = ElfFile64::<object::Endianness>::parse(bytes.as_slice()).unwrap();
        assert_eq!(
            image.entry(),
            image.symbol_by_name("worker").unwrap().address()
        );
        let has_segment = |kind| {
            image
                .elf_program_headers()
                .iter()
                .any(|header| header.p_type(image.endian()) == kind)
        };
        assert!(!has_segment(object::elf::PT_INTERP), "{observe}");
        assert_eq!(has_segment(object::elf::PT_TLS), needs_tls, "{observe}");
        assert_eq!(
            image.symbol_by_name("jai_current_context").is_some(),
            needs_tls,
            "{observe}"
        );
        // A reentrant callback has no incoming lexical Context to restore.
        // Exercise the same objects under a C host that has initialized TLS;
        // the direct image itself has no host startup and must not be run.
        let objects = fs::read_dir(root.join("."))
            .unwrap()
            .map(Result::unwrap)
            .filter(|entry| entry.file_type().unwrap().is_dir())
            .map(|entry| entry.path())
            .find(|path| path.join("module.o").try_exists().unwrap())
            .unwrap();
        let mut cc = Command::new("cc");
        cc.current_dir(root.join("."))
            .arg("-no-pie")
            .arg(objects.join("module.o"));
        let host = if needs_tls {
            cc.arg(objects.join("startup.o")).arg(format!(
                "-DCAPACITY={}",
                jai_runtime_abi::CONTEXT_STACK_CAPACITY
            ));
            r#"extern int exercise(void);
extern void *jai_runtime_current_context(void);
extern void jai_runtime_push_context(void *);
extern void jai_runtime_pop_context(void);
int main(void) {
    int sentinel;
    // Lexical pushes must work even when every explicit hook slot is in use.
    for (int i = 0; i < CAPACITY; ++i) jai_runtime_push_context(&sentinel);
    int status = exercise();
    if (jai_runtime_current_context() != &sentinel) return 3;
    for (int i = 0; i < CAPACITY; ++i) jai_runtime_pop_context();
    return jai_runtime_current_context() ? 4 : status;
}"#
        } else {
            "extern int exercise(void); int main(void) { return exercise(); }"
        };
        fs::write(root.join("host.c"), host).unwrap();
        success(cc.args(["host.c", "-o", "host"]).output().unwrap());
        success(Command::new(root.join("host")).output().unwrap());
    }
}

#[test]
fn direct_entry_retains_unexported_main_and_rejects_a_missing_selection() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("direct-main");
    let build = |name: &str| {
        invoke(
            &root,
            &format!(
                r#"#import "Compiler";
#run {{
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.entry_point_name = "{name}";
    options.additional_linker_arguments = .["-e{name}"];
    options.output_executable_name = "image";
    set_build_options(options, w);
    add_build_string("main :: () #no_context {{}}", w);
}}"#
            ),
            &["build"],
        )
    };
    success(build("main"));
    let bytes = fs::read(root.join("image")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    assert_ne!(image.entry(), 0);
    assert_eq!(
        image.entry(),
        image.symbol_by_name("main").unwrap().address()
    );
    let output = build("absent");
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("no entry procedure named `absent`"),
        "{output:?}"
    );
}

#[test]
fn hosted_entry_selection_is_local_to_each_child() {
    let root = TestRoot::new("child-entry");
    fs::write(
        root.join("worker.jai"),
        r#"#import "Basic";
main :: () -> s32 { return 12; }
#entry_point worker :: () -> s32 {
    if context.temporary_storage == null return 71;
    if context.temporary_storage.size != 5120 return 72;
    return 37;
}"#,
    )
    .unwrap();
    fs::write(
        root.join("other.jai"),
        r#"#import "Basic";
main :: () -> s32 { return 12; }
#entry_point other :: () -> s32 #no_context { return 43; }"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r#"#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    for name: string.["worker", "other", "worker"] {
        w := compiler_create_workspace(name);
        opts := get_build_options(w);
        opts.output_executable_name = ifx it_index == 2 then "again" else name;
        opts.temporary_storage_size = 5120;
        set_build_options(opts, w);
        compiler_begin_intercept(w);
        add_build_file(ifx name == "worker" then "worker.jai" else "other.jai", w);
        while true {
            msg := compiler_wait_for_message();
            if !msg { compiler_report("lost child"); break; }
            if msg.kind == .COMPLETE {
                if (cast(*Message_Complete) msg).error_code != .NONE compiler_report("child failed");
                break;
            }
        }
        compiler_end_intercept(w);
        compiler_destroy_workspace(w);
    }
}"#,
        &["build"],
    ));
    for (name, status) in [("worker", 37), ("other", 43), ("again", 37)] {
        let output = Command::new(root.join(name)).output().unwrap();
        assert_eq!(output.status.code(), Some(status), "{name}: {output:?}");
    }
}

#[test]
fn explicit_entry_requires_a_hosted_signature_unless_direct() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("explicit-entry-signature");
    let authored = r#"#program_export "main" #entry_point worker :: (argc: s32, argv: **u8) -> s32 #c_call { return argc + 40; }"#;
    success(invoke(&root, authored, &["build", "-o", "authored"]));
    let run = Command::new(root.join("authored")).output().unwrap();
    assert_eq!(run.status.code(), Some(41), "{run:?}");

    let source = "main :: () {}\n#entry_point worker :: (x: s32) -> s32 { return x; }";
    let hosted = invoke(&root, source, &["build"]);
    let message = String::from_utf8_lossy(&hosted.stderr);
    assert_eq!(hosted.status.code(), Some(1), "{hosted:?}");
    assert!(message.contains("build.jai:2,"), "{message}");
    assert!(message.contains("`worker :: () -> s32`"), "{message}");

    fs::write(root.join("invalid.jai"), source).unwrap();
    success(invoke(
        &root,
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.entry_point_name = "worker";
    o.additional_linker_arguments = .["-eworker"];
    o.output_executable_name = "image";
    set_build_options(o, w);
    add_build_file("invalid.jai", w);
}"#,
        &["build"],
    ));
    let bytes = fs::read(root.join("image")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    assert_eq!(
        image.entry(),
        image.symbol_by_name("worker").unwrap().address()
    );
    assert!(image.symbol_by_name("__jai_entry_point").is_none());
}

#[test]
fn hosted_entry_uses_the_root_workspaces_final_options() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("hosted-entry");
    success(invoke(
        &root,
        r#"#import "Compiler";
#run {
    options := get_build_options();
    options.entry_point_name = "worker";
    options.additional_linker_arguments = .["--defsym=link_marker=42"];
    set_build_options(options);
}
#scope_file
worker :: () -> s32 { return 73; }
"#,
        &["build", "-o", "hosted"],
    ));
    let bytes = fs::read(root.join("hosted")).unwrap();
    let image = object::File::parse(&*bytes).unwrap();
    assert_eq!(image.symbol_by_name("link_marker").unwrap().address(), 42);
    assert_eq!(
        Command::new(root.join("hosted")).status().unwrap().code(),
        Some(73)
    );
}

const BUILD_REPLACEMENT_OBJECT: &str = r#"#import "Compiler";
#run {
    w := compiler_create_workspace("custom");
    options := get_build_options(w);
    options.output_type = .OBJECT_FILE;
    options.output_executable_name = "custom.o";
    options.import_path = .["provider"];
    set_build_options(options, w);
    add_build_file("program.jai", w);
}"#;

#[test]
fn replacement_context_selects_its_declared_storage_only() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("replacement-context");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(
        root.join("provider/Runtime_Support.jai"),
        r#"
#module_parameters(DEFINE_INITIALIZATION: bool);
#if DEFINE_INITIALIZATION { #load "Types.jai"; }
#scope_export
#program_export
setup :: () -> s64 #c_call {
    ready: #Context;
    store: Temporary_Storage;
    store.capacity = 22;
    ready.temporary_storage = *store;
    push_context ready {
        return context.temporary_storage.capacity + context.offset;
    }
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("provider/Types.jai"),
        r#"
#scope_export
Temporary_Storage :: struct { capacity: s64; }
Context_Base :: struct { offset: s64 = 20; temporary_storage: *Temporary_Storage; }
"#,
    )
    .unwrap();
    fs::write(root.join("program.jai"), "#assert #run setup() == 42;").unwrap();
    success(invoke(&root, BUILD_REPLACEMENT_OBJECT, &["build"]));
    let bytes = fs::read(root.join("custom.o")).unwrap();
    let object = object::File::parse(&*bytes).unwrap();
    assert!(
        object
            .symbols()
            .any(|s| s.is_definition() && s.name().ok() == Some("setup"))
    );
    assert!(
        !object.symbols().any(
            |s| s.is_undefined() && s.name().is_ok_and(|name| name.starts_with("jai_runtime_"))
        )
    );

    fs::write(
        root.join("program.jai"),
        r#"
Other :: struct { capacity: s64; }
test :: () { other: Other; context.temporary_storage = *other; }
"#,
    )
    .unwrap();
    let rejected = invoke(&root, BUILD_REPLACEMENT_OBJECT, &["build"]);
    assert_eq!(rejected.status.code(), Some(1));
    let message = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        message.contains("cannot convert `*Other` to `*Temporary_Storage`"),
        "{message}"
    );
}

#[test]
fn replacement_context_keeps_its_heap_separate_from_the_compile_time_heap() {
    use object::{Object, ObjectSymbol};
    const HOOK: &str = r#"
app_heap :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void #foreign;
runtime_support_default_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if #compile_time {
        A :: #import "Default_Allocator";
        return A.allocator_proc(mode, size, old_size, old, data);
    }
    return app_heap(mode, size, old_size, old, data);
}
"#;
    let base = |allocator: &str| {
        format!(
            r#"
#scope_export
Context_Base :: struct {{
    {allocator}
    temporary_storage: *Temporary_Storage;
    stack_trace: *Stack_Trace_Node;
    logger: Logger; logger_data: *void; log_source_identifier: u64; log_level: Log_Level;
    assertion_failed: Assertion_Failed_Proc; handling_assertion_failure: bool;
}}
"#
        )
    };
    let private = base(
        "allocator := default_allocator; default_allocator :: Allocator.{runtime_support_default_allocator_proc, null};",
    );
    const REMAPPED: &str = r#"
app_heap :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void #foreign;
allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if #compile_time return default_allocator_proc(mode, size, old_size, old, data);
    return app_heap(mode, size, old_size, old, data);
}
"#;
    const SERVICES: &str = r#"
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
write_string :: (s: string, to_standard_error := false) #no_context #compiler;
debug_break :: () #no_context {}
"#;
    for (module, provider, has_hook) in [
        ("Runtime_Support", format!("{SERVICES}{HOOK}"), true),
        (
            "Runtime_Support",
            format!("{SERVICES}#scope_module\n{HOOK}{private}"),
            true,
        ),
        (
            "Runtime_Support",
            format!("{SERVICES}{}", base("allocator: Allocator;")),
            false,
        ),
        ("Default_Allocator", REMAPPED.to_owned(), true),
    ] {
        let root = TestRoot::new("replacement-heap");
        fs::create_dir(root.join("provider")).unwrap();
        fs::write(root.join(format!("provider/{module}.jai")), &provider).unwrap();
        fs::write(
            root.join("program.jai"),
            r#"
#import "Basic";
H :: #import "Hash_Table";
P :: #import "Pool";
#program_export
exercise :: () -> bool #c_call {
    push_context {
        pool: P.Pool;
        if !P.get(*pool, 8) return false;
        P.fini(*pool);
        table: H.Table(int,int);
        H.table_add(*table, 0, 7);
        H.deinit(*table);
        print("%", 1);
        return true;
    }
}
#assert #run exercise();
"#,
        )
        .unwrap();
        success(invoke(&root, BUILD_REPLACEMENT_OBJECT, &["build"]));
        let bytes = fs::read(root.join("custom.o")).unwrap();
        let object = object::File::parse(&*bytes).unwrap();
        let imports = |name| {
            object
                .symbols()
                .any(|s| s.is_undefined() && s.name().ok() == Some(name))
        };
        assert_eq!(imports("app_heap"), has_hook, "{provider}");
        assert_eq!(
            imports("jai_runtime_default_allocator_proc"),
            !has_hook,
            "{provider}"
        );
    }
}

#[test]
fn replacement_context_opaque_temporary_pages() {
    let root = TestRoot::new("opaque-temporary-pages");
    fs::create_dir(root.join("provider")).unwrap();
    let runtime = root.join("provider/Runtime_Support.jai");
    let provider = r#"
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
Temporary_Storage :: struct {
    data: *u8;
    size: s64;
    implementation_data: [128]u8;
    canary: s64;
}
"#;
    fs::write(&runtime, provider).unwrap();
    fs::write(
        root.join("program.jai"),
        r#"
#import "Basic";
probe :: () -> bool #no_context {
    storage: Temporary_Storage_Paged_Alloc;
    bytes: [64]u8;
    storage.base.canary = 42;
    set_initial_data(*storage.base, bytes.count, bytes.data);
    return storage.original_size == bytes.count && storage.original_data == bytes.data
        && storage.data == bytes.data && storage.size == bytes.count && storage.base.canary == 42;
}
#assert #run probe();
"#,
    )
    .unwrap();
    success(invoke(&root, BUILD_REPLACEMENT_OBJECT, &["build"]));

    // Same size and alignment, but the allocator must not spill into the tail.
    fs::write(
        runtime,
        provider.replace("[128]u8;", "[16]u8; private_tail: [112]u8;"),
    )
    .unwrap();
    let rejected = invoke(&root, BUILD_REPLACEMENT_OBJECT, &["build"]);
    assert_eq!(rejected.status.code(), Some(1));
    let message = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        message.contains("Temporary_Storage.implementation_data is too small"),
        "{message}"
    );
}

#[test]
fn replacement_context_inline_temporary_pages() {
    let root = TestRoot::new("inline-temporary-pages");
    fs::create_dir(root.join("provider")).unwrap();
    let runtime = root.join("provider/Runtime_Support.jai");
    let program = root.join("program.jai");

    // Import alone must not demand the provider's layout.
    fs::write(
        &runtime,
        r#"
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
Temporary_Storage :: struct { unused: Missing_Type; }
"#,
    )
    .unwrap();
    fs::write(&program, r#"#import "Basic";"#).unwrap();
    success(invoke(&root, BUILD_REPLACEMENT_OBJECT, &["build"]));

    fs::write(
        runtime,
        r#"
#scope_export
runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool { return false; }
Temporary_Storage :: struct {
    data: *u8;
    size: s64;
    current_page_bytes_occupied: s64;
    total_bytes_occupied: s64;
    high_water_mark: s64;
    last_set_mark_location: Source_Code_Location;
    overflow_allocator: Allocator;
    overflow_pages: *Overflow_Page;
    original_data: *u8;
    original_size: s64;
    Overflow_Page :: struct { next: *Overflow_Page; allocator: Allocator; size: s64; }
}
Context_Base :: struct {
    allocator := default_allocator;
    temporary_storage: *Temporary_Storage;
    default_allocator :: Allocator.{tracked, null};
}
allocs, frees, first_size, cursor: s64;
backing: [81920] u8 #align 16;
tracked :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if mode == .ALLOCATE {
        if allocs == 0 first_size = size;
        allocs += 1;
        start := cursor;
        cursor += (size + 15) & ~15;
        if cursor <= backing.count return backing.data + start;
    }
    if mode == .FREE frees += 1;
    return null;
}
write_string :: (s: string, to_standard_error := false) #no_context #compiler;
exit :: (status: s32) #no_context #foreign;
"#,
    )
    .unwrap();
    fs::write(
        program,
        r#"
#import "Basic"()(TEMP_ALLOCATOR_POISON_FREED_MEMORY = true);
#assert size_of(Temporary_Storage) == 112;
#assert Temporary_Storage_Paged_Alloc == Temporary_Storage;
#assert Overflow_Page == Temporary_Storage.Overflow_Page;
#program_export
exercise :: () -> s64 #c_call {
    c: #Context;
    push_context c { return probe(); }
}
probe :: () -> s64 {
    record := temporary_storage();
    if !record || allocs != 1 || first_size != size_of(Temporary_Storage) return 1;
    // A copy of the empty base borrows it; only the original owns its record.
    borrowed := record.*;
    c := context;
    c.temporary_storage = *borrowed;
    push_context c {
        deinit_temporary_storage();
        if frees != 0 || context.temporary_storage != null return 2;
    }
    if talloc(8) == null || !record.overflow_pages return 3;
    reset_temporary_storage();
    reset_temporary_storage();
    deinit_temporary_storage();
    deinit_temporary_storage();
    if allocs != 2 || frees != 2 return 4;

    // Neither an empty binding nor its rewind may confer record ownership,
    // even when the caller uses an address inside the record itself.
    empty: Temporary_Storage;
    set_initial_data(*empty, 0, cast(*u8) *empty.original_data);
    if empty.data || empty.original_data return 16;
    context.temporary_storage = *empty;
    deinit_temporary_storage();
    if frees != 2 return 13;
    context.temporary_storage = *empty;
    if !talloc(8) return 14;
    deinit_temporary_storage();
    if allocs != 3 || frees != 3 return 15;

    // Rewind into a retained overflow page and then into a caller-owned base.
    base: [64]u8;
    arena: Temporary_Storage;
    arena.data = base.data;
    arena.size = base.count;
    context.temporary_storage = *arena;
    first := cast(*u8) talloc(8);
    if first == null || first + 16 != base.data + arena.current_page_bytes_occupied return 5;
    base_mark := get_temporary_storage_mark();
    if !talloc(8) return 6;
    page := cast(*u8) talloc(128);
    if !page || arena.original_data != base.data || arena.overflow_pages.next return 7;
    page_mark := get_temporary_storage_mark();
    page[127] = 77;
    tail := cast(*u8) talloc(8);
    tail.* = 88;
    if !talloc(20000) || !arena.overflow_pages.next return 8;
    set_temporary_storage_mark(page_mark);
    if tail.* != 0xdd || page[127] != 77 || arena.overflow_pages != page_mark.top_overflow_page return 9;
    set_temporary_storage_mark(base_mark);
    if arena.overflow_pages || arena.size != 64 || arena.total_bytes_occupied != base_mark.total_bytes_occupied return 10;
    if first[15] != 0 || first[16] != 0xdd || first[32] != 0 return 11;
    deinit_temporary_storage();
    if first[15] != 0xdd || allocs != 5 || frees != 5 return 12;
    return 0;
}
#assert #run exercise() == 0;
"#,
    )
    .unwrap();
    success(invoke(&root, BUILD_REPLACEMENT_OBJECT, &["build"]));
}

#[test]
fn coff_child_resolves_default_debug_info_but_honors_explicit_dwarf() {
    use object::{Object, ObjectSection};
    let root = TestRoot::new("coff-debug-info");
    fs::create_dir(root.join("provider")).unwrap();
    fs::write(
        root.join("provider/Runtime_Support.jai"),
        include_bytes!("../fixtures/coff_efi_runtime_support.jai"),
    )
    .unwrap();
    for mode in ["DEFAULT", "DWARF", "CODEVIEW", "NONE"] {
        success(invoke(
            &root,
            &format!(
                r##"
#import "Compiler";
#run {{
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.os_target = .WINDOWS;
    o.cpu_target = .X64;
    o.output_executable_name = "sample.obj";
    o.output_type = .OBJECT_FILE;
    o.import_path = .["provider"];
    o.emit_debug_info = .{mode};
    set_build_options(o, w);
    add_build_string("#program_export \"sample\" sample :: (x: s64) -> s64 #c_call {{ return x; }}", w);
}}
"##
            ),
            &["meta"],
        ));
        let bytes = fs::read(root.join("sample.obj")).unwrap();
        let image = object::File::parse(&*bytes).unwrap();
        assert_eq!(image.format(), object::BinaryFormat::Coff);
        let codeview = matches!(mode, "DEFAULT" | "CODEVIEW");
        assert_eq!(
            image.section_by_name(".debug$T").is_some(),
            codeview,
            "{mode} types"
        );
        // LLVM can emit object provenance in .debug$S even for DWARF. Look
        // for the program's procedure, not the mere presence of that section.
        let symbols = image.section_by_name(".debug$S");
        if mode == "NONE" {
            assert!(symbols.is_none());
        }
        assert_eq!(
            symbols.is_some_and(|s| s
                .data()
                .unwrap()
                .array_windows()
                .any(|bytes| bytes == b"sample\0")),
            codeview,
            "{mode} procedure"
        );
        for section in [".debug_info", ".debug_line"] {
            assert_eq!(
                image.section_by_name(section).is_some(),
                mode == "DWARF",
                "{mode} {section}"
            );
        }
    }
}

#[test]
fn custom_object_is_the_named_freestanding_input_before_the_guest_links() {
    use object::{Object, ObjectSymbol};
    let root = TestRoot::new("custom-object");
    fs::create_dir_all(root.join("bootloader/modules")).unwrap();
    fs::write(
        root.join("bootloader/modules/Runtime_Support.jai"),
        concat!(
            include_str!("../fixtures/coff_efi_runtime_support.jai"),
            "\n#assert !DEFINE_SYSTEM_ENTRY_POINT && !DEFINE_INITIALIZATION;\n"
        ),
    )
    .unwrap();
    fs::write(
        root.join("bootloader/bootloader.jai"),
        r#"
#assert OS == .LINUX && CPU == .X64;
#add_context system_table: *void;
Payload :: struct { words: [1024]u64; }
#assert !#exists(__has_runtime_provider);
check_storage :: () -> bool {
    memory := default_allocator_proc(.ALLOCATE, 64, 0, null, null);
    if !memory return false;
    p := cast(*u8) memory;
    p[63] = 123;
    ok := p[63] == 123;
    default_allocator_proc(.FREE, 0, 64, memory, null);
    return ok;
}
#assert #run check_storage();
entry_value :: (handle: *void) -> u64 {
    return cast(u64)handle ^ cast(u64)context.system_table;
}
#program_export
EfiMain :: (handle: *void, table: *void) -> u64 #c_call {
    // A large default assignment through a pointer must not import libc.
    payload := cast(*Payload) handle;
    payload.* = {};
    // A real local spanning pages must also link without a Windows CRT.
    scratch: Payload;
    scratch.words[0] = cast(u64) table;
    scratch.words[1023] = cast(u64) handle;
    payload.* = scratch;
    fresh: #Context;
    push_context fresh {
        context.system_table = table;
        return entry_value(handle);
    }
}
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r##"
#import "Compiler";
#import "Process";
#run {
    set_build_options_dc(.{do_output=false});
    w := compiler_create_workspace("Bootloader");
    o := get_build_options(w);
    o.output_type = .OBJECT_FILE;
    o.os_target = .LINUX;
    o.cpu_target = .X64;
    o.output_executable_name = "bootloader";
    o.output_path = ".build/";
    o.disable_redzone = true;
    o.llvm_options.target_system_triple = "x86_64-unknown-windows";
    o.use_custom_link_command = true;
    o.entry_point_name = "";
    o.dead_code_elimination = .ALL;
    o.import_path = .["bootloader/modules/"];
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("bootloader/bootloader.jai", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE {
            p := cast(*Message_Phase)m;
            if p.phase == .READY_FOR_CUSTOM_LINK_COMMAND {
                if p.compiler_generated_object_files.count != 1 || p.support_object_files.count != 0 compiler_report("unexpected objects");
                if p.compiler_generated_object_files[0] != p.executable_name compiler_report("expected published object");
                r,_,err,_ := run_command("lld-link", "-subsystem:efi_application", "-entry:EfiMain", ".build/bootloader.o", "-out:.build/bootx64.efi");
                if r.exit_code != 0 write_string(err);
                compiler_custom_link_command_is_complete(w, cast(int)r.exit_code);
            }
        }
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete)m).error_code == .NONE write_string("linked");
            break;
        }
    }
    compiler_end_intercept(w);
}
"##,
        &["build"],
    );
    if output.status.success() {
        assert_eq!(output.stdout, b"linked");
    }
    success(output);
    let bytes = fs::read(root.join(".build/bootloader.o")).unwrap();
    let object = object::File::parse(&*bytes).unwrap();
    assert_eq!(object.format(), object::BinaryFormat::Coff);
    assert_eq!(object.architecture(), object::Architecture::X86_64);
    // DEFAULT follows the physical COFF target even though Jai sees Linux.
    assert!(object.section_by_name(".debug_info").is_none());
    assert!(object.symbol_by_name("EfiMain").unwrap().is_definition());
    assert!(object.symbol_by_name("main").is_none());
    let image = fs::read(root.join(".build/bootx64.efi")).unwrap();
    let pe = object::File::parse(&*image).unwrap();
    assert_eq!(pe.format(), object::BinaryFormat::Pe);
    assert_ne!(pe.entry(), 0);
}

#[test]
fn null_version_record_and_source_files() {
    let root = TestRoot::new("meta-version");
    success(invoke(
        &root,
        r##"
#import "Compiler";
#run { v:Version_Info; a:=compiler_get_version_info(*v); b:=compiler_get_version_info(null);
 if a!=b || !a || v.major!=0 || v.minor!=2 || v.micro!=30 compiler_report("version mismatch");
 files,strings:=compiler_get_source_files(); if files.count != 1 || strings.count != 0 compiler_report("unexpected inputs"); }
"##,
        &["meta"],
    ));
}

#[test]
fn explicit_foreign_void_and_null_callback_baked_in_a_record() {
    let root = TestRoot::new("meta-foreign-void");
    success(invoke(
        &root,
        r#"
lib :: #system_library "c"; srand :: (seed: u32) -> void #foreign lib;
Record :: struct { callback: () #c_call; marker: int; }
baked :: #run () -> Record { return .{marker=42}; }();
main :: () { srand(1); if baked.callback != null || baked.marker != 42 { write_string("bad baked record"); } }
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn code_type_checks_the_captured_expression_only_when_requested() {
    let output = super::run_jai(
        r#"
#import "Basic";
report :: (a: int, $c: Code, b: int) {
    x: string;
    T :: c.type;
    value: c.type;
    #assert type_of(value) == T;
    print("%:%:%\n", a, T, b);
}
packed :: ($arg: Code, values: ..int, tail: int) {
    print("pack:%:%:%\n", arg.type, values[1], tail);
}
ignore :: ($unused: Code) {}
side :: () -> u16 { print("evaluated!"); return 1; }
forward :: (c: Code) #expand { report(7, c, 8); }
#run report(1, "compile-time", 2);
main :: () {
    x: u16;
    report(3, 2 + 3 + 4, 4);
    report(5, "Hello, Sailor!", 6);
    forward(x + side());
    report(9, #code x, 10);
    report(11, #run side(), 12);
    ignore(not_a_name());
    packed(x, 1, 2, tail=3);
    F :: #type (c: Code, n: int) -> int;
    ti := cast(*Type_Info_Procedure) type_info(F);
    print("formals:%\n", ti.argument_types.count);
}
"#,
        "code-type",
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"1:string:2\n3:s64:4\n5:string:6\n7:u16:8\n9:u16:10\n11:u16:12\npack:u16:2:3\nformals:2\n"
    );
}

#[test]
fn code_of_exposes_lexical_identifier_and_cast_types_in_an_uncalled_body() {
    let root = TestRoot::new("code-of-types");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
consume :: ($syntax: Code) #expand { value := #insert syntax; }
inspect :: (source: Code) -> Type {
    root, nodes := compiler_get_nodes(source);
    assert(root.type != null && root.type.type == .PROCEDURE);
    integers, floats := 0, 0;
    for node: nodes {
        if node.kind == .IDENT && (cast(*Code_Ident) node).name == "sample" {
            assert(node.type != null);
            if node.type.type == .INTEGER integers += 1;
            if node.type.type == .FLOAT floats += 1;
        }
    }
    assert(integers == 1 && floats == 1);
    return get_type(root.type);
}
foo :: () {
    { sample: int = 3; consume(sample); }
    { sample: float = 7; consume(sample); }
}
#no_context convert :: (input: int) -> int {
    rounded := cast(float) input;
    return cast(int) rounded;
}
read_casts :: (source: Code) -> Type {
    root, nodes := compiler_get_nodes(source);
    header := cast(*Code_Procedure_Header) root;
    assert(header.arguments[0].type_inst.result.type == .INTEGER);
    to_float, to_int := 0, 0;
    result: Type = int;
    for node: nodes if node.kind == .CAST {
        c := cast(*Code_Cast) node;
        assert(c.expression.type != null && c.target_type.result != null);
        assert(node.type == c.target_type.result);
        if c.target_type.result.type == .FLOAT {
            assert(c.expression.type.type == .INTEGER);
            result = get_type(c.target_type.result);
            to_float += 1;
        } else {
            assert(c.target_type.result.type == .INTEGER && c.expression.type.type == .FLOAT);
            to_int += 1;
        }
    }
    assert(to_float == 1 && to_int == 1);
    return result;
}
#assert #run inspect(code_of(foo)) == type_of(foo);
First :: #run read_casts(code_of(convert));
Again :: #run read_casts(code_of(convert));
#assert First == float && Again == First;
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn code_of_checks_the_original_body_once_only_on_concrete_node_demand() {
    let root = TestRoot::new("code-of-demand");
    fs::write(
        root.join("commands.jai"),
        r#"#import "Basic";
width :: () -> Type { print("header\n"); return u8; }
mark :: () -> int { print("checked\n"); return 3; }
work :: (x: #run width()) -> int { value := #run mark(); print("invoked\n"); return value; }
unseen :: () { never(); }
generic :: (x: $T) { never(); }
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#import,file "commands.jai";
#run {
    assert(code_to_string(code_of(unseen)).count > 0);
    quoted := compiler_get_nodes(#code unseen);
    assert(quoted.type == null);
    assert(compiler_get_nodes(code_of(generic)).type == null);
    source := code_of(work);
    assert(code_to_string(source).count > 0);
    print("before\n");
    header := cast(*Code_Procedure_Header) compiler_get_nodes(source);
    assert(header.arguments[0].type_inst.result == type_info(u8));
    assert(header.arguments[0].type_inst.type_valued_expression.kind == .DIRECTIVE_RUN);
    assert(header.type != null);
    assert(compiler_get_nodes(code_of(work)).type != null);
    print("after\n");
}
main :: () {}
"#,
        &["check"],
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"before\nheader\nchecked\nafter\n");
}

#[test]
fn code_of_body_inspection_reports_semantic_dependency_cycles() {
    let root = TestRoot::new("code-of-cycle");
    let output = invoke(
        &root,
        r#"#import "Compiler";
inspect :: (source: Code) -> int { node := compiler_get_nodes(source); return 1; }
work :: () -> int { return #run inspect(code_of(work)); }
#run inspect(code_of(work));
main :: () {}
"#,
        &["check"],
    );
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("semantic dependency cycle"), "{stderr}");
}

#[test]
fn code_of_skips_only_the_unresolved_callable_in_a_concrete_definition() {
    let root = TestRoot::new("code-of-template");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
identity :: (x: $T) -> T { return x; }
local_alias :: () { alias :: identity; x := alias(3); }
apply :: (func: type_of(identity)) -> int { return func(1); }
#run {
    root, nodes := compiler_get_nodes(code_of(local_alias));
    assert(root.type != null);
    seen := false;
    for node: nodes if node.kind == .DECLARATION && (cast(*Code_Declaration) node).name == "alias" {
        assert(node.type == null);
        seen = true;
    }
    assert(seen);
    header := cast(*Code_Procedure_Header) compiler_get_nodes(code_of(apply));
    assert(header.type != null);
    assert(header.arguments[0].type_inst.result == null);
    assert(header.returns[0].type_inst.result == type_info(int));
}
main :: () { local_alias(); apply(identity); }
"#,
        &["check"],
    ));
}

#[test]
fn code_of_distinguishes_a_pack_element_from_its_body_slice() {
    let root = TestRoot::new("code-of-pack");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
work :: (x: u8, ys: ..u32, z: s16 = 0) -> int { return ys.count; }
#run {
    root, nodes := compiler_get_nodes(code_of(work));
    header := cast(*Code_Procedure_Header) root;
    assert(header.arguments[0].type_inst.result == type_info(u8));
    assert(header.arguments[1].type_inst.result == type_info(u32));
    assert(header.arguments[2].type_inst.result == type_info(s16));
    seen := false;
    for node: nodes if node.kind == .IDENT && (cast(*Code_Ident)node).name == "ys" {
        assert(node.type == type_info([]u32));
        seen = true;
    }
    assert(seen);
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn code_of_keeps_baked_and_surviving_formals_in_authored_positions() {
    let root = TestRoot::new("code-of-baked");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
select :: (a: u8, b: s16) -> s16 { return b; }
inspect :: ($f: #type (b: s16) -> s16) #expand {
    root := compiler_get_nodes(code_of(f));
    assert(root.type == type_info(type_of(f)));
    header := cast(*Code_Procedure_Header) root;
    assert(header.arguments.count == 2);
    assert(header.arguments[0].name == "a" && header.arguments[0].type_inst.result == type_info(u8));
    assert(header.arguments[1].name == "b" && header.arguments[1].type_inst.result == type_info(s16));
}
#run inspect(#bake_arguments select(a = 1));
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn code_of_uses_checked_headers_only_for_bare_quoted_names() {
    let root = TestRoot::new("code-of-implicit");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
consume :: ($syntax: Code) #expand { value := #insert syntax; }
external: u16;
fixed :: cast(s32) 7;
work :: () { consume(external); consume(fixed); consume(external + 1); }
#run {
    _, nodes := compiler_get_nodes(code_of(work));
    globals, constants, nested := 0, 0, 0;
    for node: nodes if node.kind == .IDENT {
        name := (cast(*Code_Ident) node).name;
        if name == "external" {
            if node.type == null nested += 1;
            else if node.type == type_info(u16) globals += 1;
        }
        if name == "fixed" && node.type == type_info(s32) constants += 1;
    }
    assert(globals == 1 && constants == 1 && nested == 1);
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn code_of_struct_issues_only_the_captured_descriptor_on_inspection() {
    let root = TestRoot::new("code-of-struct");
    fs::write(
        root.join("definitions.jai"),
        r#"
Row :: struct {
    payload: s32;
    send :: (value: s32) { uncalled(value); }
}
Unused :: struct { absent: Missing_Type; }
"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
Defs :: #import,file "definitions.jai";
Row :: struct { other: bool; }
Boxed :: struct(T: Type) { value: T; }
Hidden :: struct #type_info_none {
    n: int;
    unused :: #run -> int { assert(false); return 0; };
}
inspect :: (value: Code) -> Type {
    node := compiler_get_nodes(value);
    assert(node.kind == .TYPE_DEFINITION);
    def := cast(*Code_Type_Definition) node;
    assert(node.type == null);
    assert(def.info != null && def.info.type == .STRUCT);
    info := cast(*Type_Info_Struct) def.info;
    assert(info.members.count == 2 && info.members[0].name == "payload");
    assert(info.members[1].name == "send" && info.members[1].type.type == .PROCEDURE);
    return get_type(def.info);
}
captured :: code_of(Defs.Row);
#run {
    assert(code_to_string(code_of(Defs.Unused)) == "struct { absent: Missing_Type; }");
    assert(inspect(captured) != Row);
    template := cast(*Code_Type_Definition) compiler_get_nodes(code_of(Boxed));
    assert(template.kind == .TYPE_DEFINITION && template.info == null);
    hidden := cast(*Code_Type_Definition) compiler_get_nodes(code_of(Hidden));
    info := cast(*Type_Info_Struct) hidden.info;
    assert(info.members.count == 0 && info.constant_storage.count == 0);
}
Reflected :: #run inspect(captured);
#assert Reflected == Defs.Row;
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn code_of_forwards_the_definition_not_the_reference_or_call() {
    let root = TestRoot::new("code-of-definition");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
Pair :: struct { left: int; right: int; }
identity :: (value: $T) -> T { return value; }
make :: () -> Code { assert(false); return #code 0; }
inspect :: (value: Code) -> Code_Node.Kind {
    node, _ := compiler_get_nodes(value);
    return node.kind;
}
#run {
    assert(code_to_string(code_of(Pair)) == "struct { left: int; right: int; }");
    assert(inspect(code_of(identity)) == .PROCEDURE_HEADER);
    assert(inspect(make) == .IDENT);
    assert(inspect(#code identity) == .IDENT);
    assert(inspect(make()) == .PROCEDURE_CALL);
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn code_of_preserves_the_local_definition_scope_on_reinsertion() {
    let root = TestRoot::new("code-of-local");
    success(invoke(
        &root,
        r#"
#import "Compiler";
pass :: (input: Code) -> Code { return input; }
main :: () -> s32 {
    offset :: 37;
    shift :: (value: int) -> int { return offset + value; }
    {
        offset :: 90;
        copy :: #insert #run pass(code_of(shift));
        if copy(5) != 42 return 1;
    }
    return 0;
}
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn code_of_preserves_prefix_and_suffix_abi_on_reinsertion() {
    let root = TestRoot::new("code-of-abi");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#no_context before :: () -> s32 { return 11; }
after :: () -> s32 #no_context { return 12; }
#c_call foreign_abi :: () -> s32 { return 19; }
inspect :: (source: Code, c_call: bool, line: int, column: int) -> Code {
    root, _ := compiler_get_nodes(source);
    assert(root.l0 == line && root.c0 == column);
    if line == 3 assert(code_to_string(source) == "() -> (s32) #no_context { return 11; }");
    assert(root.kind == .PROCEDURE_HEADER);
    header := cast(*Code_Procedure_Header) root;
    if c_call {
        assert(cast(bool) (header.procedure_flags & .C_CALL));
    } else {
        assert(cast(bool) (header.procedure_flags & .HAS_NO_CONTEXT));
    }
    return compiler_get_code(root, source);
}
main :: () -> s32 {
    copy :: #insert #run inspect(code_of(before), false, 3, 23);
    control :: #insert #run inspect(code_of(after), false, 4, 10);
    callback :: #insert #run inspect(code_of(foreign_abi), true, 5, 24);
    a: () -> s32 #no_context = copy;
    b: () -> s32 #no_context = control;
    c: () -> s32 #c_call = callback;
    return a() + b() + c() - 42;
}
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn code_of_round_trips_a_copied_unnamed_return() {
    let output = super::run_jai(
        r#"#import "Basic";
#import "Compiler";
#import "Program_Print";

original :: (x: s64) -> s64 { return 37; }

rewrite :: (source: Code) -> Code {
    root := cast(*Code_Procedure_Header) compiler_get_nodes(source);
    assert(root.arguments.count == 1 && root.arguments[0].name == "x");
    assert(root.returns.count == 1 && root.returns[0].name == "");
    donor := cast(*Code_Procedure_Header) compiler_get_nodes(#code () -> float { return 0; });

    // Copy the public records into new storage, as a copy-on-write visitor does.
    header := root.*;
    header.name = "";
    parameter := root.arguments[0].*;
    result := root.returns[0].*;
    result.type_inst = donor.returns[0].type_inst;
    arguments: [1] *Code_Declaration;
    arguments[0] = *parameter;
    returns: [1] *Code_Declaration;
    returns[0] = *result;
    header.arguments = arguments;
    header.returns = returns;
    body := root.body_or_null.*;
    body.header = *header;
    header.body_or_null = *body;

    expected :: "(x: s64) -> float { return 37; }";
    builder: String_Builder;
    defer free_buffers(*builder);
    assert(print_expression(*builder, *header));
    assert(builder_to_string(*builder, allocator=temp) == expected);

    recaptured := compiler_get_code(*header, source);
    assert(code_to_string(recaptured) == expected);
    return recaptured;
}

main :: () {
    copy :: #insert #run rewrite(code_of(original));
    assert(type_of(copy(0)) == float && copy(0) == 37);
    assert(type_of(original(0)) == s64 && original(0) == 37);
}
"#,
        "copied-unnamed-return",
    );
    super::assert_success(&output);
    assert!(output.stdout.is_empty());
    assert!(output.stderr.is_empty());
}

#[test]
fn code_of_rejects_ambiguous_names_and_non_definitions() {
    for (operand, diagnostic) in [
        ("pick", "code_of requires an unambiguous definition"),
        (
            "pick(1)",
            "code_of expects a named procedure or aggregate definition",
        ),
        (
            "42",
            "code_of expects a named procedure or aggregate definition",
        ),
    ] {
        let root = TestRoot::new("code-of-invalid");
        let output = invoke(
            &root,
            &format!(
                r#"
pick :: (x: int) -> int {{ return x; }}
pick :: (x: string) -> string {{ return x; }}
#run {{ value := code_of({operand}); }}
main :: () {{}}
"#
            ),
            &["check"],
        );
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(diagnostic), "{stderr}");
    }
}

#[test]
fn code_node_type_uses_indexed_local_procedures_before_and_after_declaration() {
    let root = TestRoot::new("code-local-procedure");
    let output = invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
inspect :: ($proc: Code) #expand {
    #insert #run -> string {
        node := compiler_get_nodes(proc);
        print("% %\n", node.kind, node.type != null);
        return "";
    };
}
main :: () {
    inspect(single);
    single :: (x: u8) {}
    inspect(single);
    multi :: (x: u8) {}
    multi :: (x: u32) {}
    inspect(multi);
    inspect(outer);
}
outer :: (x: u8) {}
"#,
        &["check"],
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"IDENT true\nIDENT true\nIDENT false\nIDENT true\n"
    );
}

#[test]
fn code_node_type_projects_only_a_checked_procedure_argument() {
    let root = TestRoot::new("code-procedure-argument");
    let output = invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
inspect :: ($proc: Code) #expand {
    #insert #run -> string {
        node := compiler_get_nodes(proc);
        print("% %\n", node.kind, node.type != null);
        if node.kind == .PROCEDURE_CALL && node.type != null {
            sig := cast(*Type_Info_Procedure) node.type;
            print("% % % %\n", sig.type, sig.argument_types.count, sig.return_types.count,
                  node.type == type_info(Callback));
        } else if node.type != null {
            sig := cast(*Type_Info_Procedure) node.type;
            print("% % % % %\n", sig.type, sig.argument_types.count, sig.return_types.count,
                  sig.argument_types[0] == type_info(float32), sig.return_types[1] == type_info(string));
        }
        return "";
    };
}
main :: () {
    inspect(command);
    inspect(missing);
    { command := 82; inspect(command); }
    inspect(template);
    inspect(overloaded);
    inspect(#code command);
    inspect(factory("option"));
}
command :: (period: float32) -> (bool, string) { return true, ""; }
template :: (item: $T) {}
overloaded :: (a: u8) {}
overloaded :: (a: u32) {}
Callback :: #type () -> (bool, string);
factory :: ($field: string) -> Callback #expand { return untouched; }
"#,
        &["check"],
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"IDENT true\nPROCEDURE 1 2 true true\n\
          IDENT false\nIDENT false\nIDENT false\n\
          IDENT false\nIDENT false\n\
          PROCEDURE_CALL true\nPROCEDURE 0 2 true\n"
    );
}

#[test]
fn code_node_type_uses_the_mapped_factory_result_without_executing_a_call() {
    let root = TestRoot::new("code-factory");
    fs::write(root.join("commands.jai"), r#"#import "Basic";
Callback :: #type () -> (bool, string);
make_toggle :: ($field: string) -> Callback #expand {
    #insert #run -> string { print("unexpected expansion\n"); return ""; };
    return unused;
}
empty :: () -> Callback { return unused; }
many :: ($name: string, n: s32, flag: bool) -> Callback { return unused; }
overloaded :: (a: string) -> Callback { return unused; }
overloaded :: (a: s32) -> Callback { return unused; }
modified :: ($name: string) -> Callback #modify { print("unexpected hook\n"); return true; } { return unused; }
noncallback :: (a: string) -> s32 { return 1; }
side :: () -> string { print("unexpected side effect\n"); return "x"; }
measure :: () -> int { print("unexpected header effect\n"); return 1; }
late :: (arg: [#run measure()]s32) -> Callback { return unused; }
wrong :: (x: Missing) {}
open :: (a: $T) -> #type (x: T) -> bool { return unused; }
flag :: ($x: bool) -> Callback { return unused; }
"#).unwrap();
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#import,file "commands.jai";
inspect :: ($proc: Code) #expand {
    #insert #run -> string {
        node := compiler_get_nodes(proc);
        print("%:%\n", code_to_string(proc), ifx node.type == null then "absent" else ifx node.type == type_info(Callback) then "callback" else "unexpected");
        return "";
    };
}
main :: () {
    inspect(make_toggle("log"));
    inspect(empty());
    x: s32;
    inspect(many(flag=true, n=x, name="verbose"));
    inspect(many("x", 19, true));
    inspect(make_toggle(1));
    inspect(make_toggle());
    inspect(make_toggle("x", "y"));
    inspect(many(bad=true, n=1, name="x"));
    inspect(many("x", x, false, false));
    inspect(make_toggle(unknown()));
    inspect(not_declared());
    inspect(overloaded("x"));
    inspect(modified("x"));
    inspect(noncallback("x"));
    inspect(make_toggle(#run side()));
    inspect(late(10));
    inspect(wrong("x"));
    inspect(open(12));
    mutable := true;
    fixed :: true;
    inspect(flag(mutable));
    inspect(flag(fixed));
    { make_toggle := 99; inspect(make_toggle("x")); }
}
"#,
        &["check"],
    );
    super::assert_success(&output);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        r#"make_toggle("log"):callback
empty():callback
many(flag=true, n=x, name="verbose"):callback
many("x", 19, true):callback
make_toggle(1):absent
make_toggle():absent
make_toggle("x", "y"):absent
many(bad=true, n=1, name="x"):absent
many("x", x, false, false):absent
make_toggle(unknown()):absent
not_declared():absent
overloaded("x"):absent
modified("x"):absent
noncallback("x"):absent
make_toggle(#run side()):absent
late(10):absent
wrong("x"):absent
open(12):absent
flag(mutable):absent
flag(fixed):callback
make_toggle("x"):absent
"#
    );
}

#[test]
fn code_node_type_projects_baked_commands_without_specialization() {
    let root = TestRoot::new("code-baked-commands");
    let output = invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
#import "Math";
inspect :: ($proc: Code) -> int #expand {
    #insert #run -> string {
        node := compiler_get_nodes(proc);
        if node.type == null { print("absent\n"); return ""; }
        sig := cast(*Type_Info_Procedure)node.type;
        print("% % %", node.kind, sig.argument_types.count, sig.return_types.count);
        for sig.argument_types {
            if it.type == .STRUCT print(" vector=%", it == type_info(Vector2));
            else print(" %", get_type(it));
        }
        print("\n");
        return "";
    };
    return 0;
}
toggle :: (field: string) -> bool, string { return true, ""; }
set_field :: (field: string, $T: Type, value: T) -> bool, string { never_check_body(); return true, ""; }
side :: () -> string { print("unexpected effect\n"); return ""; }
main :: () {
    commands: [..]int;
    array_add(*commands, inspect(#bake_arguments toggle(field="debug")));
    array_add(*commands, inspect(#bake_arguments set_field(field="limit", T=float)));
    array_add(*commands, inspect(#bake_arguments set_field(field="gravity", T=Vector2)));
    key :: "test";
    array_add(*commands, inspect(#bake_arguments set_field(T=u32, field=key)));
    array_add(*commands, inspect(#bake_constants set_field(T=u32)));
    array_add(*commands, inspect(#bake_arguments set_field(field="open")));
    array_add(*commands, inspect(#bake_arguments toggle(field=0)));
    array_add(*commands, inspect(#bake_arguments toggle(field=#run side())));
    { Vector2 := 0; array_add(*commands, inspect(#bake_arguments set_field(field="hidden", T=Vector2))); }
}
"#,
        &["check"],
    );
    super::assert_success(&output);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "DIRECTIVE_BAKE 0 2\n\
         DIRECTIVE_BAKE 1 2 float32\n\
         DIRECTIVE_BAKE 1 2 vector=true\n\
         DIRECTIVE_BAKE 1 2 u32\n\
         DIRECTIVE_BAKE 2 2 string u32\n\
         absent\nabsent\nabsent\nabsent\n"
    );
}

#[test]
fn code_node_type_demands_only_the_inspected_signature() {
    let root = TestRoot::new("code-procedure-demand");
    fs::write(
        root.join("commands.jai"),
        r#"
imported_cmd :: (period: float32) -> bool { never_check_body(); return true; }
Payload :: struct { x: s32; }
unusable :: (bad: Missing_Type) {}
"#,
    )
    .unwrap();
    let declarations = r#"
N :: #run -> int { return 2; };
command :: (x: [N]float32) -> bool { return true; }
payload_cmd :: (p: *Payload) {}
"#;
    let program = r#"
#import,file "commands.jai";
Mod :: #import,file "commands.jai";
#import "Compiler";
inspect :: ($proc: Code, $other: Code) #expand {
    #insert #run -> string {
        if code_to_string(other) != "unusable" return "lost_quote();";
        node := compiler_get_nodes(proc);
        if node.type != null return "";
        return "missing_metadata();";
    };
}
main :: () {
    inspect(command, unusable);
    inspect(imported_cmd, unusable);
    inspect(Mod.imported_cmd, unusable);
    helper :: (period: float32) -> bool { return true; }
    inspect(helper, unusable);
    inspect(payload_cmd, unusable);
}
"#;
    for input in [
        format!("{program}{declarations}"),
        format!("{declarations}{program}"),
    ] {
        success(invoke(&root, &input, &["check"]));
    }
}

#[test]
fn code_node_type_distinguishes_directives_without_changing_the_call_abi() {
    let output = super::run_jai(
        r#"
#import "Compiler";
P :: () -> s32 #must { return 1; }
Q :: () -> s32 { return 2; }
R :: () -> s32 #must { return 3; }
Outer :: (a: type_of(P), b: type_of(Q)) {}
S :: (x: s32, y: float) -> s32 #symmetric { return x; }
T :: (x: s32, y: float) -> s32 { return x; }
E :: () #expand {}
M :: () #must {}
probe :: ($a: Code, $b: Code) -> [2]Type {
    x := compiler_get_nodes(a);
    y := compiler_get_nodes(b);
    return .{get_type(x.type), get_type(y.type)};
}
inspect :: ($c: Code) -> bool { x := compiler_get_nodes(c); return x.type != null; }
Pair :: #run probe(P, Q);
#assert Pair[0] == type_of(P) && Pair[1] == type_of(Q);
#assert #run inspect(Outer);
Ops :: #run probe(S, T);
#assert Ops[0] == type_of(S) && Ops[1] == type_of(T);
Empty :: #run probe(E, M);
#assert Empty[0] == type_of(E) && Empty[1] == type_of(M);
main :: () -> s32 {
    a: type_of(P) = R;
    b: type_of(Q) = Q;
    if a() + b() != 5 return 1;
    if type_info(type_of(P)) == type_info(type_of(Q)) return 2;
    if !(type_info(type_of(S)).procedure_flags & .IS_SYMMETRIC) return 3;
    return 0;
}
"#,
        "code-procedure-directives",
    );
    super::assert_success(&output);
}

#[test]
fn code_node_type_cannot_authorize_a_saved_descriptor_by_matching_abi() {
    let root = TestRoot::new("code-procedure-saved");
    let program = r#"
#import "Compiler";
P :: () -> s32 #must { return 1; }
Q :: () -> s32 { return 2; }
remember :: ($c: Code) -> Code { return c; }
one :: #run remember(P);
two :: #run remember(Q);
saved: *Type_Info;
#run {
    old := compiler_get_nodes(one);
    saved = old.type;
    q := compiler_get_nodes(two);
}
read :: (c: Code) -> Type { q := compiler_get_nodes(c); return get_type(saved); }
main :: () {}
"#;
    success(invoke(
        &root,
        &format!("{program}Item :: #run read(one); #assert Item == type_of(P);"),
        &["check"],
    ));
    let output = invoke(&root, &format!("{program}Item :: #run read(two);"), &[
        "check",
    ]);
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("Type cast requires an issued Type_Info descriptor"),
        "{error}"
    );
}

#[test]
fn code_node_type_returns_the_observed_signature_across_waits_and_reuse() {
    let root = TestRoot::new("code-procedure-results");
    fs::write(
        root.join("commands.jai"),
        r#"
Payload :: struct { a: float32; }
command :: (item: Payload) -> s32 { body_unused(); }
"#,
    )
    .unwrap();
    let program = r#"
#import "Compiler";
#import,file "commands.jai";
remember :: ($c: Code) -> Code { return c; }
captured :: #run remember(command);
inspect :: (value: Code) -> [2]Type {
    node := compiler_get_nodes(value);
    sig := cast(*Type_Info_Procedure) node.type;
    current := get_current_workspace();
    return .{get_type(node.type), get_type(sig.argument_types[0])};
}
Signature :: #type (Payload) -> s32;
main :: () {}
"#;
    for prelude in [
        "",
        "#run { node := compiler_get_nodes(captured); if !node.type compiler_report(\"missing type\"); }",
    ] {
        success(invoke(
            &root,
            &format!(
                "{program}{prelude}\nItem :: #run inspect(captured);\n#assert Item[0] == Signature && Item[1] == Payload;"
            ),
            &["check"],
        ));
    }
}

#[test]
fn code_node_type_supplies_a_modify_result() {
    let root = TestRoot::new("code-procedure-modify");
    fs::write(
        root.join("commands.jai"),
        "Payload :: struct { a: float32; }\ncommand :: (item: Payload) -> s32 { body_unused(); }",
    )
    .unwrap();
    success(invoke(
        &root,
        r#"
#import "Compiler";
#import,file "commands.jai";
make :: ($c: Code) -> $R #modify {
    node := compiler_get_nodes(c);
    sig := cast(*Type_Info_Procedure) node.type;
    R = get_type(sig.argument_types[0]);
    return true;
} { result: R; return result; }
main :: () { x := make(command); #assert type_of(x) == Payload; }
"#,
        &["check"],
    ));
}

#[test]
fn code_node_type_does_not_grant_an_unobserved_signature() {
    let root = TestRoot::new("code-procedure-no-ambient-grant");
    fs::write(
        root.join("commands.jai"),
        r#"
Payload :: struct { a: float32; }
Other :: struct { a: float32; }
command :: (item: Payload) -> s32 { body_unused(); }
other :: (item: Other) -> s32 { body_unused(); }
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
#import "Compiler";
#import,file "commands.jai";
saved: *Type_Info;
save :: ($c: Code) {
    node := compiler_get_nodes(c);
    sig := cast(*Type_Info_Procedure) node.type;
    saved = sig.argument_types[0];
}
read :: ($c: Code) -> Type {
    node := compiler_get_nodes(c);
    return get_type(saved);
}
#run save(command);
Item :: #run read(other);
main :: () {}
"#,
        &["check"],
    );
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("Type cast requires an issued Type_Info descriptor"),
        "{error}"
    );
}

#[test]
fn code_node_type_survives_dynamic_and_direct_reads_of_the_same_capture() {
    let root = TestRoot::new("code-first-use");
    fs::write(
        root.join("commands.jai"),
        "command :: (period: float32) -> bool { return true; }",
    )
    .unwrap();
    let program = r#"
#import "Basic";
#import "Compiler";
#import,file "commands.jai";
remember :: ($c: Code) -> Code { return c; }
captured :: #run remember(command);
inspect :: (value: Code) {
    node := compiler_get_nodes(value);
    print("dynamic:%\n", node.type != null);
}
main :: () {}
"#;
    let direct = r#"
#run {
    node := compiler_get_nodes(captured);
    S :: #type (float32) -> bool;
    print("direct:%\n", node.type == type_info(S));
}
"#;
    let dynamic = "#run inspect(captured);\n";
    for (reads, expected) in [
        (format!("{dynamic}{direct}"), "dynamic:true\ndirect:true\n"),
        (format!("{direct}{dynamic}"), "direct:true\ndynamic:true\n"),
    ] {
        let output = invoke(&root, &format!("{program}{reads}"), &["check"]);
        super::assert_success(&output);
        assert_eq!(output.stdout, expected.as_bytes());
    }
}

#[test]
fn code_node_type_nested_header_waits_preserve_effects_and_detect_cycles() {
    let root = TestRoot::new("code-nested-wait");
    let commands = r#"
#import "Basic";
#import "Compiler";
inner :: (n: s32) -> bool { return true; }
get_count :: ($proc: Code) -> int {
    print("count-start\n");
    n := compiler_get_nodes(proc);
    print("count-end:%\n", n.type != null);
    return 3;
}
outer :: (x: [#run get_count(inner)]float) { never(); }
bad :: (x: Undeclared) {}
"#;
    let program = r#"
#import "Basic";
#import "Compiler";
#import,file "commands.jai";
inspect :: (actual: Code) {
    print("checking\n");
    node := compiler_get_nodes(actual);
    print("observed:%\n", node.type != null);
}
call :: ($first: Code, $second: Code) {
    choose := compiler_arg_count() == 0;
    actual := ifx choose then first else second;
    inspect(actual);
}
#run call(outer, bad);
main :: () {}
"#;
    fs::write(root.join("commands.jai"), commands).unwrap();
    let output = invoke(&root, program, &["check"]);
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"checking\ncount-start\ncount-end:true\nobserved:true\n"
    );

    fs::write(
        root.join("commands.jai"),
        commands.replace("get_count(inner)", "get_count(outer)"),
    )
    .unwrap();
    let output = invoke(&root, program, &["check"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"checking\ncount-start\n");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("commands.jai:11,15: Error: semantic dependency cycle")
            && stderr.contains("`outer` waits for `#run`")
            && stderr.contains("`#run` waits for `outer`"),
        "{stderr}"
    );
}

#[test]
fn code_type_diagnostics_belong_to_the_operand() {
    let root = TestRoot::new("code-type-errors");
    fs::write(
        root.join("callee.jai"),
        "inspect :: ($c: Code) { T :: c.type; }",
    )
    .unwrap();
    let output = invoke(
        &root,
        "#load \"callee.jai\";\nmain :: () { inspect(not_a_name()); }",
        &["check"],
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("not_a_name") && stderr.contains("build.jai:2,22"),
        "{stderr}"
    );
}

#[test]
fn captured_code_keeps_its_authored_expression() {
    let root = TestRoot::new("meta-code");
    let output = invoke(
        &root,
        r#"C :: #import "Compiler"; #import "Basic";
label :: ($arg:Code) #expand { print("%", #run C.code_to_string(arg)); }
main :: () { a:=2; label(a+1); }"#,
        &["run", "-quiet"],
    );
    assert_eq!(output.stdout, b"a+1");
    success(output);
}

#[test]
fn inserted_calls_keep_each_result_in_the_specialized_caller() {
    let root = TestRoot::new("inserted-call-results");
    success(invoke(
        &root,
        r#"
fetch :: (count: *int, x: $T) -> bool, T {
    count.* += 1;
    return true, x;
}
read_into :: (count: *int, value: $T, dest: *T) -> bool {
    accept :: (code: Code) #expand {
        ok, item := #insert code;
        dest.* = item;
        `return ok;
    }
    accept(fetch(count, value));
}
probe :: () -> s32 {
    count := 0;
    n: s64;
    s: string;
    u: u64;
    if !read_into(*count, cast(s64) -37, *n) return 1;
    if !read_into(*count, "hello", *s) return 2;
    if !read_into(*count, cast(u64) 99, *u) return 3;
    if n != -37 || s != "hello" || u != 99 || count != 3 return 4;
    _, n = #insert #code fetch(*count, cast(s32) 42);
    if n != 42 || count != 4 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn inserted_places_keep_caller_storage_and_evaluate_once_per_use() {
    let root = TestRoot::new("inserted-places");
    success(invoke(
        &root,
        r#"
Cell :: struct { n: s32; }
View :: struct { slot: *s32; }
operator [] :: (v: View, i: int) -> s32 { return 73; }
operator *[] :: (v: View, i: int) -> *s32 { return v.slot; }
next :: (calls: *int) -> int { calls.* += 1; return 1; }
combine :: (left: Code, b: Code) #expand {
    t := (#insert left);
    (#insert left) = t + (#insert b);
    (#insert b) = t - (#insert b);
}
increment :: (place: Code) #expand {
    calls: int = 100;
    (#insert place) += 5;
    if calls != 100 `return 1;
}
address :: (place: Code) -> *s32 #expand { return *(#insert place); }
probe :: () -> s32 {
    t: s32 = 3;
    b: s32 = 7;
    combine(t, b);
    if t != 10 || b != -4 return 2;
    calls := 0;
    cells: [2] Cell;
    increment(cells[next(*calls)].n);
    if calls != 1 || cells[0].n != 0 || cells[1].n != 5 return 3;
    ptr := address(cells[next(*calls)].n);
    ptr.* += 1;
    if calls != 2 || cells[1].n != 6 return 4;
    v: View = .{*t};
    increment(v[0]);
    if t != 15 || v[0] != 73 return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn inserted_places_reject_constants_and_temporary_values() {
    for argument in ["fixed", "n + 1", "make()[0]"] {
        let root = TestRoot::new("inserted-nonplace");
        let output = invoke(
            &root,
            &format!(
                r#"
make :: () -> [2] int {{ return .[1, 2]; }}
set :: (target: Code) #expand {{ (#insert target) = 4; }}
main :: () {{ fixed :: 1; n := 2; set({argument}); }}
"#
            ),
            &["check"],
        );
        assert_eq!(output.status.code(), Some(1), "{argument}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("assignment target is not writable"),
            "{argument}: {stderr}"
        );
    }
}

#[test]
fn code_location_uses_quote_and_macro_argument_origins() {
    let root = TestRoot::new("code-location");
    let origin = root.join("origin.jai");
    fs::write(
        &origin,
        r#"QUOTE ::
    #code {
        deliberately_not_declared();
    };
show_location :: (arg: Code) #expand {
    loc := #location(arg);
    print("%:%:%\n", loc.fully_pathed_filename, loc.line_number, loc.character_number);
}
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"#import "Basic";
#load "origin.jai";
QUOTE_LOCATION :: #location(QUOTE);
#assert QUOTE_LOCATION.line_number == 2;
caller :: (loc := #caller_location) { print("caller:%\n", loc.line_number); }
main :: () {
    loc := QUOTE_LOCATION;
    print("%:%:%\n", loc.fully_pathed_filename, loc.line_number, loc.character_number);
    here := #location();
    print("here:%:%\n", here.line_number, here.character_number);
    show_location(
        40 + 2);
    caller();
}
"#,
        &["run", "-quiet"],
    );
    let stdout = output.stdout.clone();
    let stderr = output.stderr.clone();
    success(output);
    assert!(stderr.is_empty(), "{}", String::from_utf8_lossy(&stderr));
    assert_eq!(
        stdout,
        format!(
            "{}:2:5\nhere:9:13\n{}:12:9\ncaller:13\n",
            origin.display(),
            root.join("build.jai").display(),
        )
        .as_bytes()
    );
}

#[test]
fn code_location_rejects_non_code_and_extra_arguments() {
    for (expression, diagnostic) in [
        ("#location(42)", "#location argument must be Code"),
        (
            "#location(42, 43)",
            "#location expects zero or one positional argument",
        ),
    ] {
        let root = TestRoot::new("invalid-code-location");
        let output = invoke(&root, &format!("main :: () {{ loc := {expression}; }}"), &[
            "check",
        ]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(diagnostic), "{stderr}");
    }
}

#[test]
fn caller_code_captures_the_invocation_without_reordering_or_repeating_actuals() {
    let root = TestRoot::new("caller-code");
    fs::write(
        root.join("macros.jai"),
        r#"#import "Basic";
#import "Compiler";
#import "Program_Print";
inspect :: (first: int, second: int, call := #caller_code) #expand {
    root := cast(*Code_Procedure_Call) compiler_get_nodes(call);
    builder: String_Builder;
    arg := root.arguments_unsorted[0];
    if arg.name {
        print_expression(*builder, arg.name);
        append(*builder, ": ");
    }
    print_expression(*builder, arg.expression);
    loc := #location(call);
    print("%:% %/%: % | %\n", loc.line_number, loc.character_number, first, second,
          builder_to_string(*builder), code_to_string(call));
}
"#,
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"#load "macros.jai";
next :: (count: *int) -> int { count.* += 1; return count.*; }
#run {
    count: int;
    a_constant :: 10;
    inspect(a_constant, 1);
    inspect(second = next(*count), first=next(*count)+10);
    inspect(3, count, call = #code other(replacement));
    show := (n: int, call := #caller_code) { print("% | %\n", n, code_to_string(call)); };
    show(17);
    label :: (n: int, $$call: Code = #caller_code) #expand { print("%\n", code_to_string(call)); }
    label(18);
    rewrite :: ($call: Code = #caller_code) #modify { call = #code 42; return true; }
        #expand { print("%\n", code_to_string(call)); }
    rewrite();
    rewrite(#code 1);
}
main :: () {}
"#,
        &["run", "--quiet"],
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"6:5 10/1: a_constant | inspect(a_constant, 1)\n\
          7:5 12/1: second: next(*count) | inspect(second = next(*count), first=next(*count)+10)\n\
          8:30 3/2: replacement | other(replacement)\n\
          17 | show(17)\nlabel(18)\n42\n42\n"
    );
}

#[test]
fn caller_code_argument_reinserted_at_a_native_call_keeps_the_caller_binding() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
first_arg :: (call: Code) -> Code {
    root := cast(*Code_Procedure_Call) compiler_get_nodes(call);
    return compiler_get_code(root.arguments_unsorted[0].expression);
}
show :: (first: int, $call: Code = #caller_code) #expand {
    hidden :: 99;
    arg :: #run first_arg(call);
    print("% | %\n", first, #insert arg);
}
main :: () {
    hidden := 41;
    show(hidden+1);
    show(hidden+2);
}
"#,
        "caller-code-reinsert",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"42 | 42\n43 | 43\n");
}

#[test]
fn aggregate_literal_aliases_expose_editable_children() {
    let root = TestRoot::new("literal-children");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
Pair :: struct { a, b: int; }
#run {
    root := compiler_get_nodes(#code Pair.[Pair.{1,2}, Pair.{3,4}]);
    array := cast(*Code_Literal) root;
    assert(array.value_type == .ARRAY && array.array_literal_info.element_type != null);
    assert(array.array_literal_info.array_members.count == 2);
    pair := cast(*Code_Literal) array.array_literal_info.array_members[1];
    assert(pair.value_type == .STRUCT && pair.struct_literal_info.type_expression != null);
    assert(pair.struct_literal_info.arguments.count == 2);
    item := cast(*Code_Literal) pair.struct_literal_info.arguments[0];
    assert(item._s64 == 3);
    item._s64 = 7;
    edited := compiler_get_code(root);
    assert(code_to_string(edited) == "Pair.[Pair.{1,2}, Pair.{7,4}]");
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn joined_expression_query_keeps_its_written_extent_after_an_operand_edit() {
    let root = TestRoot::new("joined-type-query");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
witness: u32;
value: type_\ of(witness);
#assert type_of(value) == u32;
#run {
    original := #code { value: type_\ of(17); };
    code := original;
    for pass: 0..1 {
        root, nodes := compiler_get_nodes(code);
        queries := 0;
        for node: nodes if node.kind == .EXPRESSION_QUERY {
            query := cast(*Code_Expression_Query) node;
            assert(query.query_kind == .TYPE_OF);
            assert(query.expression_to_query.kind == .LITERAL);
            literal := cast(*Code_Literal) query.expression_to_query;
            assert(literal._s64 == (ifx pass == 0 then 17 else 23));
            if pass == 0 {
                assert(query.l0 == 7 && query.l1 == 7 && query.c0 == 32 && query.c1 == 44);
                assert(literal.l0 == 7 && literal.l1 == 7 && literal.c0 == 42 && literal.c1 == 43);
                literal._s64 = 23;
            }
            queries += 1;
        }
        assert(queries == 1);
        if pass == 0 code = compiler_get_code(root);
    }
    assert(code_to_string(original) == " value: type_\\ of(17); ");
    assert(code_to_string(code) == " value: type_\\ of(23); ");
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn joined_file_modifier_keeps_its_spelling_after_a_path_edit() {
    let root = TestRoot::new("joined-file-modifier");
    fs::write(root.join("answer.jai"), "answer :: 17;\n").unwrap();
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
M :: #import,fi\ le "answer.jai";
#assert M.answer == 17;
#run {
    original := #code { #import,fi\ le "answer.jai"; };
    code := original;
    for pass: 0..1 {
        root, nodes := compiler_get_nodes(code);
        imports := 0;
        for node: nodes if node.kind == .DIRECTIVE_IMPORT {
            item := cast(*Code_Directive_Import) node;
            assert(item.import_type == .PATH_TO_FILE);
            assert(item.name == (ifx pass == 0 then "answer.jai" else "edited.jai"));
            if pass == 0 {
                assert(item.l0 == 6 && item.l1 == 6 && item.c0 == 25 && item.c1 == 52);
                item.name = "edited.jai";
            }
            imports += 1;
        }
        assert(imports == 1);
        if pass == 0 code = compiler_get_code(root);
    }
    assert(code_to_string(original) == " #import,fi\\ le \"answer.jai\"; ");
    assert(code_to_string(code) == " #import,fi\\ le \"edited.jai\"; ");
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn joined_insert_scope_keeps_its_call_spelling_after_an_operand_edit() {
    let root = TestRoot::new("joined-insert-scope");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
fragment :: #code 17;
#assert (#insert,sco\ pe() fragment) == 17;
#run {
    original := #code { value :: #insert,sco\ pe() fragment; };
    code := original;
    for pass: 0..1 {
        root, nodes := compiler_get_nodes(code);
        insertions := 0;
        for node: nodes if node.kind == .DIRECTIVE_INSERT {
            item := cast(*Code_Directive_Insert) node;
            assert(item.expression.kind == .IDENT);
            operand := cast(*Code_Ident) item.expression;
            assert(operand.name == (ifx pass == 0 then "fragment" else "other"));
            if pass == 0 {
                assert(item.l0 == 6 && item.l1 == 6 && item.c0 == 34 && item.c1 == 59);
                assert(operand.l0 == 6 && operand.l1 == 6 && operand.c0 == 52 && operand.c1 == 59);
                operand.name = "other";
            }
            insertions += 1;
        }
        assert(insertions == 1);
        if pass == 0 code = compiler_get_code(root);
    }
    assert(code_to_string(original) == " value :: #insert,sco\\ pe() fragment; ");
    assert(code_to_string(code) == " value :: #insert,sco\\ pe() other; ");
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn joined_run_host_and_using_only_survive_code_recapture_and_insertion() {
    let root = TestRoot::new("joined-run-host-and-using-only");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";

Pair :: struct { a := 17; b := 27; }
probe :: () -> int {
    pair: Pair;
    ready :: #run,ho\ st -> int { return 25; }
    using,on\ ly(a) pair;
    #assert !#exists(b);
    return ready + a;
}
#assert #run probe() == 42;

recapture :: (code: Code) -> Code {
    root, nodes := compiler_get_nodes(code);
    runs, filters := 0, 0;
    for node: nodes {
        if node.kind == .DIRECTIVE_RUN runs += 1;
        if node.kind == .LITERAL {
            literal := cast(*Code_Literal) node;
            if literal._s64 == 25 literal._s64 = 23;
        }
        if node.kind == .USING filters += 1;
    }
    assert(runs == 1 && filters == 1);
    captured := compiler_get_code(root);
    assert(code_to_string(captured) == "\n        ready :: #run,ho\\ st -> int { return 23; }\n        using,on\\ ly(a) pair;\n    ");
    return captured;
}

inserted :: () -> int {
    pair: Pair;
    #insert #run recapture(#code {
        ready :: #run,ho\ st -> int { return 25; }
        using,on\ ly(a) pair;
    });
    #assert !#exists(b);
    return ready + a;
}
#assert #run inserted() == 40;
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn joined_code_names_are_canonical_without_erasing_authored_spelling() {
    let output = super::run_jai(
        r#"#import "Basic";
#import "Compiler";

inspect :: (code: Code, name: string, value: int, line: int) {
    root, nodes := compiler_get_nodes(code);
    seen := 0;
    for node: nodes {
        if node.kind == .DECLARATION {
            decl := cast(*Code_Declaration) node;
            assert(decl.name == name);
            assert(decl.l0 == line && decl.c0 == 9);
            seen |= 1;
        }
        if node.kind == .IDENT {
            ident := cast(*Code_Ident) node;
            if ident.name == "print" continue;
            assert(ident.name == name);
            assert(ident.l0 == line + 1 && ident.l1 == line + 1);
            assert(ident.c0 == 31 && ident.c1 == 50);
            seen |= 2;
        }
    }
    assert(seen == 3);
    spelling := ifx name == "value_threshold" then "value\\    _threshold" else name;
    expected := tprint("\n        % := %;\n        print(\"runtime|%|\\n\", % + 1);\n    ", spelling, value, "%", spelling);
    assert(code_to_string(code) == expected);
}

rewrite :: (original: Code, line: int) -> Code {
    inspect(original, "value_threshold", 7, line);
    root, nodes := compiler_get_nodes(original);
    for node: nodes {
        if node.kind == .LITERAL {
            literal := cast(*Code_Literal) node;
            if literal.value_type == .NUMBER && literal._s64 == 7 literal._s64 = 41;
        }
    }
    changed := compiler_get_code(root);
    inspect(changed, "value_threshold", 41, line);
    changed_root, changed_nodes := compiler_get_nodes(changed);
    for node: changed_nodes {
        if node.kind == .DECLARATION {
            decl := cast(*Code_Declaration) node;
            if decl.name == "value_threshold" decl.name = "renamed_threshold";
        }
        if node.kind == .IDENT {
            ident := cast(*Code_Ident) node;
            if ident.name == "value_threshold" ident.name = "renamed_threshold";
        }
    }
    renamed := compiler_get_code(changed_root);
    inspect(renamed, "renamed_threshold", 41, line);
    again := compiler_get_code(compiler_get_nodes(renamed));
    inspect(again, "renamed_threshold", 41, line);
    inspect(original, "value_threshold", 7, line);
    return again;
}

main :: () {
    #insert #run rewrite(#code {
        value\    _threshold := 7;
        print("runtime|%|\n", value\    _threshold + 1);
    }, #line - 2);
}
"#,
        "joined-code-names",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"runtime|42|\n");
}

#[test]
fn code_binders_follow_structural_slots_on_read_and_recapture() {
    let output = super::run_jai(
        r#"#import "Basic";
#import "Compiler";

rename :: (c: Code, before: string, after: string, name: string) {
    root, nodes := compiler_get_nodes(c);
    assert(code_to_string(c) == before);
    found := false;
    for node: nodes {
        if node.kind != .DECLARATION continue;
        decl := cast(*Code_Declaration) node;
        if found continue;
        assert(decl.name == name);
        decl.name = "renamed";
        found = true;
    }
    assert(found);
    result := compiler_get_code(root);
    assert(code_to_string(result) == after);
    _, again := compiler_get_nodes(result);
    for node: again {
        if node.kind == .DECLARATION {
            assert((cast(*Code_Declaration) node).name == "renamed");
            break;
        }
    }
    assert(code_to_string(c) == before);
    repeated := compiler_get_code(compiler_get_nodes(result));
    assert(code_to_string(repeated) == after);
}

#run {
    rename(#code { #align 8 plain: s64; }, " #align 8 plain: s64; ", " #align 8 renamed: s64; ", "plain");
    rename(#code { #align 8 aligned\    _a: s64; }, " #align 8 aligned\\    _a: s64; ", " #align 8 renamed: s64; ", "aligned_a");
    rename(#code host\    _proc :: ($form\    _a: Type, named\    _arg: form_a) { },
        "host\\    _proc :: ($form\\    _a: Type, named\\    _arg: form_a) { }",
        "host\\    _proc :: ($renamed: Type, named\\    _arg: form_a) { }", "form_a");
    rename(#code { for iter\    _a: 0..3 { } }, " for iter\\    _a: 0..3 { } ", " for renamed: 0..3 { } ", "iter_a");

    compound := #code { part\    _a, part\    _b: s64; };
    compound_root, compound_nodes := compiler_get_nodes(compound);
    seen := 0;
    for node: compound_nodes {
        if node.kind == .DECLARATION {
            assert((cast(*Code_Declaration) node).name == "");
            seen |= 1;
        }
        if node.kind == .IDENT {
            ident := cast(*Code_Ident) node;
            if ident.name == "part_a" { ident.name = "new_a"; seen |= 2; }
            if ident.name == "part_b" seen |= 4;
        }
    }
    assert(seen == 7);
    changed_compound := compiler_get_code(compound_root);
    assert(code_to_string(changed_compound) == " new_a, part\\    _b: s64; ");

    implicit := #code { for 0..3 { } };
    implicit_root, implicit_nodes := compiler_get_nodes(implicit);
    for node: implicit_nodes {
        if node.kind != .FOR continue;
        loop_node := cast(*Code_For) node;
        assert(loop_node.ident_decl == null && loop_node.index_decl == null);
        assert(loop_node.ident_it.name == "it" && loop_node.ident_it_index.name == "it_index");
    }
    changed_implicit := compiler_get_code(implicit_root);
    assert(code_to_string(changed_implicit) == " for 0..3 { } ");
}

main :: () {}
"#,
        "structural-code-binders",
    );
    super::assert_success(&output);
}

#[test]
fn joined_code_keeps_caller_marks_keywords_and_array_binders() {
    let root = TestRoot::new("joined-code-special-names");
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";

inspect :: (code: Code, rendered: string, declarations: []string, identifiers: []string) {
    root, nodes := compiler_get_nodes(code);
    d := 0;
    i := 0;
    for node: nodes {
        if node.kind == .DECLARATION {
            name := (cast(*Code_Declaration) node).name;
            assert(d < declarations.count && name == declarations[d], tprint("declaration: [%] in %", name, rendered));
            d += 1;
        }
        if node.kind == .IDENT {
            name := (cast(*Code_Ident) node).name;
            assert(i < identifiers.count && name == identifiers[i], tprint("identifier: [%] in %", name, rendered));
            i += 1;
        }
    }
    assert(d == declarations.count && i == identifiers.count);
    assert(code_to_string(code) == rendered);
    recaptured := compiler_get_code(root);
    assert(code_to_string(recaptured) == rendered);
}

#run {
    none: []string;
    inspect(#code { `probe := 5; foo(`probe); },
        " `probe := 5; foo(`probe); ", string.["`probe"], string.["foo", "probe"]);
    inspect(#code { ``probe := 5; foo(``probe); },
        " ``probe := 5; foo(``probe); ", string.["``probe"], string.["foo", "probe"]);
    inspect(#code { foo(`true, `false); `break; },
        " foo(`true, `false); `break; ", none, string.["foo", "true", "false", "break"]);
    inspect(#code (a: [$size] int) {},
        "(a: [$size] int) {}", string.["a"], string.["$size", "int"]);

    inspect(#code { `pro\    be := 5; foo(`pro\    be); },
        " `pro\\    be := 5; foo(`pro\\    be); ", string.["`probe"], string.["foo", "probe"]);
    inspect(#code { ``pro\    be := 5; foo(``pro\    be); },
        " ``pro\\    be := 5; foo(``pro\\    be); ", string.["``probe"], string.["foo", "probe"]);
    inspect(#code { foo(tr\    ue, fal\    se); },
        " foo(tr\\    ue, fal\\    se); ", none, string.["foo"]);
    inspect(#code { foo(`re\    turn, `de\    fer, `con\    tinue, `re\    move); },
        " foo(`re\\    turn, `de\\    fer, `con\\    tinue, `re\\    move); ",
        none, string.["foo", "return", "defer", "continue", "remove"]);
    inspect(#code { foo(`tr\    ue, `fal\    se); `br\    eak; },
        " foo(`tr\\    ue, `fal\\    se); `br\\    eak; ", none, string.["foo", "true", "false", "break"]);
    inspect(#code { `pro\    be, `other := val(); },
        " `pro\\    be, `other := val(); ", string.[""], string.["probe", "other", "val"]);
    inspect(#code (a: [$ /* keep \ slash */ si\    ze] int) {},
        "(a: [$ /* keep \\ slash */ si\\    ze] int) {}", string.["a"], string.["$size", "int"]);
}

main :: () {}
"#,
        &["check", "--quiet"],
    );
    super::assert_success(&output);
}

#[test]
fn concrete_code_nodes_initialize_their_own_kind() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";

check_tags :: () {
    root: Code_Node;
    block: Code_Block;
    local := Code_Ident.{name = "count"};
    replacement := Code_Ident.{node = .{kind = .UNINITIALIZED}};
    body := New(Code_Procedure_Body);
    defer free(body);
    assert(root.kind == .UNINITIALIZED && replacement.kind == .UNINITIALIZED);
    assert(block.kind == .BLOCK && local.kind == .IDENT && body.kind == .PROCEDURE_BODY);
    compound: Code_Compound_Declaration;
    loop: Code_Loop_Control;
    assert(compound.kind == .COMPOUND_DECLARATION && loop.kind == .LOOP_CONTROL);
}
#run check_tags();
main :: () {
    check_tags();
    print("tags checked\n");
}
"#,
        "concrete-code-node-kinds",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"tags checked\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn compiler_literal_constructors_own_payload_and_reinsert_values() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";

make_text :: () -> Code {
    bytes := copy_string("line\n\"\\\0\xff");
    node := make_string_literal(bytes);
    assert(node != null);
    assert(node.kind == .LITERAL && node.value_type == .STRING);
    assert(node._string.data != bytes.data);
    assert(node.values._string.data == node._string.data);
    bytes.data[0] = #char "X";
    assert(node._string[0] == #char "l");
    free(bytes);
    result := compiler_get_code(node);
    free(node._string);
    free(node);
    return result;
}

make_number :: (n: s64) -> Code {
    node := make_integer_literal(n);
    assert(node != null);
    assert(node.kind == .LITERAL && node.value_type == .NUMBER);
    assert(node._s64 == n);
    assert(cast(bool) (node.value_flags & .MINUS_SIGN) == (n < 0));
    result := compiler_get_code(node);
    free(node);
    return result;
}

#run {
    empty := make_string_literal("");
    assert(empty != null && empty.kind == .LITERAL && empty.value_type == .STRING);
    empty_code := compiler_get_code(empty);
    assert(code_to_string(empty_code) == "\"\"");
    free(empty);
}

main :: () {
    text := #insert #run make_text();
    assert(text == "line\n\"\\\0\xff");
    low: s64 = #insert #run make_number(S64_MIN);
    assert(low == S64_MIN);
    high: s64 = #insert #run make_number(S64_MAX);
    assert(high == S64_MAX);
    zero: s64 = #insert #run make_number(0);
    assert(zero == 0);
    print("literal constructors: exact bytes and signed bounds\n");
}
"#,
        "compiler-literal-constructors",
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"literal constructors: exact bytes and signed bounds\n"
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn literal_tags_and_promoted_values_share_the_record_payload() {
    let root = TestRoot::new("literal-payload");
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
child :: (atom: *Code_Literal) -> *Code_Node {
    if atom.value_type == .TYPE_INFO return atom.type_info_literal_defn;
    return null;
}
#run {
    atom: Code_Literal;
    atom.value_type = .UNINITIALIZED;
    assert(child(*atom) == null);
    defn: Code_Type_Definition;
    atom.value_type = .TYPE_INFO;
    atom.values.type_info_literal_defn = *defn;
    assert(child(*atom) == *defn);

    number := cast(*Code_Literal) compiler_get_nodes(#code 1.25);
    assert(number.value_type == .NUMBER && number._float64 == 1.25);
    number._float64 = 37.5;
    assert(number.values._float64 == 37.5);
    edited := compiler_get_code(number);
    again := cast(*Code_Literal) compiler_get_nodes(edited);
    assert(again._float64 == 37.5);
}
main :: () {}
"#,
        &["check"],
    );
    success(output);
}

#[test]
fn type_info_literal_rejects_recapture_with_a_definition() {
    let root = TestRoot::new("literal-reject");
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#run {
    defn: Code_Type_Definition;
    defn.info = type_info(int);
    atom: Code_Literal;
    atom.value_type = .TYPE_INFO;
    atom.type_info_literal_defn = *defn;
    assert(atom.values.type_info_literal_defn == *defn);
    result := compiler_get_code(*atom);
}
main :: () {}
"#,
        &["check"],
    );
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("TYPE_INFO cannot be recaptured as source syntax"),
        "{error}"
    );
}

#[test]
fn integer_literal_aliases_share_one_editable_word() {
    let root = TestRoot::new("literal-word");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#run {
    original := #code 755;
    node := compiler_get_nodes(original);
    lit := cast(*Code_Literal) node;
    assert(lit.value_type == .NUMBER && lit._u64 == 755);
    lit.values._s64 = 42;
    assert(lit._u64 == 42);
    lit._u64 = 0xffff_ffff_ffff_ffff;
    assert(lit._s64 == -1 && lit.values._s64 == -1);
    wide := compiler_get_code(node);
    assert(code_to_string(wide) == "18446744073709551615");
    assert(code_to_string(original) == "755");
    again := cast(*Code_Literal) compiler_get_nodes(wide);
    assert(again._u64 == 0xffff_ffff_ffff_ffff);
    again._s64 = -7;
    again.value_flags |= .MINUS_SIGN;
    assert(again.values._u64 == 0xffff_ffff_ffff_fff9);
    negative := compiler_get_code(again);
    assert(code_to_string(negative) == "-7");
    signed := cast(*Code_Literal) compiler_get_nodes(negative);
    assert(signed._s64 == -7);
    hex := compiler_get_nodes(#code 0xffff_ffff_ffff_ffff);
    unchanged := compiler_get_code(hex);
    assert(code_to_string(unchanged) == "0xffff_ffff_ffff_ffff");
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn recaptured_code_takes_edited_syntax_and_lookup_from_separate_owners() {
    let output = super::run_jai(
        r#"#import "Basic";
#import "Compiler";
extract :: (code: Code) -> Code {
    binop := cast(*Code_Binary_Operator) compiler_get_nodes(code);
    return compiler_get_code(binop.left, code);
}
edit :: (code: Code, scope: Code) -> Code {
    binop := cast(*Code_Binary_Operator) compiler_get_nodes(code);
    number := cast(*Code_Literal) binop.right;
    number._s64 = 2;
    edited := compiler_get_code(binop, scope);
    root := compiler_get_nodes(edited);
    return compiler_get_code(root, null);
}
show :: ($code: Code) #expand {
    hidden :: 99;
    first :: #run extract(code);
    edited :: #run edit(#code hidden + 1, code);
    print("% | % | % | %\n", #insert first, #insert edited, #insert,scope() edited, #insert code);
}
main :: () {
    hidden := 40;
    show(hidden + 7);
}
"#,
        "recapture-scope",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"40 | 42 | 101 | 47\n");
}

#[test]
fn named_code_results_reinsert_caller_operands_in_ctfe_and_native_code() {
    success(super::run_jai(
        r#"#import "Compiler";
parts :: (code: Code) -> kind: Code_Node.Kind, lhs: Code, rhs: Code {
    root := compiler_get_nodes(code);
    op := cast(*Code_Binary_Operator) root;
    return root.kind, compiler_get_code(op.left, code), compiler_get_code(op.right, code);
}
difference :: (code: Code) -> int #expand {
    kind, lhs, rhs :: #run parts(code);
    #assert kind == .BINARY_OPERATOR;
    return (#insert lhs) - (#insert rhs);
}
probe :: (value: int) -> int { return difference(#code value + 8); }
#assert #run probe(50) == 42;
main :: () -> s32 { return xx (probe(19) - 11); }
"#,
        "named-code-results",
    ));
}

#[test]
fn code_slots_accept_syntax_only_at_compile_time() {
    success(super::run_jai(
        r#"#import "Compiler";
saved: Code;
empty :: (code: Code) -> bool {
    root, nodes := compiler_get_nodes(code);
    return root == null && nodes.count == 0;
}
relay :: (code: Code) -> Code {
    local: Code;
    if !empty(local) || !empty(saved) return #code 8;
    local = code;
    saved = local;
    return saved;
}
main :: () -> s32 { return (#insert #run relay(#code 7)) - 7; }
"#,
        "ctfe-code-slots",
    ));

    let root = TestRoot::new("native-code-slots");
    for (source, diagnostic) in [
        (
            "main :: () { saved: Code; }",
            "default construction for non-storage type",
        ),
        (
            "main :: () { saved: Code = #code 0; }",
            "Code value in a native body",
        ),
    ] {
        let output = invoke(&root, source, &["build"]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(diagnostic), "{stderr}");
    }
}

#[test]
fn caller_directives_reject_invalid_uses() {
    let root = TestRoot::new("invalid-caller-defaults");
    for (source, diagnostic) in [
        (
            "bad :: (call: int = #caller_code) #expand {} main :: () { bad(); }",
            "#caller_code requires a fixed Code parameter",
        ),
        (
            "main :: () { bad := (call: int = #caller_code) {}; bad(); }",
            "#caller_code requires a fixed Code parameter",
        ),
        (
            "main :: () { call := #caller_code; }",
            "#caller_code must be a parameter default",
        ),
        (
            "bad :: ($loc: int = #caller_location) {} main :: () { bad(); }",
            "#caller_location requires a fixed Source_Code_Location parameter",
        ),
        (
            "bad :: ($T: Type, loc: T = #caller_location) {} main :: () { bad(int); }",
            "#caller_location requires a fixed Source_Code_Location parameter",
        ),
    ] {
        let output = invoke(&root, source, &["check"]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(diagnostic), "{stderr}");
    }
}

#[test]
fn operator_type_preserves_a_negative_sentinel_for_non_operators() {
    let root = TestRoot::new("operator-type-sentinel");
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
inspect :: (code: Code) -> kind: Code_Node.Kind, op: Operator_Type {
    root := compiler_get_nodes(code);
    if root.kind == .BINARY_OPERATOR {
        return root.kind, (cast(*Code_Binary_Operator) root).operator_type;
    }
    return root.kind, -1;
}
#run {
    kind, op := inspect(#code hello());
    _, plus := inspect(#code 1 + 2);
    print("%:%:[%] %\n", kind, cast(s64) op, operator_to_string(op), operator_to_string(plus));
}
main :: () {}
"#,
        &["check"],
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"PROCEDURE_CALL:-1:[] +\n");
}

#[test]
fn operator_type_agrees_with_captured_syntax_and_reflection() {
    let root = TestRoot::new("operator-type-abi");
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#run {
    enum_info := cast(*Type_Info_Enum) type_info(Operator_Type);
    print("% operators\n", enum_info.names.count);
    comparison := cast(*Code_Binary_Operator) compiler_get_nodes(#code x == y);
    print("% %\n", cast(int) comparison.operator_type, operator_to_string(131));
    rotation := cast(*Code_Binary_Operator) compiler_get_nodes(#code x <<<= 1);
    print("% %\n", cast(int) rotation.operator_type, operator_to_string(rotation.operator_type));
    call := cast(*Code_Procedure_Call) compiler_get_nodes(#code f(..items));
    arg := call.arguments_unsorted[0].expression;
    if arg.node_flags & .EXPRESSION_IS_SPREAD {
        print("spread %\n", operator_to_string((cast(*Code_Unary_Operator) arg).operator_type));
    }
}
main :: () {}
"#,
        &["check"],
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"27 operators\n131 ==\n152 <<<=\nspread ..\n"
    );
}

#[test]
fn expansion_passes_live_code_to_program_print() {
    let root = TestRoot::new("expand-live-code");
    let output = invoke(
        &root,
        r#"
#import "Basic";
code_to_string :: (code: Code, sequence: int) -> string #expand {
    PP :: #import "Program_Print";
    C :: #import "Compiler";
    node := C.compiler_get_nodes(code);
    builder: String_Builder;
    defer free_buffers(*builder);
    if !PP.print_expression(*builder, node) return "unprintable";
    print("%/%: ", sequence, sequence);
    return builder_to_string(*builder, allocator=temp);
}
next :: (count: *int) -> int {
    count.* += 1;
    return count.*;
}
#run {
    count: int;
    code := #code first :: 10;
    print("%\n", code_to_string(code, next(*count)));
    code = #code second :: 20;
    print("%\n", code_to_string(code, next(*count)));
    print("calls: %\n", count);
}
main :: () {}
"#,
        &["run", "--quiet"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        b"1/1: first :: 10\n2/2: second :: 20\ncalls: 2\n"
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn module_parameter_groups_expose_printable_headers() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#import "Program_Print";
#run {
    root := compiler_get_nodes(#code { #module_parameters(A := 10)(B: int = 2) { N :: 1; } });
    assert(root.kind == .BLOCK);
    node := (cast(*Code_Block) root).statements[0];
    assert(node.kind == .DIRECTIVE_MODULE_PARAMETERS);
    directive := cast(*Code_Directive_Module_Parameters) node;
    assert(directive.module_parameters.kind == .PROCEDURE_HEADER);
    assert(directive.program_parameters.kind == .PROCEDURE_HEADER);
    assert(directive.common_code.kind == .BLOCK);
    assert(directive.module_parameters.arguments.count == 1);
    assert(directive.module_parameters.arguments[0].name == "A");
    assert(directive.program_parameters.arguments.count == 1);
    assert(directive.program_parameters.arguments[0].name == "B");
    builder: String_Builder;
    defer free_buffers(*builder);
    assert(print_expression(*builder, directive));
    print("%\n", builder_to_string(*builder, allocator=temp));
}
main :: () {}
"#,
        "module-parameter-headers",
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"#module_parameters(A := 10)(B: int = 2) { N :: 1; }\n"
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn program_print_preserves_push_context_values_and_scopes() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#import "Program_Print";
#run {
    block := compiler_get_nodes(#code {
        push_context { return; }
        push_context ctx {}
        push_context,defer_pop;
        push_context,defer_pop ctx;
    });
    builder: String_Builder;
    defer free_buffers(*builder);
    assert(print_expression(*builder, block));
    print("%\n", builder_to_string(*builder, allocator=temp));
}
main :: () {}
"#,
        "print-push-context",
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"{ push_context { return; } push_context ctx {} push_context,defer_pop; push_context,defer_pop ctx; }\n"
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn program_print_round_trips_baked_callbacks() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#import "Program_Print";
Callback :: #type () -> (bool, string);
make_command :: ($proc: Code) -> Callback #expand {
    #insert #run -> string {
        builder: String_Builder;
        defer free_buffers(*builder);
        append(*builder, "wrapper :: () -> (bool, string) { command := ");
        assert(print_expression(*builder, compiler_get_nodes(proc)));
        append(*builder, "; return command(); }");
        return builder_to_string(*builder);
    };
    return wrapper;
}
toggle :: (field: string) -> bool, string { return true, field; }
identity :: (value: $T) -> T { return value; }
#insert #run -> string {
    root := compiler_get_nodes(#code echo :: #bake_constants identity(T=s32));
    decl := cast(*Code_Declaration) root;
    decl.name = "same";
    builder: String_Builder;
    defer free_buffers(*builder);
    assert(print_expression(*builder, root));
    append(*builder, ";");
    text := builder_to_string(*builder);
    assert(text == "same :: #bake_constants identity(T = s32);");
    return text;
}
main :: () {
    cb := make_command(#bake_arguments toggle(field="debug"));
    ok, message := cb();
    print("% % %\n", ok, message, same(42));
}
"#,
        "print-baked-callbacks",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"true debug 42\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn program_print_round_trips_anonymous_callback_types() {
    let root = TestRoot::new("print-callback-types");
    success(invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
#import "Program_Print";
#insert #run -> string {
    root := compiler_get_nodes(#code example :: (entry_point: () #no_context, normal: (), foreign: (x: s32) -> s32 #c_call) {});
    header := cast(*Code_Procedure_Header) root;
    builder: String_Builder;
    defer free_buffers(*builder);
    assert(print_expression(*builder, header));
    text := builder_to_string(*builder);
    assert(text == "example :: (entry_point: () #no_context, normal: (), foreign: (x: s32) -> s32 #c_call) {}");
    return text;
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn code_block_types_distinguish_executable_and_declaration_scopes() {
    let root = TestRoot::new("code-block-types");
    success(invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";

#run {
    root := compiler_get_nodes(#code { Pair :: struct(T: Type) { a: T; b: T; } Color :: enum { DARK; LIGHT; } });
    commands := cast(*Code_Block) root;
    assert(commands.block_type == Code_Block.Block_Type.IMPERATIVE);
    arrow := cast(*Code_Procedure_Header) compiler_get_nodes(#code x => x + 1);
    assert(arrow.body_or_null.block.block_type == .IMPERATIVE);
    assert(commands.members[0].kind == .STRUCT && commands.members[1].kind == .ENUM);
    aggregate := cast(*Code_Struct) commands.members[0];
    assert(aggregate.block.block_type == .DATA_DECLARATIONS);
    assert(aggregate.arguments_block.block_type == .STRUCT_ARGUMENTS);
    values := cast(*Code_Enum) commands.members[1];
    assert(values.block.block_type == .DATA_DECLARATIONS);

    fresh := New(Code_Block);
    assert(fresh.block_type == .UNINITIALIZED);
    fresh.block_type = .IMPERATIVE;
    fresh.statements = arrow.body_or_null.block.statements;
    copy := compiler_get_code(fresh);
    again := cast(*Code_Block) compiler_get_nodes(copy);
    assert(again.block_type == .IMPERATIVE && again.statements[0].kind == .RETURN);
}
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn edited_aggregate_names_keep_authored_trivia_and_replay_the_guest_replacement() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
EDITED :: #run -> Code {
    root := compiler_get_nodes(#code { Packet\   _Type /* s */ :: struct { payload: s32; } Old\   _Mode /* e */ :: enum { OK; } re\   ad /* p */ :: (x: s32) -> s32 { return x+2; } });
    block := cast(*Code_Block) root;
    structure := cast(*Code_Struct) block.members[0];
    enumeration := cast(*Code_Enum) block.members[1];
    header := cast(*Code_Procedure_Header) block.members[2];
    assert(structure.name == "Packet_Type" && enumeration.name == "Old_Mode" && header.name == "read");
    pristine := compiler_get_code(root);
    pristine_text := code_to_string(pristine);
    assert(pristine_text == " Packet\\   _Type /* s */ :: struct { payload: s32; } Old\\   _Mode /* e */ :: enum { OK; } re\\   ad /* p */ :: (x: s32) -> s32 { return x+2; } ");
    structure.name = "New\\   _Packet";
    enumeration.name = "New\\   _Mode";
    edited := compiler_get_code(root);
    edited_text := code_to_string(edited);
    again := compiler_get_nodes(edited);
    block = cast(*Code_Block) again;
    structure = cast(*Code_Struct) block.members[0];
    enumeration = cast(*Code_Enum) block.members[1];
    assert(structure.name == "New\\   _Packet" && enumeration.name == "New\\   _Mode");
    assert(edited_text == " New\\   _Packet /* s */ :: struct { payload: s32; } New\\   _Mode /* e */ :: enum { OK; } re\\   ad /* p */ :: (x: s32) -> s32 { return x+2; } ");
    return edited;
}
main :: () {
    #insert,scope() EDITED;
    packet: New_Packet;
    packet.payload = 40;
    state := New_Mode.OK;
    assert(state == .OK);
    print("%\n", read(packet.payload));
}
"#,
        "edited-aggregate-names",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"42\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn bare_aggregate_name_edits_share_only_the_authored_binding() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#insert #run -> string {
    root := compiler_get_nodes(#code Ori\   ginal /*s*/ :: struct { payload: s32; });
    decl := cast(*Code_Declaration) root;
    s := cast(*Code_Struct) decl.type_inst.type_valued_expression;
    assert(decl.name == "Original" && s.name == "Original");
    s.name = "New\\   Struct";
    first := compiler_get_code(root);
    again := compiler_get_nodes(first);
    decl = cast(*Code_Declaration) again;
    s = cast(*Code_Struct) decl.type_inst.type_valued_expression;
    assert(decl.name == "New\\   Struct" && s.name == decl.name);
    assert(code_to_string(first) == " New\\   Struct /*s*/ :: struct { payload: s32; }");
    decl.name = "Packet";
    second := compiler_get_code(again);
    fresh := compiler_get_nodes(second);
    decl = cast(*Code_Declaration) fresh;
    s = cast(*Code_Struct) decl.type_inst.type_valued_expression;
    assert(s.name == "Packet" && decl.name == s.name);
    return code_to_string(second);
};
#run {
    root := compiler_get_nodes(#code Owner :: struct { payload: s32; });
    donor := compiler_get_nodes(#code Donor :: struct { payload: s32; });
    decl := cast(*Code_Declaration) root;
    other := cast(*Code_Declaration) donor;
    decl.type_inst.type_valued_expression = other.type_inst.type_valued_expression;
    decl.name = "Packet";
    edited := compiler_get_code(root);
    fresh := compiler_get_nodes(edited);
    decl = cast(*Code_Declaration) fresh;
    s := cast(*Code_Struct) decl.type_inst.type_valued_expression;
    assert(decl.name == "Packet" && s.name == "Donor");
    rendered := code_to_string(edited);
    assert(rendered == " Packet :: struct { payload: s32; }");
}
#insert #run -> string {
    root := compiler_get_nodes(#code Mode :: enum { NEUTRAL; });
    decl := cast(*Code_Declaration) root;
    e := cast(*Code_Enum) decl.type_inst.type_valued_expression;
    e.name = "State";
    edited := compiler_get_code(root);
    fresh := compiler_get_nodes(edited);
    decl = cast(*Code_Declaration) fresh;
    e = cast(*Code_Enum) decl.type_inst.type_valued_expression;
    assert(decl.name == "State" && e.name == decl.name);
    return code_to_string(edited);
};
main :: () { state := State.NEUTRAL; assert(state == .NEUTRAL); packet: Packet; packet.payload = 42; print("%\n", packet.payload); }
"#,
        "bare-aggregate-name",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"42\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn bare_aggregate_names_keep_explicit_original_spelling() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#run {
    root := compiler_get_nodes(#code Ori\   ginal /*name*/ :: struct { payload: s32; });
    decl := cast(*Code_Declaration) root;
    s := cast(*Code_Struct) decl.type_inst.type_valued_expression;
    assert(decl.name == "Original" && s.name == "Original");
    s.name = "Ori\\   ginal";
    edited := compiler_get_code(root);
    assert(code_to_string(edited) == " Ori\\   ginal /*name*/ :: struct { payload: s32; }");
    root = compiler_get_nodes(edited);
    decl = cast(*Code_Declaration) root;
    s = cast(*Code_Struct) decl.type_inst.type_valued_expression;
    assert(decl.name == "Ori\\   ginal" && s.name == decl.name);
    decl.name = "Original";
    edited = compiler_get_code(root);
    assert(code_to_string(edited) == " Original /*name*/ :: struct { payload: s32; }");
    root = compiler_get_nodes(edited);
    decl = cast(*Code_Declaration) root;
    s = cast(*Code_Struct) decl.type_inst.type_valued_expression;
    assert(decl.name == "Original" && s.name == decl.name);
}
main :: () {}
"#,
        "bare-aggregate-explicit-original-name",
    );
    super::assert_success(&output);
}

#[test]
fn synthesized_bare_aggregate_renders_its_binder_once() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#insert #run -> string {
    root := compiler_get_nodes(#code Mode :: enum { NEUTRAL; });
    decl := cast(*Code_Declaration) root;
    e := cast(*Code_Enum) decl.type_inst.type_valued_expression;
    e.flags = .FLAGS;
    edited := compiler_get_code(root);
    rendered := code_to_string(edited);
    assert(rendered == " Mode :: enum_flags { NEUTRAL; }");
    return rendered;
};
main :: () { mode := Mode.NEUTRAL; assert(mode == .NEUTRAL); }
"#,
        "synthesized-bare-aggregate-binder",
    );
    super::assert_success(&output);
}

#[test]
fn bare_aggregate_name_edits_must_agree() {
    let output = super::run_jai(
        r#"
#import "Compiler";
#insert #run -> string {
    root := compiler_get_nodes(#code Ori\   ginal :: struct { payload: s32; });
    decl := cast(*Code_Declaration) root;
    s := cast(*Code_Struct) decl.type_inst.type_valued_expression;
    decl.name = "Ori\\   ginal";
    s.name = "Right";
    edited := compiler_get_code(root);
    return code_to_string(edited);
};
main :: () {}
"#,
        "conflicting-aggregate-name",
    );
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("Conflicting Code_Declaration.name and aggregate name edits"),
        "{error}"
    );
}

#[test]
fn recapturing_a_call_snapshots_the_replacement_argument_slice() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";

double :: (x: int) -> int { return x * 2; }
edit :: () -> Code {
    root := compiler_get_nodes(#code (x: int) -> int { return double(x); });
    header := cast(*Code_Procedure_Header) root;
    block := header.body_or_null.block;
    result := cast(*Code_Return) block.statements[0];
    call := cast(*Code_Procedure_Call) result.arguments_unsorted[0].expression;
    original := call.arguments_unsorted;
    replacement, base := NewArray(1, Code_Argument);
    defer free(base);
    replacement[0].expression = make_integer_literal(21);
    call.arguments_unsorted = replacement;
    defer call.arguments_unsorted = original;
    assert(original[0].expression.kind == .IDENT);
    return compiler_get_code(header);
}
main :: () {
    generated := #insert #run edit();
    print("%\n", generated(7));
}
"#,
        "call-argument-slice",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"42\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn quick_lambda_return_edits_preserve_a_callable_body() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#import "String";
#import "Program_Print";

inspect :: (source: Code, quick: bool, implicit: bool, expected: string) -> *Code_Return {
    root := compiler_get_nodes(source);
    assert(root.kind == .PROCEDURE_HEADER);
    header := cast(*Code_Procedure_Header) root;
    assert(cast(bool) (header.procedure_flags & .QUICK) == quick);
    statement := header.body_or_null.block.statements[0];
    assert(statement.kind == .RETURN);
    result := cast(*Code_Return) statement;
    assert(cast(bool) (result.return_flags & .AUTO_INSERTED_FOR_QUICK_LAMBDA) == implicit);
    builder: String_Builder;
    defer free_buffers(*builder);
    assert(print_expression(*builder, root));
    assert(builder_to_string(*builder, allocator = temp) == expected);
    return result;
}

rewrite :: () -> Code {
    original := #code x => x + 7;
    root := compiler_get_nodes(original);
    copy := compiler_get_code(root);
    assert(code_to_string(copy) == "x => x + 7");
    inspect(copy, true, true, "(x) => (x + 7)");
    header := cast(*Code_Procedure_Header) root;
    result := cast(*Code_Return) header.body_or_null.block.statements[0];
    result.return_flags &= ~.AUTO_INSERTED_FOR_QUICK_LAMBDA;
    binary := cast(*Code_Binary_Operator) result.arguments_unsorted[0].expression;
    literal := cast(*Code_Literal) binary.right;
    literal._s64 = 9;
    edited := compiler_get_code(root);
    assert(code_to_string(edited) == "x => { return x + 9; }");
    assert(code_to_string(original) == "x => x + 7");
    inspect(edited, true, false, "(x) => { return (x + 9); }");
    return edited;
}

// A moved return is still a return, even without clearing the donor flag.
transplant :: (fresh: bool, clear: bool) -> Code {
    donor := cast(*Code_Procedure_Header) compiler_get_nodes(#code _ => 41 + 1);
    statement := donor.body_or_null.block.statements[0];
    result := cast(*Code_Return) statement;
    // Repeated visits to this quote share the donor nodes.
    flags := result.return_flags;
    defer result.return_flags = flags;
    if clear result.return_flags &= ~.AUTO_INSERTED_FOR_QUICK_LAMBDA;

    host := cast(*Code_Procedure_Header) compiler_get_nodes(#code () -> s64 { return 0; });
    if fresh {
        header := New(Code_Procedure_Header);
        header.returns = host.returns;
        body := New(Code_Procedure_Body);
        body.header = header;
        header.body_or_null = body;
        body.block = New(Code_Block);
        body.block.statements = NewArray(1, *Code_Node);
        body.block.statements[0] = statement;
        host = header;
    } else {
        host.body_or_null.block.statements[0] = statement;
    }
    code := compiler_get_code(host);
    assert(contains(code_to_string(code), "return 41 + 1"));
    inspect(code, false, !clear, "() -> s64 { return (41 + 1); }");
    return code;
}

mark_last :: (source: Code) -> Code {
    header := cast(*Code_Procedure_Header) compiler_get_nodes(source);
    statements := header.body_or_null.block.statements;
    last := cast(*Code_Return) statements[statements.count - 1];
    last.return_flags |= .AUTO_INSERTED_FOR_QUICK_LAMBDA;
    code := compiler_get_code(header);
    if statements.count == 1 assert(code_to_string(code) == "(x: s64) => x + 7");
    return code;
}

#run {
    inspect(#code (x: s64) => { return x; }, true, false, "(x: s64) => { return x; }");
    inspect(#code (x: s64) -> s64 { return x; }, false, false, "(x: s64) -> s64 { return x; }");
}
main :: () {
    apply: (s64) -> s64 = #insert #run rewrite();
    parsed := #insert #run transplant(false, false);
    cleared := #insert #run transplant(false, true);
    fresh := #insert #run transplant(true, false);
    fresh_cleared := #insert #run transplant(true, true);
    assert(parsed() == 42 && cleared() == 42 && fresh() == 42 && fresh_cleared() == 42);
    single: (s64) -> s64 = #insert #run mark_last(#code (x: s64) => { return x + 7; });
    guarded: (s64) -> s64 = #insert #run mark_last(#code (x: s64) => {
        if x == 0 return 17;
        return x + 7;
    });
    assert(single(35) == 42 && guarded(0) == 17 && guarded(35) == 42);
    print("%\n", apply(33));
}
"#,
        "quick-lambda-return",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"42\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn program_print_accepts_concrete_compiler_nodes() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#import "Program_Print";
#run {
    root := compiler_get_nodes(#code example :: () -> s32 { return 1; });
    assert(root.kind == .PROCEDURE_HEADER);
    header := cast(*Code_Procedure_Header) root;
    assert(*header.enclosing_load == *root.location.enclosing_load);
    builder: String_Builder;
    defer free_buffers(*builder);
    for header.returns {
        assert(it.kind == .DECLARATION);
        base: *Code_Node = it;
        assert(base == *it.node);
        if !it.name it.name = "result";
        assert(print_expression(*builder, it));
        append(*builder, " | ");
        assert(print_expression(*builder, it.type_inst));
    }
    print("%\n", builder_to_string(*builder, allocator=temp));
}
main :: () {}
"#,
        "print-compiler-nodes",
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"result: s32 | s32\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn program_print_distinguishes_declarations_from_type_expressions() {
    let output = super::run_jai(
        r#"
#import "Basic";
#import "Compiler";
#import "Program_Print";
Api :: struct { payload: s32; }
#run {
    root := compiler_get_nodes(#code Original :: struct { payload: s32; });
    assert(root.kind == .DECLARATION);
    decl := cast(*Code_Declaration) root;
    assert(decl.flags & .IS_CONSTANT);
    value := decl.type_inst.type_valued_expression;
    assert(value.kind == .STRUCT);
    // Author a new binding for the same structure. Its descriptor belongs
    // to the chosen type, not to the original syntax's name.
    structure := cast(*Code_Struct) value;
    structure.defined_type = type_info(Api);
    builder: String_Builder;
    defer free_buffers(*builder);
    assert(print_expression(*builder, decl));
    print(*builder, "\n% :: ", structure.defined_type.name);
    assert(print_expression(*builder, structure));
    field := compiler_get_nodes(#code data: struct { payload: s32; });
    limit := compiler_get_nodes(#code Limit: s32 : 1);
    block := compiler_get_nodes(#code { Test :: struct { a: u32; } x: Test; });
    for node: .[field, limit, block] {
        append(*builder, "\n");
        assert(print_expression(*builder, node));
    }
    print("%\n", builder_to_string(*builder, allocator=temp));
}
main :: () {}
"#,
        "print-aggregate-declarations",
    );
    super::assert_success(&output);
    assert_eq!(
        output.stdout,
        b"Original :: struct { payload: s32; }\n\
          Api :: struct { payload: s32; }\n\
          data: struct { payload: s32; }\n\
          Limit: s32 : 1\n\
          { Test :: struct { a: u32; } x: Test; }\n"
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn program_print_rejects_an_unmarked_node_prefix() {
    let root = TestRoot::new("unmarked-node-prefix");
    let output = invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
#import "Program_Print";
Lookalike :: struct { node: Code_Node; name: string; }
main :: () {
    builder: String_Builder;
    impostor: Lookalike;
    print_expression(*builder, *impostor);
}
"#,
        &["check"],
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot convert from `*Lookalike` to `*Code_Node`"),
        "{stderr}"
    );
}

#[test]
fn edited_module_paths_and_parameter_groups_recapture_as_separate_statements() {
    let root = TestRoot::new("code-module-parameters");
    let output = invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#run {
    root, nodes := compiler_get_nodes(#code { #import,dir /* keep */ "pkg"(Amount=7)(); #load "thing.jai"; #import "second"(1)(2); });
    for node: nodes {
        if node.kind == .DIRECTIVE_IMPORT {
            imp := cast(*Code_Directive_Import) node;
            if imp.name == "pkg" {
                assert(imp.module_parameters_call.procedure_expression == null);
                assert(imp.program_parameters_call != null);
                imp.name = "other";
            } else {
                imp.program_parameters_call = null;
            }
        }
        if node.kind == .DIRECTIVE_LOAD {
            load := cast(*Code_Directive_Load) node;
            load.short_name = "new.jai";
        }
        if node.kind == .LITERAL {
            lit := cast(*Code_Literal) node;
            if lit.value_type == .NUMBER && lit._s64 == 7 lit._s64 = 42;
        }
    }
    code := compiler_get_code(root);
    print("%\n",code_to_string(code));
}
main :: () {}
"#,
        &["run", "--quiet"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b" #import,dir /* keep */ \"other\"(Amount=42)(); #load \"new.jai\"; #import \"second\"(1); \n");
}

#[test]
fn array_binder_rename_preserves_non_utf8_trivia() {
    let root = TestRoot::new("array-binder-bytes");
    let source = b"#import \"Compiler\";\n#import \"Basic\";\n\
        #run {\n\
            c := #code (a: [$ /* \xff */ si\\    ze] int) {};\n\
            root, nodes := compiler_get_nodes(c);\n\
            for node: nodes {\n\
                if node.kind != .IDENT continue;\n\
                ident := cast(*Code_Ident) node;\n\
                if ident.name == \"$size\" ident.name = \"$count\";\n\
            }\n\
            changed := compiler_get_code(root);\n\
            again := compiler_get_code(compiler_get_nodes(changed));\n\
            write_string(code_to_string(again));\n\
        }\n\
        main :: () {}\n";
    fs::write(root.join("build.jai"), source).unwrap();
    let output = super::jai(&root, &["check", "build.jai", "-quiet", "-no_color"]);
    assert_eq!(output.stdout, b"(a: [$ /* \xff */ count] int) {}");
    success(output);
}

#[test]
fn code_to_string_preserves_original_jai_bytes() {
    let root = TestRoot::new("code-bytes");
    let source = b"C :: #import \"Compiler\";\n#import \"Basic\";\n\
        code :: #code { text := \"\xff\"; };\n\
        #run { write_string(C.code_to_string(code)); }\n\
        main :: () {}\n";
    fs::write(root.join("build.jai"), source).unwrap();
    let output = super::jai(&root, &["run", "build.jai", "-quiet", "-no_color"]);
    assert_eq!(output.stdout, b" text := \"\xff\"; ");
    success(output);
}

#[test]
fn active_conditional_member_is_published_without_its_inactive_sibling() {
    let root = TestRoot::new("meta-member");
    let output = invoke(
        &root,
        r#"lib :: #system_library "c";
T :: struct { #if OS == .WASM { puts: (*u8) -> s32 #c_call; } else { puts :: (s: *u8) -> s32 #foreign lib; } }
main :: () { T.puts("selected"); }"#,
        &["run", "-quiet"],
    );
    assert_eq!(output.stdout, b"selected\n");
    success(output);
}

#[test]
fn polar_identity_lowers_even_with_unspecified_results_in_failure_branches() {
    let root = TestRoot::new("meta-polar");
    success(invoke(
        &root,
        r#"#import "Math";
main :: () -> s32 { rotation, stretch := polar_decomp(Matrix3_Identity); if rotation._11 != 1 || stretch._33 != 1 return 1; return 0; }"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn generated_sources_keep_the_issuers_or_explicit_targets_directory() {
    let root = TestRoot::new("generated-relative-paths");
    for (directory, value) in [
        (".", 99),
        ("meta", 11),
        ("app", 22),
        ("modules/Feature", 33),
    ] {
        let path = root.join(directory);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("value.jai"), format!("value :: {value};")).unwrap();
    }
    fs::write(root.join("modules/Feature/module.jai"), "").unwrap();
    fs::write(
        root.join("app/entry.jai"),
        r#"A :: #import "Feature"; B :: #import "Provided";"#,
    )
    .unwrap();
    fs::write(root.join("meta/drive.jai"), r##"drive :: () {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("app/entry.jai", w);
    add_build_string("#load \"value.jai\"; #assert value == 11;", w);
    file, module, provided := false, false, false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("missing completion");
        if m.kind == .FILE && !file {
            add_build_string(#string END
#import "Compiler";
#run add_build_string("T :: #import,file \"value.jai\"; #assert T.value == 22;");
END
            , w, m);
            file = true;
        }
        if m.kind == .IMPORT && (cast(*Message_Import)m).module_name == "Feature" {
            add_build_string(#string END
#insert "#load \"value.jai\";";
#assert value == 33;
END
            , w, m);
            module = true;
        }
        if m.kind == .FAILED_IMPORT {
            provide_import(w, cast(*Message_Failed_Import)m, .FULL_TEXT, "#load \"value.jai\"; #assert value == 22;");
            provided = true;
        }
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete)m).error_code != .NONE compiler_report("child failed");
            break;
        }
    }
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
    if !file || !module || !provided compiler_report("missing target");
}
"##).unwrap();
    success(invoke(
        &root,
        r##"#import "Compiler";
#load "meta/drive.jai";
#run drive();
"##,
        &["meta"],
    ));
}

#[test]
fn provides_missing_import_after_workspace_local_remap() {
    let root = TestRoot::new("meta-import");
    fs::create_dir_all(root.join("modules/Actual")).unwrap();
    fs::write(
        root.join("modules/Actual/module.jai"),
        "#scope_module\nprivate_value :: 19;\n#scope_export\nseed :: 1;",
    )
    .unwrap();
    let output = invoke(
        &root,
        r##"
#import "Compiler";
#run { w:=compiler_create_workspace(); o:=get_build_options(w); o.output_executable_name="program"; set_build_options(o,w);
 remap_import(w,"*","Alias","Actual"); compiler_begin_intercept(w,.SKIP_ALL);
 add_build_string("A :: #import \"Alias\"; B :: #import \"Missing\"; main :: () -> s32 { return A.seed + B.value; }",w);
 supplied:=false; saved: *Message; injected:=false;
 while true { m:=compiler_wait_for_message(); if !m compiler_report("lost importer");
 if m.kind == .IMPORT && (cast(*Message_Import)m).module_name == "Alias" { saved=m; }
 if m.kind == .FAILED_IMPORT { f:=cast(*Message_Failed_Import)m; if f.target_module_name!="Missing" compiler_report("wrong module"); provide_import(w,f,.FULL_TEXT,"value :: 41;"); supplied=true; }
 if saved != null && !injected && m != saved { add_build_string("#assert private_value == 19;",w,saved); injected=true; }
 if m.kind == .COMPLETE { if (cast(*Message_Complete)m).error_code != .NONE compiler_report("build failed"); break; } }
 compiler_end_intercept(w); if !supplied || !injected compiler_report("missing events"); }
"##,
        &["meta"],
    );
    success(output);
    assert_eq!(
        Command::new(root.join("program")).status().unwrap().code(),
        Some(42)
    );
}

#[test]
fn provides_file_created_at_a_missing_import_candidate() {
    let source = r##"
#import "Basic";
#import "Compiler";
#import "File";
#load "case.jai";

#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, w);
    compiler_begin_intercept(w, .NONE);
    add_build_file("child.jai", w);
    failures := 0;
    while true {
        m := compiler_wait_for_message();
        if m == null compiler_report("lost child stream");
        if m.kind == .FAILED_IMPORT {
            f := cast(*Message_Failed_Import) m;
            if f.target_module_name != "RetryGenerated" || f.workspace != w
                compiler_report("wrong failed import");
            failures += 1;
            if !write_entire_file(target, "value :: 73;\n") compiler_report("generation failed");
            if answer provide_import(w, f, .PATH_TO_FILE, target);
        }
        if m.kind == .COMPLETE {
            ok := (cast(*Message_Complete) m).error_code == .NONE;
            print("child success: %\n", ok);
            if ok != answer || failures != 1 compiler_report("wrong completion");
            break;
        }
    }
    compiler_end_intercept(w);
}
"##;
    for answer in [true, false] {
        let root = TestRoot::new("generated-import-provider");
        fs::create_dir_all(root.join("modules/RetryGenerated")).unwrap();
        fs::write(
            root.join("child.jai"),
            r##"Generated :: #import "RetryGenerated";
#assert Generated.value == 73;
"##,
        )
        .unwrap();
        fs::write(
            root.join("case.jai"),
            format!("target :: \"modules/RetryGenerated/module.jai\";\nanswer :: {answer};\n"),
        )
        .unwrap();
        let output = invoke(&root, source, &["meta"]);
        if answer {
            success(output);
        } else {
            assert_eq!(output.status.code(), Some(1), "{output:?}");
            assert!(
                output.stdout.ends_with(b"child success: false\n"),
                "{output:?}"
            );
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .contains("child.jai:1,14: Error: module `RetryGenerated` not found"),
                "{output:?}"
            );
        }
    }
}

#[test]
fn full_text_import_diagnostics_point_to_the_response_call_and_request() {
    let root = TestRoot::new("provided-import-origin");
    fs::create_dir(root.join("src")).unwrap();
    fs::write(
        root.join("src/main.jai"),
        "M :: #import \"Missing_Probe_Module\";\n#assert M.sentinel == 42;\n",
    )
    .unwrap();
    let responder = r#"#import "Compiler";
respond :: (w: Workspace, f: *Message_Failed_Import) {
    provide_import(w, f, .FULL_TEXT, PAYLOAD);
}
"#;
    let source = r#"#import "Compiler";
#load "responder.jai";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("src/main.jai", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost importer");
        if m.kind == .FAILED_IMPORT {
            f := cast(*Message_Failed_Import)m;
            if f.target_module_name != "Missing_Probe_Module" compiler_report("unexpected import");
            respond(w, f);
        }
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
}
"#;
    for (payload, diagnostic) in [
        (
            r#""sentinel :: ;""#,
            Some(".jai:1,13: Error: expected a constant value after `::`"),
        ),
        (
            r#""sentinel : s32 : \"bad type\";""#,
            Some(".jai:1,18: Error: cannot convert `string` to `s32`"),
        ),
        (r#""sentinel :: 42;""#, None),
    ] {
        fs::write(
            root.join("responder.jai"),
            responder.replace("PAYLOAD", payload),
        )
        .unwrap();
        let output = invoke(&root, source, &["meta"]);
        if let Some(expected) = diagnostic {
            let error = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{error}");
            assert!(
                error
                    .lines()
                    .any(|line| line.starts_with("<provided-import>/") && line.ends_with(expected)),
                "{error}"
            );
            assert!(
                error.contains("src/main.jai:1,6: Note: imported here"),
                "{error}"
            );
            assert!(
                error.contains("responder.jai:3,5: Note: generated by provide_import here"),
                "{error}"
            );
        } else {
            success(output);
        }
    }
}

#[test]
fn target_code_built_exposes_objects_before_the_guest_supplies_link_inputs() {
    let root = TestRoot::new("target-code-built");
    fs::write(
        root.join("extra.c"),
        "extern int late; int extra(void) {return (long)&late + 1;}",
    )
    .unwrap();
    // Checking a pointer signature or array descriptor does not require the
    // latent element's fields. An unrelated complete layout stays observable.
    fs::write(
        root.join("latent.jai"),
        "Opaque :: struct { field: Missing; }",
    )
    .unwrap();
    fs::write(
        root.join("program.jai"),
        r##"
#import,file "latent.jai";
Pending :: struct { values: [..]Opaque; }
unused :: (p: *Opaque) { if p return; }
unused_pointer: *Opaque;
Target_State :: struct { flag: u8; payload: s64; }
peer :: #library "extra.o";
extra :: () -> s32 #foreign peer;
#program_export "main" main :: () -> s32 #c_call { return extra(); }
"##,
    )
    .unwrap();
    success(invoke(
        &root,
        r##"
#import "Compiler";
#import "Process";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "pending";
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("program.jai", w);
    ready := false;
    wrote := false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE {
            p := cast(*Message_Phase)m;
            if p.phase == .ALL_TARGET_CODE_BUILT {
                if ready || !p.compiler_generated_object_files compiler_report("expected freshly emitted objects");
                // First query after code generation: the child's checker is no longer running.
                offset := -1;
                for get_type_table(w) {
                    if it.type != .STRUCT continue;
                    info := cast(*Type_Info_Struct) it;
                    if info.name == "Pending" || info.name == "Opaque" compiler_report("published an incomplete type");
                    if info.name != "Target_State" continue;
                    for member: info.members if member.name == "payload" offset = member.offset_in_bytes;
                }
                if offset != 8 compiler_report("missing target layout after emission");
                cmd,_,_,_ := run_command("nm", p.compiler_generated_object_files[0]);
                if cmd.exit_code != 0 compiler_report("emitted object unavailable");
                r,_,_,_ := run_command("cc", "-c", "extra.c", "-o", "extra.o");
                if r.exit_code != 0 compiler_report("extra object compilation failed");
                ready = true;
            }
            if p.phase == .PRE_WRITE_EXECUTABLE {
                if !ready compiler_report("missing ALL_TARGET_CODE_BUILT");
                set_build_options_dc(.{output_executable_name="program", output_path="bin", append_linker_arguments=string.["--defsym=late=41"]}, w);
            }
            if p.phase == .POST_WRITE_EXECUTABLE wrote = true;
        }
        if m.kind == .COMPLETE {
            if !wrote || (cast(*Message_Complete)m).error_code != .NONE compiler_report("failed");
            break;
        }
    }
    compiler_end_intercept(w);
}
"##,
        &["meta"],
    ));
    assert!(!root.join("pending").try_exists().unwrap());
    assert_eq!(
        Command::new(root.join("bin/program"))
            .status()
            .unwrap()
            .code(),
        Some(42)
    );
}

#[test]
fn acknowledged_inspection_keeps_failed_completion_without_failing_build() {
    let root = TestRoot::new("inspection-status");
    let source = r#"
#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .NONE;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("main :: () { x := missing_inspection_value; }", w);
    notified := false;
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w compiler_report("lost inspection");
        if m.kind == .ERROR {
            notified = true;
            compiler_set_workspace_status(.OK, w);
        }
        if m.kind == .COMPLETE {
            if !notified || m.(*Message_Complete).error_code != .COMPILATION_FAILED
                compiler_report("inspection result was rewritten");
            break;
        }
    }
    compiler_end_intercept(w);
    // cleanup
}
"#;
    let unrelated = source.replace(".OK, w", ".OK");
    let early = source
        .replace("compiler_set_workspace_status(.OK, w);", "")
        .replace(
            "notified := false;",
            "compiler_set_workspace_status(.OK, w); notified := false;",
        );
    let destroyed = source.replace("// cleanup", "compiler_destroy_workspace(w);");
    // The same check error prevents a requested executable, even with .OK.
    let required = destroyed.replace("o.output_type = .NO_OUTPUT;", "o.do_output = true;");
    for (program, expected) in [
        (source, 0),
        (&destroyed, 0),
        (&unrelated, 1),
        (
            &early.replace("// cleanup", "compiler_destroy_workspace(w);"),
            1,
        ),
        (&required, 1),
    ] {
        let output = invoke(&root, program, &["build", "-quiet"]);
        assert_eq!(
            output.status.code(),
            Some(expected),
            "{program}: {output:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stderr)
                .matches("undeclared name missing_inspection_value")
                .count(),
            1,
            "{program}: {output:?}"
        );
    }
}

#[test]
fn completed_inspections_keep_their_own_reports_when_the_invocation_stops() {
    let root = TestRoot::new("inspection-reports");
    let child = "main :: () { x := missing_inspection_value; }";
    fs::write(root.join("bad.jai"), child).unwrap();
    let source = r##"
#import "Compiler";
#import "Basic";
probe :: (label: string, acknowledge: bool) {
    w := compiler_create_workspace(label);
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .NONE;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("bad.jai", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost inspection");
        if m.kind == .COMPLETE {
            if m.(*Message_Complete).error_code != .COMPILATION_FAILED compiler_report("missing failure");
            if acknowledge compiler_set_workspace_status(.OK, w);
            break;
        }
    }
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
#run {
    pending := compiler_create_workspace("pending");
    add_build_string("#assert false;", pending);
    // probes
}
"##;
    for (mode, acknowledge, stop, status) in [
        ("check", true, "", 0),
        ("check", false, "compiler_set_workspace_status(.OK);", 1),
        ("build", false, "", 1),
        ("meta", false, "", 1),
        ("meta", true, "exit(0);", 0),
        ("meta", false, "exit(0);", 1),
        ("meta", true, "exit(7);", 7),
        ("build", true, "compiler_report(\"parent failure\");", 1),
        ("meta", true, "compiler_report(\"parent failure\");", 1),
    ] {
        let program = source.replace(
            "// probes",
            &format!(r#"probe("first", {acknowledge}); probe("second", {acknowledge}); {stop}"#),
        );
        let output = invoke(&root, &program, &[mode, "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(status), "{mode}: {output:?}");
        let rows: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let errors: Vec<_> = rows
            .iter()
            .filter(|row| row["severity"] == "error")
            .collect();
        let parent = stop.contains("parent failure");
        assert_eq!(errors.len(), 2 + usize::from(parent), "{mode}: {rows:?}");
        for name in ["first", "second"] {
            let row = errors
                .iter()
                .find(|row| row["workspace"]["name"] == name)
                .unwrap_or_else(|| panic!("{mode}: {rows:?}"));
            assert_eq!(row["message"], "undeclared name missing_inspection_value");
            let file = rows
                .iter()
                .find(|file| {
                    file["report"] == row["report"] && file["reference"] == row["source_ref"]
                })
                .unwrap();
            assert!(file["path"].as_str().unwrap().ends_with("bad.jai"));
            assert_eq!(file["bytes"], serde_json::json!(child.as_bytes()));
            let range = &row["range"];
            assert_eq!(
                &child[range["start"].as_u64().unwrap() as usize
                    ..range["end"].as_u64().unwrap() as usize],
                "missing_inspection_value"
            );
        }
        if parent {
            assert!(
                errors
                    .iter()
                    .any(|row| row["workspace"].is_null() && row["message"] == "parent failure"),
                "{rows:?}"
            );
        }
    }
}

#[test]
fn check_never_publishes_or_acknowledges_a_required_product() {
    let root = TestRoot::new("check-required-child");
    let source = r#"
#import "Compiler";
#run {
    w := compiler_create_workspace("required");
    o := get_build_options(w);
    o.output_executable_name = "required";
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("main :: () {}", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost completion");
        if m.kind == .ERROR compiler_set_workspace_status(.OK, w);
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
}
"#;
    let output = invoke(&root, source, &["check", "-quiet"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let text = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        text.matches("cannot publish a child workspace").count(),
        1,
        "{text}"
    );
    assert!(
        !root
            .join(super::host_executable("required"))
            .try_exists()
            .unwrap()
    );
}

#[test]
fn target_code_built_can_abort_without_replacing_the_previous_output() {
    let root = TestRoot::new("abandon-emission");
    let destination = root.join(super::host_executable("output"));
    fs::write(&destination, "previous").unwrap();
    let source = r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "output";
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("#program_export \"main\" main :: () -> s32 #c_call {return 31;}", w);
    ready := false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE {
            p := cast(*Message_Phase)m;
            if p.phase == .ALL_TARGET_CODE_BUILT {
                ready = true;
                compiler_set_workspace_status(.FAILED, w);
            }
            if p.phase == .POST_WRITE_EXECUTABLE compiler_report("unexpected publication");
        }
        if m.kind == .COMPLETE {
            if !ready || (cast(*Message_Complete)m).error_code == .NONE compiler_report("unexpected completion");
            write_string("completion observed");
            break;
        }
    }
    compiler_end_intercept(w);
}
"##;
    let output = invoke(&root, source, &["meta"]);
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"completion observed", "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("workspace marked failed"));
    assert_eq!(fs::read(&destination).unwrap(), b"previous");
    let suppressed = source
        .replace(
            "compiler_set_workspace_status(.FAILED, w);",
            "set_build_options_dc(.{do_output=false}, w);",
        )
        .replace("error_code == .NONE", "error_code != .NONE");
    success(invoke(&root, &suppressed, &["meta"]));
    assert_eq!(fs::read(&destination).unwrap(), b"previous");
    assert_eq!(fs::read_dir(root.join(".")).unwrap().count(), 2);
}

#[test]
fn published_polymorph_depth_controls_new_instances_in_child() {
    let root = TestRoot::new("polymorph-depth");
    let chain =
        "descend :: ($n: int) {\n    #if n < LAST descend(n+1);\n}\nmain :: () { descend(1); }";
    let reuse =
        "descend :: ($n: int) { descend(n); }\nmain :: () { descend(1); descend(1); descend(2); }";
    let arrow = "descend :: ($n: int) => next(n);\nnext :: ($n: int) -> int {\n    #if n < LAST return descend(n+1);\n    else return n;\n}\nmain :: () { result := descend(1); }";
    let inferred = "descend :: (n) => next(n);\nnext :: (n: $T) -> int { return cast(int) n; }\nmain :: () { result := descend(cast(s64) 1); }";
    let aggregate = "Box :: struct(N: int) { data: [N] u8; }\ndescend :: ($n: int) {\n    b: Box(n);\n}\nmain :: () { descend(1); }";
    let hooks = "leaf :: ($n: int) -> bool { return n == 1; }\n\
                 next :: ($n: int) -> bool #modify { return leaf(1); } { return n == 1; }\n\
                 descend :: ($n: int) -> bool #modify { return next(1); } { return n == 1; }\n\
                 main :: () { descend(1); }";
    let default = "leaf :: ($n: int) -> int { return n; }\n\
                   descend :: ($n: int, x: int = leaf(n)) -> int #modify { return true; } { return x; }\n\
                   main :: () { descend(1); }";
    let warm = "rewrite :: ($n: int) -> int #modify { n = 1; return true; } { return n; }\n\
                descend :: ($n: int) -> int { return rewrite(LAST); }\n\
                main :: () { rewrite(1); descend(1); }";
    let run_default = "leaf :: ($n: int) -> int { return n; }\n\
                       descend :: ($n: int, x: int = #run leaf(n)) -> int { return x; }\n\
                       main :: () { descend(1); }";
    // Each input must be determined before its row is known. The default,
    // hook and selected row share a level; only the nested call descends.
    let static_default = "f :: ($n: int, $k: int = #run (#ifx n < 3 then f(n+1) else n)) -> int\n\
                          #modify { return true; } { return k; }\n\
                          main :: () -> s32 { return cast(s32)f(1); }";
    let callback_default = "leaf :: ($n: int) -> int { return n; }\n\
                            f :: ($n: int, $cb: () -> int = () -> int { return leaf(n); }) -> int { return cb(); }\n\
                            main :: () -> s32 { return cast(s32)f(1); }";
    let template_default = "Box :: struct(n: int, k: int = (#ifx n < 3 then Box(n+1).k else n)) { value := k; }\n\
                            main :: () -> s32 { return cast(s32)Box(1).k; }";
    let inline = "Box :: struct(n: int, k: int = n) { value := k; }\n\
                  f :: ($n: int, $k: int = Box(n).k) -> int { return k; }\n\
                  main :: () -> s32 { return cast(s32)f(1); }";
    let warm_inline = "Box :: struct(n: int, k: int = n) { value := k; }\n\
                       f :: ($n: int, $k: int = Box(n).k) -> int { return k; }\n\
                       main :: () -> s32 { x := Box(1).k; return cast(s32)(x + f(1)); }";
    let nested = "g :: ($n: int, $k: int = #run n+1) -> int { return k; }\n\
                  f :: ($n: int, $U: Type = type_of(g(n))) -> int { return n; }\n\
                  main :: () -> s32 { return cast(s32)f(1); }";
    let bake = "step :: ($n: int) -> int {\n\
                #if n < 3 { next :: #bake_arguments step(n=n+1); return next(); } else return n; }\n\
                start :: #bake_arguments step(n=1);\n\
                main :: () -> s32 { return cast(s32)start(); }";
    let assertion = "leaf :: ($n: int) -> int { return n; }\n\
                     descend :: ($n: int) { #assert #run leaf(n) == n; }\n\
                     main :: () { descend(1); }";
    let local = "leaf :: ($n: int) -> int { return n; }\n\
                 descend :: ($n: int) -> int { local :: () -> int { return leaf(n); } return local(); }\n\
                 main :: () { descend(1); }";
    let anonymous = "leaf :: ($n: int) -> int { return n; }\n\
                     descend :: ($n: int) -> int { p := () -> int { return leaf(n); }; return p(); }\n\
                     main :: () { descend(1); }";
    // The returned annotation belongs to descend, not to main or identity.
    let returned = "leaf :: ($n: int) -> int { return n; }\n\
                    descend :: ($n: int) -> ((x: int = leaf(n)) -> int) { return identity; }\n\
                    identity :: (v: int) -> int { return v; }\n\
                    main :: () -> s32 { p := descend(1); return cast(s32)p(); }";
    let local_header = "leaf :: ($n: int) -> int { return n; }\n\
                        descend :: ($n: int) { Packet :: struct(t: type_of(leaf(n))) { x: int; } }\n\
                        main :: () { descend(1); }";
    let warm_returned = returned.replace("p :=", "_ := leaf(1); p :=");
    let shared = "leaf :: ($n: int) -> int { return n; }\n\
                  Signature :: #type (x: int = leaf(1)) -> int;\n\
                  identity :: (v: int) -> int { return v; }\n\
                  descend :: ($n: int) -> int { p: Signature = identity; return p(); }\n\
                  main :: () -> s32 { return cast(s32)descend(1); }";
    // Merely declaring a local of type Box does not demand its layout.
    let field = "leaf :: ($n: int) -> int { return n; }\n\
                 Box :: struct(n: int) { value := #run leaf(n); }\n\
                 main :: () -> s32 { b: Box(1); return cast(s32)b.value; }";
    let member = "leaf :: ($n: int) -> int { return n; }\n\
                  Box :: struct(n: int) { get :: (x: int = leaf(n)) -> int { return x; } }\n\
                  main :: () -> s32 { return cast(s32)Box(1).get(); }";
    let independent = "leaf :: ($n: int) -> int { return n; }\n\
                       helper :: (n: int) -> int { return leaf(2); }\n\
                       descend :: ($n: int) -> int { return helper(n); }\n\
                       #run { x := leaf(3); }\n\
                       main :: () { descend(1); }";
    let build = r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .NONE;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("child.jai", w);
    // Configure the already admitted child, not a local record or a replacement runner.
    LIMIT_UPDATE
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child completion");
        if m.kind != .COMPLETE continue;
        if m.workspace != w compiler_report("wrong child completion");
        if m.(*Message_Complete).error_code == .NONE write_string("checked child");
        else if m.(*Message_Complete).error_code == .COMPILATION_FAILED write_string("child failed");
        else compiler_report("unexpected child completion");
        break;
    }
    compiler_end_intercept(w);
}
"#;
    for (limit, last, source, rejected) in [
        (None, 100, chain, None),
        (None, 101, chain, Some((100, 2, "descend"))),
        (Some(101), 101, chain, None),
        (Some(1), 2, chain, Some((1, 2, "descend"))),
        (Some(2), 2, chain, None),
        (Some(1), 0, reuse, None),
        (Some(1), 2, arrow, Some((1, 1, "next"))),
        (Some(4), 2, arrow, None),
        (Some(1), 0, inferred, Some((1, 1, "next"))),
        (Some(2), 0, inferred, None),
        (Some(1), 0, aggregate, Some((1, 3, "Box"))),
        (Some(2), 0, aggregate, None),
        (Some(2), 0, hooks, Some((2, 2, "leaf"))),
        (Some(3), 0, hooks, None),
        (Some(1), 0, default, Some((1, 2, "leaf"))),
        (Some(2), 0, default, None),
        // A fresh hook may merge into an existing row; replaying the same input is a hit.
        (Some(1), 2, warm, Some((1, 2, "rewrite"))),
        (Some(1), 1, warm, None),
        (Some(2), 2, warm, None),
        (Some(1), 0, run_default, Some((1, 2, "leaf"))),
        (Some(2), 0, run_default, None),
        (Some(2), 0, static_default, Some((2, 1, "f"))),
        (Some(3), 0, static_default, None),
        (Some(1), 0, callback_default, Some((1, 2, "leaf"))),
        (Some(2), 0, callback_default, None),
        (Some(2), 0, template_default, Some((2, 1, "Box"))),
        (Some(3), 0, template_default, None),
        (Some(1), 0, inline, Some((1, 2, "Box"))),
        (Some(2), 0, inline, None),
        (Some(1), 0, warm_inline, None),
        (Some(1), 0, nested, Some((1, 2, "g"))),
        (Some(2), 0, nested, None),
        (Some(2), 0, bake, Some((2, 2, "step"))),
        (Some(3), 0, bake, None),
        (Some(1), 0, assertion, Some((1, 2, "leaf"))),
        (Some(2), 0, assertion, None),
        (Some(1), 0, local, Some((1, 2, "leaf"))),
        (Some(2), 0, local, None),
        (Some(1), 0, local_header, Some((1, 2, "leaf"))),
        (Some(2), 0, local_header, None),
        (Some(1), 0, anonymous, Some((1, 2, "leaf"))),
        (Some(2), 0, anonymous, None),
        (Some(1), 0, returned, Some((1, 2, "leaf"))),
        (Some(2), 0, returned, None),
        (Some(1), 0, warm_returned.as_str(), None),
        (Some(1), 0, shared, None),
        (Some(1), 0, field, Some((1, 2, "leaf"))),
        (Some(2), 0, field, None),
        (Some(1), 0, member, Some((1, 2, "leaf"))),
        (Some(2), 0, member, None),
        (Some(1), 0, independent, None),
        (Some(4_294_967_296_i64), 1025, chain, None),
    ] {
        let update = limit.map_or_else(String::new, |limit| {
            format!("o.maximum_polymorph_depth = {limit}; set_build_options(o, w);")
        });
        fs::write(
            root.join("child.jai"),
            source.replace("LAST", &last.to_string()),
        )
        .unwrap();
        let output = invoke(&root, &build.replace("LIMIT_UPDATE", &update), &["meta"]);
        if let Some((limit, line, name)) = rejected {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let file = format!("child.jai:{line},");
            let message = format!(
                "Error: specialization depth exceeds {limit} in `{name}` (maximum_polymorph_depth)"
            );
            assert_eq!(output.status.code(), Some(1), "{source}: {output:?}");
            assert_eq!(output.stdout, b"child failed", "{source}: {output:?}");
            assert_eq!(stderr.matches("Error:").count(), 1, "{stderr}");
            assert!(
                stderr
                    .lines()
                    .any(|entry| entry.contains(&file) && entry.ends_with(&message)),
                "{stderr}"
            );
            let note = if source == hooks {
                "Note: checking `#modify` for `descend`"
            } else if [static_default, callback_default, inline, nested].contains(&source) {
                "Note: checking default for `f`"
            } else if source == template_default {
                "Note: checking default for `Box`"
            } else if source == bake {
                "Note: baked `step`"
            } else if source == field || source == member {
                "Note: instantiated `Box(1)`"
            } else if source == inferred {
                "Note: called `descend`"
            } else {
                "Note: called `descend` (`$n = 1`)"
            };
            assert!(stderr.contains(note), "{stderr}");
        } else {
            assert_eq!(output.stdout, b"checked child", "{output:?}");
            success(output);
        }
    }
}

#[test]
fn unsupported_custom_link_does_not_replace_the_output_or_report_emission() {
    let root = TestRoot::new("custom-ir");
    fs::write(root.join("out.ll"), "previous").unwrap();
    let output = invoke(
        &root,
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "out.ll";
    o.output_type = .LLVM_IR;
    o.use_custom_link_command = true;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("#program_export \"answer\" answer :: () -> s32 #c_call {return 31;}", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .ALL_TARGET_CODE_BUILT compiler_report("unexpected emission");
        if m.kind == .COMPLETE {
            if (cast(*Message_Complete)m).error_code == .NONE compiler_report("expected failure");
            write_string("completion observed");
            break;
        }
    }
    compiler_end_intercept(w);
}
"##,
        &["meta"],
    );
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"completion observed", "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("selected output does not support custom linking"),
        "{output:?}"
    );
    assert_eq!(fs::read(root.join("out.ll")).unwrap(), b"previous");
}

#[test]
fn external_linker_acknowledges_actual_object_inputs() {
    let root = TestRoot::new("meta-external-link");
    let template = r##"#import "Compiler"; #import "Process"; #import "Basic"; F :: #import "File";
#run { w:=compiler_create_workspace("custom-image"); o:=get_build_options(w); o.output_executable_name="custom"; o.use_custom_link_command=true; set_build_options(o,w); compiler_begin_intercept(w,.SKIP_ALL);
add_build_string("#program_export \"main\" main :: () -> s32 #c_call {return 31;}",w);
while true { m:=compiler_wait_for_message(); if !m compiler_report("lost child");
if m.kind==.PHASE { p:=cast(*Message_Phase)m; if p.phase==.READY_FOR_CUSTOM_LINK_COMMAND {
cmd:[..]string; array_add(*cmd,"cc","-no-pie","-o",p.executable_name); for p.compiler_generated_object_files array_add(*cmd,it); for p.support_object_files array_add(*cmd,it); for p.user_libraries array_add(*cmd,it);
INSERT_COMMAND_HERE } }
if m.kind==.COMPLETE { if (cast(*Message_Complete)m).error_code != .NONE compiler_report("failed"); break; } } compiler_end_intercept(w); }
"##;
    let source = template.replace(
        "INSERT_COMMAND_HERE",
        "r,_,err,_:=run_command(..cmd); if r.exit_code != 0 write_string(err); compiler_custom_link_command_is_complete(w,cast(int)r.exit_code);",
    );
    success(invoke(&root, &source, &["meta"]));
    assert_eq!(
        Command::new(root.join("custom")).status().unwrap().code(),
        Some(31)
    );
    let run = invoke(&root, &source, &["run"]);
    assert_eq!(run.status.code(), Some(31), "{run:?}");
    let invalid = source.replace("\"cc\",\"-no-pie\"", "\"false\",\"-no-pie\"");
    let output = invoke(&root, &invalid, &["meta"]);
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("custom linker exited with status") && !error.contains("already published"),
        "{error}"
    );
    assert_eq!(
        Command::new(root.join("custom")).status().unwrap().code(),
        Some(31)
    );

    let artifact = fs::read(root.join("custom")).unwrap();
    let invalid_image = template
        .replace(
            "INSERT_COMMAND_HERE",
            r#"if !F.write_entire_file(p.executable_name, "not an executable") compiler_report("could not write test image"); compiler_custom_link_command_is_complete(w,0);"#,
        )
        .replace(
            r#".error_code != .NONE compiler_report("failed");"#,
            r#".error_code == .NONE compiler_report("accepted invalid image");"#,
        );
    let out = invoke(&root, &invalid_image, &["meta", "--diagnostics-jsonl-v1"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    let text = std::str::from_utf8(&out.stdout).unwrap();
    let records = text
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let mut primaries = records
        .iter()
        .filter(|record| record["role"] == "primary" && record["severity"] == "error");
    let primary = primaries.next().expect(text);
    assert!(primaries.next().is_none(), "{text}");
    assert_eq!(primary["workspace"]["name"], "custom-image", "{text}");
    assert!(
        primary["message"]
            .as_str()
            .unwrap()
            .starts_with("invalid snapshot object:"),
        "{text}"
    );
    assert!(
        records.iter().any(|record| {
            record["report"] == primary["report"]
                && record["group"] == primary["group"]
                && record["role"] == "related"
                && record["message"] == "validating the custom link output"
        }),
        "{text}"
    );
    assert!(!text.contains("already published"), "{text}");
    assert_eq!(fs::read(root.join("custom")).unwrap(), artifact);
}

#[test]
fn failed_custom_link_discloses_the_object_already_delivered_to_the_guest() {
    let root = TestRoot::new("custom-object");
    let source = r##"
#import "Compiler";
#run {
    w := compiler_create_workspace("producer");
    o := get_build_options(w);
    o.output_executable_name = "part";
    o.output_type = .OBJECT_FILE;
    o.use_custom_link_command = true;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("#program_export \"answer\" answer :: () -> s32 #c_call {return 31;}", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .READY_FOR_CUSTOM_LINK_COMMAND {
            compiler_set_workspace_status(.FAILED, w);
            compiler_custom_link_command_is_complete(w, 17);
        }
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
}
"##;
    let output = invoke(&root, source, &["meta", "-q"]);
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    let name = if cfg!(windows) { "part.obj" } else { "part.o" };
    assert!(!fs::read(root.join(name)).unwrap().is_empty(), "{error}");
    assert!(
        error.contains("compiler_set_workspace_status")
            && error.contains("custom linker exited with status 17")
            && error.contains("workspace `producer` already published")
            && error.contains(name),
        "{error}"
    );
}

#[test]
fn default_plugin_factories_exclude_literal_tails_but_guests_can_read_them() {
    let root = TestRoot::new("plugin-tails");
    let main = r#"#import "Compiler";
Registry :: #import "Metaprogram_Plugins";
#run {
    args, _ := compiler_get_command_line_arguments();
    if args[args.count-1] != "+Tail" compiler_report("lost literal tail");
    found, _ := Registry.get_plugin("Tail");
    if found compiler_report("literal tail became a plugin");
}
main :: () {}"#;
    success(invoke(&root, main, &["build", "--", "+Tail"]));
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("modules/Audit.jai"), r#"#import "Compiler";
#import "Basic";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {state.init = start; return *state;}
start :: (p: *Metaprogram_Plugin, args: []string) -> bool {
    all, _ := compiler_get_command_line_arguments();
    if args.count != 1 || args[0] != "--help" return false;
    if all.count != 4 || all[0] != "+Audit" || all[2] != "+Literal" || all[3] != "+Tail" return false;
    write_string("initialized");
    return true;
}
"#).unwrap();
    let out = invoke(&root, main, &[
        "build",
        "-quiet",
        "-meta",
        "Default_Metaprogram",
        "-",
        "+Literal",
        "---",
        "-plug",
        "Audit",
        "--help",
        "--",
        "+Tail",
    ]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(out.stdout, b"initialized");
}

#[test]
fn invocation_plugin_factory_initializes_the_check_hook() {
    let root = TestRoot::new("meta-plugin");
    success(invoke(
        &root,
        r##"#import "Compiler"; #import "Basic"; #import "Metaprogram_Plugins";
#run { args,_:=compiler_get_command_line_arguments(); ok,items,rest:=parse_plugin_arguments(args); plugins:[..]*Metaprogram_Plugin; if !ok || !init_plugins(items,*plugins, get_current_workspace()) compiler_report("plugin factory failed"); if plugins.count!=1 compiler_report("not initialized"); flags:=Intercept_Flags.SKIP_ALL; plugins[0].before_intercept(plugins[0],*flags); if flags & .SKIP_ALL compiler_report("missing Check hook"); }
"##,
        &["meta", "--", "+Check"],
    ));
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn buildcpp_relative_source_builds_a_host_library_for_a_wasm_child() {
    let root = TestRoot::new("meta-host-cc");
    fs::write(root.join("demo.c"), "int demo(void) { return 7; }\n").unwrap();
    success(invoke(
        &root,
        r##"#import "BuildCpp"; #run { build_cpp_dynamic_lib("demo", "demo.c"); }"##,
        &["meta", "-target", "wasm64"],
    ));
    let image = fs::read(root.join("demo.so")).unwrap();
    assert_eq!(&image[..4], b"\x7fELF");
    assert_eq!(&image[16..20], &[3, 0, 62, 0], "expected x86-64 ET_DYN");
}

#[test]
fn recaptured_import_keeps_its_directory_but_inserted_text_uses_the_caller() {
    let root = TestRoot::new("recapture-import");
    for (dir, n) in [(".", 33), ("a", 11), ("b", 22)] {
        fs::create_dir_all(root.join(dir)).unwrap();
        fs::write(
            root.join(dir).join("value.jai"),
            format!("probe :: () -> int {{ return {n}; }}"),
        )
        .unwrap();
    }
    let import = r#"#import,file "value.jai" /* tail */ ; print("%\n", probe());"#;
    let named = r#"M :: (/* #import */ #import,file "value.jai"); print("%\n", M.probe());"#;
    let text = r##"#insert "#import,file \"value.jai\"; print(\"%\\n\", probe());";"##;
    let build = r##"add_build_string("#load \"value.jai\"; #run print(\"%\\n\", probe());");"##;
    let insert = "#insert #run capture();";
    for (quoted, body, expected) in [
        (import, insert, "11\n"),
        (named, insert, "11\n"),
        (text, insert, "11\n"),
        (build, insert, "11\n"),
        (import, text, "22\n"),
    ] {
        fs::write(
            root.join("a/generate.jai"),
            format!(
                r#"#import "Compiler";
capture :: () -> Code {{
    quoted :: #code {{ {quoted} }};
    root, nodes := compiler_get_nodes(quoted);
    return compiler_get_code(root);
}}"#
            ),
        )
        .unwrap();
        fs::write(
            root.join("b/main.jai"),
            format!(
                r#"#import "Basic";
#load "../a/generate.jai";
#run {{ {body} }}
main :: () {{}}"#
            ),
        )
        .unwrap();
        let output = super::jai(&root, &["check", "b/main.jai", "-quiet"]);
        assert_eq!(
            output.stdout,
            expected.as_bytes(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        success(output);
    }
}

#[test]
fn recaptured_named_imports_use_each_donor_on_repeated_insertion() {
    let root = TestRoot::new("recapture-import-aba");
    for (dir, n) in [(".", 33), ("a", 11), ("b", 22), ("c", 44)] {
        fs::create_dir_all(root.join(dir)).unwrap();
        fs::write(
            root.join(dir).join("value.jai"),
            format!("probe :: () -> int {{ return {n}; }}"),
        )
        .unwrap();
    }
    // Shorten A's continued binder before re-rendering the three equal blocks.
    // A supplies the same node twice, B supplies the middle block, and C
    // inserts the result, so neither donor may fall back to the insertion site.
    fs::write(
        root.join("a/generate.jai"),
        r#"#import "Compiler";
capture :: () -> Code {
    quoted :: #code {
        #insert #run again(#code {
            { capture\    _module :: (/* #import */ #import,file "value.jai"); print("%\n", M.probe()); }
            { placeholder(); }
            { placeholder(); }
        });
    };
    root, nodes := compiler_get_nodes(quoted);
    donor := other();
    graft, extra := compiler_get_nodes(donor);
    assert(graft.kind == .BLOCK);
    renamed := false;
    repeated := false;
    for node: nodes {
        if node.kind == .DECLARATION {
            decl := cast(*Code_Declaration) node;
            if decl.name == "capture_module" {
                decl.name = "M";
                renamed = true;
            }
        }
        if node.kind == .BLOCK {
            block := cast(*Code_Block) node;
            if block.statements.count == 3 {
                block.statements[1] = (cast(*Code_Block) graft).statements[0];
                block.statements[2] = block.statements[0];
                repeated = true;
            }
        }
    }
    assert(renamed && repeated);
    return compiler_get_code(root);
}
again :: (quoted: Code) -> Code {
    root, nodes := compiler_get_nodes(quoted);
    return compiler_get_code(root);
}"#,
    )
    .unwrap();
    fs::write(
        root.join("b/donate.jai"),
        r#"#import "Basic";
other :: () -> Code {
    q :: #code { { M :: (/* #import */ #import,file "value.jai"); print("%\n", M.probe()); } };
    return q;
}"#,
    )
    .unwrap();
    fs::write(
        root.join("c/main.jai"),
        r#"#import "Basic";
#load "../a/generate.jai";
#load "../b/donate.jai";
#run { #insert #run capture(); }
main :: () {}"#,
    )
    .unwrap();
    let output = super::jai(&root, &["check", "c/main.jai", "-j", "1", "-quiet"]);
    assert_eq!(
        output.stdout,
        b"11\n22\n11\n",
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    success(output);
}

#[test]
fn inline_callees_keep_their_role_when_an_argument_is_replaced() {
    let root = TestRoot::new("inline-callee");
    let output = invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
inline :: (x: int) -> int { return 100+x; }
no_inline :: (x: int) -> int { return 70+x; }
calc :: (x: int) -> int { return 2*x; }
edit :: (q: Code) -> Code {
    root := compiler_get_nodes(q);
    assert(root.kind == .PROCEDURE_CALL);
    call := cast(*Code_Procedure_Call) root;
    assert(call.procedure_expression.kind == .IDENT && call.arguments_unsorted.count == 1);
    call.arguments_unsorted[0].expression = compiler_get_nodes(#code calc(2));
    return compiler_get_code(root);
}
C :: #run edit(#code inline /* keep */ (2));
S :: #run code_to_string(C);
#assert S == "inline /* keep */ (calc(2))";
probe :: () -> int {
    if inline(2) != 102 || no_inline(calc(3)) != 76 return 1;
    // The Code still names `inline`. Raw text has no such syntax identity:
    // the same spelling requests inlining the grouped call to `calc`.
    if (#insert C) != 104 || (#insert S) != 4 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return xx probe(); }
"#,
        &["run", "--quiet"],
    );
    success(output);
}

#[test]
fn editing_a_grouped_inline_request_cannot_turn_it_into_a_call() {
    let root = TestRoot::new("inline-group");
    let output = invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
T :: struct { value: int; }
record: T = .{2};
no_inline :: (x: int) -> int { return 100+x; }
C :: #run -> Code {
    node := compiler_get_nodes(#code (no_inline /* ( */ (fetch().value)));
    assert(node.kind == .BINARY_OPERATOR);
    edit := cast(*Code_Binary_Operator) node;
    assert(edit.left.kind == .PROCEDURE_CALL);
    edit.left = compiler_get_nodes(#code record);
    return compiler_get_code(node);
}
main :: () { n := #insert C; }
"#,
        &["check"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && stderr
                .contains("the edited group no longer contains a call for the inlining modifier"),
        "{stderr}"
    );
}

#[test]
fn returned_code_keeps_source_bytes_and_the_lexical_origin_of_each_grafted_name() {
    let root = TestRoot::new("returned-code-graft");
    fs::write(
        root.join("a.jai"),
        b"quoted :: () -> Code { c :: #code { (byte_value(\"\xff\") + value) + 1; }; return c; }
#scope_file
value :: 20;
byte_value :: (s: string) -> int {
    if s.count != 1 return 1000 + s.count;
    return cast(int) s[0];
}",
    )
    .unwrap();
    fs::write(
        root.join("b.jai"),
        "quoted :: () -> Code { c :: #code { value; }; return c; }\n#scope_file\nvalue :: 22;",
    )
    .unwrap();
    let output = invoke(
        &root,
        r#"
#import "Basic"; #import "Compiler";
A :: #import,file "a.jai"; B :: #import,file "b.jai";
combine :: (a: Code, b: Code) -> Code {
    _, exprs := compiler_get_nodes(a);
    _, grafts := compiler_get_nodes(b);
    for node: exprs if node.kind == .BINARY_OPERATOR {
        binary := cast(*Code_Binary_Operator)node;
        if binary.left.kind != .BINARY_OPERATOR continue;
        for g: grafts if g.kind == .IDENT {
            binary.right = g;
            return compiler_get_code(node);
        }
    }
    return a;
}
main :: () {
    a :: #run A.quoted(); b :: #run B.quoted();
    r :: #run combine(a, b);
    n := #insert r;
    print("%\n", n);
}
"#,
        &["run", "--quiet"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Raw byte 255, then the private `value` bindings 20 and 22.
    assert_eq!(output.stdout, b"297\n");
}

#[test]
fn code_of_retains_grafts_in_deferred_procedure_bodies() {
    let root = TestRoot::new("deferred-graft");
    fs::write(
        root.join("template.jai"),
        r#"template :: () -> Code {
    q :: #code {
        #no_context identity :: () -> int { return value + 1; }
        verify(identity());
        copy :: #insert #run pass(code_of(identity));
        verify(copy());
        expression: int = #insert #run extract(code_of(identity));
        verify(expression);
    };
    return q;
}
#scope_file
value :: 20;"#,
    )
    .unwrap();
    let source = r#"#import "Basic";
#import "Compiler";
#load "donor.jai";
#load "template.jai";
pass :: (q: Code) -> Code { return q; }
verify :: (n: int) { assert(n == 42); }
extract :: (q: Code) -> Code {
    _, nodes := compiler_get_nodes(q);
    for node: nodes if node.kind == .BINARY_OPERATOR return compiler_get_code(node);
    assert(false);
    return q;
}
graft :: (q: Code) -> Code {
    root, nodes := compiler_get_nodes(q);
    donated := donor();
    foreign_name := compiler_get_nodes(donated);
    for node: nodes if node.kind == .BINARY_OPERATOR {
        op := cast(*Code_Binary_Operator) node;
        op.right = foreign_name;
        return compiler_get_code(root);
    }
    assert(false);
    return q;
}
source :: #run template();
edited :: #run graft(source);
#run { #insert edited; }
main :: () {}
"#;
    for donor in [
        "donor :: () -> Code { q :: #code value; return q; }\n#scope_file\nvalue :: 22;",
        "donor :: () -> Code { value :: 22; q :: #code value; return q; }",
    ] {
        fs::write(root.join("donor.jai"), donor).unwrap();
        success(invoke(&root, source, &["check"]));
    }
}

#[test]
fn nested_quotes_publish_distinct_block_and_declaration_occurrences() {
    let root = TestRoot::new("nested-quote-code-tree");
    let output = invoke(
        &root,
        include_str!("../fixtures/nested_quote_code_tree.jai"),
        &["run", "--quiet"],
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    assert!(
        stdout.starts_with(
            "outer=\n    first :: #code { value := 17; };\n    second :: #code other := 23;\n\n"
        ),
        "{stdout}"
    );
    assert_eq!(
        stdout
            .lines()
            .filter(|line| line.starts_with("quote "))
            .collect::<Vec<_>>(),
        [
            "quote 4:14 payload 4:21 BLOCK",
            "quote 5:15 payload 5:20 DECLARATION",
        ]
    );
}

#[test]
fn inserted_union_members_overlay_one_aligned_slot() {
    let root = TestRoot::new("inserted-union");
    success(invoke(
        &root,
        r#"
#import "Basic";
Word :: u64;
Packet :: struct {
    tag: u8;
    #insert "union { wide: Word; low: u32; }";
    tail: u8;
}
main :: () {
    p: Packet;
    p.tag = 5;
    p.tail = 7;
    p.wide = 42;
    assert(p.low == 42);
    p.low = 99;
    assert(p.wide == 99 && p.tag == 5 && p.tail == 7);
    assert(size_of(Packet) == 24);
}
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn insertion_generator_projects_template_arguments_without_runtime_storage() {
    let root = TestRoot::new("generator-receiver");
    let source = r#"
Box :: struct(n: int) { payload: int; }
probe :: (u: *$T/Box) -> int {
    return #insert -> string { if u.n == 7 return "7"; return "9"; };
}
main :: () -> s32 {
    a: Box(7); b: Box(9);
    if probe(*a) != 7 || probe(*b) != 9 return 1;
    return 0;
}
"#;
    success(invoke(&root, source, &["run", "-quiet"]));
    for condition in ["u.payload == 7", "u == null"] {
        let output = invoke(&root, &source.replace("u.n == 7", condition), &["check"]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success()
                && error.contains("insertion generator")
                && error.contains("runtime"),
            "{condition}: {error}"
        );
    }
}

#[test]
fn edited_switch_recaptures_both_case_arms_and_call_arguments() {
    let root = TestRoot::new("case-arm-recapture");
    let output = invoke(
        &root,
        r#"
#import "Basic";
#import "Compiler";
edit :: (code: Code) -> Code {
    root, nodes := compiler_get_nodes(code);
    for node: nodes {
        if node.kind == .CASE {
            branch := cast(*Code_Case) node;
            print("%/%\n", branch.marked_as_fallthrough, branch.then_block.statements.count);
        }
        if node.kind == .LITERAL {
            literal := cast(*Code_Literal) node;
            if literal.value_type == .NUMBER && literal._s64 == 7 literal._s64 = 42;
        }
    }
    return compiler_get_code(root);
}
#run {
    changed := edit(#code {if x == { case 1, 7; #through; case; record(1, 7); }});
    print("%\n", code_to_string(changed));
    local_run := edit(#code {#run { evaluate(7); }});
    print("%\n", code_to_string(local_run));
    generated := edit(#code {#run -> s32 { return 7; }});
    print("%\n", code_to_string(generated));
    inserted := edit(#code {#insert,scope(parent, other) emit(7); #insert { return code(7); }});
    print("%\n", code_to_string(inserted));
}
main :: () {}
"#,
        &["run", "--quiet"],
    );
    super::assert_success(&output);
    assert_eq!(output.stdout, b"true/1\nfalse/1\nif x == { case 1, 42; #through; case; record(1, 42); }\n#run { evaluate(42); }\n#run -> s32 { return 42; }\n#insert,scope(parent, other) emit(42); #insert { return code(42); }\n");
}

#[test]
fn guest_exit_preserves_pending_reports_and_status() {
    let root = TestRoot::new("exit-report");
    for code in [0, 7] {
        let source = format!(
            r#"#import "Compiler";
#import "Basic";
#placeholder LATER;
#run {{ compiler_report("missing configuration", mode=.ERROR_CONTINUABLE); exit({code}); }}"#
        );
        let output = invoke(&root, &source, &["meta", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(code));
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!stdout.contains("unfulfilled"), "{stdout}");
        assert_eq!(
            stdout.matches("missing configuration").count(),
            1,
            "{stdout}"
        );
    }
}

#[test]
fn output_workspaces_cannot_replace_each_others_products() {
    let root = TestRoot::new("output-conflict");
    fs::write(root.join("one.jai"), "main :: () -> s32 { return 7; }").unwrap();
    fs::write(root.join("two.jai"), "main :: () -> s32 { return 8; }").unwrap();
    super::directory_alias(&root, ".");
    let source = r#"#import "Compiler";
child :: (name: string, dest: string) {
    w := compiler_create_workspace(name);
    o := get_build_options(w);
    o.output_executable_name = dest;
    set_build_options(o, w);
    add_build_file(name, w);
}
#run { child("one.jai", "program"); child("two.jai", "alias/program"); }"#;
    let output = invoke(&root, source, &["meta", "-q"]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("workspace `two.jai` cannot write")
            && stderr.contains("workspace `one.jai`"),
        "{stderr}"
    );
    assert_eq!(
        Command::new(root.join(super::host_executable("program")))
            .status()
            .unwrap()
            .code(),
        Some(7)
    );
    let output = invoke(&root, &source.replace("alias/program", ""), &["meta", "-q"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("workspace `two.jai` needs `output_executable_name`")
            && !stderr.contains("`-o`"),
        "{stderr}"
    );
}

#[test]
fn quiet_build_failures_disclose_completed_outputs() {
    let root = TestRoot::new("partial-build");
    let source = r#"#import "Compiler";
#run {
    a := compiler_create_workspace("app");
    o := get_build_options(a);
    o.output_executable_name = "first";
    set_build_options(o, a);
    add_build_string("main :: () {}", a);
    b := compiler_create_workspace("bad");
    add_build_string("main :: () { missing(); }", b);
}"#;
    for flag in ["-q", "--diagnostics-jsonl-v1"] {
        let output = invoke(&root, source, &["meta", flag]);
        let text = if flag == "-q" {
            &output.stderr
        } else {
            &output.stdout
        };
        let text = String::from_utf8_lossy(text);
        assert_eq!(output.status.code(), Some(1));
        assert!(
            text.contains("workspace `app` already published") && text.contains("first"),
            "{text}"
        );
    }
    let empty = "#run {}";
    success(invoke(&root, empty, &["meta"]));
    let output = invoke(&root, empty, &["meta", "-o", "missing"]);
    assert!(String::from_utf8_lossy(&output.stderr).contains("`-o missing` was not used"));
}

#[test]
fn metaprogram_selection_keeps_default_policy_importable() {
    let root = TestRoot::new("meta-selection");
    fs::create_dir(root.join("mods")).unwrap();
    fs::write(
        root.join("Build.jai"),
        r#"#import "Basic"; #run print("local");"#,
    )
    .unwrap();
    fs::write(
        root.join("mods/Build.jai"),
        r#"#import "Basic"; #run print("other");"#,
    )
    .unwrap();
    let source = "main :: () {}";
    assert_eq!(
        invoke(&root, source, &[
            "build",
            "-import_dir",
            "mods",
            "-meta",
            "Build"
        ])
        .stdout,
        b"local"
    );
    assert_eq!(
        invoke(&root, source, &[
            "build",
            "---",
            "import_dir",
            "mods",
            "meta",
            "Build"
        ])
        .stdout,
        b"other"
    );
    success(invoke(
        &root,
        r#"#import "Compiler";
Default :: #import "Default_Metaprogram";
#run {
    options: Build_Options;
    Default.apply_cli_release(*options);
    if options.optimization_level != 2 compiler_report("wrong release policy");
}
main :: () {}"#,
        &["check", "-no_dce"],
    ));
    success(invoke(&root, "main :: () -> s32 { return value; }", &[
        "build",
        "-meta",
        "Default_Metaprogram",
        "-add",
        "value :: 7;",
    ]));
    assert_eq!(
        Command::new(root.join("build")).status().unwrap().code(),
        Some(7)
    );
}

#[test]
fn autorun_rejects_its_own_arguments_before_build_effects() {
    let root = TestRoot::new("autorun-options");
    let source = r#"#import "Basic";
#run print("compiled\n");
main :: () { print("launched\n"); }"#;
    for args in [
        &["build", "+Autorun", "--release", "-o", "app"][..],
        &[
            "build",
            "-plugin",
            "Autorun",
            "-check",
            "format_string=error",
        ],
        &["build", "-plug", "Autorun", "extra"],
    ] {
        let out = invoke(&root, source, args);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(out.stdout.is_empty(), "{out:?}");
        let text = String::from_utf8_lossy(&out.stderr);
        assert!(
            text.contains("`+Autorun` takes no arguments") && text.contains("after `---`"),
            "{text}"
        );
        for path in ["build", "app"] {
            assert!(!root.join(path).try_exists().unwrap());
        }
    }

    let out = invoke(&root, source, &[
        "build",
        "+Autorun",
        "---",
        "--release",
        "-o",
        "app",
    ]);
    assert_eq!(out.stdout, b"compiled\nlaunched\n", "{out:?}");
    success(out);
    assert!(root.join("app").try_exists().unwrap());
}

#[test]
fn run_rejects_stock_autorun_before_build_effects() {
    let root = TestRoot::new("double-launch");
    for args in [&["run", "+Autorun"][..], &["run", "-plugin", "Autorun"], &[
        "run", "-plug", "Autorun",
    ]] {
        let out = invoke(
            &root,
            "#import \"Basic\"; #run print(\"build\"); main :: () {}",
            args,
        );
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("both launch"));
    }
    success(invoke(&root, "main :: () {}", &["run", "--", "+Autorun"]));
}

#[test]
fn compile_time_assertions_keep_guest_text_and_callers() {
    let root = TestRoot::new("assert-message");
    let source = r#"#import "Basic";
leaf :: (n:int) { assert(n > 0, "bad scale: %", n); }
outer :: () { leaf(0); }
#run outer();"#;
    let out = invoke(&root, source, &["check", "--diagnostics-jsonl-v1"]);
    assert_eq!(out.status.code(), Some(1));
    let rows = String::from_utf8_lossy(&out.stdout);
    assert!(
        rows.contains("assertion failed: bad scale: 0") && rows.contains("called `leaf`"),
        "{rows}"
    );
    assert!(
        out.stderr.is_empty() && !rows.contains("debugger"),
        "{out:?}"
    );
    let primary: serde_json::Value = serde_json::from_str(
        rows.lines()
            .find(|line| line.contains("assertion failed"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(primary["range"]["start"], source.find("assert(").unwrap());
}

#[test]
fn run_observes_runtime_types_without_capturing_values() {
    let root = TestRoot::new("run-type-query");
    success(invoke(
        &root,
        r#"
identity :: (t: Type) -> Type { return t; }
probe :: (arg: *s32) {
    x: #run identity(type_of(arg));
    x = arg;
    v: #run identity(type_of(x.*));
    v = arg.*;
}
apply :: (arg: *$T) #expand {
    P :: #run identity(type_of(arg));
    #assert P == *T;
}
main :: () { x: s32; y: bool; probe(*x); apply(*x); apply(*y); }
"#,
        &["check"],
    ));
    success(invoke(
        &root,
        r#"
arg :: 11;
probe :: (arg: u8) {
    #assert (#run (arg == 11 && type_of(arg) == u8));
    #assert (#run (#run type_of(arg))) == u8;
}
main :: () { probe(5); }
"#,
        &["check"],
    ));
    let out = invoke(
        &root,
        r#"
probe :: (arg: u8) {
    value :: #run (type_of(arg) == u8 && arg == 5);
}
main :: () { probe(5); }
"#,
        &["check"],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && stderr.contains("runtime parameter `arg` is not available in `#run`"),
        "{stderr}"
    );
}

#[test]
fn run_projects_static_members_without_capturing_the_receiver() {
    let root = TestRoot::new("run-static-receiver");
    success(invoke(
        &root,
        r#"
Box :: struct($T: Type) { values :: Type.[T]; value: T; }
first :: ($types: []Type, $T: Type) -> bool { return types[0] == T; }
read :: (u: Box, $T: Type) -> bool {
    #assert (#run !#exists(u));
    matches :: #run first(u.values, T);
    return matches && (#run u.T) == T;
}
outer :: struct { answer :: 37; }
Inner :: struct { answer :: 11; value: s32; }
shadow :: (outer: Inner) -> s32 {
    #assert (#run type_of(outer.value)) == s32;
    return #run outer.answer;
}
main :: () -> s32 {
    if !read(Box(s32).{10}, s32) || !read(Box(bool).{true}, bool) return 1;
    if shadow(Inner.{9}) != 37 return 2;
    return 0;
}
"#,
        &["run", "-quiet"],
    ));
    let out = invoke(
        &root,
        r#"
Box :: struct($T: Type) { value: T; }
first :: ($v: s32) -> s32 { return v; }
read :: (u: Box) -> s32 { return #run first(u.value); }
main :: () -> s32 { return read(Box(s32).{37}); }
"#,
        &["check"],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && stderr.contains("runtime parameter `u` is not available in `#run`"),
        "{stderr}"
    );
    let out = invoke(
        &root,
        r#"
Inner :: struct { C :: 37; p: s32; }
read :: (u: *Inner) -> s32 {
    return #run -> s32 {
        return #insert -> string { if u.C == 37 return "37"; return "1"; };
    };
}
main :: () -> s32 { return read(null); }
"#,
        &["check"],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && stderr.contains("runtime local `u` is not available in `#run`"),
        "{stderr}"
    );
}

#[test]
fn run_type_query_shadows_outer_declarations_in_calls_and_casts() {
    let root = TestRoot::new("run-query-shadow");
    success(invoke(
        &root,
        r#"
f :: () -> s32 { return 1; }
g :: () -> u8 { return 2; }
M :: struct { f :: () -> bool { return true; } }
S :: struct { f: () -> s32; }
takes :: (callback: () -> u8) -> u8 { return callback(); }
probe :: (f: () -> u8, M: S) {
    #assert (#run type_of(f())) == u8;
    #assert (#run type_of(takes(f))) == u8;
    #assert (#run type_of(M.f())) == s32;
}
main :: () { m: S; probe(g, m); }
"#,
        &["check"],
    ));
    let out = invoke(
        &root,
        r#"
cb :: () -> s32 { return 1; }
g :: () -> bool { return true; }
takes :: (f: () -> s32) -> s32 { return f(); }
probe :: (cb: () -> bool) { #assert (#run type_of(takes(cb))) == s32; }
main :: () { probe(g); }
"#,
        &["check"],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && stderr.contains("cannot convert"),
        "{stderr}"
    );
    let out = invoke(
        &root,
        r#"
T :: s32;
probe :: (T: *u8) { #assert (#run type_of(cast(T) 0)) == s32; }
main :: () { probe(null); }
"#,
        &["check"],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && stderr.contains("does not denote a type"),
        "{stderr}"
    );
}

#[test]
fn inserted_run_sees_the_receiving_blocks_forward_procedure() {
    let root = TestRoot::new("inserted-run-forward-procedure");
    success(invoke(
        &root,
        r#"
pick :: () -> s32 #no_context { return 11; }
probe :: () -> s32 #no_context {
    #insert "return #run pick();";
    pick :: () -> s32 #no_context { return 4; }
}
#assert probe() == 4;
main :: () {}
"#,
        &["check"],
    ));
}

#[test]
fn forward_callee_is_outside_the_callers_initializer() {
    let root = TestRoot::new("forward-declaration-position");
    success(invoke(
        &root,
        r#"
N :: 11;
direct :: () -> s32 {
    N :: size_of(type_of(pick()));
    pick :: () -> s32 { return N; }
    return pick();
}
selected :: () -> s32 {
    #if true {
        N :: size_of(type_of(pick()));
        pick :: () -> s32 { return N; }
        return pick();
    }
}
main :: () -> s32 {
    if direct() != 4 || selected() != 4 return 1;
    return 0;
}
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn escaped_callback_sees_a_later_constant_after_the_owner_returns() {
    let root = TestRoot::new("escaped-callback-forward");
    success(invoke(
        &root,
        r#"
offset :: 50;
Callback :: #type (x: s64) -> s64 #no_context;
make :: () -> Callback #no_context {
    return (x: s64) -> s64 #no_context { return x + offset; };
    offset :: 3;
}
#assert (#run make()(4)) == 7;
main :: () -> s32 { if make()(4) != 7 return 1; return 0; }
"#,
        &["run", "-quiet"],
    ));
}

#[test]
fn callback_can_find_lexical_constants_in_inserted_and_expanded_code() {
    let root = TestRoot::new("callback-hidden-names");
    success(invoke(
        &root,
        r##"
offset :: 50;
step :: (x: s64) -> s64 { return x + 20; }
apply :: (f: (s64) -> s64) -> s64 { return f(4); }
get_offset :: () -> s64 #expand { return `offset; }
probe :: () -> s64 {
    offset :: 3;
    c := apply((n: $T) -> T { #insert "return step(n) + offset;"; });
    step :: (x: s64) -> s64 { return x + 1; }
    a := apply((x: s64) -> s64 { #insert "return step(x) + offset;"; });
    b := apply(x => x + get_offset());
    return 100 * c + 10 * a + b;
}
#assert (#run probe()) == 887;
main :: () -> s32 { if probe() != 887 return 1; return 0; }
"##,
        &["run", "-quiet"],
    ));
}

#[test]
fn run_type_query_keeps_nearest_static_value_under_nested_runtime_shadowing() {
    let root = TestRoot::new("run-query-nested-shadow");
    success(invoke(
        &root,
        r#"
arg :: 42;
probe :: () {
    arg :: 11;
    {
        arg: u8 = 5;
        #assert (#run type_of(arg)) == u8;
        #assert (#run arg) == 11;
        {
            arg: bool = true;
            #assert (#run (arg == 11 && type_of(arg) == bool));
        }
        #assert (#run type_of(arg)) == u8;
    }
    #assert (#run (arg == 11 && type_of(arg) == s64));
}
main :: () { probe(); }
"#,
        &["check"],
    ));
}

#[test]
fn run_type_query_distinguishes_macro_definition_scope_from_call_site_scope() {
    let root = TestRoot::new("run-query-macro-scope");
    success(invoke(
        &root,
        r#"
arg :: 11;
query :: () -> Type #expand { return type_of(arg); }
probe :: (arg: u8) {
    #assert (#run (query() == s64 && type_of(arg) == u8));
    {
        arg: bool;
        #assert (#run (query() == s64 && type_of(arg) == bool));
    }
}
main :: () { probe(1); }
"#,
        &["check"],
    ));
}

#[test]
fn run_type_query_can_resolve_a_name_introduced_by_expansion() {
    let root = TestRoot::new("run-query-expanded-name");
    success(invoke(
        &root,
        r#"
arg :: 11;
query :: () -> Type #expand { return type_of(`arg); }
probe :: (arg: u8) { #assert (#run query()) == u8; }
main :: () { probe(1); }
"#,
        &["check"],
    ));
}

#[test]
fn run_type_query_does_not_publish_type_only_names_to_exists() {
    let root = TestRoot::new("run-query-exists");
    success(invoke(
        &root,
        r#"
visible :: 42;
probe :: (hidden: u8, visible: bool) {
    #assert (#run (type_of(hidden) == u8 && !#exists(hidden)));
    #assert (#run (type_of(visible) == bool && #exists(visible)));
    #assert (#run !#exists(never_declared));
}
main :: () { probe(5, true); }
"#,
        &["check"],
    ));
}

#[test]
fn run_type_query_checks_generated_source_in_its_insertion_scope() {
    let root = TestRoot::new("run-query-insert-source");
    for source in [
        r##"
arg :: 11;
probe :: (arg: u8) {
    #run { #insert "#assert type_of(arg) == u8 && arg == 11;"; }
}
main :: () { probe(1); }
"##,
        r##"
probe :: (arg: u8) {
    #run {
        #insert #string END
#assert type_of(arg) == u8;
#assert !#exists(arg);
END;
    }
}
main :: () { probe(1); }
"##,
    ] {
        success(invoke(&root, source, &["check"]));
    }
}

#[test]
fn run_type_query_works_in_both_insertion_generator_forms() {
    let root = TestRoot::new("run-query-insert-generator");
    let program = r##"
arg :: 11;
gen :: (t: Type) -> string {
    if t == u8 return "#assert true;";
    return "#assert false;";
}
probe :: (arg: u8) { #insert #run GENERATOR }
main :: () { probe(1); }
"##;
    for generator in ["{ return gen(type_of(arg)); }", "gen(type_of(arg));"] {
        success(invoke(&root, &program.replace("GENERATOR", generator), &[
            "check",
        ]));
    }
}

#[test]
fn run_type_query_admission_preserves_forward_initializer_lookup() {
    let root = TestRoot::new("run-query-forward-initializer");
    success(invoke(
        &root,
        r#"
N :: 10;
probe :: () {
    #assert (#run 3) == 3;
    Before :: #run N;
    N :: #run (N + 1);
    #assert Before == 11 && N == 11;
}
main :: () { probe(); }
"#,
        &["check"],
    ));
}

#[test]
fn run_only_explains_runtime_parameters_after_lookup_fails() {
    let root = TestRoot::new("run-parameter");
    let body = "f :: (x: int) -> int { return #run (x + 1); } main :: () { y := f(9); }";
    let out = invoke(&root, body, &["check"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("runtime parameter `x` is not available in `#run`"),
        "{stderr}"
    );
    success(invoke(&root, &format!("x :: 5; {body}"), &["check"]));
}

#[test]
fn add_build_file_sees_a_generated_file_after_module_search_missed_it() {
    let root = TestRoot::new("generated-module-candidate");
    fs::create_dir_all(root.join("modules/Options")).unwrap();
    fs::write(root.join("modules/Options.jai"), "version :: 3;").unwrap();
    let source = r##"#import "Compiler";
#import "File";
#import "Basic";
Options :: #import "Options";
#run {
    assert(Options.version == 3);
    target :: "modules/Options/module.jai";
    assert(write_entire_file(target, "#run print(\"generated-73\\n\");\n"));
    add_build_file(target);
}"##;
    let output = invoke(&root, source, &["meta"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"generated-73\n");
}

#[test]
fn compile_time_inputs_name_the_invalid_value() {
    let root = TestRoot::new("invalid-build-input");
    for (body, expected) in [
        (
            "#import \"Basic\"; p :: #run alloc(2);",
            "cannot use a compile-time address as a `*void` constant",
        ),
        (
            "#run add_build_file(\"missing.jai\");",
            "cannot open build file `missing.jai`",
        ),
        (
            "#run { o := get_build_options(); o.llvm_options.code_gen_size_level = 3; set_build_options(o); }",
            "`llvm_options.code_gen_size_level` must be between 0 and 2 (got 3)",
        ),
    ] {
        let out = invoke(&root, &format!("#import \"Compiler\"; {body}"), &["meta"]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(expected), "{stderr}");
    }
}

#[test]
fn nonfatal_overflow_warns_once_across_compiler_wait() {
    let root = TestRoot::new("overflow-warning");
    let source = r#"#import "Compiler";
step :: (n:int) -> int { x := n + 1; w := get_current_workspace(); return x; }
v :: #run step(9223372036854775807);
#assert v < 0;"#;
    let output = invoke(&root, source, &["check", "--diagnostics-jsonl-v1"]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
    assert_eq!(
        stdout.matches("wraps to -9223372036854775808").count(),
        1,
        "{stdout}"
    );
    let row: serde_json::Value = serde_json::from_str(
        stdout
            .lines()
            .find(|line| line.contains("wraps to"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(row["severity"], "warning");
    assert_eq!(row["range"]["start"], source.find("n + 1").unwrap());
}

#[test]
fn setup_errors_use_the_original_operand_bytes() {
    let root = TestRoot::new("setup-operand");
    let out = invoke(&root, "main :: () {}", &[
        "build",
        "-run",
        "ok := 1",
        "-run",
        "missing()",
        "--diagnostics-jsonl-v1",
    ]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(!text.contains("<default build>"), "{text}");
    let rows: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows[0]["path"], "<command line: -run #2>", "{text}");
    assert_eq!(rows[0]["bytes"], serde_json::json!(b"missing()"));
    assert_eq!(rows[1]["range"], serde_json::json!({"start":0,"end":7}));
}

#[test]
fn setup_diagnostics_stop_at_the_generating_operand() {
    let root = TestRoot::new("setup-ancestry");
    let operand = r##"#import "Compiler"; add_build_string("#run missing();")"##;
    let out = invoke(&root, "main :: () {}", &[
        "build",
        "-add",
        "unrelated :: 1;",
        "-run",
        operand,
        "--diagnostics-jsonl-v1",
    ]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let (sources, records): (Vec<serde_json::Value>, Vec<_>) = std::str::from_utf8(&out.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .partition(|row: &serde_json::Value| row["record_type"] == "source");
    assert_eq!(sources.len(), 2);
    let parent = sources
        .iter()
        .find(|row| row["path"] == "<command line: -run>")
        .unwrap();
    assert_eq!(parent["bytes"], serde_json::json!(operand.as_bytes()));
    assert!(parent["origin"].is_null());
    let child = sources
        .iter()
        .find(|row| row["origin"]["parent_ref"] == parent["reference"])
        .unwrap();
    let call = serde_json::json!({"start": operand.find("add_build_string").unwrap(), "end": operand.len()});
    assert_eq!(child["origin"]["call_site"], call);
    assert_eq!(child["source_origin"]["call_site"], call);
    assert_eq!(records[0]["range"], serde_json::json!({"start":5,"end":12}));
    assert_eq!(records[1]["range"], call);
}

#[test]
fn plugin_diagnostics_stop_after_the_last_authored_import() {
    let root = TestRoot::new("plugin-import");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(
        root.join("modules/Example.jai"),
        r#"
#import "Compiler";
#import "Dependency";
instance: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {check_configuration(); return *instance;}
"#,
    )
    .unwrap();
    fs::write(
        root.join("modules/Dependency.jai"),
        "check_configuration :: () { missing_configuration(); }",
    )
    .unwrap();
    let out = invoke(&root, "main :: () {}", &["build", "-no_color", "+Example"]);
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8(out.stderr).unwrap();
    assert!(
        text.contains("Dependency.jai") && text.contains("Example.jai"),
        "{text}"
    );
    assert_eq!(text.matches("imported here").count(), 1, "{text}");
    assert!(
        !text.contains("factory_0") && !text.contains("<default build>"),
        "{text}"
    );
}

#[test]
fn a_platform_guard_does_not_redirect_to_the_generated_registry() {
    let root = TestRoot::new("plugin-platform");
    let name = if cfg!(target_os = "linux") {
        "Darwin"
    } else {
        "Linux"
    };
    let out = invoke(&root, "main :: () {}", &[
        "build",
        "--diagnostics-jsonl-v1",
        &format!("+{name}"),
    ]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains(&format!("module `{name}` is unavailable")),
        "{text}"
    );
    assert!(
        !text.contains("registry.jai") && !text.contains("factory_0"),
        "{text}"
    );
}

#[test]
fn malformed_plugins_name_the_plugin_not_the_registry() {
    let root = TestRoot::new("plugin-failures");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("modules/Blank.jai"), "answer :: 42;").unwrap();
    fs::write(
        root.join("modules/Null.jai"),
        r#"#import "Compiler"; get_plugin :: () -> *Metaprogram_Plugin {return null;}"#,
    )
    .unwrap();
    fs::write(
        root.join("modules/Fail.jai"),
        r#"#import "Compiler";
instance: Metaprogram_Plugin;
start :: (p:*Metaprogram_Plugin, args:[]string) -> bool {return false;}
get_plugin :: () -> *Metaprogram_Plugin {instance.init=start; return *instance;}"#,
    )
    .unwrap();
    fs::write(
        root.join("modules/Feedback.jai"),
        r#"#import "Compiler";
instance: Metaprogram_Plugin;
start :: (p:*Metaprogram_Plugin, args:[]string) -> bool {
    compiler_report("missing plugin configuration",mode=.ERROR_CONTINUABLE);
    return false;
}
get_plugin :: () -> *Metaprogram_Plugin {instance.init=start; return *instance;}"#,
    )
    .unwrap();
    for (flag, expected) in [
        ("+Feedback", "missing plugin configuration"),
        ("+Unknown", "cannot find build plugin `Unknown`"),
        ("+Blank", "plugin `Blank` needs"),
        ("+Null", "plugin `Null` factory returned a null pointer"),
        ("+Fail", "plugin `Fail` returned false"),
    ] {
        let output = invoke(&root, "main :: () {}", &[
            "build",
            "--diagnostics-jsonl-v1",
            flag,
        ]);
        let text = String::from_utf8_lossy(&output.stdout);
        assert_eq!(text.matches("\"primary\"").count(), 1, "{text}");
        assert!(
            text.contains(expected)
                && !text.contains("factory_0")
                && !text.contains("<default build>"),
            "{text}"
        );
    }
}

#[test]
fn missing_compile_time_library_summarizes_sonames() {
    let root = TestRoot::new("missing-host-library");
    let source = r#"C :: #system_library "libmissing_sample";
probe :: () #foreign C;
#run probe();"#;
    let output = invoke(&root, source, &["check"]);
    let text = String::from_utf8_lossy(&output.stderr);
    assert!(
        text.contains("`.so.0` through `.so.9`") && !text.contains("libmissing_sample.so.1"),
        "{text}"
    );
}

#[test]
fn specialization_build_string_reports_only_the_syntax_cause() {
    let root = TestRoot::new("build-string-syntax");
    let output = invoke(
        &root,
        r#"#import "Compiler";
#import "Basic";
build :: () {
    w := compiler_create_workspace("target");
    add_build_string("oops :: ;", w);
}
#run build();"#,
        &["meta"],
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{error}");
    assert!(
        error.contains("expected a constant value after `::`")
            && error.matches("<build-string>/").count() == 1
            && error.contains("generated by add_build_string"),
        "{error}"
    );
}

#[test]
fn compiler_wait_needs_no_context_use_to_receive_message_lists() {
    let root = TestRoot::new("contextless-message-wait");
    // Inspecting the actual lists or importing Basic would independently
    // demand the allocator and mask a missing dependency of the wait.
    success(invoke(
        &root,
        r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    compiler_begin_intercept(w);
    add_build_string("answer :: () -> s32 { return 7; }", w);
    while true {
        m := compiler_wait_for_message();
        if !m || m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
}"#,
        &["meta"],
    ));
}

#[test]
fn workspace_demand_overrides_invocation_defaults() {
    let root = TestRoot::new("workspace-demand");
    fs::write(
        root.join("AdmissionWitness.jai"),
        r#"
module_unused :: (number: int) -> int { return number + 2; }
module_used :: (number: int) -> int { return number + 1; }
module_with_nested :: () {
    locally_unused :: () -> int { return missing_nested_module_name; }
}
"#,
    )
    .unwrap();
    let source = r#"
#import "Compiler";
#import "Basic";
inspect :: (mode: type_of(Build_Options.dead_code_elimination)) {
    w := compiler_create_workspace();
    o := get_build_options(w);
    print("% ", o.dead_code_elimination);
    o.output_type = .NO_OUTPUT;
    o.import_path = .["."];
    set_build_options(o, w);
    o.dead_code_elimination = mode;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_PROCEDURE_BODIES | .SKIP_STRUCTS | .SKIP_OTHERS);
    add_build_string(#string SOURCE
#import "AdmissionWitness";
program_unused :: () {}
#assert type_of(module_used(0)) == int;
SOURCE
    , w);
    set_build_options(o, w);
    program, module, used := 0, 0, 0;
    while true {
        m := compiler_wait_for_message();
        if m.kind == .TYPECHECKED {
            for m.(*Message_Typechecked).procedure_headers {
                e := it.expression;
                if e.name == "program_unused" { assert(e.type != null); program += 1; }
                if e.name == "module_unused" { assert(e.type != null); module += 1; }
                if e.name == "module_used" { assert(e.type != null); used += 1; }
            }
        } else if m.kind == .COMPLETE {
            assert(m.(*Message_Complete).error_code == .NONE);
            break;
        } else assert(m.kind != .ERROR);
    }
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
    print("%: % % %\n", mode, program, module, used);
}
#run {
    set_build_options_dc(.{do_output=false});
    print("%\n", get_host_build_options().dead_code_elimination);
    inspect(.MODULES_ONLY);
    inspect(.NONE);
    inspect(.ALL);
}
"#;
    for (args, seed) in [
        (&["build"][..], "MODULES_ONLY"),
        (&["build", "-no_dce"][..], "NONE"),
    ] {
        let output = invoke(&root, source, args);
        let actual = String::from_utf8_lossy(&output.stdout).into_owned();
        success(output);
        assert_eq!(
            actual,
            format!("{seed}\n{seed} MODULES_ONLY: 1 0 1\n{seed} NONE: 1 1 1\n{seed} ALL: 0 0 1\n")
        );
    }
}

#[test]
fn lazy_program_intercept_observes_selected_entry() {
    let root = TestRoot::new("workspace-demand-entry");
    let output = invoke(
        &root,
        r#"
#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "child";
    o.entry_point_name = "start";
    o.dead_code_elimination = .ALL;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_PROCEDURE_BODIES | .SKIP_STRUCTS | .SKIP_OTHERS);
    add_build_string("start :: () {} main :: () { never_required(); }", w);
    while true {
        m := compiler_wait_for_message();
        if m.kind == .TYPECHECKED {
            for m.(*Message_Typechecked).procedure_headers {
                if it.expression.name == "start" write_string("entry");
            }
        }
        if m.kind == .COMPLETE || m.kind == .ERROR break;
    }
    compiler_end_intercept(w);
}
"#,
        &["build", "-quiet"],
    );
    if output.status.success() {
        assert_eq!(output.stdout, b"entry");
    }
    success(output);
    assert!(fs::metadata(root.join("child")).unwrap().is_file());
}

#[test]
fn selecting_a_lazy_entry_at_the_checked_frontier_resumes_interception() {
    let root = TestRoot::new("lazy-entry-selection");
    let output = invoke(
        &root,
        r#"
#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "child";
    o.dead_code_elimination = .ALL;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_PROCEDURE_BODIES | .SKIP_STRUCTS | .SKIP_OTHERS | .SKIP_IMPORTS);
    add_build_string("main :: () -> s32 { return 11; } other :: () -> s32 { return 23; }", w);
    changed := false;
    while true {
        m := compiler_wait_for_message();
        if m.kind == .TYPECHECKED {
            for m.(*Message_Typechecked).procedure_headers {
                if it.expression.name == "main" write_string("main ");
                if it.expression.name == "other" write_string("other ");
            }
        } else if m.kind == .PHASE {
            phase := m.(*Message_Phase).phase;
            if phase == .TYPECHECKED_ALL_WE_CAN {
                write_string("checked ");
                if !changed {
                    changed = true;
                    o.entry_point_name = "other";
                    set_build_options(o, w);
                }
            }
            if phase == .ALL_TARGET_CODE_BUILT write_string("built");
        }
        if m.kind == .COMPLETE || m.kind == .ERROR break;
    }
    compiler_end_intercept(w);
}
"#,
        &["build", "-quiet"],
    );
    if output.status.success() {
        assert_eq!(output.stdout, b"main checked other checked built");
    }
    success(output);
    let child = Command::new(root.join("child")).output().unwrap();
    assert_eq!(child.status.code(), Some(23), "{child:?}");
}

#[test]
fn cannot_reinterpret_admitted_source_under_a_different_demand() {
    let root = TestRoot::new("workspace-demand-late");
    let output = invoke(
        &root,
        r#"
#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    set_build_options(o, w);
    add_build_string("unused :: () {}", w);
    o.dead_code_elimination = .ALL;
    set_build_options(o, w);
}
"#,
        &["build"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("cannot change dead_code_elimination after source admission"),
        "{stderr}"
    );
}

#[test]
fn intercepted_failure_notifies_before_completion() {
    let root = TestRoot::new("intercepted-failure");
    success(invoke(
        &root,
        r#"
#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .NONE;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_PROCEDURE_BODIES | .SKIP_STRUCTS | .SKIP_OTHERS);
    add_build_string("bad :: (x: u64, y: s64) -> bool { return x != y; }", w);
    errors := 0;
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w compiler_report("lost child");
        if m.kind == .ERROR errors += 1;
        if m.kind == .COMPLETE {
            if errors != 1 || m.(*Message_Complete).error_code != .COMPILATION_FAILED
                compiler_report("expected one error before failed completion");
            compiler_set_workspace_status(.OK, w);
            break;
        }
    }
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
"#,
        &["build", "-quiet"],
    ));
}

#[test]
fn procedure_signatures_select_at_the_checked_frontier() {
    let root = TestRoot::new("signature-frontier");
    fs::create_dir_all(root.join("modules/Probe")).unwrap();
    fs::write(
        root.join("modules/Probe/module.jai"),
        r#"#module_parameters()(Wide: bool = true);
Cell :: struct { n: s64; #if Wide { extra: s64; } }
inspect_cell :: (p: *Cell) -> s64 { return p.n; }
"#,
    )
    .unwrap();
    success(invoke(
        &root,
        r##"
#import "Compiler";
inspect :: (response: string, expected_size: int, flags: Intercept_Flags) {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .NONE;
    set_build_options(o, w);
    compiler_begin_intercept(w, flags | .PROCEDURE_SIGNATURES);
    add_build_string(#string END
#import "Probe";
#import "Provided";
#assert value == 42;
choose :: (x: s32) {}
choose :: (x: s64) {}
Handler :: #type (x: s32) -> s32;
template :: (x: $T) {}
END
    , w);
    retained: *Code_Procedure_Header;
    original: *Type_Info;
    added_header: *Code_Procedure_Header;
    added_type: *Type_Info;
    reopened: *Type_Info_Procedure;
    sent := false;
    supplied := false;
    parsed, checked, narrow, wide, aliases, added, carriers := 0, 0, 0, 0, 0, 0, 0;
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w || m.kind == .ERROR compiler_report("lost child or unexpected failure");
        if m.kind == .FAILED_IMPORT {
            f := m.(*Message_Failed_Import);
            if supplied || f.target_module_name != "Provided" compiler_report("wrong import");
            provide_import(w, f, .FULL_TEXT, response);
            supplied = true;
        }
        if m.kind == .TYPECHECKED {
            rows := m.(*Message_Typechecked);
            if !supplied || parsed < 2 || rows.declarations.count || rows.structs.count || rows.procedure_bodies.count
                compiler_report("early or mixed delivery");
            for rows.procedure_headers {
                h := it.expression;
                if !h.node.type || h.node.type.type != .PROCEDURE compiler_report("not a signature");
                sig := cast(*Type_Info_Procedure)h.node.type;
                if h.name == "inspect_cell" {
                    if retained || checked != 0 compiler_report("replayed signature");
                    retained = h;
                    original = h.node.type;
                    first := sig.argument_types[0];
                    if !first || first.type != .POINTER || first != h.arguments[0].node.type compiler_report("bad formal");
                    cell := (cast(*Type_Info_Pointer)first).pointer_to;
                    if !cell || cell.runtime_size != expected_size compiler_report("wrong selected layout");
                } else if h.name == "choose" {
                    if sig.argument_types[0].runtime_size == 4 narrow += 1;
                    if sig.argument_types[0].runtime_size == 8 wide += 1;
                } else if h.name == "Handler" {
                    if sig.return_types[0].runtime_size != 4 compiler_report("wrong alias signature");
                    aliases += 1;
                } else if h.name == "added" {
                    added_header = h;
                    added_type = h.node.type;
                    added += 1;
                } else if h.name == "reopened" {
                    if !sent || reopened || checked != 0 compiler_report("unexpected reopened signature");
                    reopened = sig;
                } else if h.name == "carrier" {
                    if checked != 1 || sig.argument_types[0] != original compiler_report("signature changed");
                    carriers += 1;
                } else if h.name == "template" compiler_report("template has no concrete signature");
            }
            if flags == .NONE && !sent {
                if rows.procedure_headers.count != 1 compiler_report("expected one unbatched header");
                sent = true;
                add_build_string("reopened :: (a: type_of(inspect_cell), b: type_of(added)) {}", w);
            }
        }
        if m.kind == .PHASE {
            phase := m.(*Message_Phase).phase;
            if phase == .ALL_SOURCE_CODE_PARSED {
                parsed += 1;
                if parsed == 1 add_build_string("added :: () {}", w);
            }
            if phase == .TYPECHECKED_ALL_WE_CAN {
                if !retained || retained.node.type != original || narrow != 1 || wide != 1 || aliases != 1 || added != 1
                    compiler_report("incomplete or replayed selection");
                if flags == .NONE {
                    if !reopened || added_header.node.type != added_type || reopened.argument_types[0] != original || reopened.argument_types[1] != added_type
                        compiler_report("missing reopened signature or changed descriptors");
                }
                checked += 1;
                if checked == 1 add_build_string("carrier :: (f: type_of(inspect_cell)) {}", w);
            }
        }
        if m.kind == .COMPLETE {
            if m.(*Message_Complete).error_code != .NONE || checked != 2 || carriers != 1 compiler_report("missing frontier");
            break;
        }
    }
    compiler_end_intercept(w);
    if retained.node.type != original compiler_report("lost snapshot");
    compiler_destroy_workspace(w);
}
#run {
    set_build_options_dc(.{do_output=false});
    inspect("value :: 42;", 16, .NONE);
    inspect("Supplier :: #import \"Probe\"()(Wide=false); value :: 42;", 8, .BATCH_TYPECHECKED);
}
"##,
        &["build", "-quiet"],
    ));
}

#[test]
fn procedure_signatures_preserve_filters_and_discard_failed_or_closed_selections() {
    let root = TestRoot::new("signature-filters");
    fs::write(
        root.join("latent.jai"),
        "Opaque :: struct { field: Missing; } imported :: () {} @selected",
    )
    .unwrap();
    success(invoke(
        &root,
        r##"
#import "Compiler";
inspect :: (flags: Intercept_Flags, expected: int, fail: bool, restart: bool) {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .MODULES_ONLY;
    set_build_options(o, w);
    compiler_begin_intercept(w, flags | .PROCEDURE_SIGNATURES);
    add_build_string(#string END
#import,file "latent.jai";
latent :: (p: *Opaque) {} @selected
visible :: () { imported(); } @selected
unmarked :: () {}
END
    , w);
    if fail add_build_string("bad :: (x: u64, y: s64) -> bool { return x != y; }", w);
    rows, errors := 0, 0;
    reopened := false;
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w compiler_report("lost child");
        if restart && !reopened && m.kind == .PHASE && m.(*Message_Phase).phase == .ALL_SOURCE_CODE_PARSED {
            compiler_end_intercept(w);
            compiler_begin_intercept(w, .PROCEDURE_SIGNATURES);
            add_build_string("second :: () {}", w);
            reopened = true;
        }
        if m.kind == .TYPECHECKED {
            for m.(*Message_Typechecked).procedure_headers {
                h := it.expression;
                if !h.node.type || (restart && h.name != "second") || (!restart && h.name != "visible")
                    compiler_report("leaked selection");
                rows += 1;
            }
        }
        if m.kind == .ERROR errors += 1;
        if m.kind == .COMPLETE {
            result := m.(*Message_Complete).error_code;
            if fail {
                if errors != 1 || result != .COMPILATION_FAILED compiler_report("lost failure");
                compiler_set_workspace_status(.OK, w);
            } else if errors != 0 || result != .NONE compiler_report("forced dormant shape");
            if rows != expected || reopened != restart compiler_report("wrong selection");
            break;
        }
    }
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
}
#run {
    set_build_options_dc(.{do_output=false});
    inspect(.SKIP_ALL, 0, false, false);
    inspect(.SKIP_PROCEDURE_HEADERS, 0, false, false);
    inspect(Intercept_Flags.SKIP_IMPORTS | .SKIP_EXPRESSIONS_WITHOUT_NOTES, 1, false, false);
    inspect(.NONE, 0, true, false);
    inspect(.NONE, 1, false, true);
}
"##,
        &["build", "-quiet"],
    ));
}

#[test]
fn compiler_type_directive_and_binder_operands_round_trip_edits() {
    let root = TestRoot::new("compiler-type-operands");
    success(invoke(
        &root,
        r##"#import "Basic";
#import "Compiler";
#run {
    original := #code #type,distinct int;
    root, _ := compiler_get_nodes(original);
    assert(root.kind == .TYPE_INSTANTIATION);
    outer := cast(*Code_Type_Instantiation) root;
    assert(outer.inst_flags & .TYPE_DIRECTIVE);
    assert(outer.type_valued_expression == null && outer.must_implement == null);
    target := outer.type_directive_target;
    assert(target && target.kind == .TYPE_INSTANTIATION);
    assert(target.type_valued_expression.kind == .IDENT);
    donor := #code #type *u8;
    donor_root, _ := compiler_get_nodes(donor);
    pointer := (cast(*Code_Type_Instantiation) donor_root).type_directive_target;
    assert(pointer && pointer.pointer_to.kind == .IDENT);
    outer.type_directive_target = pointer;
    edited := compiler_get_code(outer, original);
    assert(code_to_string(edited) == "#type,distinct *u8");
    assert(code_to_string(original) == "#type,distinct int");
    copy, _ := compiler_get_nodes(edited);
    assert((cast(*Code_Type_Instantiation) copy).type_directive_target.pointer_to.kind == .IDENT);
    fresh := New(Code_Type_Instantiation);
    fresh.inst_flags = .TYPE_DIRECTIVE;
    fresh.type_directive_target = target;
    fresh_code := compiler_get_code(fresh);
    assert(code_to_string(fresh_code) == "#type int");

    generic := #code (x: $T/Allowed) {};
    proc, _ := compiler_get_nodes(generic);
    assert(proc.kind == .PROCEDURE_HEADER);
    arg := (cast(*Code_Procedure_Header) proc).arguments[0].type_inst;
    assert(arg.must_implement && arg.must_implement.kind == .IDENT);
    assert(arg.type_directive_target == null);
    replacement, _ := compiler_get_nodes(#code Other);
    arg.must_implement = replacement;
    changed := compiler_get_code(proc, generic);
    changed_proc, _ := compiler_get_nodes(changed);
    changed_arg := (cast(*Code_Procedure_Header) changed_proc).arguments[0].type_inst;
    assert((cast(*Code_Ident) changed_arg.must_implement).name == "Other");
    assert(code_to_string(changed) == "(x: $T/Other) {}");
}
main :: () {}
"##,
        &["check"],
    ));
}

#[test]
fn compiler_type_instantiation_flags_follow_the_public_discriminants() {
    let output = super::run_jai(
        r##"#import "Basic";
#import "Compiler";
P :: #import "Program_Print";

check_print :: (node: *Code_Node, expected: string) {
    b: String_Builder;
    defer free_buffers(*b);
    assert(P.print_expression(*b, node));
    printed := builder_to_string(*b);
    defer free(printed);
    assert(printed == expected);
}

check_operand_flags :: (value: Code, expected: u32) {
    root, _ := compiler_get_nodes(value);
    assert(root.kind == .TYPE_INSTANTIATION);
    outer := cast(*Code_Type_Instantiation) root;
    assert(cast(u32) outer.inst_flags == 8);
    assert(cast(u32) outer.type_directive_target.inst_flags == expected);
}

#run {
    variadic := #code (items: ..* /*keep*/ int) {};
    procedure, _ := compiler_get_nodes(variadic);
    assert(procedure.kind == .PROCEDURE_HEADER);
    args := (cast(*Code_Procedure_Header) procedure).arguments;
    assert(cast(u32) args[0].type_inst.inst_flags == 1);
    check_print(procedure, "(items: ..*int) {}");
    variadic_type := args[0].type_inst;
    variadic_type.inst_flags = 0;
    fixed := compiler_get_code(procedure, variadic);
    fixed_text := code_to_string(fixed);
    assert(fixed_text == "(items: * /*keep*/ int) {}");

    leading := #code (..items: int) {};
    header, _ := compiler_get_nodes(leading);
    param := (cast(*Code_Procedure_Header) header).arguments[0];
    assert(cast(u32) param.type_inst.inst_flags == 1);
    check_print(header, "(items: ..int) {}");
    original := compiler_get_code(header, leading);
    assert(code_to_string(original) == "(..items: int) {}");
    param.name = "values";
    renamed := compiler_get_code(header, leading);
    assert(code_to_string(renamed) == "(..values: int) {}");
    param.type_inst.inst_flags = 0;
    removed := compiler_get_code(header, leading);
    assert(code_to_string(removed) == "(values: int) {}");

    resizable := #code #type [..] int;
    signature := #code #type (x: int) -> bool;
    view := #code #type [] int;
    iface := #code #type interface {};
    check_operand_flags(resizable, 2);
    check_operand_flags(signature, 4);
    check_operand_flags(view, 64);
    check_operand_flags(iface, 128);

    distinct := #code #type,distinct int;
    isa := #code #type,isa *u8;
    both := #code #type,isa,distinct int;
    d_node, _ := compiler_get_nodes(distinct);
    i_node, _ := compiler_get_nodes(isa);
    b_node, _ := compiler_get_nodes(both);
    d := cast(*Code_Type_Instantiation) d_node;
    i := cast(*Code_Type_Instantiation) i_node;
    b := cast(*Code_Type_Instantiation) b_node;
    assert(cast(u32) d.inst_flags == 24);
    assert(cast(u32) i.inst_flags == 40);
    assert(cast(u32) b.inst_flags == 56);
    continued := #code #type,dis\tinct int;
    continued_node, _ := compiler_get_nodes(continued);
    check_print(continued_node, "#type,distinct int");
    grouped := #code #type (a, b: int, ..items: /*keep*/ int);
    grouped_node, _ := compiler_get_nodes(grouped);
    grouped_copy := compiler_get_code(grouped_node, grouped);
    assert(code_to_string(grouped_copy) == "#type (a: int, b: int, ..items: /*keep*/ int)");
    check_print(d_node, "#type,distinct int");
    check_print(i_node, "#type,isa *u8");
    check_print(b_node, "#type,distinct,isa int");
    unedited := compiler_get_code(b_node, both);
    unedited_text := code_to_string(unedited);
    assert(unedited_text == "#type,isa,distinct int");

    d.inst_flags = .TYPE_DIRECTIVE | .TYPE_DIRECTIVE_ISA;
    d.type_directive_target = i.type_directive_target;
    edited := compiler_get_code(d, distinct);
    edited_text := code_to_string(edited);
    assert(edited_text == "#type,isa *u8");
    d.inst_flags = .TYPE_DIRECTIVE;
    plain := compiler_get_code(d, distinct);
    plain_text := code_to_string(plain);
    assert(plain_text == "#type *u8");
}
main :: () {
    name: Code_Ident;
    name.kind = .IDENT;
    name.name = "int";
    target: Code_Type_Instantiation;
    target.kind = .TYPE_INSTANTIATION;
    target.type_valued_expression = *name.node;
    root: Code_Type_Instantiation;
    root.kind = .TYPE_INSTANTIATION;
    root.inst_flags = .TYPE_DIRECTIVE | .TYPE_DIRECTIVE_DISTINCT;
    root.type_directive_target = *target;
    check_print(*root.node, "#type,distinct int");
}
"##,
        "compiler-type-instantiation-flags",
    );
    super::assert_success(&output);
    assert!(output.stdout.is_empty());
    assert!(output.stderr.is_empty());
}

#[test]
fn compiler_query_records_expose_typed_children_and_round_trip_edits() {
    let root = TestRoot::new("compiler-query-fields");
    success(invoke(
        &root,
        r#"#import "Basic";
#import "Compiler";
#run {
    original := #code size_of(type_of(17));
    root, _ := compiler_get_nodes(original);
    assert(root.kind == .TYPE_QUERY);
    query := cast(*Code_Type_Query) root;
    assert(query.query_kind == .SIZE_OF);
    assert(query.type_to_query.kind == .TYPE_INSTANTIATION);
    child := query.type_to_query.type_valued_expression;
    assert(child.kind == .EXPRESSION_QUERY);
    expr := cast(*Code_Expression_Query) child;
    assert(expr.query_kind == .TYPE_OF);
    value := expr.expression_to_query;
    assert(value.kind == .LITERAL);
    literal := cast(*Code_Literal) value;
    literal._s64 = 23;
    updated := compiler_get_code(root, original);
    assert(code_to_string(updated) == "size_of(type_of(23))");
    assert(code_to_string(original) == "size_of(type_of(17))");

    fresh := New(Code_Expression_Query);
    assert(fresh.kind == .EXPRESSION_QUERY);
    fresh.query_kind = .TYPE_OF;
    fresh.expression_to_query = value;
    ty := New(Code_Type_Instantiation);
    ty.type_valued_expression = fresh;
    outer := New(Code_Type_Query);
    assert(outer.kind == .TYPE_QUERY);
    outer.query_kind = .TYPE_INFO;
    outer.type_to_query = ty;
    copy := compiler_get_code(outer);
    assert(code_to_string(copy) == "type_info(type_of(23))");
    copy_root, _ := compiler_get_nodes(copy);
    copied := cast(*Code_Type_Query) copy_root;
    assert(copied.query_kind == .TYPE_INFO);
    nested := cast(*Code_Expression_Query) copied.type_to_query.type_valued_expression;
    assert(nested.kind == .EXPRESSION_QUERY && nested.query_kind == .TYPE_OF);
    assert(nested.expression_to_query.kind == .LITERAL);

    check := #code is_constant(7);
    check_root, _ := compiler_get_nodes(check);
    assert(check_root.kind == .EXPRESSION_QUERY);
    inner := cast(*Code_Expression_Query) check_root;
    assert(inner.query_kind == .IS_CONSTANT);
    inner.query_kind = .TYPE_OF;
    switched := compiler_get_code(check_root, check);
    assert(code_to_string(switched) == "type_of(7)");

    definition := #code code_of(work);
    def_root, _ := compiler_get_nodes(definition);
    assert(def_root.kind == .EXPRESSION_QUERY);
    def := cast(*Code_Expression_Query) def_root;
    assert(def.query_kind == .CODE_OF && def.expression_to_query.kind == .IDENT);
    fresh.query_kind = .CODE_OF;
    fresh.expression_to_query = def.expression_to_query;
    rebuilt := compiler_get_code(fresh);
    assert(code_to_string(rebuilt) == "code_of(work)");
}
main :: () {}
"#,
        &["check"],
    ));
}
