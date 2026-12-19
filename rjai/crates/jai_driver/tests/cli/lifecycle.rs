//! CLI contracts at the boundary between compilation, reports, and execution.

use std::fs;

use jai_test_support::TestRoot;

use super::{assert_success, jai};

#[test]
fn invalid_hosted_entry_reports_the_authored_declaration() {
    let root = TestRoot::new("hosted-signature");
    for signature in ["() -> int { return 0; }", "(arg: string) {}"] {
        fs::write(root.join("main.jai"), format!("\nmain :: {signature}")).unwrap();
        let out = jai(&root, &["build", "main.jai", "--no-color"]);
        let message = String::from_utf8(out.stderr).unwrap();
        assert_eq!(out.status.code(), Some(1), "{message}");
        assert!(
            message.contains("main.jai:2,1: Error: the hosted entry"),
            "{message}"
        );
        assert!(message.contains("`main :: () -> s32`"), "{message}");
    }
}

#[test]
fn development_run_clears_an_inherited_installation_origin() {
    let root = TestRoot::new("cli-run-origin");
    fs::write(
        root.join("main.jai"),
        r#"#import "POSIX";
main :: () -> s32 { return ifx getenv("JAI_INTERNAL_RUN_ORIGIN") then 1 else 0; }
"#,
    )
    .unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.path())
        .env_remove("JAI_MODULES_DIR")
        .env("JAI_INTERNAL_RUN_ORIGIN", "stale")
        .args(["run", "main.jai", "-quiet"])
        .output()
        .unwrap();
    assert_success(&out);
}

#[test]
fn run_finalizes_trace_before_the_child_reads_it() {
    let root = TestRoot::new("cli-run-trace");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
#import "File";
main :: () -> s32 {
    trace, ok := read_entire_file("invocation.json");
    if !ok || trace.count == 0 return 33;
    write_string(trace);
    return 7;
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "main.jai", "--trace", "invocation.json"]);
    assert_eq!(out.status.code(), Some(7), "{out:?}");
    let trace: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let events = trace["traceEvents"].as_array().unwrap();
    for phase in ["check", "native_codegen", "link"] {
        assert!(events.iter().any(|e| e["name"] == phase), "missing {phase}");
    }
}

#[test]
fn source_free_human_errors_escape_controls_without_changing_machine_text() {
    let root = TestRoot::new("cli-terminal-controls");
    let path = "missing\x1b[31m\r\n.jai";
    let out = jai(&root, &["check", path]);
    assert_eq!(out.status.code(), Some(1));
    assert!(!out.stderr.contains(&0x1B) && !out.stderr.contains(&b'\r'));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains(r"missing\u{1b}[31m\r\n.jai"), "{text}");
    assert_eq!(text.lines().count(), 1, "{text}");

    let machine = jai(&root, &["check", path, "--diagnostics-jsonl-v1"]);
    assert_eq!(machine.status.code(), Some(1));
    let text = String::from_utf8(machine.stdout).unwrap();
    assert!(!text.contains(r"\\u{1b}"), "{text}");
    assert!(text.contains(r"missing\u001b[31m\r\n.jai"), "{text}");
}

#[test]
fn child_stdout_cannot_be_claimed_by_a_compiler_report() {
    let root = TestRoot::new("cli-run-report-stdout");
    fs::write(root.join("main.jai"), "main :: () {}\n").unwrap();
    for flag in ["--dump-deps", "--diagnostics-jsonl-v1"] {
        let out = jai(&root, &["run", "main.jai", flag]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{stderr}");
        assert!(out.stdout.is_empty(), "{out:?}");
        assert!(
            stderr.contains(flag) && stderr.contains("program owns stdout"),
            "{stderr}"
        );
        assert!(
            !root
                .join(super::host_executable("main"))
                .try_exists()
                .unwrap()
        );
    }

    let out = jai(&root, &["check", "main.jai", "--dump-deps"]);
    assert_success(&out);
    assert!(out.stdout.starts_with(b"digraph "), "{out:?}");
}

#[test]
fn wasm_default_output_keeps_the_entire_stem_but_explicit_names_are_verbatim() {
    let root = TestRoot::new("cli-wasm-dotted-stem");
    fs::create_dir(root.join("project")).unwrap();
    fs::write(root.join("project/foo.bar.jai"), "main :: () {}\n").unwrap();
    let args = ["build", "project/foo.bar.jai", "--target", "wasm64"];
    assert_success(&jai(&root, &args));
    assert!(
        fs::read(root.join("project/foo.bar.wasm"))
            .unwrap()
            .starts_with(b"\0asm")
    );
    assert!(!root.join("project/foo.wasm").try_exists().unwrap());

    assert_success(&jai(&root, &[&args[..], &["-o", "custom.name"]].concat()));
    assert!(
        fs::read(root.join("project/custom.name"))
            .unwrap()
            .starts_with(b"\0asm")
    );
    assert!(!root.join("project/custom.name.wasm").try_exists().unwrap());
}

#[test]
fn run_keeps_the_wasm64_module_and_names_the_required_host() {
    let root = TestRoot::new("cli-run-wasm64");
    let help = jai(&root, &["run", "--help"]);
    assert_success(&help);
    let help = String::from_utf8_lossy(&help.stdout);
    assert!(
        help.contains("Build wasm64 modules with `jai build`"),
        "{help}"
    );
    fs::write(root.join("hello.jai"), include_str!("../hello.jai")).unwrap();
    let out = jai(&root, &[
        "run",
        "hello.jai",
        "--quiet",
        "-target",
        "wasm64",
        "-release",
        "-o",
        "hello",
    ]);
    assert_wasm_launch_unavailable(&root, &out, "hello");
}

#[test]
fn run_uses_the_delegated_workspaces_target_for_wasm64_guidance() {
    let root = TestRoot::new("cli-run-delegated-wasm64");
    fs::create_dir_all(root.join("public/nested")).unwrap();
    for (name, append, expected) in [
        ("nested/delegated", true, "public/nested/delegated.wasm"),
        ("nested/suffixed.wasm", true, "public/nested/suffixed.wasm"),
        ("nested/custom.bin", true, "public/nested/custom.bin"),
        ("nested/verbatim", false, "public/nested/verbatim"),
    ] {
        fs::write(
            root.join("build.jai"),
            format!(
                r#"
#import "Compiler";
#run {{
    child := compiler_create_workspace();
    options := get_build_options(child);
    options.os_target = .WASM;
    options.cpu_target = .CUSTOM;
    options.output_path = "public";
    options.output_executable_name = "{name}";
    options.append_executable_filename_extension = {append};
    set_build_options(options, child);
    add_build_string("main :: () {{}}", child);
    set_build_options_dc(.{{do_output=false}});
}}
"#
            ),
        )
        .unwrap();
        let out = jai(&root, &["run", "build.jai", "--quiet", "-j", "1"]);
        assert_wasm_launch_unavailable(&root, &out, expected);
    }
}

fn assert_wasm_launch_unavailable(root: &TestRoot, out: &std::process::Output, name: &str) {
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let path = root.join(name);
    assert!(
        stderr.contains(&format!("built wasm64 module {}", path.display())),
        "{stderr}"
    );
    assert!(
        stderr.contains("wasm64 host") && stderr.contains("imports"),
        "{stderr}"
    );
    assert!(fs::read(path).unwrap().starts_with(b"\0asm"));
}

#[test]
fn run_selects_the_executable_even_when_the_metaprogram_publishes_an_object_last() {
    let root = TestRoot::new("cli-run-workspaces");
    fs::write(
        root.join("build.jai"),
        r##"
#import "Compiler";
#run {
    exe := compiler_create_workspace();
    opts := get_build_options(exe);
    opts.output_executable_name = "child";
    set_build_options(opts, exe);
    compiler_begin_intercept(exe);
    add_build_string("main :: () -> s32 { return 7; }", exe);
    while true {
        message := compiler_wait_for_message();
        if !message || message.kind == .COMPLETE break;
    }
    compiler_end_intercept(exe);
    obj := compiler_create_workspace();
    opts = get_build_options(obj);
    opts.output_type = .OBJECT_FILE;
    opts.output_executable_name = "part.o";
    set_build_options(opts, obj);
    add_build_string("#program_export \"answer\" answer :: () -> s32 #c_call { return 42; }", obj);
    set_build_options_dc(.{do_output=false});
}
"##,
    )
    .unwrap();
    let out = jai(&root, &["run", "build.jai"]);
    assert_eq!(out.status.code(), Some(7), "{out:?}");
    assert!(fs::metadata(root.join("part.o")).unwrap().is_file());
}

#[test]
fn run_selects_the_admitted_root_not_a_later_replacement_at_its_path() {
    let root = TestRoot::new("cli-run-retained-root");
    fs::create_dir(root.join("elsewhere")).unwrap();
    fs::write(root.join("input.jai"), "main :: () -> s32 { return 7; }").unwrap();
    fs::write(
        root.join("replacement.jai"),
        "main :: () -> s32 { return 53; }",
    )
    .unwrap();
    let alias = super::source_alias(&root, "saved.jai");
    fs::write(
        root.join("build.jai"),
        r#"
#import "Compiler";
F :: #import "File";
B :: #import "Basic";
add_target :: (name: string, source: string) {
    w := compiler_create_workspace(name);
    o := get_build_options(w);
    o.output_executable_name = name;
    set_build_options(o, w);
    add_build_file(source, w);
}
#run {
    if !F.file_move("input.jai", "saved.jai") || !F.file_move("replacement.jai", "input.jai")
        compiler_report("could not replace invocation source");
    if !B.set_working_directory("elsewhere") compiler_report("could not change directory");
    add_target("retained-root", "../$alias");
    add_target("replacement", "../input.jai");
}
"#
        .replace("$alias", &alias),
    )
    .unwrap();
    let out = jai(&root, &[
        "run",
        "input.jai",
        "--quiet",
        "---",
        "meta",
        "./build.jai",
    ]);
    assert_eq!(out.status.code(), Some(7), "{out:?}");
    assert!(
        root.join(super::host_executable("retained-root"))
            .metadata()
            .unwrap()
            .is_file()
            && root
                .join(super::host_executable("replacement"))
                .metadata()
                .unwrap()
                .is_file()
    );
}

#[test]
fn run_selects_the_default_target_even_if_a_plugin_builds_the_same_file() {
    let root = TestRoot::new("cli-run-plugin");
    fs::create_dir(root.join("modules")).unwrap();
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic";
main :: () { print("%", get_command_line_arguments()[0]); }"#,
    )
    .unwrap();
    fs::write(
        root.join("modules/Twin.jai"),
        r#"
#import "Compiler";
state: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin { state.init = start; return *state; }
start :: (p: *Metaprogram_Plugin, args: []string) -> bool {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_executable_name = "alternate";
    set_build_options(options, w);
    add_build_file("main.jai", w);
    return true;
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "main.jai", "-quiet", "+Twin"]);
    assert_success(&out);
    assert!(
        fs::metadata(root.join(super::host_executable("alternate")))
            .unwrap()
            .is_file()
    );
    let path = std::path::Path::new(std::str::from_utf8(&out.stdout).unwrap());
    assert!(path.ends_with(super::host_executable("main")), "{path:?}");
}

#[test]
fn run_names_ambiguous_outputs_and_does_not_substitute_for_a_root_library() {
    let root = TestRoot::new("cli-run-select-workspaces");
    fs::write(root.join("input.jai"), "main :: () -> s32 { return 7; }").unwrap();
    fs::write(root.join("other.jai"), "main :: () -> s32 { return 8; }").unwrap();
    let alias = super::source_alias(&root, "input.jai");
    let template = r#"
#import "Compiler";
add_target :: (name: string, source: string, kind: Output_Type) {
    w := compiler_create_workspace(name);
    o := get_build_options(w);
    o.output_executable_name = name;
    o.output_type = kind;
    set_build_options(o, w);
    add_build_file(source, w);
}
"#;
    let library = format!("root-lib{}", std::env::consts::DLL_SUFFIX);
    for (body, message, names) in [
        (
            "add_target(\"first\", \"input.jai\", .EXECUTABLE); add_target(\"second\", \"$alias\", .EXECUTABLE);",
            "multiple invocation-root outputs",
            ["first", "second"],
        ),
        (
            "add_target(\"first\", \"other.jai\", .EXECUTABLE); add_target(\"second\", \"other.jai\", .EXECUTABLE);",
            "multiple delegated executables",
            ["first", "second"],
        ),
        (
            "add_target(\"root-lib\", \"input.jai\", .DYNAMIC_LIBRARY); add_target(\"second\", \"other.jai\", .EXECUTABLE);",
            "invocation root produced a non-executable artifact",
            [library.as_str(), "workspace"],
        ),
    ] {
        fs::write(
            root.join("build.jai"),
            format!("{template}\n#run {{ {body} }}").replace("$alias", &alias),
        )
        .unwrap();
        let out = jai(&root, &[
            "run",
            "input.jai",
            "--quiet",
            "---",
            "meta",
            "./build.jai",
        ]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(message) && names.iter().all(|name| stderr.contains(name)),
            "{stderr}"
        );
    }
    // A matched source in a no-output workspace does not count as a root publication.
    fs::write(root.join("build.jai"), format!("{template}\n#run {{ add_target(\"inspection\", \"input.jai\", .NO_OUTPUT); add_target(\"helper\", \"other.jai\", .EXECUTABLE); }}")).unwrap();
    let out = jai(&root, &[
        "run",
        "input.jai",
        "--quiet",
        "---",
        "meta",
        "./build.jai",
    ]);
    assert_eq!(out.status.code(), Some(8), "{out:?}");
    assert!(!root.join("inspection").try_exists().unwrap());
}

#[test]
fn run_distinguishes_child_status_from_signal_termination() {
    let root = TestRoot::new("cli-run-child-outcome");
    for (source, status, message) in [
        ("main :: () -> s32 { return 127; }", 127, ""),
        (
            "main :: () -> s32 { return 200; }",
            1,
            "exited with status 200",
        ),
        (
            r#"P :: #import "POSIX"; main :: () { P.raise(P.SIGTERM); }"#,
            1,
            "terminated by SIGTERM (15)",
        ),
    ] {
        fs::write(root.join("main.jai"), source).unwrap();
        let out = jai(&root, &["run", "main.jai", "--quiet"]);
        assert_eq!(out.status.code(), Some(status), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        if message.is_empty() {
            assert!(stderr.is_empty(), "{stderr}");
        } else {
            assert!(
                stderr.contains(message) && stderr.contains("main"),
                "{stderr}"
            );
        }
    }
}

#[test]
fn run_distinguishes_a_replaced_output_from_a_launch_failure() {
    let root = TestRoot::new("cli-run-publication");
    fs::write(root.join("input.jai"), "main :: () -> s32 { return 7; }").unwrap();
    fs::write(
        root.join("fallback.jai"),
        "main :: () -> s32 { return 53; }",
    )
    .unwrap();
    assert_success(&jai(&root, &["build", "fallback.jai", "--quiet"]));
    let template = r#"
#import "Compiler";
P :: #import "POSIX";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "product";
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_file("input.jai", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost completion");
        if m.kind != .COMPLETE continue;
        if (cast(*Message_Complete)m).error_code != .NONE compiler_report("build failed");
        break;
    }
    compiler_end_intercept(w);
    if ACTION compiler_report("could not alter published output");
}
"#;
    for (action, message) in [
        (
            r#"P.rename("fallback", "product")"#,
            "executable changed after publication",
        ),
        (r#"P.chmod("product", 0x1a4)"#, "cannot launch"),
    ] {
        fs::write(root.join("build.jai"), template.replace("ACTION", action)).unwrap();
        let out = jai(&root, &[
            "run",
            "input.jai",
            "--quiet",
            "---",
            "meta",
            "./build.jai",
        ]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(message) && stderr.contains("product"),
            "{stderr}"
        );
    }
}

#[test]
fn cli_modes_seed_direct_and_setup_workspace_defaults_in_argument_order() {
    let root = TestRoot::new("cli-workspace-defaults");
    // Flags, optimization, debug information and frames, contextual trace, checks.
    for (flags, level, debug, trace, checks) in [
        (&["-no_check"][..], 0, true, true, true),
        (&["-no_debug_info"][..], 0, false, true, true),
        (&["-no_debug_info", "-g"][..], 0, true, true, true),
        (&["-release_debug"][..], 2, true, true, true),
        (&["-release", "-optimized_debug"][..], 2, true, false, false),
        (
            &["-g", "--release", "-add", "X :: 2;"][..],
            2,
            false,
            false,
            false,
        ),
    ] {
        fs::write(
            root.join("main.jai"),
            format!(
                r#"
#import "Compiler";
#run {{
    o := get_build_options();
    if o.optimization_level != {level} || o.llvm_options.code_gen_optimization_level != {level}
        compiler_report("wrong optimization level");
    if (o.emit_debug_info != .NONE) != {debug} || o.enable_frame_pointers != {debug} || o.stack_trace != {trace}
        compiler_report("wrong debugging defaults");
    if (o.array_bounds_check != .OFF) != {checks} || (o.cast_bounds_check != .OFF) != {checks}
        || (o.arithmetic_overflow_check != .OFF) != {checks} || (o.math_bounds_check != .OFF) != {checks}
        || (o.null_pointer_check != .OFF) != {checks}
        compiler_report("wrong check defaults");
}}
main :: () {{}}
"#
            ),
        )
        .unwrap();
        assert_success(&jai(&root, &[&["build", "main.jai"][..], flags].concat()));
    }
}

#[test]
fn child_workspace_auto_dereference_controls_only_supplied_argument_loads() {
    let root = TestRoot::new("cli-workspace-auto-deref");
    let run = |enabled: bool, argument: &str| {
        fs::write(
            root.join("build.jai"),
            format!(
                r#"
#import "Compiler";
#run {{
    child := compiler_create_workspace();
    options := get_build_options(child);
    options.enable_auto_dereference = {enabled};
    options.output_executable_name = "sample";
    set_build_options(options, child);
    add_build_file("main.jai", child);
    set_build_options_dc(.{{do_output=false}});
}}
"#,
            ),
        )
        .unwrap();
        fs::write(
            root.join("main.jai"),
            format!(
                r#"
Parcel :: struct(T: Type) {{ n: T; }}
read :: (p: Parcel($T)) -> T {{ return p.n; }}
read_bare :: (p: Parcel) -> s32 {{ return p.n; }}
read_restricted :: (p: $P/Parcel) -> s32 {{ return p.n; }}
pick :: (p: Parcel($T)) -> s32 {{ return 61; }}
pick :: (p: *Parcel($T)) -> s32 {{ return p.n; }}
Item :: struct {{ n: s32; }}
Wrapper :: struct {{ pad: int; #as item: Item; }}
take :: (i: Item) -> s32 {{ return i.n; }}
choose :: (i: Item) -> s32 {{ return 61; }}
choose :: (i: *Item) -> s32 {{ return i.n; }}
take_pointer :: (i: *Item) -> s32 {{ return i.n; }}
main :: () -> s32 {{
    w := Wrapper.{{0, .{{7}}}};
    p := *w.item;
    if choose(p) != 7 || p.n != 7 || take_pointer(*w) != 7 || take(w) != 7 return 62;
    parcel := Parcel(s32).{{7}};
    if pick(*parcel) != 7 return 63;
    return {argument};
}}
"#,
            ),
        )
        .unwrap();
        jai(&root, &["run", "build.jai", "--quiet"])
    };
    for (enabled, argument) in [
        (true, "take(p)"),
        (false, "take(p.*)"),
        (true, "read(*parcel)"),
        (true, "read_bare(*parcel)"),
        (true, "read_restricted(*parcel)"),
    ] {
        let out = run(enabled, argument);
        assert_eq!(out.status.code(), Some(7), "{out:?}");
    }
    for (argument, pattern) in [
        ("read(*parcel)", "Parcel($T)"),
        ("read_restricted(*parcel)", "$P/Parcel"),
    ] {
        let disabled = run(false, argument);
        assert_eq!(disabled.status.code(), Some(1), "{disabled:?}");
        assert!(
            String::from_utf8_lossy(&disabled.stderr).contains(pattern),
            "{disabled:?}"
        );
    }
    for (argument, ty) in [("take(p)", "Item"), ("take(*w)", "Wrapper")] {
        let out = run(false, argument);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(&format!("argument 1 cannot convert from `*{ty}` to `Item`")),
            "{stderr}"
        );
    }
}

#[test]
fn argument_conversion_policy_is_fixed_before_the_first_guest_runs() {
    let root = TestRoot::new("cli-workspace-late-auto-deref");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Compiler";
#run {
    options := get_build_options();
    options.enable_auto_dereference = false;
    set_build_options(options);
}
main :: () {}
"#,
    )
    .unwrap();
    let out = jai(&root, &["check", "main.jai"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("workspace argument conversion policy is already fixed"),
        "{stderr}"
    );
}

#[test]
fn child_workspace_overrides_cli_modes_before_native_emission() {
    let root = TestRoot::new("cli-workspace-overrides");
    fs::write(
        root.join("build.jai"),
        r#"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    if o.array_bounds_check != .OFF || get_host_build_options().null_pointer_check != .OFF
        compiler_report("expected unchecked invocation");
    o.output_executable_name = "sample.ll";
    o.output_type = .LLVM_IR;
    set_optimization(*o, .OPTIMIZED);
    o.array_bounds_check = .ALWAYS;
    o.null_pointer_check = .ON;
    o.emit_debug_info = .DEFAULT;
    o.llvm_options.code_gen_optimization_level = 0;
    set_build_options(o, w);
    add_build_file("sample.jai", w);
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("sample.jai"),
        r#"
#program_export "sample" sample :: (i: s64, x: *s64) -> s64 #c_call {
    a: [2]s64 = .[3,5];
    return a[i] + x.*;
}
"#,
    )
    .unwrap();
    for flag in ["-release", "--release"] {
        assert_success(&jai(&root, &["meta", "build.jai", flag]));
        let ir = fs::read_to_string(root.join("sample.ll")).unwrap();
        assert!(ir.contains(r#"!DISubprogram(name: "sample""#), "{flag}");
        assert!(ir.contains("isOptimized: false"), "{flag}");
        // Inspect the export, not unrelated guards in Runtime_Support.
        let alias = ir
            .lines()
            .find(|line| line.starts_with("@sample = alias "))
            .unwrap();
        let symbol = alias.split_whitespace().next_back().unwrap();
        let signature = format!("{symbol}(");
        let body = ir
            .split("\ndefine ")
            .find(|chunk| chunk.lines().next().unwrap().contains(&signature))
            .unwrap()
            .split_once("\n}")
            .unwrap()
            .0;
        assert!(
            body.contains("call void @__array_bounds_check_fail("),
            "{flag}: {body}"
        );
        assert!(
            body.contains("call void @__null_pointer_check_fail("),
            "{flag}: {body}"
        );
        assert!(
            !body.contains("call void @__arithmetic_overflow("),
            "{flag}: {body}"
        );
    }
}

#[test]
fn root_workspace_keeps_explicit_frame_policy_and_ir_dump() {
    for (flags, enabled) in [(&[][..], false), (&["-release"][..], true)] {
        let root = TestRoot::new("root-frame-pointer");
        fs::write(
            root.join("main.jai"),
            format!(
                r#"
#import "Compiler";
#run {{
    o := get_build_options();
    if o.enable_frame_pointers == {enabled} compiler_report("wrong invocation default");
    set_optimization(*o, .OPTIMIZED);
    if o.enable_frame_pointers compiler_report("optimized frame");
    set_optimization(*o, .DEBUG);
    if !o.enable_frame_pointers compiler_report("missing debug frame");
    o.enable_frame_pointers = {enabled};
    o.llvm_options.output_llvm_ir = true;
    set_build_options(o);
}}
main :: () {{}}
"#
            ),
        )
        .unwrap();
        let mut args = vec!["build", "main.jai"];
        args.extend_from_slice(flags);
        assert_success(&jai(&root, &args));
        let path = fs::read_dir(root.join("."))
            .unwrap()
            .map(Result::unwrap)
            .filter(|entry| entry.file_type().unwrap().is_dir())
            .map(|entry| entry.path().join("module.ll"))
            .find(|path| path.try_exists().unwrap())
            .expect("root workspace requested an IR dump");
        let ir = fs::read_to_string(path).unwrap();
        assert_eq!(ir.contains(r#""frame-pointer"="all""#), enabled);
    }
}

#[test]
fn child_workspace_tail_call_option_reaches_llvm() {
    let root = TestRoot::new("cli-workspace-llvm-options");
    for (enabled, output) in [(false, "disabled.ll"), (true, "enabled.ll")] {
        fs::write(
            root.join("build.jai"),
            format!(
                r##"
#import "Compiler";
#run {{
    child := compiler_create_workspace();
    opts := get_build_options(child);
    opts.output_type = .LLVM_IR;
    opts.output_executable_name = "{output}";
    opts.llvm_options.enable_tail_calls = {enabled};
    opts.disable_redzone = {enabled};
    opts.enable_frame_pointers = {enabled};
    set_build_options(opts, child);
    add_build_string("#program_export \"answer\" answer :: () -> s32 #c_call {{ return 42; }}", child);
}}
"##
            ),
        )
        .unwrap();
        assert_success(&jai(&root, &["meta", "build.jai"]));
        let ir = fs::read_to_string(root.join(output)).unwrap();
        assert_eq!(
            ir.contains(r#""frame-pointer"="all""#),
            enabled,
            "enable_frame_pointers={enabled}, {output}"
        );
        assert_eq!(
            ir.contains("noredzone"),
            enabled,
            "disable_redzone={enabled}, {output}"
        );
        assert_eq!(
            ir.contains(r#""disable-tail-calls"="true""#),
            !enabled,
            "enable_tail_calls={enabled}, {output}"
        );
    }
}

#[test]
fn explicit_compile_time_exit_stops_later_effects_in_each_command() {
    let root = TestRoot::new("cli-ctfe-exit");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
#run { print("before\n"); exit(17); print("same-block after\n"); }
#run print("later job\n");
main :: () { print("child\n"); }
"#,
    )
    .unwrap();
    for mode in [None, Some("build"), Some("run"), Some("meta")] {
        let args: Vec<_> = mode.into_iter().chain(["main.jai", "--quiet"]).collect();
        let out = jai(&root, &args);
        assert_eq!(out.status.code(), Some(17), "{out:?}");
        assert_eq!(out.stdout, b"before\n");
        assert!(out.stderr.is_empty(), "{out:?}");
        assert!(!root.join("main").try_exists().unwrap());
    }
    // `check` does not demand an arbitrary file-level #run. Its required
    // constant evaluation must still preserve an explicit process exit.
    fs::write(
        root.join("demand.jai"),
        r#"
#import "Basic";
forced :: () -> s32 { print("demanded\n"); exit(21); return 0; }
VALUE :: #run forced();
#assert VALUE == 0;
"#,
    )
    .unwrap();
    let out = jai(&root, &["check", "demand.jai", "--quiet"]);
    assert_eq!(out.status.code(), Some(21), "{out:?}");
    assert_eq!(out.stdout, b"demanded\n");
    assert!(out.stderr.is_empty(), "{out:?}");

    fs::write(
        root.join("high.jai"),
        "#import \"Basic\"; #run exit(200);\n",
    )
    .unwrap();
    let out = jai(&root, &["run", "high.jai", "--quiet"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("compile-time code exited with status 200")
    );
}

#[test]
fn wasm64_basic_exit_stops_compile_time_without_resolving_guest_imports() {
    let root = TestRoot::new("cli-wasm64-ctfe-exit");
    let args = ["build", "main.jai", "--target", "wasm64", "--quiet"];
    fs::write(
        root.join("main.jai"),
        r#"
Basic :: #import "Basic";
#run { Basic.print("before\n"); Basic.exit(17); Basic.print("after\n"); }
#run Basic.print("later job\n");
main :: () {}
"#,
    )
    .unwrap();
    let out = jai(&root, &args);
    assert_eq!(out.status.code(), Some(17), "{out:?}");
    assert_eq!(out.stdout, b"before\n");
    assert!(out.stderr.is_empty(), "{out:?}");
    assert!(!root.join("main.wasm").try_exists().unwrap());

    // The guest import name alone must not grant access to a host function.
    fs::write(
        root.join("main.jai"),
        "exit :: (status: s32) #foreign;\n#run exit(17);\nmain :: () {}\n",
    )
    .unwrap();
    let out = jai(&root, &args);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(
            "compile-time execution does not support calling the external procedure `exit`"
        ),
        "{out:?}"
    );
    assert!(!root.join("main.wasm").try_exists().unwrap());
}

#[test]
fn explicit_compile_time_exit_of_a_child_ends_the_entire_build() {
    let root = TestRoot::new("cli-nested-ctfe-exit");
    fs::write(
        root.join("child.jai"),
        r#"
#import "Basic";
#run { print("child before\n"); exit(23); }
#run print("child later\n");
main :: () { print("child runtime\n"); }
"#,
    )
    .unwrap();
    fs::write(
        root.join("other.jai"),
        r#"
#import "Basic";
#run print("sibling ran\n");
main :: () {}
"#,
    )
    .unwrap();
    let template = r#"
#import "Basic";
#import "Compiler";
#run {
    child := compiler_create_workspace();
    opts := get_build_options(child);
    opts.output_executable_name = "child";
    set_build_options(opts, child);
    add_build_file("child.jai", child);
    sibling := compiler_create_workspace();
    opts = get_build_options(sibling);
    opts.output_executable_name = "sibling";
    set_build_options(opts, sibling);
    add_build_file("other.jai", sibling);
    if WATCHED {
        compiler_begin_intercept(child, .SKIP_ALL);
        while true {
            m := compiler_wait_for_message();
            if !m || m.kind == .COMPLETE break;
        }
        compiler_end_intercept(child);
        print("parent resumed\n");
    }
}
"#;
    for watched in ["false", "true"] {
        fs::write(root.join("build.jai"), template.replace("WATCHED", watched)).unwrap();
        let out = jai(&root, &["run", "build.jai", "--quiet"]);
        assert_eq!(out.status.code(), Some(23), "{out:?}");
        assert_eq!(out.stdout, b"child before\n");
        assert!(out.stderr.is_empty(), "{out:?}");
        assert!(
            !root.join("child").try_exists().unwrap()
                && !root.join("sibling").try_exists().unwrap()
        );
    }
}

#[test]
fn explicit_zero_exit_after_publication_keeps_the_output_but_does_not_run_it() {
    let root = TestRoot::new("cli-ctfe-exit-after-publication");
    fs::write(
        root.join("build.jai"),
        r#"
#import "Compiler";
#import "Basic";
#run {
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.output_executable_name = "published";
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("main :: () -> s32 { return 53; }", w);
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost completion");
        if m.kind != .COMPLETE continue;
        if (cast(*Message_Complete)m).error_code != .NONE compiler_report("build failed");
        break;
    }
    compiler_end_intercept(w);
    print("published before exit\n");
    exit(0);
    print("parent continued\n");
}
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "build.jai", "--quiet"]);
    assert_success(&out);
    assert_eq!(out.stdout, b"published before exit\n");
    assert!(out.stderr.is_empty(), "{out:?}");
    assert_eq!(
        std::process::Command::new(root.join("published"))
            .status()
            .unwrap()
            .code(),
        Some(53)
    );
}

#[test]
fn no_output_build_honors_final_workspace_status() {
    let root = TestRoot::new("cli-no-output-status");
    let source = r#"
#import "Compiler";
#run {
    set_build_options_dc(.{do_output=false});
    compiler_set_workspace_status(.FAILED);
}
"#;
    fs::write(root.join("build.jai"), source).unwrap();
    let failed = jai(&root, &["build", "build.jai"]);
    assert_eq!(failed.status.code(), Some(1), "{failed:?}");
    assert!(String::from_utf8_lossy(&failed.stderr).contains("workspace marked failed"));
    fs::write(
        root.join("build.jai"),
        source.replace(".FAILED);", ".FAILED); compiler_set_workspace_status(.OK);"),
    )
    .unwrap();
    assert_success(&jai(&root, &["build", "build.jai"]));
}

#[test]
fn explicit_exit_preserves_completed_child_diagnostics() {
    let root = TestRoot::new("cli-exit-on-failed-child");
    fs::write(
        root.join("child.jai"),
        "main :: () { x := missing_child_value; }\n",
    )
    .unwrap();
    fs::write(
        root.join("build.jai"),
        r#"
#import "Basic";
#import "Compiler";
#run {
    child := compiler_create_workspace();
    compiler_begin_intercept(child,.SKIP_ALL);
    add_build_file("child.jai", child);
    while true {
        m := compiler_wait_for_message();
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(child);
    exit(17);
}
"#,
    )
    .unwrap();
    for flag in ["--quiet", "--diagnostics-jsonl-v1"] {
        let out = jai(&root, &["build", "build.jai", flag]);
        assert_eq!(out.status.code(), Some(17), "{out:?}");
        let stream = if flag == "--quiet" {
            &out.stderr
        } else {
            &out.stdout
        };
        let report = String::from_utf8_lossy(stream);
        assert_eq!(
            report
                .matches("undeclared name missing_child_value")
                .count(),
            1,
            "{report}"
        );
        assert!(report.contains("child.jai"), "{report}");
    }
}

#[test]
fn output_never_replaces_an_invocation_source() {
    let root = TestRoot::new("cli-output-input");
    let main = "#load \"part.jai\"; #import \"Local\"; main :: () {}";
    fs::create_dir_all(root.join("modules/Local")).unwrap();
    fs::write(root.join("modules/Local/module.jai"), "Item :: 1;").unwrap();
    fs::write(root.join("part.jai"), "Part :: 2;").unwrap();
    fs::write(root.join("app.jai"), "Helper :: 3;").unwrap();
    fs::write(root.join("app.jai.jai"), main).unwrap();
    super::directory_alias(&root, "modules/Local");
    // Windows derives app.jai.exe; keep the second .jai operand as its physical input.
    let default_output = super::host_executable("app.jai");
    #[cfg(windows)]
    fs::hard_link(root.join("app.jai"), root.join(&default_output)).unwrap();
    for (name, flags) in [
        ("app.jai.jai", &["-o", "app.jai.jai"][..]),
        ("part.jai", &["-o", "./part.jai"]),
        ("alias/module.jai", &["-o", "alias/module.jai"]),
        (default_output.as_str(), &["app.jai"]),
    ] {
        let bytes = fs::read(root.join(name)).unwrap();
        let out = jai(&root, &[&["app.jai.jai"][..], flags].concat());
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("overwrite an input"),
            "{out:?}"
        );
        assert_eq!(fs::read(root.join(name)).unwrap(), bytes);
    }
    for _ in 0..2 {
        assert_success(&jai(&root, &["app.jai.jai", "-o", "other.jai"]));
    }
}

#[test]
fn setup_output_cannot_replace_the_default_metaprogram_through_a_hard_link() {
    let root = TestRoot::new("cli-setup-output");
    let modules = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../modules"));
    let template = "Default_Metaprogram.jai";
    fs::copy(modules.join(template), root.join(template)).unwrap();
    fs::hard_link(root.join(template), root.join("output")).unwrap();
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.path())
        .env("JAI_MODULES_DIR", root.path())
        .arg("--modules-dir")
        .arg(modules)
        .args(["main.jai", "-no_check", "-add", "X :: 1;", "-o", "output"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("overwrite an input"),
        "{out:?}"
    );
    assert_eq!(
        fs::read(root.join("output")).unwrap(),
        fs::read(modules.join(template)).unwrap()
    );
}

#[test]
fn trace_preflight_precedes_guest_code() {
    let root = TestRoot::new("cli-trace-preflight");
    fs::write(
        root.join("build.jai"),
        "#import \"Basic\"; #run print(\"ran\");",
    )
    .unwrap();
    fs::write(root.join("trace.json"), "original").unwrap();
    let out = jai(&root, &["meta", "build.jai", "--trace", "trace.json"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("already exists"));
    assert_eq!(fs::read(root.join("trace.json")).unwrap(), b"original");
    fs::create_dir(root.join("dir.jai")).unwrap();
    let out = jai(&root, &["check", "dir.jai", "--trace", "new.json"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("is a directory"));
    assert!(!root.join("new.json").try_exists().unwrap());
}

#[test]
fn usage_distinguishes_typos_modes_channels_and_values() {
    let root = TestRoot::new("cli-usage");
    for (argv, phrase) in [
        (&[][..], "jai run main.jai"),
        (&["run"], "jai run main.jai"),
        (&["check", "-"], "not stdin"),
        (&["build", "+Audit", "main.jai"], "before `+Audit`"),
        (&["version"], "jai --version"),
        (&["init"], "unknown command"),
        (&["help", "chekc"], "did you mean `check`"),
        (&["--relase"], "did you mean `--release`"),
        (&["check", "--release"], "build option"),
        (&["check", "---", "meta", "mk"], "does not run"),
        (&["check", "--trace", "a", "--trace", "b"], "only once"),
        (&["--target=wasm64"], "--target wasm64"),
        (
            &["check", "-j", "nope"],
            "`-j` requires an integer from 1 to 255, not `nope`",
        ),
        (
            &["check", "--jobs", "-1"],
            "`--jobs` requires an integer from 1 to 255, not `-1`",
        ),
        (
            &["check", "--ctfe-timeout-ms", "--no-color"],
            "`--ctfe-timeout-ms` requires a nonnegative integer before `--no-color`",
        ),
        (&["-o", ""], "nonempty output"),
        (&["--trace", ""], "nonempty file"),
        (&["-meta", ""], "nonempty metaprogram"),
        (&["run", "args.jai", "-timings"], "did you mean `--timings`"),
        (&["run", "args.jai", "-count", "23"], "after `--`"),
    ] {
        let out = jai(&root, argv);
        assert_eq!(out.status.code(), Some(2), "{argv:?}: {out:?}");
        assert!(out.stdout.is_empty());
        let text = String::from_utf8_lossy(&out.stderr);
        assert!(text.starts_with("jai: Error: "), "{argv:?}: {text}");
        assert_eq!(text.lines().count(), 2, "{argv:?}: {text}");
        assert!(text.contains(phrase), "{argv:?}: {text}");
    }
    let root_help = jai(&root, &["--help"]);
    for alias in ["-h", "--help"] {
        let out = jai(&root, &["help", alias]);
        assert_success(&out);
        assert_eq!(out.stdout, root_help.stdout);
    }
}

#[test]
fn explicit_module_roots_follow_the_invocation_and_implicit_modules_follow_the_entry() {
    let root = TestRoot::new("cli-module-roots");
    for dir in ["extra", "src/extra", "modules", "src/modules"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    fs::write(root.join("extra/Explicit.jai"), "VALUE :: 1;").unwrap();
    fs::write(root.join("src/extra/Explicit.jai"), "VALUE :: 2;").unwrap();
    fs::write(root.join("modules/Local.jai"), "VALUE :: 3;").unwrap();
    fs::write(root.join("src/modules/Local.jai"), "VALUE :: 4;").unwrap();
    fs::write(
        root.join("src/main.jai"),
        r#"E :: #import "Explicit";
L :: #import "Local";
#run { #assert E.VALUE == 1 && L.VALUE == 4; }
"#,
    )
    .unwrap();
    for mode in ["check", "build"] {
        assert_success(&jai(&root, &[
            mode,
            "--modules-dir",
            "extra",
            "src/main.jai",
        ]));
    }
}

#[test]
fn module_operands_distinguish_files_and_optional_directories() {
    let root = TestRoot::new("cli-module-operand");
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    for path in ["main.jai", "-quiet"] {
        let out = jai(&root, &["check", "main.jai", "-import_dir", path]);
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("directory"));
    }
    let out = jai(&root, &[
        "check",
        "main.jai",
        "---",
        "import_dir",
        "generated",
    ]);
    assert_success(&out);
    assert!(String::from_utf8_lossy(&out.stderr).contains("does not exist"));
    fs::create_dir(root.join("-quiet")).unwrap();
    assert_success(&jai(&root, &[
        "check",
        "main.jai",
        "--modules-dir",
        "./-quiet",
    ]));
}

#[test]
fn missing_main_suggests_only_a_unique_compatible_program_procedure() {
    let root = TestRoot::new("cli-main-spelling");
    for (source, suggest) in [
        ("Main :: () {}", true),
        ("Main :: (n: int) {}", false),
        ("Main :: () {} MAIN :: () {}", false),
    ] {
        fs::write(root.join("capital.jai"), source).unwrap();
        let out = jai(&root, &["build", "capital.jai"]);
        assert_eq!(out.status.code(), Some(1));
        let text = String::from_utf8_lossy(&out.stderr);
        assert!(text.contains("no entry procedure named `main`"), "{text}");
        assert_eq!(text.contains("rename `Main` to `main`"), suggest, "{text}");
        if suggest {
            assert!(
                text.contains("capital.jai:1") && text.contains("^^^^"),
                "{text}"
            );
        }
    }
}

#[test]
fn delegated_output_cannot_replace_the_metaprogram() {
    let root = TestRoot::new("cli-workspace-output-input");
    let source = r#"#import "Compiler";
#run {
    w := compiler_create_workspace();
    options := get_build_options(w);
    options.output_executable_name = "build.jai";
    set_build_options(options, w);
    add_build_string("main :: () {}", w);
}"#;
    fs::write(root.join("build.jai"), source).unwrap();
    let out = jai(&root, &["meta", "build.jai"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("overwrite an input"),
        "{out:?}"
    );
    assert_eq!(fs::read_to_string(root.join("build.jai")).unwrap(), source);
}

#[test]
fn output_errors_explain_the_requested_destination() {
    let root = super::TestRoot::new("output-path-errors");
    super::fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    super::fs::write(root.join("plain"), "").unwrap();
    for (path, reason) in [
        ("plain/app", "not a directory"),
        (".", "output is a directory"),
    ] {
        let output = super::jai(&root, &["main.jai", "-o", path]);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(reason) && error.contains(path),
            "{error}"
        );
    }
}
