//! Exercise the hosted generator and the portable profiler through the stock compiler.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use jai_test_support::TestRoot;

use super::checked_stdout as checked;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}
fn cli() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_jai"))
}
struct Fixture(TestRoot);
impl Fixture {
    fn new(label: &str) -> Self {
        Self(TestRoot::new(label))
    }
    fn jai(&self, args: &[&str]) -> String {
        checked(
            Command::new(cli())
                .current_dir(&self.0)
                .env("JAI_MODULES_DIR", root().join("modules"))
                .args(args)
                .args(["-j", "1", "-quiet", "-no_color"]),
        )
    }
    fn write(&self, file: &str, text: &str) {
        fs::write(self.0.join(file), text).unwrap();
    }
}
fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}
const PROFILE: &str = r###"I :: #import "Iprof";
#import "Basic";
tick: int;
clock :: () -> int { return tick; }
probe :: () -> s32 {
    p: I.Profiler; p.clock = clock; defer I.reset(*p);
    tick = 0;
    I.begin_zone("outer", *p);
    tick = 2;
    I.begin_zone("outer", *p); tick = 5; I.end_zone(*p);
    tick = 6;
    I.scoped_zone("leaf", *p, #code { tick = 10; });
    tick = 11;
    I.begin_zone("leaf", *p); tick = 12; I.end_zone(*p);
    tick = 20; I.end_zone(*p);
    I.update(*p);
    rows := I.get_report(*p);
    if rows.count != 3 || rows[0].self_ns != 12 || rows[0].inclusive_ns != 20 return 1;
    if rows[1].parent != 0 || rows[1].self_ns != 3 || rows[1].calls != 1 return 2;
    if rows[2].parent != 0 || rows[2].self_ns != 5 || rows[2].calls != 2 return 3;
    for rows if it.inclusive_ns < it.self_ns return 4;
    report := I.create_report(*p); defer free(report.data);
    if report != "zone: inclusive ns | self ns | calls\nouter: 20 | 12 | 1\n  outer: 3 | 3 | 1\n  leaf: 5 | 5 | 2\n" return 5;
    I.begin_zone("outer", *p); tick = 30; I.end_zone(*p); I.update(*p, 0.5);
    rows = I.get_report(*p);
    if p.frames != 2 || rows[0].ema_inclusive_ns != 15 || rows[0].ema_self_ns != 11 return 6;
    if rows[2].calls != 0 || rows[2].ema_calls != 1 return 7;
    I.reset(*p);
    if p.frames != 0 || p.zones.count != 0 || !p.clock return 8;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 {
    #if OS == .LINUX {
        I.profile_block("native", #code {});
        I.update();
        defer I.reset();
        if I.get_report()[0].calls != 1 return 9;
    }
    return probe();
}
#if OS == .WASM {
 Default :: #import "Default_Allocator";
 #program_export "exercise"
 exercise :: () -> s32 #c_call { c: #Context; c.allocator.proc = Default.allocator_proc; push_context c {return probe();} }
}
"###;
#[test]
fn autorun_launches_the_published_executable_once() {
    let scratch = Fixture::new("autorun");
    scratch.write(
        "main.jai",
        r#"#import "Basic"; main :: () { print("default child\n"); }"#,
    );
    let output = scratch.jai(&["main.jai", "+Autorun", "---"]);
    assert_eq!(output, "default child\n");
    assert!(scratch.0.join("main").metadata().unwrap().is_file());

    scratch.write(
        "main.jai",
        r#"#import "Basic"; main :: () { print("named child\n"); }"#,
    );
    let output = scratch.jai(&["main.jai", "+Autorun", "---", "-o", "named child"]);
    assert_eq!(output, "named child\n");
    assert!(scratch.0.join("named child").metadata().unwrap().is_file());
}

const BUILD_PROFILE: &str = r###"C :: #import "Compiler";
I :: #import "Iprof";
#run {
    w := C.compiler_create_workspace("Profile target");
    options := C.get_build_options(w);
    options.output_executable_name = "profiled-child";
    options.output_path = ".";
    C.set_build_options(options, w);
    C.set_build_options_dc(.{do_output=true}, w);
    plugin := I.get_plugin(); plugin.workspace = w;
    if !plugin.init(plugin, .[]) C.compiler_report("Iprof failed initialization");
    defer plugin.shutdown(plugin);
    C.compiler_begin_intercept(w);
    C.add_build_string("main :: () -> s32 { return 42; }", w);
    while true {
        m := C.compiler_wait_for_message();
        if m.workspace != w continue;
        plugin.message(plugin, m);
        if m.kind == .COMPLETE {
            if (cast(*C.Message_Complete) m).error_code != .NONE C.compiler_report("profiled child failed");
            break;
        }
    }
    C.compiler_end_intercept(w);
    plugin.finish(plugin);
}
main :: () {}
"###;
#[test]
fn timed_zones_on_host_ctfe_and_guest() {
    let f = Fixture::new("zones");
    f.write("main.jai", PROFILE);
    f.jai(&["run", "main.jai"]);
    f.jai(&["check", "main.jai", "-target", "linux-arm64"]);
    for flags in [&[][..], &["-release"][..]] {
        let mut args = vec!["build", "main.jai", "-target", "wasm64", "-o", "main.wasm"];
        args.extend(flags);
        f.jai(&args);
        let host = root().join("crates/jai_driver_test_support/tests/wasm_host/env.wat");
        let result = checked(
            Command::new("wasmtime")
                .current_dir(&f.0)
                .args(["run", "-W", "memory64=y", "--preload"])
                .arg(format!("env={}", host.display()))
                .args(["--invoke", "exercise", "main.wasm"]),
        );
        assert_eq!(result.trim(), "0");
    }
}
#[test]
fn plugin_times_a_real_child_workspace() {
    let f = Fixture::new("plugin");
    f.write("build.jai", BUILD_PROFILE);
    // `check` has no publisher. The plugin must observe a real child build.
    let result = f.jai(&["build", "build.jai"]);
    let mut lines = result.lines();
    for phase in [
        "Iprof build profile",
        "workspace: ",
        "  after ALL_TARGET_CODE_BUILT: ",
        "  after PRE_WRITE_EXECUTABLE: ",
        "  after POST_WRITE_EXECUTABLE: ",
    ] {
        assert!(lines.any(|line| line.starts_with(phase)), "{result}");
    }
    let child = Command::new(f.0.join("profiled-child"))
        .current_dir(&f.0)
        .status()
        .unwrap();
    assert_eq!(child.code(), Some(42));
}

#[test]
fn generated_output_preserves_failed_builders_and_segmented_line_endings() {
    let scratch = Fixture::new("output-final-newline");
    let source = root().join("modules/Bindings_Generator/tests/output_final_newline.jai");
    let output = scratch.0.join("publish");
    scratch.jai(&[
        "run",
        "-no_cwd",
        source.to_str().unwrap(),
        "-o",
        output.to_str().unwrap(),
    ]);
    assert!(
        scratch
            .0
            .join("final-newline.jai")
            .metadata()
            .unwrap()
            .is_file()
    );
}

fn check_binding_fixture(name: &str, expected: &str) {
    let scratch = Fixture::new(name);
    let source = root()
        .join("modules/Bindings_Generator/tests")
        .join(format!("{name}.jai"));
    let output = scratch.0.join(name);
    let compiled = scratch.jai(&[
        "build",
        source.to_str().unwrap(),
        "-o",
        output.to_str().unwrap(),
    ]);
    assert_eq!(compiled, expected);
    let native = checked(Command::new(output).current_dir(&scratch.0));
    assert_eq!(native, compiled);
}

#[test]
fn callback_observation_preserves_saved_edits_and_reachable_edges() {
    check_binding_fixture("visitor_observation", "callback edits retained\n");
}

#[test]
fn binding_maps_preserve_ownership_across_growth_failure_and_reuse() {
    check_binding_fixture("maps_test", "binding maps passed\n");
}

#[test]
fn staged_body_owners_follow_final_roots_in_order() {
    check_binding_fixture("body_owner_placement", "body owner placement passed\n");
}

const GENERATE: &str = r###"
#import "Basic";
#import "Bindings_Generator";
label: [80] u8;
saved: *Declaration;
edit_saved :: (d: *Declaration,parent: *Declaration) -> Declaration_Visit_Result {
    if d.name == "First" saved = d;
    if d.name == "Second" {
        label[0] = #char "R";
        saved.output_name = string.{1,label.data};
    }
    if d.name == "Third" label[0] = #char "X";
    return .RECURSE;
}
visit :: (d: *Declaration,parent: *Declaration) -> Declaration_Visit_Result {
    if d.name == "ForceConflict" d.output_name = "Existing";
    if d.kind == .TYPEDEF && d.name.count < 78 {
        label[0] = #char "T"; memcpy(label.data+1, d.name.data, d.name.count);
        d.output_name = string.{d.name.count+1,label.data};
    }
    return .RECURSE;
}
main :: () {
 o: Generate_Bindings_Options;
 args := get_command_line_arguments(); defer array_free(args);
 if args.count == 2 o.visitor = edit_saved; // default, unrestricted text lifetime
 else { o.visitor = visit; o.visitor_text_lifetime = .DECLARATION_LOCAL; }
 o.log_summary=true; o.strip_flags=0; o.add_generator_command=false; o.use_host_system_include_fallback=false;
 array_add(*o.source_files,"header.hpp");
 if !generate_bindings(o,"generated.jai") exit(1);
}
"###;

#[test]
fn flattened_scopes_reusable_visitor_text_and_unresolved_libraries() {
    let f = Fixture::new("bindings");
    f.write("gen.jai", GENERATE);
    f.jai(&["build", "gen.jai", "-o", "gen"]);
    let generate = || {
        Command::new(f.0.join("gen"))
            .current_dir(&f.0)
            .output()
            .unwrap()
    };
    f.write(
        "header.hpp",
        r#"
struct A_Item { int taken; int context; int _context; };
struct A { struct Item { int x; }; Item p; enum { READY=4 } state; union { int i; float f; } u; };
struct B { struct Item { double x; }; Item p; enum { READY=7 } state; struct { int i; } u; };
"#,
    );
    let out = generate();
    assert!(out.status.success(), "{}", text(&out));
    f.write(
        "use.jai",
        r#"#load "generated.jai";
main :: () -> s32 {
 a:A; b:B; a.p.x = 2; b.p.x = 1.5; a.state = .READY; b.state = .READY;
 a.u.i = 3; b.u.i = 6; existing: A_Item; existing.taken = 1;
 return a.p.x + cast(s32)b.p.x + cast(s32)a.state - cast(s32)b.state + a.u.i - b.u.i + 3;
}"#,
    );
    f.jai(&["run", "use.jai"]);
    let original = fs::read(f.0.join("generated.jai")).unwrap();
    for (decl, symbol) in [
        ("extern \"C\" int no_library(int);", "no_library"),
        ("extern int missing_global;", "missing_global"),
    ] {
        f.write("header.hpp", decl);
        let out = generate();
        assert!(!out.status.success());
        assert!(
            text(&out).contains(&format!("no foreign library resolved for symbol {symbol}")),
            "{}",
            text(&out)
        );
        assert_eq!(fs::read(f.0.join("generated.jai")).unwrap(), original);
    }
    f.write(
        "header.hpp",
        "struct Existing { int a; }; struct ForceConflict { int b; };",
    );
    let out = generate();
    assert!(
        !out.status.success() && text(&out).contains("conflicting output name Existing"),
        "{}",
        text(&out)
    );
    assert_eq!(fs::read(f.0.join("generated.jai")).unwrap(), original);
    f.write(
        "header.hpp",
        "typedef int First; typedef int Second; typedef int Third;",
    );
    checked(
        Command::new(f.0.join("gen"))
            .current_dir(&f.0)
            .arg("unrestricted"),
    );
    assert!(
        fs::read_to_string(f.0.join("generated.jai"))
            .unwrap()
            .contains("R :: s32;")
    );
    // Looking up Buffer reaches Cmd through the callback before the outer
    // typedef visit returns. Every reference must point at the placed alias.
    f.write(
        "header.hpp",
        r#"
typedef struct Buffer_t Buffer;
typedef struct Cmd_t Cmd;
typedef void (*Callback)(const Cmd* cmd);
struct Cmd_t { Callback cb; };
struct Buffer_t { Cmd* data; };
"#,
    );
    let out = generate();
    assert!(out.status.success(), "{}", text(&out));
    f.write(
        "use.jai",
        r#"#load "generated.jai";
seen: bool;
observe :: (cmd: *TCmd) #c_call { seen = cmd.cb != null; }
main :: () -> s32 {
    cmd: TCmd;
    buffer: TBuffer;
    cmd.cb = observe;
    buffer.data = *cmd;
    buffer.data.cb(*cmd);
    if !seen return 1;
    return 0;
}
"#,
    );
    f.jai(&["run", "use.jai"]);

    let mut work = Vec::new();
    for n in [256, 512] {
        let mut header = String::new();
        for i in 0..n {
            writeln!(header, "typedef int Value{i};").unwrap();
        }
        f.write("header.hpp", &header);
        let out = generate();
        assert!(out.status.success(), "{}", text(&out));
        let log = text(&out);
        let count: usize = log
            .split_once(" declaration text visits.")
            .unwrap()
            .0
            .split_whitespace()
            .next_back()
            .unwrap()
            .parse()
            .unwrap();
        assert!(count >= n);
        work.push(count);
        let generated = fs::read_to_string(f.0.join("generated.jai")).unwrap();
        for i in 0..n {
            assert!(
                generated.contains(&format!("TValue{i} :: s32;")),
                "missing renamed typedef {i}"
            );
        }
    }
    assert!(
        work[1] <= 2 * work[0] + 4,
        "doubling declarations took {work:?} text visits"
    );
}
fn run_existing_recipe(script: &str) {
    checked(
        Command::new("bash")
            .arg(root().join("modules/Bindings_Generator/tests").join(script))
            .arg(cli())
            .env("JAI_MODULES_DIR", root().join("modules")),
    );
}

#[test]
fn library_symbols_elf_and_archive_controls() {
    let scratch = Fixture::new("library-symbols");
    let source = root().join("modules/Bindings_Generator/tests/library_symbols_controls.jai");
    let output = scratch.0.join("controls");
    let stdout = scratch.jai(&[
        "run",
        "-no_cwd",
        source.to_str().unwrap(),
        "-o",
        output.to_str().unwrap(),
    ]);
    assert_eq!(stdout, "library symbol reader controls passed\n");
}

#[test]
fn library_symbols_windows_and_macos_providers() {
    let scratch = Fixture::new("native-symbols");
    let stdout = checked(
        Command::new("bash")
            .current_dir(&scratch.0)
            .arg(root().join("modules/Bindings_Generator/tests/native_symbols.sh"))
            .arg(cli())
            .env("JAI_MODULES_DIR", root().join("modules")),
    );
    assert!(
        stdout
            .lines()
            .any(|line| line == "native library providers passed"),
        "{stdout}"
    );
}

#[test]
fn cpp_constructor_defaults_call_the_native_provider() {
    run_existing_recipe("run_cpp_defaults.sh");
}
#[test]
fn existing_cpp_provider_edges() {
    run_existing_recipe("provider_edges/run.sh");
}
#[test]
fn existing_native_binding_recipe() {
    run_existing_recipe("run_recipe.sh");
}

#[test]
fn full_and_short_bindings_match_the_fixture_and_call_c() {
    checked(
        Command::new("python3")
            .arg(root().join("tools/run_binding_fixture.py"))
            .arg(cli())
            .env("JAI_MODULES_DIR", root().join("modules")),
    );
}

#[test]
fn plot_bindings_resolve_two_archives_on_both_linux_targets() {
    run_existing_recipe("run_plot.sh");
}
