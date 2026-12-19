//! Verify source locations on actual executables and assembly listings.

#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::path::Path;
use std::process::Command;

use jai_test_support::{TestRoot, require_llvm_tool, resolve_external_tool};

fn checked_output(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{command:?}: {}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    String::from_utf8(output.stdout).unwrap()
}

fn build(source: &Path, binary: &Path, target: &str, flags: &[&str]) {
    let modules = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules");
    checked_output(
        Command::new(env!("CARGO_BIN_EXE_jai"))
            .args(["build", "--target", target, "--modules-dir"])
            .arg(modules)
            .arg(source)
            .arg("-o")
            .arg(binary)
            .args(flags),
    );
}

#[test]
fn next_steps_over_both_guards_and_the_checked_store() {
    let root = TestRoot::new("debug-checked-store");
    let source = root.join("guard.jai");
    fs::write(
        &source,
        r#"probe :: (index: int, amount: int) -> int {
    counts: [6]int;
    if index >= 0 {
        counts[index] += amount;
    }
    total := counts[index];
    return total;
}
main :: () -> s32 {
    if probe(4, 7) == 7 return 0;
    return 1;
}
"#,
    )
    .unwrap();
    let binary = root.join("debug");
    build(&source, &binary, "linux-x64", &[]);
    let gdb = resolve_external_tool("gdb").expect("GDB is required");
    let state = checked_output(
        Command::new(gdb)
            .env("LC_ALL", "C")
            .args([
                "--batch",
                "-nx",
                "-q",
                "-iex",
                "set auto-load off",
                "-iex",
                "set debuginfod enabled off",
                "-ex",
                "set disable-randomization off",
                "-ex",
                "break guard.jai:4",
                "-ex",
                "run",
                "-ex",
                "disable 1",
                "-ex",
                "print counts",
                "-ex",
                "next",
                "-ex",
                "frame",
                "-ex",
                "print counts",
            ])
            .arg(&binary),
    );
    assert!(
        state.lines().any(|line| line.ends_with("guard.jai:6")),
        "{state}"
    );
    assert!(
        state.contains("$1 = {0, 0, 0, 0, 0, 0}") && state.contains("$2 = {0, 0, 0, 0, 7, 0}"),
        "{state}"
    );
}

#[test]
fn native_debug_indirect_parameter_tracks_reassignment_across_call() {
    let root = TestRoot::new("debug-indirect-parameter");
    let source = root.join("param.jai");
    fs::write(
        &source,
        r#"consume :: (s: string) -> int { return s.count; }
probe :: (text: string) -> int {
    text = "longer";
    n := consume(text);
    return n;
}
main :: () -> s32 { return cast(s32) probe("old"); }
"#,
    )
    .unwrap();
    let binary = root.join("debug");
    build(&source, &binary, "linux-x64", &[]);
    let gdb = resolve_external_tool("gdb").expect("GDB is required");
    let length = r#"printf "length=%d\n", text.count"#;
    let state = checked_output(
        Command::new(gdb)
            .env("LC_ALL", "C")
            .args([
                "--batch",
                "-nx",
                "-q",
                "-iex",
                "set auto-load off",
                "-iex",
                "set debuginfod enabled off",
                "-ex",
                "set disable-randomization off",
                "-ex",
                "break probe",
                "-ex",
                "run",
                "-ex",
                length,
                "-ex",
                "next",
                "-ex",
                "next",
                "-ex",
                "frame",
                "-ex",
                length,
            ])
            .arg(&binary),
    );
    assert!(
        state.lines().any(|line| line.ends_with("param.jai:5")),
        "{state}"
    );
    let lengths = state
        .lines()
        .filter(|s| s.starts_with("length="))
        .collect::<Vec<_>>();
    assert_eq!(lengths, ["length=3", "length=6"], "{state}");
}

#[test]
fn native_debug_custom_for_uses_caller_bindings_only_in_inserted_body() {
    let root = TestRoot::new("debug-custom-for");
    let source = root.join("custom.jai");
    fs::write(&source, include_bytes!("debug_custom_for.jai")).unwrap();
    let binary = root.join("debug");
    build(&source, &binary, "linux-x64", &["-g", "-j", "1"]);
    checked_output(&mut Command::new(&binary));
    let gdb = resolve_external_tool("gdb").expect("GDB is required");
    let state = checked_output(
        Command::new(gdb)
            .env("LC_ALL", "C")
            .args([
                "--batch",
                "-nx",
                "-q",
                "-iex",
                "set auto-load off",
                "-iex",
                "set debuginfod enabled off",
                "-ex",
                "set disable-randomization off",
                "-ex",
                "break custom.jai:13",
                "-ex",
                "run",
                "-ex",
                "info locals",
                "-ex",
                r#"printf "item=%d,%d\n", score, ordinal"#,
                "-ex",
                "continue",
                "-ex",
                "info locals",
                "-ex",
                r#"printf "item=%d,%d\n", score, ordinal"#,
                "-ex",
                "tbreak custom.jai:14",
                "-ex",
                "continue",
                "-ex",
                "info locals",
                "-ex",
                "continue",
            ])
            .arg(&binary),
    );
    let items = state
        .lines()
        .filter(|s| s.starts_with("item="))
        .collect::<Vec<_>>();
    assert_eq!(items, ["item=10,0", "item=20,1"], "{state}");
    assert!(
        !state.contains("cursor = ") && !state.contains("it_index = "),
        "{state}"
    );
    let after = state.split_once("item=20,1").unwrap().1;
    assert!(
        after.contains("total = 31")
            && !after.contains("score = ")
            && !after.contains("ordinal = "),
        "{state}"
    );
}

fn debug_probe(root: &Path) -> std::path::PathBuf {
    let source = root.join("debug_probe.jai");
    fs::write(&source, include_bytes!("debug_probe.jai")).unwrap();
    source
}

#[test]
fn clean_cli_debug_modes_emit_valid_elf_with_source_and_typed_locals() {
    let root = TestRoot::new("clean-dwarf");
    let source = debug_probe(&root);
    let dwarf = require_llvm_tool("llvm-dwarfdump");
    let readelf = require_llvm_tool("llvm-readelf");
    for (name, flags) in [
        ("default", &[][..]),
        ("debug", &["-g"][..]),
        ("release", &["-release"][..]),
        ("release_debug", &["-release_debug"][..]),
    ] {
        let binary = root.join(name);
        build(&source, &binary, "linux-x64", flags);
        checked_output(&mut Command::new(&binary));
        assert!(!fs::read_dir(root.path()).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .as_encoded_bytes()
                .starts_with(b".jai-source-")
        }));
        let sections = checked_output(Command::new(&readelf).args(["-SW"]).arg(&binary));
        assert!(
            !sections.contains(".debug_gdb_scripts") && !sections.contains(".debug_names"),
            "{name}: {sections}"
        );
        for section in [".debug_info", ".debug_line"] {
            assert_eq!(
                sections.contains(section),
                name != "release",
                "{name}: {section}"
            );
        }
        if name == "release" {
            continue;
        }
        let optimized = name == "release_debug";
        checked_output(Command::new(&dwarf).arg("--verify").arg(&binary));
        let lines = checked_output(Command::new(&dwarf).arg("--debug-line").arg(&binary));
        assert!(lines.contains("debug_probe.jai"));
        let inspect = checked_output(
            Command::new(&dwarf)
                .args(["--name=inspect", "--show-children"])
                .arg(&binary),
        );
        for tag in [
            "DW_TAG_subprogram",
            "DW_TAG_formal_parameter",
            "DW_TAG_variable",
        ] {
            assert!(inspect.contains(tag), "{name}: {inspect}");
        }
        for name in [
            "input", "local", "pair", "text", "fixed", "view", "mode", "nested",
        ] {
            assert!(inspect.contains(&format!("(\"{name}\")")), "{inspect}");
        }
        for ty in ["Pair", "string", "s64[3]", "[] s64", "Mode"] {
            assert!(inspect.contains(&format!("\"{ty}\"")), "{inspect}");
        }
        // The small source call is really inlined, not just labeled optimized.
        assert_eq!(inspect.contains("DW_INL_inlined"), optimized, "{inspect}");
        let quiet = checked_output(Command::new(&dwarf).arg("--name=quiet_leaf").arg(&binary));
        assert!(!quiet.contains("DW_TAG_"), "#no_debug: {quiet}");
    }
}

#[test]
fn no_debug_suppresses_anonymous_procedure_dwarf() {
    let root = TestRoot::new("debug-anonymous-procedures");
    let source = root.join("arrows.jai");
    fs::write(
        &source,
        r#"main :: () -> s32 {
    visible := (n: int) -> int #no_context => n + 1;
    quiet := (n: int) -> int #no_context #no_debug => n + 2;
    generic: (int) -> int = (n: $T) => n + 3;
    generic_quiet: (int) -> int = (n: $T) #no_debug => n + 4;
    quiet_braced := (n: int) -> int #no_context #no_debug { return n + 5; };
    if visible(41) != 42 || quiet(40) != 42 || generic(39) != 42 return 1;
    if generic_quiet(38) != 42 || quiet_braced(37) != 42 return 2;
    return 0;
}
"#,
    )
    .unwrap();
    let binary = root.join("debug");
    build(&source, &binary, "linux-x64", &["-g"]);
    checked_output(&mut Command::new(&binary));
    let dwarf = checked_output(
        Command::new(require_llvm_tool("llvm-dwarfdump"))
            .arg("--name=<anonymous>")
            .arg(&binary),
    );
    assert_eq!(dwarf.matches("DW_TAG_subprogram").count(), 2, "{dwarf}");
    for line in [2, 4] {
        assert!(
            dwarf.contains(&format!("DW_AT_decl_line\t({line})")),
            "{dwarf}"
        );
    }
}

#[test]
fn optimized_print_context_has_valid_linked_dwarf() {
    use jai_link::ExecutionHost;
    use jai_semantic_model::Target;

    let root = TestRoot::new("debug-print-context");
    let source = root.join("main.jai");
    fs::write(
        &source,
        r#"#import "Basic";
report :: no_inline () -> int {
    return print("reading=%\n", 1.25);
}
#add_context option := 0;
main :: () -> s32 {
    if report() != 13 return 1;
    context.print_style.default_format_float = .{trailing_width = 1};
    if report() != 12 return 2;
    context.print_style.default_format_float = .{decimal_separator_character = #char ","};
    if report() != 13 return 3;
    return 0;
}
"#,
    )
    .unwrap();
    let dwarf = require_llvm_tool("llvm-dwarfdump");
    let compiler = Path::new(env!("CARGO_BIN_EXE_jai"));
    let distribution = jai_base::CompilerDistribution::from_executable(compiler).unwrap();
    for target in [Target::LinuxX64, Target::LinuxArm64] {
        let binary = root.join(target.name());
        build(&source, &binary, target.name(), &[
            "--release",
            "-g",
            "-j",
            "1",
        ]);
        checked_output(Command::new(&dwarf).arg("--verify").arg(&binary));
        let host = ExecutionHost::resolve_published(&binary, target, &distribution).unwrap();
        assert_eq!(
            checked_output(&mut host.command(&binary)),
            "reading=1.25\nreading=1.3\nreading=1,25\n",
            "{}",
            target.name()
        );
    }
}

#[test]
fn optimized_entry_retains_inlined_main_without_an_authored_call_site() {
    let root = TestRoot::new("inlined-main");
    let source = root.join("inlined_main.jai");
    fs::write(
        &source,
        r#"#import "Basic";
main :: () {
    print("Hello!\n");
}
"#,
    )
    .unwrap();
    let dwarf = require_llvm_tool("llvm-dwarfdump");
    for (target, output) in [("linux-x64", "native"), ("wasm64", "entry.wasm")] {
        let binary = root.join(output);
        build(&source, &binary, target, &["--release", "-g"]);
        checked_output(Command::new(&dwarf).arg("--verify").arg(&binary));
        let entry = checked_output(
            Command::new(&dwarf)
                .args(["--name=__jai_entry_point", "--show-children"])
                .arg(&binary),
        );
        // The wrapper itself can inline into runtime startup. Its out-of-line
        // copy may also survive in the debug info as dead code.
        let mut tags = entry.split("DW_TAG_");
        let wrapper = tags
            .find(|tag| tag.starts_with("subprogram") && tag.contains("\"__jai_entry_point\""))
            .unwrap_or_else(|| panic!("{target}: missing entry: {entry}"));
        assert!(wrapper.contains("DW_AT_artificial"), "{entry}");
        assert!(!wrapper.contains("DW_AT_decl_line"), "{entry}");
        let main = tags
            .find(|tag| {
                tag.starts_with("inlined_subroutine")
                    && tag.contains("\"main\"")
                    && !tag.contains("dead code")
            })
            .unwrap_or_else(|| panic!("{target}: missing live inlined main: {entry}"));
        assert!(main.contains("inlined_main.jai"), "{entry}");
        assert!(
            main.lines()
                .any(|line| line.contains("DW_AT_call_line") && line.ends_with("(0)")),
            "{entry}"
        );
    }
}

#[test]
fn optimized_inline_call_sites_retain_byte_columns() {
    let root = TestRoot::new("inline-columns");
    let source = root.join("inline_columns.jai");
    fs::write(
        &source,
        r#"#import "Basic";

emit :: inline (text: string) {
    print(text);
}

relay :: inline (text: string) {
    emit(
        text);
}

#program_export probe :: no_inline () {
    re\    lay("café\n"); relay("tea\n");
}

main :: () {
    probe();
}
"#,
    )
    .unwrap();
    let binary = root.join("app");
    build(&source, &binary, "linux-x64", &[
        "--release",
        "-g",
        "-j",
        "1",
    ]);
    assert_eq!(checked_output(&mut Command::new(&binary)), "café\ntea\n");
    let dwarf = require_llvm_tool("llvm-dwarfdump");
    checked_output(Command::new(&dwarf).arg("--verify").arg(&binary));
    let probe = checked_output(
        Command::new(dwarf)
            .args(["--name=probe", "--show-children"])
            .arg(&binary),
    );
    // The multiline call begins at `emit`, not its argument. Both `relay` calls
    // start on line 13: the first at `re`, the second after the escape's five
    // authored bytes and the extra UTF-8 byte in `café`.
    for (name, line, expected_columns) in [("emit", 8, [5, 5]), ("relay", 13, [5, 28])] {
        let origin = format!("\"{name}\"");
        let call_line = format!("({line})");
        let mut columns = Vec::new();
        for tag in probe
            .split("DW_TAG_")
            .filter(|tag| tag.starts_with("inlined_subroutine") && tag.contains(&origin))
        {
            let attribute = |name| {
                tag.lines()
                    .find_map(|line| line.trim_start().strip_prefix(name))
                    .unwrap_or_else(|| panic!("missing {name}: {probe}"))
                    .trim()
            };
            assert!(attribute("DW_AT_call_file").ends_with("/inline_columns.jai\")"));
            assert_eq!(attribute("DW_AT_call_line"), call_line, "{probe}");
            let column = attribute("DW_AT_call_column")
                .trim_matches(['(', ')'])
                .parse::<u32>()
                .unwrap();
            columns.push(column);
        }
        columns.sort_unstable();
        assert_eq!(columns, expected_columns, "{probe}");
    }
}

#[test]
fn release_assembly_maps_inlined_print_to_the_nearest_authored_call() {
    let root = TestRoot::new("assembly-inline");
    let source = root.join("main.jai");
    let modules = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules");
    for program in [
        r#"#import "Basic";
main :: () {
    print("Hello!\n");
}"#,
        r#"#import "Basic";
greet :: inline () {
    print("Hello!\n");
}
main :: () { greet(); }"#,
    ] {
        fs::write(&source, program).unwrap();
        for target in ["linux-x64", "wasm64"] {
            let raw = checked_output(
                Command::new(env!("CARGO_BIN_EXE_jai"))
                    .args(["inspect", "asm"])
                    .arg(&source)
                    .args([
                        "-j",
                        "1",
                        "--target",
                        target,
                        "--release",
                        "-g",
                        "--quiet",
                        "--jsonl-v1",
                        "--modules-dir",
                    ])
                    .arg(&modules),
            );
            let listing: serde_json::Value = serde_json::from_str(&raw).unwrap();
            let rows = listing["functions"][0]["lines"].as_array().unwrap();
            assert!(
                rows.iter()
                    .any(|row| row[0] == 3 && row[1].as_str().unwrap().starts_with("call")),
                "{raw}"
            );
            assert!(rows.iter().any(|row| row[0] == 0), "{raw}");
        }
    }
}

#[test]
fn debug_build_reports_only_generated_source_companions() {
    let root = TestRoot::new("debug-generated");
    let body = "main :: () -> s32 { return 7; }";
    fs::write(
        root.join("build.jai"),
        format!(
            r#"#import "Compiler";
#run {{
    child := compiler_create_workspace();
    add_build_string("{body}", child);
    set_build_options_dc(.{{do_output=false}});
}}
"#
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.path())
        .env_remove("JAI_MODULES_DIR")
        .args(["build.jai", "-o", "app"])
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    let sources = stderr
        .lines()
        .filter_map(|line| line.strip_prefix("Debug source: "))
        .collect::<Vec<_>>();
    assert_eq!(sources.len(), 1, "{stderr}");
    assert_eq!(fs::read_to_string(sources[0]).unwrap(), body);
}

#[test]
fn wasm64_debug_names_survive_the_final_link() {
    let root = TestRoot::new("clean-wasm-dwarf");
    let binary = root.join("debug.wasm");
    build(&debug_probe(&root), &binary, "wasm64", &[]);
    let dwarf = require_llvm_tool("llvm-dwarfdump");
    checked_output(Command::new(&dwarf).arg("--verify").arg(&binary));
    let inspect = checked_output(Command::new(dwarf).arg("--name=inspect").arg(binary));
    assert!(inspect.contains("DW_TAG_subprogram"), "{inspect}");
    assert!(inspect.contains("debug_probe.jai"), "{inspect}");
}

#[test]
fn native_globals_have_authored_types_and_live_storage() {
    let root = TestRoot::new("native-global-dwarf");
    let source = root.join("debug_globals.jai");
    fs::write(&source, include_bytes!("debug_globals.jai")).unwrap();
    fs::write(
        root.join("debug_global_state.jai"),
        include_bytes!("debug_global_state.jai"),
    )
    .unwrap();
    let dwarf = require_llvm_tool("llvm-dwarfdump");
    let debug = root.join("globals");
    let release_debug = root.join("globals-optimized");
    for (binary, flag) in [(&debug, "-g"), (&release_debug, "-release_debug")] {
        build(&source, binary, "linux-x64", &[flag]);
        checked_output(&mut Command::new(binary));
        checked_output(Command::new(&dwarf).arg("--verify").arg(binary));
        for (name, line, ty) in [
            ("snake", 6, "Snake[256]"),
            ("pause", 7, "bool"),
            ("fruit", 10, "Food"),
            ("framesCounter", 11, "s32"),
            ("mode", 12, "Mode"),
        ] {
            let die = checked_output(
                Command::new(&dwarf)
                    .arg(format!("--name={name}"))
                    .arg(binary),
            );
            assert_eq!(die.matches("DW_TAG_variable").count(), 1, "{flag}: {die}");
            for expected in [
                format!("\"{name}\""),
                "debug_global_state.jai\"".to_owned(),
                format!("({line})"),
                format!("\"{ty}\""),
                "DW_AT_location".to_owned(),
            ] {
                assert!(die.contains(&expected), "{flag}: missing {expected}: {die}");
            }
            assert!(!die.contains("DW_AT_external"), "{flag}: {die}");
        }
    }

    let gdb = resolve_external_tool("gdb").expect("GDB is required");
    let state = checked_output(
        Command::new(gdb)
            .env("LC_ALL", "C")
            .args([
                "--batch",
                "-nx",
                "-q",
                "-iex",
                "set auto-load off",
                "-iex",
                "set debuginfod enabled off",
                "-ex",
                "set disable-randomization off",
                "-ex",
                "break debug_global_state.jai:20",
                "-ex",
                "run",
                "-ex",
                "ptype snake[0]",
                "-ex",
                "print snake[0]",
                "-ex",
                "print fruit",
                "-ex",
                "print framesCounter",
                "-ex",
                "print pause",
                "-ex",
                "print mode",
            ])
            .arg(&debug),
    );
    for expected in [
        "debug_global_state.jai:20",
        "type = struct Snake",
        "$1 = {x = 21, y = -9}",
        "$2 = {x = 19}",
        "$3 = 19",
        "$4 = true",
        "$5 = ON",
    ] {
        assert!(state.contains(expected), "missing {expected}:\n{state}");
    }
}

#[test]
fn file_private_globals_follow_the_stopped_frame() {
    let root = TestRoot::new("private-global-dwarf");
    let source = root.join("main.jai");
    fs::write(
        &source,
        r#"#import "Basic";
#load "a.jai";
#load "b.jai";
main :: () {
    a := read_a();
    b := read_b();
    print("%,%\n", a, b);
}
"#,
    )
    .unwrap();
    for (file, value) in [("a", 3), ("b", 14)] {
        fs::write(
            root.join(format!("{file}.jai")),
            format!(
                "#scope_file
same: s32 = {value};
#scope_module
read_{file} :: () -> s32 {{
    same += 2;
    return same;
}}
"
            ),
        )
        .unwrap();
    }
    let dwarf = require_llvm_tool("llvm-dwarfdump");
    let gdb = resolve_external_tool("gdb").expect("GDB is required");
    for jobs in ["1", "3"] {
        let binary = root.join(format!("globals-{jobs}"));
        build(&source, &binary, "linux-x64", &["-g", "-j", jobs]);
        assert_eq!(checked_output(&mut Command::new(&binary)), "5,16\n");
        checked_output(Command::new(&dwarf).arg("--verify").arg(&binary));
        let mut command = Command::new(&gdb);
        command.env("LC_ALL", "C").args([
            "--batch",
            "-nx",
            "-q",
            "-iex",
            "set auto-load off",
            "-iex",
            "set debuginfod enabled off",
            "-ex",
            "set disable-randomization off",
            "-ex",
            &format!("break {}:6", root.join("a.jai").display()),
            "-ex",
            "break b.jai:6",
        ]);
        for action in ["run", "continue"] {
            command.args([
                "-ex",
                action,
                "-ex",
                r#"printf "values=%d,%d,%d\n", same, 'a.jai'::same, 'b.jai'::same"#,
            ]);
        }
        let state = checked_output(command.arg(&binary));
        let values = state
            .lines()
            .filter(|s| s.starts_with("values="))
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            ["values=5,5,14", "values=16,5,16"],
            "-j {jobs}: {state}"
        );
    }
}

#[test]
fn native_debug_for_bindings_follow_lexical_scope_and_cursor_writes() {
    let root = TestRoot::new("debug-for-bindings");
    let source = root.join("debug_for_bindings.jai");
    fs::write(&source, include_bytes!("debug_for_bindings.jai")).unwrap();
    let binary = root.join("debug");
    build(&source, &binary, "linux-x64", &["-g", "-j", "1"]);
    checked_output(&mut Command::new(&binary));

    let gdb = resolve_external_tool("gdb").expect("GDB is required");
    let mut command = Command::new(gdb);
    command.env("LC_ALL", "C").args([
        "--batch",
        "-nx",
        "-q",
        "-iex",
        "set auto-load off",
        "-iex",
        "set debuginfod enabled off",
        "-ex",
        "set disable-randomization off",
    ]);
    for (line, action, expression) in [
        (9, "run", r#"printf "range=%d\n", cursor"#),
        (11, "continue", r#"printf "range steered=%d\n", cursor"#),
        (
            14,
            "continue",
            r#"printf "array reverse=%d,%d\n", cursor, slot_index"#,
        ),
        (
            16,
            "continue",
            r#"printf "array steered=%d,%d\n", cursor, slot_index"#,
        ),
        (18, "continue", r#"printf "after nested=%d\n", cursor"#),
        (21, "continue", r#"printf "implicit=%d\n", it"#),
        (22, "continue", r#"printf "after loops=%d\n", cursor"#),
        (
            27,
            "continue",
            r#"printf "alias=%d,%d,%d\n", word.count, &word == &names[idx], marker"#,
        ),
        (
            27,
            "continue",
            r#"printf "alias=%d,%d,%d\n", word.count, &word == &names[idx], marker"#,
        ),
    ] {
        command.args([
            "-ex",
            &format!("tbreak debug_for_bindings.jai:{line}"),
            "-ex",
            action,
            "-ex",
            expression,
        ]);
        if matches!(line, 18 | 21 | 22) {
            command.args(["-ex", "info locals"]);
        }
    }
    let state = checked_output(command.args(["-ex", "continue"]).arg(&binary));
    // Batch GDB can continue and exit successfully after an expression error.
    let observed = state
        .lines()
        .filter(|s| {
            ["range", "array", "after", "implicit", "alias="]
                .iter()
                .any(|&prefix| s.starts_with(prefix))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        observed,
        [
            "range=1",
            "range steered=3",
            "array reverse=40,2",
            "array steered=40,1",
            "after nested=3",
            "implicit=5",
            "after loops=99",
            "alias=3,1,30",
            "alias=4,1,41",
        ],
        "{state}"
    );
    let (_, after_nested) = state.split_once("after nested=3\n").unwrap();
    assert!(!after_nested.contains("slot_index ="), "{state}");
    let (_, implicit) = state.split_once("implicit=5\n").unwrap();
    let (implicit, after_loops) = implicit.split_once("after loops=99\n").unwrap();
    assert!(!implicit.contains("it_index ="), "{state}");
    assert!(after_loops.contains("cursor = 99"), "{state}");
    for binding in ["it", "it_index"] {
        assert!(
            !after_loops
                .lines()
                .any(|line| line.starts_with(&format!("{binding} ="))),
            "{binding} escaped the loop:\n{state}"
        );
    }
}

#[test]
fn debug_link_preserves_valid_dwarf_for_live_and_discarded_roundeven_calls() {
    let source = r#"peer :: #library "extra.o";
answer :: () -> s32 #foreign peer;
main :: () -> s32 { return answer() - 42; }
"#;
    for (name, result, live) in [
        ("discarded", "42", false),
        ("live", "(int)rounded(41.5)", true),
    ] {
        let root = TestRoot::new(name);
        let binary = root.join(name);
        let case = root.join("case.jai");
        fs::write(&case, source).unwrap();
        fs::write(
            root.join("extra.c"),
            format!(
                "extern double roundeven(double);\n\
                 double rounded(double x) {{ return roundeven(x); }}\n\
                 int answer(void) {{ return {result}; }}\n"
            ),
        )
        .unwrap();
        checked_output(
            Command::new(require_llvm_tool("clang"))
                .current_dir(root.path())
                // Keep the call to rounded even with an optimizing host wrapper.
                .args([
                    "-O0",
                    "-fno-builtin",
                    "-ffunction-sections",
                    "-c",
                    "extra.c",
                ]),
        );
        build(&case, &binary, "linux-x64", &["-g", "-j", "1"]);
        checked_output(&mut Command::new(&binary));
        let symbols = checked_output(Command::new(require_llvm_tool("llvm-nm")).arg(&binary));
        for (symbol, expected) in [("answer", true), ("rounded", live), ("roundeven", live)] {
            assert_eq!(
                symbols
                    .lines()
                    .any(|line| line.split_whitespace().last() == Some(symbol)),
                expected,
                "{name}: {symbol}"
            );
        }
        let dwarf = require_llvm_tool("llvm-dwarfdump");
        checked_output(Command::new(&dwarf).arg("--verify").arg(&binary));
        let helper = checked_output(Command::new(&dwarf).arg("--name=roundeven").arg(&binary));
        assert_eq!(helper.contains("DW_AT_low_pc"), live, "{name}: {helper}");
    }
}

#[test]
fn debug_runtime_honors_archive_export_exclusions() {
    let root = TestRoot::new("debug-runtime-exports");
    let source = root.join("main.jai");
    let archive = Path::new(env!("CARGO_STATICLIB_FILE_JAI_RUNTIME_STATICLIB"))
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    for (name, flags) in [
        ("export", String::new()),
        ("hide", format!(r#", "--exclude-libs={archive}""#)),
    ] {
        let binary = root.join(name);
        fs::write(
            &source,
            format!(
                r#"#import "Compiler";
#run {{
    o := get_build_options();
    o.additional_linker_arguments = .["-E"{flags}];
    set_build_options(o);
}}
main :: () {{}}
"#
            ),
        )
        .unwrap();
        build(&source, &binary, "linux-x64", &["-g", "-j", "1"]);
        let exports = checked_output(
            Command::new(require_llvm_tool("llvm-nm"))
                .arg("-D")
                .arg(&binary),
        );
        assert_eq!(
            exports
                .lines()
                .any(|line| line.ends_with(" jai_runtime_hosted_argc")),
            name == "export",
            "{exports}"
        );
    }
}
