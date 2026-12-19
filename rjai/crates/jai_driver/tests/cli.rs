//! The primary installed command owns these stream and publication contracts.

use std::fs;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

#[path = "cli/assembly.rs"]
mod assembly;
#[path = "cli/automatic_check.rs"]
mod automatic_check;
#[path = "cli/basic_assert_cli.rs"]
mod basic_assert_cli;
#[path = "cli/c_variadics.rs"]
mod c_variadics;
#[path = "cli/checks.rs"]
mod checks;
#[path = "cli/codegen.rs"]
mod codegen;
#[path = "cli/compiler_meta.rs"]
mod compiler_meta;
#[path = "cli/context_startup.rs"]
mod context_startup;
#[path = "cli/core_basic.rs"]
mod core_basic;
#[path = "cli/ctfe_threads.rs"]
mod ctfe_threads;
#[path = "cli/elsewhere.rs"]
mod elsewhere;
#[path = "cli/eval.rs"]
mod eval;
#[path = "cli/inspect.rs"]
mod inspect;
#[path = "cli/leak_reports.rs"]
mod leak_reports;
#[path = "cli/lifecycle.rs"]
mod lifecycle;
#[path = "cli/module_paths.rs"]
mod module_paths;
#[path = "cli/srgb_cli.rs"]
mod srgb_cli;
#[path = "cli/target_configuration.rs"]
mod target_configuration;
#[path = "cli/values_and_abi.rs"]
mod values_and_abi;

#[cfg(unix)]
use std::os::unix::fs::{symlink as symlink_dir, symlink as symlink_file};
#[cfg(windows)]
use std::os::windows::fs::{symlink_dir, symlink_file};

// Keep real symlinks wherever supported. A junction still redirects lookup
// by name (including a file created later), unlike a hard link to input.jai.
#[cfg(windows)]
fn junction_if_unprivileged(root: &TestRoot, target: &str, error: std::io::Error) {
    use windows_sys::Win32::Foundation::ERROR_PRIVILEGE_NOT_HELD;

    if error.raw_os_error() != Some(ERROR_PRIVILEGE_NOT_HELD as i32) {
        panic!("cannot create test symlink: {error}");
    }
    // Only fixed fixture paths enter cmd's command line, never the temp path.
    let target = match target {
        "." => ".",
        "modules/Local" => r"modules\Local",
        _ => panic!("unexpected junction target {target}"),
    };
    assert_success(
        &Command::new("cmd.exe")
            .current_dir(root)
            .args(["/d", "/c", "mklink", "/J", "alias", target])
            .output()
            .unwrap(),
    );
    assert_eq!(
        root.join("alias").canonicalize().unwrap(),
        root.join(target).canonicalize().unwrap()
    );
}

fn directory_alias(root: &TestRoot, target: &str) {
    let result = symlink_dir(target, root.join("alias"));
    #[cfg(unix)]
    result.unwrap();
    #[cfg(windows)]
    if let Err(error) = result {
        junction_if_unprivileged(root, target, error);
    }
}

fn source_alias(root: &TestRoot, target: &str) -> String {
    let result = symlink_file(target, root.join("alias.jai"));
    #[cfg(unix)]
    result.unwrap();
    #[cfg(windows)]
    if let Err(error) = result {
        junction_if_unprivileged(root, ".", error);
        return format!("alias/{target}");
    }
    "alias.jai".into()
}

fn host_executable(stem: &str) -> String {
    format!("{stem}{}", std::env::consts::EXE_SUFFIX)
}

fn run_jai(source: &str, label: &str) -> Output {
    let root = TestRoot::new(label);
    fs::write(root.join("main.jai"), source).unwrap();
    jai(&root, &["run", "main.jai", "-quiet"])
}

fn jai(root: &TestRoot, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .args(args)
        .output()
        .unwrap()
}

fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn basic_hello_runs_with_exact_output() {
    let root = TestRoot::new("clean-cli-hello");
    fs::create_dir(root.join("project")).unwrap();
    fs::write(
        root.join("project/main.jai"),
        "#import \"Basic\";\nmain :: () { print(\"Hello, World!\\n\"); }\n",
    )
    .unwrap();
    let check = jai(&root, &[
        "check",
        "project/main.jai",
        "--jobs",
        "1",
        "--no-color",
    ]);
    assert_success(&check);
    assert!(check.stdout.is_empty());
    assert!(check.stderr.is_empty());
    let run = jai(&root, &[
        "run",
        "project/main.jai",
        "-exe",
        &host_executable("hello"),
        "-quiet",
        "-j",
        "1",
    ]);
    assert_success(&run);
    assert_eq!(run.stdout, b"Hello, World!\n");
    assert!(run.stderr.is_empty());
    assert!(
        fs::metadata(root.join(host_executable("project/hello")))
            .unwrap()
            .is_file()
    );
}

#[test]
fn run_adds_all_sources_relative_to_the_invocation_directory() {
    let root = TestRoot::new("clean-cli-multiple-sources");
    fs::create_dir(root.join("project")).unwrap();
    fs::write(
        root.join("project/main.jai"),
        r#"#import "Basic";
main :: () { print("%\n", answer()); }"#,
    )
    .unwrap();
    fs::write(
        root.join("helper.jai"),
        "answer :: () -> int { return 42; }",
    )
    .unwrap();
    let output = jai(&root, &["run", "project/main.jai", "helper.jai", "-quiet"]);
    assert_success(&output);
    assert_eq!(output.stdout, b"42\n");
    assert!(
        root.join(host_executable("project/main"))
            .metadata()
            .unwrap()
            .is_file()
    );
}

#[test]
fn multi_source_script_observes_its_operands_once_without_needing_main() {
    let root = TestRoot::new("cli-multiple-script");
    fs::write(
        root.join("script.jai"),
        r#"#import "Basic";
#import "Compiler";
#run {
    files, strings := compiler_get_source_files();
    assert(files.count == 2 && files[0] == "script.jai" && files[1] == "helper.jai");
    print("%\n", answer());
}"#,
    )
    .unwrap();
    fs::write(
        root.join("helper.jai"),
        "answer :: () -> int { return 42; }",
    )
    .unwrap();
    let output = jai(&root, &["script.jai", "helper.jai"]);
    assert_success(&output);
    assert_eq!(output.stdout, b"42\n");
    assert!(output.stderr.is_empty());
}

#[test]
fn multi_source_build_reports_one_graph_and_honors_workspace_output() {
    let root = TestRoot::new("cli-multiple-delivery");
    fs::create_dir_all(root.join("project/bin")).unwrap();
    fs::write(
        root.join("project/app.jai"),
        r#"#import "Compiler";
#run { set_build_options_dc(.{output_path="bin", output_executable_name="custom"}); }
main :: () {}"#,
    )
    .unwrap();
    fs::write(root.join("helper.jai"), "helper :: 42;").unwrap();
    let output = jai(&root, &[
        "build",
        "project/app.jai",
        "helper.jai",
        "--dump-deps",
    ]);
    assert_success(&output);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout)
            .matches("digraph ")
            .count(),
        1
    );
    assert!(
        fs::metadata(root.join(host_executable("project/bin/custom")))
            .unwrap()
            .is_file()
    );
}

#[test]
fn add_rejects_an_assignment_instead_of_running_with_an_unchanged_constant() {
    let root = TestRoot::new("cli-add-assignment");
    fs::write(root.join("main.jai"), "DEBUG :: false; main :: () {}").unwrap();
    let output = jai(&root, &["run", "main.jai", "-add", "DEBUG = true"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("assignment is not allowed at file scope"),
        "{error}"
    );
    assert!(error.contains("DEBUG = true"), "{error}");
}

#[test]
fn default_setup_keeps_the_output_name_relative_for_directory_overrides() {
    let root = TestRoot::new("cli-setup-directory");
    fs::create_dir_all(root.join("project/bin")).unwrap();
    fs::write(
        root.join("project/app.jai"),
        r#"#import "Compiler";
#run { set_build_options_dc(.{output_path="bin"}); }
main :: () -> s32 { return VALUE; }"#,
    )
    .unwrap();
    let output = jai(&root, &["build", "project/app.jai", "-add", "VALUE :: 5;"]);
    assert_success(&output);
    assert!(
        fs::metadata(root.join(host_executable("project/bin/app")))
            .unwrap()
            .is_file()
    );
}

#[test]
fn setup_directives_are_relative_to_the_initial_build_directory() {
    let root = TestRoot::new("cli-setup-load");
    fs::create_dir(root.join("project")).unwrap();
    fs::write(
        root.join("project/app.jai"),
        "main :: () -> s32 { return VALUE; }",
    )
    .unwrap();
    fs::write(root.join("values.jai"), "VALUE :: 12;").unwrap();
    fs::write(root.join("project/values.jai"), "VALUE :: 25;").unwrap();
    for (flags, code) in [(&[][..], 25), (&["-no_cwd"], 12)] {
        let args = &[
            "run",
            "project/app.jai",
            "-add",
            r#"#load "values.jai";"#,
            "-run",
            r#"Local :: #import,file "values.jai"; #assert Local.VALUE == VALUE;"#,
        ][..];
        let out = jai(&root, &[args, flags].concat());
        assert_eq!(out.status.code(), Some(code), "{out:?}");
    }
}

#[test]
fn multi_source_trace_collision_does_not_create_the_output() {
    let root = TestRoot::new("cli-multiple-trace");
    fs::write(root.join("main.jai"), "main :: () {}").unwrap();
    fs::write(root.join("helper.jai"), "helper :: 42;").unwrap();
    let output = jai(&root, &[
        "build",
        "main.jai",
        "helper.jai",
        "--trace",
        &host_executable("main"),
    ]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("trace path must differ"));
    assert_eq!(
        fs::metadata(root.join(host_executable("main")))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound
    );
}

#[test]
fn analysis_uses_the_build_directory_without_rebasing_compiler_paths() {
    let root = TestRoot::new("analysis-cwd");
    fs::create_dir(root.join("src")).unwrap();
    fs::create_dir(root.join("imports")).unwrap();
    fs::write(root.join("imports/Settings.jai"), r#"KEY :: "settings";"#).unwrap();
    fs::write(root.join("src/settings"), "project").unwrap();
    fs::write(root.join("settings"), "caller").unwrap();
    fs::write(
        root.join("src/main.jai"),
        r#"#import "Basic";
#import "File";
#import "Settings";
#run {
    data, ok := read_entire_file(KEY);
    assert(ok);
    print("selected:%\n", data);
}
main :: () {}"#,
    )
    .unwrap();
    for command in [
        ["check", "src/main.jai", "--diagnostics-jsonl-v1"].as_slice(),
        &["inspect", "expand", "src/main.jai"],
    ] {
        for (flags, expected) in [
            (vec![], "selected:project"),
            (vec!["-no_cwd"], "selected:caller"),
        ] {
            let mut args = command.to_vec();
            args.extend(["--modules-dir", "imports"]);
            args.extend(flags);
            let output = jai(&root, &args);
            assert_success(&output);
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(
                stderr.lines().any(|line| line == expected),
                "{args:?}: {stderr}"
            );
        }
    }
}

#[test]
fn default_build_and_child_share_entry_directory_unless_disabled() {
    let root = TestRoot::new("clean-cli-cwd");
    fs::create_dir(root.join("project")).unwrap();
    fs::write(
        root.join("project/main.jai"),
        r#"#import "Basic";
#run { print("%\n", get_working_directory()); }
main :: () { print("%\n", get_working_directory()); }"#,
    )
    .unwrap();
    for (flags, directory) in [(vec!["-no_cwd"], "."), (vec![], "project")] {
        let mut args = vec!["run", "project/main.jai", "-quiet"];
        args.extend(flags);
        let output = jai(&root, &args);
        assert_success(&output);
        let cwd = root.join(directory).canonicalize().unwrap();
        #[cfg(unix)]
        assert_eq!(
            output.stdout,
            format!("{0}\n{0}\n", cwd.display()).as_bytes()
        );
        #[cfg(windows)]
        {
            let stdout = String::from_utf8(output.stdout).unwrap();
            let dirs: Vec<_> = stdout.split_terminator('\n').collect();
            assert!(stdout.ends_with('\n'));
            assert_eq!(dirs.len(), 2);
            assert_eq!(dirs[0], dirs[1]);
            // GetCurrentDirectoryW does not add canonicalize's verbatim prefix.
            assert!(std::path::Path::new(dirs[0]).is_absolute());
            assert_eq!(fs::canonicalize(dirs[0]).unwrap(), cwd);
        }
    }
}

#[test]
#[cfg(all(windows, target_env = "msvc"))]
fn windows_hosted_arguments_are_terminated_wtf8() {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;

    let root = TestRoot::new("windows-argv");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
main :: () -> s32 {
    args := get_command_line_arguments();
    if args.count != 6 || args[0].count == 0 return 1;
    if __command_line_arguments.data[6] != null return 2;
    for args {
        if it.data == null || it.data[it.count] != 0 return 3;
    }
    if args[1] != "" || args[2] != "a space" || args[3] != "say \"hi\"" return 4;
    if args[4] != "日本語é😀" return 5;
    last := args[5];
    if last.count != 7 || last[0] != 0xed || last[1] != 0xa0 || last[2] != 0x80 return 6;
    if last[3] != 0x2d || last[4] != 0xed || last[5] != 0xbf || last[6] != 0xbf return 7;
    return 42;
}
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["main.jai", "-o", "wide.exe", "-quiet"]));
    assert!(!root.join("wide.lib").try_exists().unwrap());
    let run = Command::new(root.join("wide.exe"))
        .args(["", "a space", "say \"hi\"", "日本語é😀"])
        .arg(OsString::from_wide(&[0xD800, 0x2D, 0xDFFF]))
        .output()
        .unwrap();
    assert_eq!(run.status.code(), Some(42), "{run:?}");
}

#[test]
fn runner_keeps_compiler_and_program_arguments_separate() {
    let root = TestRoot::new("clean-cli-runner-arguments");
    fs::write(
        root.join("runner.jai"),
        r#"
#import "Basic";
#import "Compiler";
#run {
    all := get_toplevel_command_line();
    hosted := get_command_line_arguments();
    user, system := compiler_get_command_line_arguments();
    compile_time := get_build_options().compile_time_command_line;
    assert(all.count == 4 && all[1] == "runner.jai" && all[2] == "-quiet" && all[3] == "");
    assert(hosted.count == all.count);
    for all assert(hosted[it_index] == it);
    assert(user.count == 0 && compile_time.count == 0);
    assert(system.count == 1 && system[0] == "-quiet");
    print("compiled once\n");
}
main :: () {
    args := get_command_line_arguments();
    assert(args.count == 3 && args[1] == "" && args[2] == "-quiet");
    assert(__command_line_arguments.count == 3 && __command_line_arguments[2] == args[2].data);
    assert(context.temporary_storage.size == TEMPORARY_STORAGE_SIZE);
    __command_line_arguments.count = 1;
    assert(get_command_line_arguments().count == 1);
    print("ran once\n");
}
"#,
    )
    .unwrap();
    let built = jai(&root, &["runner.jai", "-quiet", ""]);
    assert_success(&built);
    assert_eq!(built.stdout, b"compiled once\n");

    let run = jai(&root, &[
        "run",
        "runner.jai",
        "-quiet",
        "",
        "--",
        "",
        "-quiet",
    ]);
    assert_success(&run);
    assert_eq!(run.stdout, b"compiled once\nran once\n");

    // A second source is legal. Missing input and malformed arguments are
    // different failures; neither may execute the first source's #run.
    let missing = jai(&root, &["runner.jai", "other.jai"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(missing.stdout.is_empty());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("other.jai"));
    let invalid = jai(&root, &["runner.jai", "other.txt"]);
    assert!(invalid.stdout.is_empty());
    assert_eq!(invalid.status.code(), Some(2));
}

#[test]
fn direct_compiler_arguments_start_after_the_separator() {
    let root = TestRoot::new("clean-cli-compile-time-arguments");
    fs::write(
        root.join("args.jai"),
        r#"
#import "Basic";
#import "Compiler";
#run {
    user, system := compiler_get_command_line_arguments();
    args := get_build_options().compile_time_command_line;
    assert(user.count == 2 && user[0] == "" && user[1] == "-quiet");
    assert(system.count == 0 && args.count == user.count);
    for user assert(args[it_index] == it);
}
"#,
    )
    .unwrap();
    for mode in [None, Some("build"), Some("check")] {
        let args: Vec<_> = mode
            .into_iter()
            .chain(["args.jai", "--", "", "-quiet"])
            .collect();
        assert_success(&jai(&root, &args));
    }
}

#[test]
fn no_output_runs_compile_time_once_and_never_uses_a_stale_executable() {
    let root = TestRoot::new("clean-cli-no-output");
    for (name, action, main) in [
        ("script.jai", "", ""),
        (
            "disabled.jai",
            "set_build_options_dc(.{do_output=false});",
            "main :: () { print(\"must not run\\n\"); }",
        ),
        (
            "no_output.jai",
            "opts := get_build_options(); opts.output_type = .NO_OUTPUT; set_build_options(opts);",
            "main :: () { print(\"must not run\\n\"); }",
        ),
    ] {
        fs::write(
            root.join(name),
            format!("#import \"Basic\";\n#import \"Compiler\";\n#run {{ {action} print(\"compiled once\\n\"); }}\n{main}\n"),
        )
        .unwrap();
        let executable = root.join(host_executable(name.strip_suffix(".jai").unwrap()));
        fs::write(&executable, b"stale artifact").unwrap();
        for mode in [None, Some("build"), Some("check"), Some("run")] {
            let args: Vec<_> = mode.into_iter().chain([name]).collect();
            let output = jai(&root, &args);
            if mode == Some("run") {
                assert_eq!(output.status.code(), Some(1), "{output:?}");
                assert!(
                    String::from_utf8_lossy(&output.stderr)
                        .contains("produced no executable to run")
                );
            } else {
                assert_success(&output);
                assert!(output.stderr.is_empty());
            }
            assert_eq!(output.stdout, b"compiled once\n");
            assert_eq!(fs::read(&executable).unwrap(), b"stale artifact");
        }
    }
    fs::write(root.join("missing.jai"), "not_main :: () {}\n").unwrap();
    for mode in ["build", "run"] {
        let output = jai(&root, &[mode, "missing.jai"]);
        assert_eq!(output.status.code(), Some(1));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("no entry procedure named `main`")
        );
    }
}

fn build_abi_peer(root: &TestRoot, source: &str, flags: &[&str]) {
    let clang = jai_test_support::require_llvm_tool("clang");
    let ar = jai_test_support::require_llvm_tool("llvm-ar");
    assert_success(
        &Command::new(clang)
            .current_dir(root.join("."))
            .args(flags)
            .args(["-c", source, "-o", "peer.o"])
            .output()
            .unwrap(),
    );
    assert_success(
        &Command::new(ar)
            .current_dir(root.join("."))
            .args(["rcs", "libpeer.a", "peer.o"])
            .output()
            .unwrap(),
    );
}

#[test]
fn generated_library_paths_link_after_relocation() {
    let root = TestRoot::new("bindings-paths");
    let (search, prefix, archive) = if cfg!(windows) {
        (r"工具A dir\native", "SDK 路径\\", "peer.lib")
    } else {
        ("工具A dir/\"native\"", "SDK \"路径\"/", "libpeer.a")
    };
    fs::write(root.join("peer.h"), "int peer_triple(int x);\n").unwrap();
    fs::write(
        root.join("peer.c"),
        "#include \"peer.h\"\nint peer_triple(int x) { return 3 * x; }\n",
    )
    .unwrap();
    build_abi_peer(&root, "peer.c", &[]);
    let directory = root.join(search);
    fs::create_dir_all(&directory).unwrap();
    fs::rename(root.join("libpeer.a"), directory.join(archive)).unwrap();
    fs::write(
        root.join("generate.jai"),
        format!(
            r#"#import "Basic";
#import "Bindings_Generator";
main :: () {{
    opts: Generate_Bindings_Options;
    opts.use_host_system_include_fallback = false;
    opts.add_generator_command = false;
    opts.generated_library_path_prefix = {prefix:?};
    array_add(*opts.source_files, "peer.h");
    array_add(*opts.libraries, .{{identifier = "peer", filename = "{archive}"}});
    array_add(*opts.library_search_paths, {search:?});
    if !generate_bindings(opts, "generated.jai") exit(1);
}}
"#
        ),
    )
    .unwrap();
    let run = |source: &str| {
        let output = jai(&root, &["run", source, "-quiet", "-j", "1"]);
        assert_success(&output);
        output.stdout
    };
    run("generate.jai");

    // Neither the launch directory nor the entry source should resolve the peer.
    let bindings = root.join("bindings");
    let installed = bindings.join(prefix).join(search);
    fs::create_dir_all(&installed).unwrap();
    fs::rename(root.join("generated.jai"), bindings.join("generated.jai")).unwrap();
    fs::rename(directory.join(archive), installed.join(archive)).unwrap();
    fs::write(
        root.join("client.jai"),
        r#"#import "Basic";
#load "bindings/generated.jai";
main :: () { print("binding: %", peer_triple(19)); }
"#,
    )
    .unwrap();
    assert_eq!(run("client.jai"), b"binding: 57");
}

#[test]
fn nested_cpp_method_and_vtable_receive_the_explicit_object() {
    let root = TestRoot::new("cpp-method");
    fs::write(
        root.join("peer.cpp"),
        r"
struct Peer {
    int value;
    Peer(int n);
    virtual int read(int delta);
};
Peer::Peer(int n) : value(n) {}
int Peer::read(int delta) { return value + delta; }
",
    )
    .unwrap();
    build_abi_peer(&root, "peer.cpp", &["-fno-rtti"]);
    fs::write(
        root.join("main.jai"),
        r#"
peer :: #library "libpeer.a";
Peer :: struct {
    vtable: *Table;
    value: s32;
    Constructor :: (this: *Peer, n: s32) -> void #cpp_method #foreign peer "_ZN4PeerC1Ei";
}
Table :: struct { read: (this: *Peer, delta: s32) -> s32 #cpp_method; }
main :: () -> s32 {
    obj: Peer = ---;
    Peer.Constructor(*obj, 40);
    return obj.vtable.read(*obj, 2) - 42;
}
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["run", "main.jai", "-quiet"]));
}

#[test]
fn cpp_method_rejects_jai_context_and_unsupported_result_abi() {
    let root = TestRoot::new("cpp-method-mismatch");
    for (source, message) in [
        (
            "ordinary :: (this: *s32) {}\n\
             call :: (f: #type (this: *s32) #cpp_method) {}\n\
             main :: () { call(ordinary); }",
            "argument 1 cannot convert",
        ),
        (
            "Result :: struct { n: s32; }\n\
             read :: (this: *s32) -> Result #cpp_method #cpp_return_type_is_non_pod #foreign;",
            "C++ non-POD returns are not supported",
        ),
    ] {
        fs::write(root.join("main.jai"), source).unwrap();
        let check = jai(&root, &["check", "main.jai", "--no-color"]);
        assert_eq!(check.status.code(), Some(1), "{check:?}");
        assert!(
            String::from_utf8_lossy(&check.stderr).contains(message),
            "{check:?}"
        );
    }
}

#[test]
fn c_variadic_promotions_and_aggregate_results_match_a_c_peer() {
    let root = TestRoot::new("clean-cli-foreign-abi");
    fs::write(root.join("peer.c"), include_bytes!("foreign_abi.c")).unwrap();
    fs::write(root.join("main.jai"), include_bytes!("foreign_abi.jai")).unwrap();
    build_abi_peer(&root, "peer.c", &[]);
    let run = jai(&root, &[
        "run", "main.jai", "-o", "ffi", "-quiet", "-j", "1",
    ]);
    assert_success(&run);
    assert_eq!(run.stdout, b"C ABI ok\n");
}

#[test]
fn foreign_callback_requires_an_exact_c_signature() {
    let root = TestRoot::new("foreign-callback-mismatch");
    for expected in [
        "(*s8) -> *void #c_call",
        "(*u8) -> *u8 #c_call",
        "(*u8, ..Any) -> *void #c_call",
        "(*u8) -> *void #no_context",
        "(*u8) -> *void",
    ] {
        let source = format!(
            "resolve :: (name: *u8) -> *void #foreign;\n\
             use_callback :: (fn: #type {expected}) {{}}\n\
             main :: () {{ use_callback(resolve); }}"
        );
        fs::write(root.join("main.jai"), source).unwrap();
        let check = jai(&root, &["check", "main.jai", "--no-color"]);
        assert_eq!(check.status.code(), Some(1), "{expected}: {check:?}");
        assert!(
            String::from_utf8_lossy(&check.stderr).contains("argument 1 cannot convert"),
            "{expected}: {check:?}"
        );
    }
}

#[test]
fn joined_identifiers_bind_by_name_and_diagnose_the_original_span() {
    let source = r"
Filter :: struct { value\  _threshold: int; }
visible :: (value: int, value_threshold: int) -> bool {
    return value >= value\    _threshold;
}
#assert #run visible(7, 7);
main :: () -> s32 {
    filter := Filter.{value_threshold = 7};
    if visible(6, filter.value_threshold) return 1;
    return 0;
}
";
    assert_success(&run_jai(source, "joined-name"));

    let misspelled = r"value\    _thresold";
    let source = source.replace(r"value\    _threshold", misspelled);
    let root = TestRoot::new("joined-diagnostic");
    fs::write(root.join("main.jai"), &source).unwrap();
    let output = jai(&root, &["check", "main.jai", "--diagnostics-jsonl-v1"]);
    assert_eq!(output.status.code(), Some(1));
    let error = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter::<serde_json::Value>()
        .map(Result::unwrap)
        .find(|row| row["role"] == "primary")
        .unwrap();
    assert_eq!(error["message"], "undeclared name value_thresold");
    let start = source.find(misspelled).unwrap();
    assert_eq!(error["range"]["start"], start);
    assert_eq!(error["range"]["end"], start + misspelled.len());
}

#[test]
fn malformed_literals_report_one_exact_lexical_error_through_replay() {
    let root = TestRoot::new("literal-replay");
    let body = "// λ\nmain :: () { x := ";
    let array = "// λ\nx: [";
    let import = "// λ\n#import ";
    for (prefix, spelling, suffix, invalid, code, message) in [
        (
            body,
            "0b102",
            "; }",
            4..5,
            "NUMBER",
            "invalid binary integer literal",
        ),
        (
            body,
            r#""ok" "\d256""#,
            "; }",
            6..11,
            "STRING_ESCAPE",
            "\\d escape is outside the byte range",
        ),
        (
            array,
            "0b102",
            "] u8;\nmain :: () {}",
            4..5,
            "NUMBER",
            "invalid binary integer literal",
        ),
        (
            import,
            r#""\d256""#,
            ";\nmain :: () {}",
            1..6,
            "STRING_ESCAPE",
            "\\d escape is outside the byte range",
        ),
    ] {
        fs::write(root.join("bad.jai"), format!("{prefix}{spelling}{suffix}")).unwrap();
        let output = jai(&root, &["check", "bad.jai", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.code(), Some(1));
        let diagnostics: Vec<_> = serde_json::Deserializer::from_slice(&output.stdout)
            .into_iter::<serde_json::Value>()
            .map(Result::unwrap)
            .filter(|row| row["record_type"] == "diagnostic")
            .collect();
        let [diagnostic] = diagnostics.as_slice() else {
            panic!("{diagnostics:?}");
        };
        assert_eq!(diagnostic["code"], code);
        assert_eq!(diagnostic["message"], message);
        assert_eq!(diagnostic["range"]["start"], prefix.len() + invalid.start);
        assert_eq!(diagnostic["range"]["end"], prefix.len() + invalid.end);
    }
}

#[test]
fn imported_local_expand_reports_definition_and_call_sites() {
    let root = TestRoot::new("cli-expand-source");
    fs::create_dir_all(root.join("modules")).unwrap();
    fs::write(
        root.join("main.jai"),
        "#import \"Broken\";\nmain :: () { relay(); }\n",
    )
    .unwrap();
    fs::write(
        root.join("modules/Broken.jai"),
        r"relay :: () #expand {
    inner :: () #expand {
        x := nonexistent;
    }
    inner();
}
",
    )
    .unwrap();
    let check = jai(&root, &["check", "main.jai", "--no-color"]);
    assert_eq!(check.status.code(), Some(1));
    let error = String::from_utf8_lossy(&check.stderr);
    for expected in [
        "undeclared name nonexistent",
        "Broken.jai:3,14",
        "x := nonexistent;",
        "Broken.jai:5,5",
        "main.jai:2,14",
        "relay();",
    ] {
        assert!(error.contains(expected), "missing {expected}: {error}");
    }
}

#[test]
fn jsonl_diagnostic_references_the_original_source() {
    let root = TestRoot::new("clean-cli-jsonl");
    let source = b"main :: () { absent(); }\n";
    fs::write(root.join("bad.jai"), source).unwrap();
    let output = jai(&root, &[
        "check",
        "--diagnostics-jsonl-v1",
        "bad.jai",
        "-quiet",
        "-no_color",
    ]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    assert!(
        output.stdout.len() <= 1200,
        "single-error stream: {} bytes",
        output.stdout.len()
    );
    let records: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(records.iter().all(|record| record["version"] == 1));
    let diagnostic = records.last().unwrap();
    assert_eq!(diagnostic["record_type"], "diagnostic");
    assert_eq!(diagnostic["role"], "primary");
    assert_eq!(diagnostic["message"], "undeclared name absent");
    let origin = records
        .iter()
        .find(|r| r["reference"] == diagnostic["source_ref"])
        .unwrap();
    assert_eq!(origin["record_type"], "source");
    assert_eq!(origin["bytes"], serde_json::json!(source));
}

#[test]
fn linker_failure_binds_the_foreign_library_declaration_for_both_renderers() {
    let root = TestRoot::new("clean-cli-link-source");
    let binding =
        "lib :: #system_library \"c\";\njai_missing_d4_symbol :: () -> s32 #c_call #foreign lib;\n";
    fs::write(root.join("binding.jai"), binding).unwrap();
    let main = "main :: () -> s32 { return jai_missing_d4_symbol(); }";
    let file = root.join("binding.jai");
    for (name, flags, source) in [
        (
            "<command line: -add>",
            &["-add", binding][..],
            main.to_owned(),
        ),
        (
            file.to_str().unwrap(),
            &[][..],
            format!("#load \"binding.jai\";\n{main}"),
        ),
    ] {
        fs::write(root.join("main.jai"), source).unwrap();
        let args = &["build", "main.jai", "--diagnostics-jsonl-v1"][..];
        let output = jai(&root, &[args, flags].concat());
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stderr.is_empty());
        let rows: Vec<serde_json::Value> = std::str::from_utf8(&output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let primary = rows.iter().find(|r| r["role"] == "primary").unwrap();
        assert_eq!(
            primary["message"],
            "undefined symbol `jai_missing_d4_symbol` when linking"
        );
        assert!(rows.iter().any(|row| {
            row["role"] == "cause"
                && row["group"] == primary["group"]
                && row["message"]
                    .as_str()
                    .unwrap()
                    .contains("undefined symbol: jai_missing_d4_symbol")
        }));
        let id = primary["source_ref"].as_u64().unwrap();
        let source = rows
            .iter()
            .find(|r| r["record_type"] == "source" && r["reference"] == id)
            .unwrap();
        assert_eq!(source["path"], name);
        assert!(source["origin"].is_null());
        assert_eq!(source["bytes"], serde_json::json!(binding.as_bytes()));
        let line2_start = binding.find('\n').unwrap() + 1;
        assert_eq!(primary["range"]["start"], line2_start);
        assert!(primary["range"]["end"].as_u64().unwrap() > line2_start as u64);
    }
    let human = jai(&root, &["build", "main.jai", "--no-color"]);
    assert_eq!(human.status.code(), Some(1));
    let message = String::from_utf8(human.stderr).unwrap();
    assert!(
        message.contains("binding.jai:2,1")
            && message.contains("Error:")
            && message.contains("jai_missing_d4_symbol :: () -> s32 #c_call #foreign lib;"),
        "{message}"
    );
    let msvc = jai(&root, &["build", "main.jai", "-msvc_format"]);
    assert_eq!(msvc.status.code(), Some(1));
    let message = String::from_utf8(msvc.stderr).unwrap();
    assert!(
        message.contains("binding.jai(2,1): error") && !message.contains("#foreign lib;"),
        "{message}"
    );
}

#[test]
fn metaprogram_arguments_reach_the_guest_and_the_target_is_published() {
    let root = TestRoot::new("clean-cli-meta");
    fs::write(root.join("build.jai"), r##"
#import "Compiler";
#run {
    args, system := compiler_get_command_line_arguments();
    all := get_toplevel_command_line();
    if args.count != 2 || args[0] != "hello world" || args[1] != "--quiet" compiler_report("wrong metaprogram arguments");
    if all.count == 0 || all[1] != "meta" compiler_report("wrong top-level arguments");
    if system.count == 0 || system[0] != "-o" compiler_report("wrong compiler arguments");
    target := compiler_create_workspace("target");
    options := get_build_options(target).compile_time_command_line;
    if options.count != 4 || options[0] != "build.jai" || options[2] != args[0] || options[3] != args[1] compiler_report("wrong inherited build arguments");
    add_build_string("#program_export \"main\" main :: () -> s32 #c_call { return 7; }", target);
}
"##).unwrap();
    for separator in ["-", "--"] {
        let output = jai(&root, &[
            "meta",
            "build.jai",
            "-o",
            &host_executable("target"),
            separator,
            "hello world",
            "--quiet",
        ]);
        assert_success(&output);
        let status = Command::new(root.join(host_executable("target")))
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(7));
    }
}

#[test]
fn output_and_usage_statuses_are_not_confused() {
    let root = TestRoot::new("clean-cli-usage");
    assert!(
        jai(&root, &["help", "meta"])
            .stdout
            .starts_with(b"Usage: jai meta")
    );
    let version = include_str!("../../../VERSION").trim_end();
    let expected = format!("RJAI {version}\n");
    for flag in ["--version", "-V", "-version"] {
        let output = jai(&root, &[flag]);
        assert_success(&output);
        assert_eq!(output.stdout, expected.as_bytes());
        assert!(output.stderr.is_empty());
    }
    for args in [vec!["check"], vec!["--unknown"], vec![
        "run",
        "--diagnostics-jsonl-v1",
        "main.jai",
    ]] {
        let output = jai(&root, &args);
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
    }
}

#[test]
fn native_no_reset_globals_keep_ctfe_writes_and_ordinary_globals_reset() {
    let root = TestRoot::new("clean-cli-no-reset");
    fs::write(
        root.join("bake.jai"),
        r#"
#no_reset retained: [2] s32;
ordinary: s32 = 5;
#no_reset alias: *s32;
#run { retained[0] = 17; ordinary += 1; alias = *ordinary; }
#run { retained[1] = ordinary + 1; }
#program_export "main" main :: () -> s32 #c_call {
    if alias != *ordinary || alias.* != 5 return 99;
    return retained[0] + retained[1] + ordinary;
}
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["build", "bake.jai"]));
    assert_eq!(
        Command::new(root.join(host_executable("bake")))
            .status()
            .unwrap()
            .code(),
        Some(29)
    );
}

#[test]
fn native_no_reset_diagnoses_a_pointer_to_expired_compile_time_storage() {
    let root = TestRoot::new("clean-cli-expired-no-reset");
    fs::write(
        root.join("expired.jai"),
        r#"#no_reset saved: *s32;
#run { local: s32 = 42; saved = *local; }
#program_export "main" main :: () -> s32 #c_call { if saved != null return 0; return 1; }
"#,
    )
    .unwrap();
    for options in [vec![], vec!["-release"]] {
        let mut args = vec!["build", "expired.jai", "-o", "app", "--no-color"];
        args.extend(options);
        let output = jai(&root, &args);
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("expired.jai:1,"), "{stderr}");
        assert!(
            stderr.contains("cannot emit a retained pointer to expired compile-time storage"),
            "{stderr}"
        );
        assert!(!stderr.contains("Internal compiler error"), "{stderr}");
        assert!(!root.join("app").try_exists().unwrap());
        #[cfg(windows)]
        assert!(!root.join(host_executable("app")).try_exists().unwrap());
    }
}

#[test]
fn native_no_reset_diagnoses_a_process_local_address() {
    let root = TestRoot::new("clean-cli-process-local-no-reset");
    const C: &str = r#"C :: #system_library "c";
strerror :: (code: s32) -> *u8 #foreign C;
"#;
    const RETAINED: &str = "Error: cannot emit a process-local address in retained data";
    for (body, expected) in [
        (
            "#no_reset saved: *u8; #run { saved = strerror(0); }",
            RETAINED,
        ),
        (
            "#no_reset saved: u64; #run { saved = cast(u64) strerror(0) + 1; }",
            RETAINED,
        ),
        (
            "#no_reset saved: u64; #run { saved = cast(u64) strerror(0) & ~7; }",
            RETAINED,
        ),
        (
            "#no_reset saved: *u8; #run { q := strerror(0); saved = *q[0]; }",
            RETAINED,
        ),
        (
            "#no_reset saved: *u8; #run { q := cast(*u8) (cast(u64) strerror(0) + 1); saved = *q[0]; }",
            RETAINED,
        ),
        (
            "#no_reset saved: *u8; #run { saved = cast(*u8) -1 & cast(u64) strerror(0); }",
            RETAINED,
        ),
        (
            "#no_reset saved: u64; #run { saved = (cast(u64) strerror(0) | 1) ^ 2; }",
            RETAINED,
        ),
        // Take an address only; neither literal base is dereferenced.
        (
            "#no_reset saved: *u8; #run { q := cast(*u8) 1; i := cast(int) strerror(0); saved = *q[i]; }",
            RETAINED,
        ),
        (
            "#no_reset saved: *u8; #run { q := cast(*u8) 1; i := cast(int) strerror(0); saved = q + i; }",
            RETAINED,
        ),
        // Rotating by a multiple of the width returns the word unchanged.
        (
            "Bits :: #import \"Bit_Operations\"; #no_reset saved: u64; #run { saved = Bits.rotate_left(cast(u64) strerror(0), 64); }",
            RETAINED,
        ),
        (
            "Bits :: #import \"Bit_Operations\"; #no_reset saved: u64; #run { saved = Bits.rotate_right(cast(u64) strerror(0), 0); }",
            RETAINED,
        ),
        // A tracked base keeps its allocation; its bounds reject the displacement.
        (
            "bytes: [4] u8; #no_reset saved: *u8; #run { i := cast(int) strerror(0); saved = *bytes[i]; }",
            "is out of bounds",
        ),
        (
            "bytes: [4] u8; #no_reset saved: *u8; #run { i := cast(int) strerror(0); saved = bytes.data + i; }",
            "cannot emit a retained pointer outside its allocation",
        ),
        (
            "get :: () -> u64 { return cast(u64) strerror(0) + 1; }\nsaved :: #run get();",
            "returned scalar contains reference bytes",
        ),
    ] {
        fs::write(
            root.join("pointer.jai"),
            format!(
                "{C}{body}\nmain :: () -> s32 {{ if cast(u64) saved != 0 return 0; return 1; }}\n"
            ),
        )
        .unwrap();
        for options in [vec![], vec!["-release"]] {
            let mut args = vec!["build", "pointer.jai", "-o", "app", "--no-color"];
            args.extend(options);
            let output = jai(&root, &args);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{args:?} {body}: {stderr}");
            if expected == RETAINED {
                assert!(stderr.contains("pointer.jai:3,"), "{body}: {stderr}");
            }
            assert!(stderr.contains(expected), "{body}: {stderr}");
            assert!(
                !stderr.contains("Internal compiler error"),
                "{body}: {stderr}"
            );
            assert!(!root.join("app").try_exists().unwrap());
            #[cfg(windows)]
            assert!(!root.join(host_executable("app")).try_exists().unwrap());
        }
    }

    let allowed = r#"Hash :: #import "Hash";
Bits :: #import "Bit_Operations";
abs :: (n: s32) -> s32 #foreign C;
#no_reset literal: *u8;
#no_reset replaced: u64;
#no_reset distance: u64;
#no_reset residue: u64;
#no_reset digest: u64;
#no_reset combined: u64;
#no_reset rotated: u64;
#no_reset number: s32;
#run {
    p := strerror(0);
    q := cast(*u8) 0x1234;
    literal = *q[0];
    replaced = cast(u64) p + 1;
    replaced = 42;
    distance = cast(u64)(p + 1) - cast(u64)p;
    residue = cast(u64)p & 7;
    digest = Hash.knuth_hash(cast(u64)p);
    // Combining words keeps an address until the final mask makes a number.
    combined = (cast(u64)p ^ (cast(u64)p >> 3)) & 0x7fffffffffffffff;
    rotated = Bits.rotate_left(cast(u64)p, 1);
    number = abs(-17);
}
main :: () -> s32 {
    if cast(u64) literal != 0x1234 || replaced != 42 return 1;
    if distance != 1 || residue > 7 return 2;
    if digest == 0 || number != 17 return 3;
    return 0;
}
"#;
    fs::write(root.join("allowed.jai"), format!("{C}{allowed}")).unwrap();
    for options in [vec![], vec!["-release"]] {
        let mut args = vec!["run", "allowed.jai", "--no-color"];
        args.extend(options);
        assert_success(&jai(&root, &args));
    }
}

/// Addresses a host service hands back during `#run` name compile-time storage,
/// so retaining them emits that storage rather than a compiler-process number.
#[test]
fn host_service_addresses_stay_usable_in_retained_data() {
    let root = TestRoot::new("clean-cli-host-service-addresses");
    for (name, source) in [
        (
            "caps",
            "#no_reset name: string;\n#run { a := context.allocator; a.proc(.CAPS, 0, 0, *name, a.data); }\nmain :: () -> s32 { if name.count > 0 && name.data[name.count - 1] != 0 return 0; return 1; }\n",
        ),
        (
            "argv",
            "#no_reset first: *u8;\n#run { args := get_command_line_arguments(); first = args[0].data; }\nmain :: () -> s32 { if first && first[0] != 0 return 0; return 1; }\n",
        ),
        (
            "yours",
            "#no_reset owned: *u8;\n#run { a := context.allocator; p := cast(*u8) alloc(1); p.* = 7; owned = cast(*u8) a.proc(.IS_THIS_YOURS, 0, 0, p, a.data); }\nmain :: () -> s32 { if owned && owned.* == 7 return 0; return 1; }\n",
        ),
    ] {
        let file = format!("{name}.jai");
        fs::write(root.join(&file), format!("#import \"Basic\";\n{source}")).unwrap();
        for options in [vec![], vec!["-release"]] {
            let mut args = vec!["run", file.as_str(), "--no-color"];
            args.extend(options);
            assert_success(&jai(&root, &args));
        }
    }
}

#[test]
fn failed_resize_keeps_the_live_image_allocation_for_retry() {
    assert_success(&run_jai(
        r##"
#import "Basic";
#no_reset p: *u8;
#run { p = cast(*u8) jai_runtime_default_allocator_proc(.ALLOCATE, 1, 0, null, null); p.* = 41; }
main :: () -> s32 {
    a := jai_runtime_default_allocator_proc;
    if !p || a(.IS_THIS_YOURS, 0, 0, p, null) != p return 1;
    // The aligned allocation would exceed the provider’s maximum object size.
    if a(.RESIZE, 0x7fff_ffff_ffff_ffff, 1, p, null) != null return 2;
    if a(.IS_THIS_YOURS, 0, 0, p, null) != p || p.* != 41 return 3;
    p.* = 42;
    q := cast(*u8) a(.RESIZE, 16, 1, p, null);
    if !q || q == p || q.* != 42 return 4;
    if a(.IS_THIS_YOURS, 0, 0, q, null) != q return 5;
    if a(.IS_THIS_YOURS, 0, 0, p, null) != null return 6;
    a(.FREE, 0, 16, q, null);
    return 0;
}
"##,
        "image-resize-retry",
    ));
}

#[test]
fn native_no_reset_preserves_a_one_past_alias_to_nested_storage() {
    let root = TestRoot::new("clean-cli-no-reset-one-past");
    fs::write(
        root.join("alias.jai"),
        r#"
Window :: struct { limit: *s32; values: []s32; }
#no_reset window: Window;
#run {
    window.values = .[3, 5];
    window.limit = window.values.data + window.values.count;
}
main :: () -> s32 {
    if window.values.count != 2 || window.limit != window.values.data + 2 return 1;
    last := window.limit - 1;
    if last.* != 5 return 2;
    last.* = 7;
    if window.values[1] != 7 return 3;
    return 0;
}
"#,
    )
    .unwrap();
    for options in [vec![], vec!["-release"]] {
        let mut args = vec!["run", "alias.jai", "--no-color"];
        args.extend(options);
        assert_success(&jai(&root, &args));
    }
}

#[test]
fn native_no_reset_edges_alone_select_the_declared_cell() {
    let root = TestRoot::new("clean-cli-no-reset-edges");
    fs::write(
        root.join("alias.jai"),
        r#"
source: [2]s32 = .[1, 2];
#no_reset aliases: []*s32 = .[null, null];
#run { aliases[0] = *source[1]; aliases[1] = *source[1]; source[1] = 4; }
#program_export "main" main :: () -> s32 #c_call {
    if aliases[0] != aliases[1] || aliases[0].* != 2 return 99;
    aliases[0].* = 7;
    return aliases[1].*;
}
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["build", "alias.jai"]));
    assert_eq!(
        Command::new(root.join(host_executable("alias")))
            .status()
            .unwrap()
            .code(),
        Some(7)
    );
}

#[test]
fn compare_and_swap_runs_at_compile_time_and_natively() {
    let root = TestRoot::new("clean-cli-atomic-cmpxchg");
    fs::write(
        root.join("main.jai"),
        include_str!("../../jai_session/tests/fixtures/atomic_cmpxchg.jai"),
    )
    .unwrap();
    assert_success(&jai(&root, &["run", "main.jai", "--no-color"]));
}

#[test]
fn basic_debugger_report_keeps_passing_assertion_details_lazy() {
    let root = TestRoot::new("clean-cli-assert-lazy");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true);
passed :: (calls: *s64) -> bool {
    calls.* += 1;
    return true;
}
main :: () -> s32 {
    calls: s64;
    ptr: *s64;
    assert(passed(*calls), "must not dereference %", ptr.*);
    report_memory_leaks();
    return ifx calls == 1 then 0 else 1;
}
"#,
    )
    .unwrap();
    let output = jai(&root, &["run", "main.jai", "--no-color"]);
    assert_success(&output);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Total: 0 bytes in 0 allocations."));
}

#[test]
fn omitted_ifx_arms_retain_once_only_values_in_ctfe_and_native_code() {
    assert_success(&run_jai(
        r#"
#import "Basic";
Mode :: enum { OFF; ON; }
log_value: s32;
mark :: (n: s32) -> s32 {
    log_value = log_value*10 + n;
    return n;
}
rewritten :: ($n: s32) -> bool #modify { n += 1; return true; } {
    return n == 8;
}
even :: (n: s32) -> bool {
    mark(3);
    return n % 2 == 0;
}
name :: (n: s32) -> string {
    mark(n);
    return ifx n == 1 then "Liz" else "";
}
exercise :: () -> s32 {
    log_value = 0;
    a := ifx mark(7) > mark(5) else mark(9);
    if a != 7 || log_value != 75 return 1;
    b := ifx even(mark(7));
    if b != 0 || log_value != 7573 return 2;
    c := ifx !even(mark(7));
    if c != 7 || log_value != 757373 return 3;
    log_value = 0;
    d := ifx name(1) else name(2);
    e := ifx name(2) else name(1);
    f := ifx name(1);
    if d != "Liz" || e != "Liz" || f != "Liz" || log_value != 1211 return 4;
    wide: s64 = ifx mark(0) else mark(8);
    if wide != 8 || log_value != 121108 return 5;
    mode: Mode = ifx .OFF else .ON;
    if mode != .ON return 6;
    inferred := ifx .OFF else mode;
    if inferred != .ON return 7;
    mask: u8 = 255;
    retained := ifx ~0 == mask else 0;
    if retained != 255 || type_of(retained) != u8 return 8;
    // The predicate sees 8 but has no runtime input. Its caller retains 7.
    original := ifx rewritten(7) else 0;
    if original != 7 || type_of(original) != s32 return 9;
    return 0;
}
#assert (ifx 8 > 3 else 0) == 8;
#assert (ifx 0 else 4) == 4;
RESULT :: #run exercise();
#assert RESULT == 0;
main :: () -> s32 { return exercise(); }
"#,
        "omitted-ifx",
    ));
}

#[test]
fn omitted_ifx_defaults_before_any_boxing() {
    let output = run_jai(
        r#"
#import "Basic";
show :: (flag: bool) {
    marker: void;
    item: Any = ifx flag marker;
    builder: String_Builder;
    print(*builder, "%2: @Label%1 %3\n", ifx flag "Suffix", ifx flag 12, item);
    print("%", builder_to_string(*builder));
}
main :: () { show(false); show(true); }
#run main();
"#,
        "ifx-any",
    );
    assert_success(&output);
    let expected = b"0: @Label (zero-initialized Any)\n12: @LabelSuffix void\n";
    assert_eq!(output.stdout, expected.repeat(2)); // #run, then native
}

#[test]
fn dotless_ifx_arm_uses_enum_peer_before_any_boxing() {
    assert_success(&run_jai(
        r#"
Flags :: enum_flags u32 { A; B; C; }
read :: (value: Any, expected: Flags) -> bool {
    return value.type == type_info(Flags) && (cast(*Flags) value.value_pointer).* == expected;
}
choose :: (value: Any) -> s32 { return 7; }
choose :: (value: Flags) -> s32 { if value == .B return 0; return 6; }
fallback :: (value: Any) -> bool { return read(value, .C); }
fallback :: (value: string) -> bool { return false; }
probe :: (flag: bool, mode: Flags, expected: Flags) -> s32 {
    direct: Any = ifx flag then mode else .C;
    if !read(direct, expected) return 1;
    reverse: Any = ifx !flag then .C else mode;
    if !read(reverse, expected) return 2;
    retained: Any = ifx mode == .B else .C;
    if !read(retained, expected) return 3;
    if !fallback(ifx false then mode else .C) return 4;
    if choose(ifx true then Flags.B else .C) != 0 return 5;
    mask: Any = ifx flag then mode else (.B | .C);
    if !read(mask, ifx flag then Flags.B else cast(Flags) 6) return 6;
    inverted: Any = ifx flag then ~(.C | .B) else mode;
    if !read(inverted, ifx flag then ~cast(Flags) 6 else Flags.A) return 7;
    block: Any = ifx !flag then { .C; } else mode;
    if !read(block, expected) return 8;
    return 0;
}
#assert #run probe(true, .B, .B) == 0;
#assert #run probe(false, .A, .C) == 0;
main :: () -> s32 { return probe(true, .B, .B) + probe(false, .A, .C); }
"#,
        "ifx-enum-peer-any",
    ));
}

#[test]
fn ifx_contextual_any_boxing_does_not_rank_as_identity() {
    assert_success(&run_jai(
        r#"
F :: enum_flags u32 { A; B; }
G :: enum_flags u32 { A; B; }
pick :: (x: F) -> s32 { if x == F.A return 1; return 2; }
pick :: (x: Any) -> s32 {
    if x.type == type_info(F) && (cast(*F) x.value_pointer).* == F.B return 3;
    if x.type == type_info(G) && (cast(*G) x.value_pointer).* == G.A return 4;
    return 17;
}
number :: (x: s64) -> s64 { return x; }
number :: (x: Any) -> s64 {
    if x.type == type_info(s32) return (cast(*s32) x.value_pointer).* + 100;
    if x.type == type_info(s64) return (cast(*s64) x.value_pointer).* + 100;
    return -1;
}
pack :: (x: $T, rest: ..Any) -> bool { return T == F && rest.count == 1; }
pack :: (x: Any, rest: ..Any) -> bool { return false; }
probe :: (flag: bool) -> s32 {
    local := ifx flag then F.B else F.A;
    direct := pick(ifx flag then F.B else F.A);
    if direct != pick(local) || direct != (ifx flag then 2 else 1) return 7;
    nested := pick(ifx flag then (ifx !flag then F.A else F.B) else F.A);
    if nested != direct return 8;
    mixed := pick(ifx flag then F.B else G.A);
    if mixed != (ifx flag then 3 else 4) return 9;
    narrow: s32 = 31;
    wide: s64 = 2147483648;
    expected: s64 = ifx flag then narrow else wide;
    if number(ifx flag then narrow else wide) != expected return 10;
    boxed: Any = narrow;
    if number(ifx flag then boxed else wide) != expected + 100 return 11;
    selected: Any = ifx flag then boxed else wide;
    if flag && (selected.type != boxed.type || selected.value_pointer != boxed.value_pointer) return 12;
    if pick(#ifx true then F.B else G.A) != 2 return 13;
    if !pack(ifx flag then F.B else F.A, 99) || !pack(#ifx true then F.B else G.A, 99) return 14;
    return 0;
}
#assert #run probe(true) == 0;
#assert #run probe(false) == 0;
main :: () -> s32 { return probe(true) + probe(false); }
"#,
        "ifx-contextual-any-ranking",
    ));
}

#[test]
fn ifx_any_keeps_distinct_arm_descriptors() {
    assert_success(&run_jai(
        r#"
Flags :: enum_flags u32 { A; B; C; }
probe :: (flag: bool, mode: Flags) -> s32 {
    n: s32 = 73;
    already: Any = n;
    heterogeneous: Any = ifx flag then mode else "payload";
    real_any: Any = ifx flag then mode else already;
    inferred_cast: Any = ifx flag then mode else xx n;
    if flag {
        if heterogeneous.type != type_info(Flags) || (cast(*Flags) heterogeneous.value_pointer).* != mode return 1;
        if real_any.type != type_info(Flags) || (cast(*Flags) real_any.value_pointer).* != mode return 2;
        if inferred_cast.type != type_info(Flags) || (cast(*Flags) inferred_cast.value_pointer).* != mode return 3;
    } else {
        if heterogeneous.type != type_info(string) || (cast(*string) heterogeneous.value_pointer).*.count != 7 return 4;
        if real_any.type != type_info(s32) || (cast(*s32) real_any.value_pointer).* != n return 5;
        if inferred_cast.type != type_info(s32) || (cast(*s32) inferred_cast.value_pointer).* != n return 6;
    }
    return 0;
}
#assert #run probe(true, .B) == 0;
#assert #run probe(false, .A) == 0;
main :: () -> s32 { return probe(true, .B) + probe(false, .A); }
"#,
        "ifx-any-distinct-arm-descriptors",
    ));
}

#[test]
fn mixed_declarations_store_into_promoted_fields_once() {
    let output = run_jai(
        r#"
Result :: struct { exit_code: s32; }
State :: struct { last_command_result: Result; calls: s32; }
#add_context state: *State;
get_result :: () -> bool, Result {
    context.state.calls += 1;
    return true, .{exit_code = 42};
}
update :: () -> bool {
    using context.state;
    if last_command_result.exit_code == 0 {
        success:, last_command_result = get_result();
        old:, last_command_result = last_command_result, .{exit_code = 19};
        if old.exit_code != 42 return false;
        return success;
    }
    return false;
}
probe :: () -> s32 {
    s: State;
    push_context context {
        context.state = *s;
        if !update() return 1;
    }
    if s.calls != 1 || s.last_command_result.exit_code != 19 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "mixed-promoted-place",
    );
    assert_success(&output);
}

#[test]
fn mixed_declarations_reject_constant_destinations() {
    let output = run_jai(
        r#"
pair :: () -> bool, int { return true, 7; }
main :: () {
    fixed :: 1;
    success:, fixed = pair();
}
"#,
        "mixed-constant-place",
    );
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("assignment to constant `fixed`"),
        "{stderr}"
    );
}

#[test]
fn shared_initializer_uses_the_common_annotation_once() {
    let output = run_jai(
        r#"
Mode :: enum { ordinary; special; }
step :: (count: *s32) -> bool { count.* += 1; return true; }
pair :: () -> Mode, Mode { return .ordinary, .special; }
probe :: () -> s32 {
    left, right: Mode = .special;
    if left != .special || right != .special return 1;
    count: s32;
    a, b: Mode, Mode = ifx step(*count) then .special else .ordinary;
    if count != 1 || a != .special || b != .special return 2;
    x, y: Mode = pair();
    if x != .ordinary || y != .special return 3;
    small, large: u8, s64 = 7;
    if small != 7 || large != 7 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "shared-initializer",
    );
    assert_success(&output);
}

#[test]
fn heterogeneous_declaration_does_not_guess_an_enum() {
    let output = run_jai(
        r#"
Mode :: enum { ordinary; special; }
Other :: enum { special; ordinary; }
main :: () { x, y: Mode, Other = .special; }
"#,
        "heterogeneous-initializer",
    );
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("dotless enum member needs an expected type"),
        "{stderr}"
    );
}

#[test]
fn parallel_assignment_evaluates_operands_before_publishing_stores() {
    let root = TestRoot::new("clean-cli-parallel-assignment");
    fs::write(
        root.join("main.jai"),
        r#"
#import "Basic";
value :: (counter: *s32) -> s32 {
    counter.* += 1;
    return counter.*;
}
exercise :: () -> s32 {
    counter: s32;
    first: s32 = 9;
    second: s32 = 7;
    first, second = second, first;
    if first != 7 || second != 9 return 1;
    _, second = value(*counter), value(*counter);
    if second != 2 || counter != 2 return 2;
    bytes := "x\0z";
    if bytes[0] != "x" || "z" != bytes[2] return 3;
    if !(cast(bool) bytes) || (cast(bool) "") return 4;
    a := cast(*void) bytes.data;
    if memcmp(a, a, bytes.count) != 0 || memcmp(null, null, 0) != 0 return 5;
    return 0;
}
RESULT :: #run exercise();
#assert RESULT == 0;
main :: () -> s32 { return exercise(); }
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["run", "main.jai", "--no-color"]));
}

#[test]
fn clean_diagnostics_keep_color_labels_and_secondary_spans_in_step() {
    let root = TestRoot::new("clean-cli-rich-diagnostics");
    let source = b"one :: (a: u8) #no_context {}\n\n\n\n\n\n\n\n\nmain :: (n: s64) #no_context {\n    one(\n        (n +\n          n));\n}\n";
    fs::write(root.join("bad.jai"), source).unwrap();
    let plain = jai(&root, &["check", "bad.jai", "--no-color"]);
    assert_eq!(plain.status.code(), Some(1));
    assert!(plain.stdout.is_empty());
    let plain = String::from_utf8(plain.stderr).unwrap();
    assert!(!plain.contains('\x1b'));
    assert!(
        plain.contains("Error: argument 1 cannot convert from `s64` to `u8`"),
        "{plain}"
    );
    assert!(
        plain.contains("12 |") && plain.contains("13 |") && plain.contains(" 1 |"),
        "{plain}"
    );
    assert!(plain.contains("^ expected `u8`, found `s64`"), "{plain}");
    assert!(
        plain.contains("Help:") && plain.contains("Note: parameter `a` declared here"),
        "{plain}"
    );
    let msvc = jai(&root, &[
        "check",
        "bad.jai",
        "-msvc_format",
        "--color=always",
    ]);
    assert_eq!(msvc.status.code(), Some(1));
    let message = String::from_utf8(msvc.stderr).unwrap();
    assert!(
        message.contains("bad.jai(12,")
            && message.contains("): error: argument 1")
            && message
                .lines()
                .any(|line| line.starts_with("bad.jai(12,") && line.contains("): help: "))
            && !message.contains('\x1b')
            && !message.contains("12 |"),
        "{message}"
    );
    let colored = jai(&root, &["check", "bad.jai", "--color", "always"]);
    assert_eq!(colored.status.code(), Some(1));
    let colored = String::from_utf8(colored.stderr).unwrap();
    for sequence in [
        "\x1b[1m\x1b[31mError:",
        "\x1b[1m\x1b[36mNote:",
        "\x1b[1m\x1b[32mHelp:",
        "\x1b[2m\x1b[34m12 |",
    ] {
        assert!(
            colored.contains(sequence),
            "{sequence:?} missing in {colored:?}"
        );
    }
    let machine = jai(&root, &[
        "check",
        "bad.jai",
        "--color",
        "always",
        "-msvc_format",
        "--diagnostics-jsonl-v1",
    ]);
    assert_eq!(machine.status.code(), Some(1));
    assert!(machine.stderr.is_empty());
    let machine = String::from_utf8(machine.stdout).unwrap();
    assert!(!machine.contains('\x1b'));
    let records: Vec<serde_json::Value> = machine
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(records.iter().all(|record| record["version"] == 1));
    let primary = records
        .iter()
        .find(|record| record["role"] == "primary")
        .unwrap();
    assert_eq!(primary["label"], "expected `u8`, found `s64`");
    let help = records
        .iter()
        .find(|record| record["severity"] == "help")
        .unwrap();
    assert_eq!(help["role"], "related");
    assert_eq!(help["group"], primary["group"]);
    assert!(help["source_ref"].is_null());
    let note = records
        .iter()
        .find(|record| record["severity"] == "note")
        .unwrap();
    assert_eq!(note["role"], "related");
    assert_eq!(note["group"], primary["group"]);
    assert_eq!(note["source_ref"], primary["source_ref"]);
    assert_eq!(note["range"]["start"], 8);
    assert!(note["range"]["end"].as_u64().unwrap() > 0);
}

#[test]
fn clean_diagnostics_use_yellow_for_warnings() {
    let root = TestRoot::new("clean-cli-warning");
    fs::write(
        root.join("warning.jai"),
        "#import \"Compiler\";\n#run { compiler_report(\"watch this\", mode = .WARNING); }\n",
    )
    .unwrap();
    let output = jai(&root, &["check", "warning.jai", "--color", "always"]);
    assert_success(&output);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("\x1b[1m\x1b[33mWarning:\x1b[0m"),
        "{stderr:?}"
    );
}

#[test]
fn wasm64_foreign_write_string_and_print_share_import_without_bitcast_trap() {
    for (name, flag_type, flag_expr, release) in [
        ("bool_flag", "bool", "true", false),
        ("s32_flag", "s32", "1", false),
        ("s32_release", "s32", "2", true),
    ] {
        let root = TestRoot::new(&format!("clean-cli-wasm-write-string-{name}"));
        let source = format!(
            r#"
#import "Basic";
wasm_write_string :: (count: int, data: *u8, error: {flag_type}) #foreign;
main :: () {{
    text := "err";
    wasm_write_string(text.count, text.data, {flag_expr});
    print("ok %\n", 42);
}}
"#
        );
        fs::write(root.join("io.jai"), source).unwrap();
        let out_wasm = root.join("io.wasm");
        let mut args = vec![
            "build",
            "io.jai",
            "-target",
            "wasm64",
            "-o",
            out_wasm.to_str().unwrap(),
            "--no-color",
        ];
        if release {
            args.push("-release");
        }
        let build = jai(&root, &args);
        assert_success(&build);
        let bytes = fs::read(&out_wasm).unwrap();
        assert!(
            !bytes
                .windows(b"bitcast_invalid".len())
                .any(|window| window == b"bitcast_invalid"),
            "{name}: linked wasm64 binary contains an unreachable bitcast_invalid stub"
        );
        let output =
            Command::new(std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into()))
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/wasm_output.mjs"
                ))
                .arg(&out_wasm)
                .output()
                .unwrap();
        assert_success(&output);
        assert_eq!(output.stdout, b"ok 42\n");
        assert_eq!(output.stderr, b"err");
    }
}

#[test]
fn error_limit_is_reported_as_a_note_not_an_extra_failure() {
    let root = TestRoot::new("error-limit");
    let source = (1..=20)
        .map(|i| format!("p{i} :: () {{ n := missing{i}; }}\n"))
        .collect::<String>();
    fs::write(root.join("errors.jai"), source).unwrap();
    let out = jai(&root, &["check", "errors.jai"]);
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8(out.stderr).unwrap();
    assert_eq!(text.matches(": Error:").count(), 16, "{text}");
    assert!(text.contains("Note: reached the limit of 16 errors"));
    let json = jai(&root, &["check", "errors.jai", "--diagnostics-jsonl-v1"]);
    let text = String::from_utf8(json.stdout).unwrap();
    let note: serde_json::Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    assert_eq!(note["severity"], "note");
    assert!(
        note["message"]
            .as_str()
            .unwrap()
            .contains("limit of 16 errors")
    );
}

#[test]
fn compiler_info_preserves_lines_and_severity_without_a_summary() {
    let root = TestRoot::new("compiler-info");
    fs::write(
        root.join("info.jai"),
        r#"#import "Compiler";
#run { compiler_report("message\nsecond", mode = .INFO); }
"#,
    )
    .unwrap();
    let human = jai(&root, &["check", "info.jai"]);
    assert_success(&human);
    assert!(
        human
            .stderr
            .starts_with(b"info.jai:2,8: Info: message\n  | second\n")
    );
    let msvc = jai(&root, &["check", "info.jai", "-msvc_format"]);
    assert_eq!(msvc.stderr, b"info.jai(2,8): info: message\\nsecond\n");
    let json = jai(&root, &["check", "info.jai", "--diagnostics-jsonl-v1"]);
    assert!(String::from_utf8_lossy(&json.stdout).contains(r#""severity":"info""#));
}

#[test]
fn workspace_diagnostics_scope_sources_and_groups_to_one_report() {
    let root = TestRoot::new("workspace-reports");
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    a := compiler_create_workspace("Demo");
    b := compiler_create_workspace("Test");
    add_build_file("a.jai", a);
    add_build_file("b.jai", b);
}"#,
    )
    .unwrap();
    for name in ["a", "b"] {
        fs::write(root.join(format!("{name}.jai")),format!(r#"#import "Compiler";
#run {{ compiler_report("watch this", mode = .WARNING); set_build_options_dc(.{{output_executable_name="{name}"}}); }}
main :: () {{}}"#)).unwrap();
    }
    let out = jai(&root, &["build.jai", "-q", "--diagnostics-jsonl-v1"]);
    assert_success(&out);
    let records: Vec<serde_json::Value> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 4, "{records:?}");
    for (number, name) in ["Demo", "Test"].into_iter().enumerate() {
        let source = &records[2 * number];
        let warning = &records[2 * number + 1];
        assert_eq!(source["report"], number);
        assert_eq!(warning["report"], number);
        assert_eq!(warning["workspace"]["name"], name);
        assert_eq!(warning["source_ref"], source["reference"]);
    }
}

#[test]
fn machine_stream_is_reserved_through_exit_even_for_buffered_c_stdout() {
    let root = TestRoot::new("jsonl-ctfe");
    let source = r#"#import "Basic";
lib :: #system_library "c";
puts :: (s: *u8) -> s32 #c_call #foreign lib;
noisy :: () -> int { print("guest print\n"); puts("guest puts"); return 1; }
N :: #run noisy();
"#;
    for (assertion, success) in [("#assert N == 1;", true), ("#assert N == 2;", false)] {
        fs::write(
            root.join("noise.jai"),
            format!("{source}\n{assertion}\nmain :: () {{}}\n"),
        )
        .unwrap();
        let dot = jai(&root, &["check", "noise.jai", "--dump-deps"]);
        assert_eq!(dot.status.success(), success);
        assert!(dot.stdout.starts_with(b"digraph "));
        assert!(!String::from_utf8_lossy(&dot.stdout).contains("guest "));
        let stderr = String::from_utf8(dot.stderr).unwrap();
        assert!(
            stderr.contains("guest print\n") && stderr.contains("guest puts\n"),
            "{stderr}"
        );
        let output = jai(&root, &["check", "noise.jai", "--diagnostics-jsonl-v1"]);
        assert_eq!(output.status.success(), success);
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("guest print\n") && stderr.contains("guest puts\n"),
            "{stderr}"
        );
        let records = std::str::from_utf8(&output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        if success {
            assert!(records.is_empty());
        } else {
            assert!(records.iter().any(|r| r["role"] == "primary"));
        }
    }
    let missing = jai(&root, &["check", "gone.jai", "--diagnostics-jsonl-v1"]);
    assert_eq!(missing.status.code(), Some(1));
    let record: serde_json::Value = serde_json::from_slice(&missing.stdout).unwrap();
    assert_eq!(record["role"], "primary");
    assert!(record["source_ref"].is_null());
    assert!(record["message"].as_str().unwrap().contains("gone.jai"));
}

#[test]
fn native_debugging_help() {
    let root = TestRoot::new("cli-debugging-help");
    let overview = jai(&root, &["--help"]);
    assert_success(&overview);
    assert!(
        String::from_utf8(overview.stdout)
            .unwrap()
            .contains("jai help build")
    );
    let build = jai(&root, &["help", "build"]);
    assert_success(&build);
    let text = String::from_utf8(build.stdout).unwrap();
    for example in [
        "JAI_LLD",
        "JAI_LLD_LINK",
        "JAI_LLVM_AR",
        "LIBCLANG_PATH",
        "jai-gdb ./app",
        "jai-lldb ./app",
        "crates/jai_driver/debugger/",
        "app.pdb",
        ".jai-source-",
        "__array_bounds_check_fail\n",
        "__array_bounds_check_fail_wide",
        "TEMP_ALLOCATOR_POISON_FREED_MEMORY",
        "TEMP_ALLOCATOR_OVERWRITE_MEMORY",
        "default heap quarantine",
        "get_unmapping_allocator()",
        "memory_visualizer_per_frame_update()",
    ] {
        assert!(text.contains(example), "{example} missing from build help");
    }
    let import = text
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("#import"))
        .unwrap();
    fs::write(
        root.join("main.jai"),
        format!("{import}\n#assert Basic.MEMORY_DEBUGGER_ENABLED;\nmain :: () {{ report_memory_leaks(); }}\n"),
    )
    .unwrap();
    let prefix = if cfg!(windows) {
        "Windows: jai build "
    } else {
        "Linux and macOS: jai build "
    };
    let command = text
        .lines()
        .find_map(|line| line.trim().strip_prefix(prefix))
        .unwrap();
    let mut args = vec!["build"];
    args.extend(command.split_ascii_whitespace());
    assert_success(&jai(&root, &args));
    assert!(
        fs::metadata(root.join(host_executable("app")))
            .unwrap()
            .is_file()
    );
    if cfg!(windows) {
        assert!(fs::metadata(root.join("app.pdb")).unwrap().is_file());
    }
}

#[test]
fn viewer_help_example_keeps_output_outside_the_installation() {
    let root = TestRoot::new("viewer-help");
    let help = jai(&root, &["help", "build"]);
    assert_success(&help);
    let text = String::from_utf8(help.stdout).unwrap();
    let command = text
        .lines()
        .find_map(|line| line.trim().strip_prefix("jai run \"DIR/"))
        .unwrap();
    let (source, options) = command.split_once('"').unwrap();
    let module = "modules/Protocol_For_Memory_Visualization";
    let prefix = root.join("Jai 雪");
    fs::create_dir_all(prefix.join(module)).unwrap();
    for file in ["viewer.jai", "viewer_decode.jai"] {
        let relative = format!("{module}/{file}");
        fs::copy(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(&relative),
            prefix.join(&relative),
        )
        .unwrap();
    }
    // Fail at argument parsing, before opening the shared viewer endpoint.
    let viewer = prefix.join("modules").join(source);
    let mut args = vec!["run", viewer.to_str().unwrap()];
    args.extend(options.split_ascii_whitespace());
    args.extend(["--", "--channel-mib", "0"]);
    let output = jai(&root, &args);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("Usage: viewer"),
        "{output:?}"
    );
    assert!(
        fs::metadata(root.join(host_executable("viewer")))
            .unwrap()
            .is_file()
    );
    assert_eq!(fs::read_dir(prefix.join(module)).unwrap().count(), 2);
}

#[test]
fn command_help_usage_and_argument_boundaries() {
    let root = TestRoot::new("cli-grammar");
    let help = jai(&root, &["--help"]);
    assert_success(&help);
    let text = String::from_utf8(help.stdout).unwrap();
    for channel in ["- ARG ...", "--- ", "-- ARG ...", "+NAME ARG ..."] {
        assert!(text.contains(channel), "{channel} missing from help");
    }
    assert!(text.contains("--output-path") && text.contains("--release"));
    let help = jai(&root, &["check", "--help"]);
    let text = String::from_utf8(help.stdout).unwrap();
    assert!(text.contains("-no_dce") && !text.contains("-target-cpu"));
    assert!(
        !String::from_utf8(jai(&root, &["run", "--help"]).stdout)
            .unwrap()
            .contains("--diagnostics-jsonl-v1")
    );
    assert_success(&jai(&root, &["---", "help"]));
    fs::create_dir(root.join("metas")).unwrap();
    fs::write(
        root.join("metas/Actions.jai"),
        r#"#import "Basic"; #run print("custom meta\n");"#,
    )
    .unwrap();
    let selected = jai(&root, &["---", "import_dir", "metas", "meta", "Actions"]);
    assert_success(&selected);
    assert_eq!(selected.stdout, b"custom meta\n");
    let typo = jai(&root, &["chekc", "main.jai"]);
    assert_eq!(typo.status.code(), Some(2));
    assert!(
        String::from_utf8(typo.stderr)
            .unwrap()
            .contains("did you mean `check`")
    );
    let target = jai(&root, &["check", "-target", "bogus", "main.jai"]);
    let err = String::from_utf8(target.stderr).unwrap();
    assert!(err.contains("bogus") && !err.contains("Some("));
    fs::write(root.join("args.jai"),r#"#import "Compiler";
#run { a, sys := compiler_get_command_line_arguments(); if a.count!=4 || a[0]!="-quiet" || a[1]!="--help" || a[2]!="" || a[3]!="---" compiler_report("wrong argument view"); }
"#).unwrap();
    assert_success(&jai(&root, &[
        "check",
        "args.jai",
        "-",
        "-quiet",
        "---",
        "import_dir",
        "modules",
        "--color=never",
        "--",
        "--help",
        "",
        "---",
    ]));
    fs::create_dir_all(root.join("modules/Unused")).unwrap();
    fs::write(
        root.join("modules/Unused/module.jai"),
        "unused :: () { eager_mistake(); }",
    )
    .unwrap();
    fs::write(
        root.join("unused.jai"),
        "#import \"Unused\"; main :: () {}\n",
    )
    .unwrap();
    assert_success(&jai(&root, &["check", "unused.jai"]));
    let eager = jai(&root, &["check", "unused.jai", "-no_dce", "--color=never"]);
    assert_eq!(eager.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&eager.stderr).contains("undeclared name eager_mistake"));
}

#[test]
fn setup_plugins_wait_for_the_target_even_if_a_helper_finishes_first() {
    let root = TestRoot::new("cli-setup");
    fs::write(root.join("main.jai"), "main :: () -> s32 { return VALUE; }").unwrap();
    fs::create_dir_all(root.join("plugins/Audit")).unwrap();
    fs::write(
        root.join("plugins/Audit/module.jai"),
        r#"
#import "Compiler";
#import "Basic";
instance: Metaprogram_Plugin;
get_plugin :: () -> *Metaprogram_Plugin {
    instance.init = start;
    instance.handle_one_option = option;
    instance.message = observe;
    instance.finish = finish;
    instance.shutdown = shutdown;
    return *instance;
}
start :: (p: *Metaprogram_Plugin, args: []string) -> bool {
    if args.count != 2 return false;
    helper := compiler_create_workspace("Helper");
    options := get_build_options(helper);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, helper);
    compiler_begin_intercept(helper, .SKIP_ALL);
    add_build_string("ok :: true;", helper);
    return true;
}
option :: (p: *Metaprogram_Plugin, args: []string, cursor: int) -> int {
    print("% ", args[cursor]);
    return cursor;
}
observe :: (p: *Metaprogram_Plugin, m: *Message) {
    if m.kind != .COMPLETE return;
    if m.workspace == p.workspace print("target ");
    else compiler_end_intercept(m.workspace);
}
finish :: (p: *Metaprogram_Plugin) { print("finish "); }
shutdown :: (p: *Metaprogram_Plugin) { print("shutdown\n"); }
"#,
    )
    .unwrap();
    let out = jai(&root, &[
        "run",
        "main.jai",
        "-quiet",
        "-x64",
        "-optimized_debug",
        "-add",
        "VALUE :: 5;",
        "-run",
        r#"#import "Basic"; print("setup ")"#,
        "-plug",
        "Audit",
        "--help",
        "second",
        "---",
        "import_dir",
        "plugins",
    ]);
    assert_eq!(out.status.code(), Some(5), "{out:?}");
    assert_eq!(out.stdout, b"--help second setup target finish shutdown\n");
}

fn assert_timing_table(timings: &str) {
    assert_eq!(timings.matches("Phase").count(), 1);
    assert!(timings.starts_with("Built "), "{timings}");
    assert!(timings.find("native_codegen").unwrap() < timings.find("\nlink").unwrap());
    assert!(timings.lines().last().unwrap().starts_with("Elapsed: "));
}

fn timing_row(timings: &str, phase: &str) -> Option<(u64, f64)> {
    timings.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        if fields.next()? != phase {
            return None;
        }
        let count = fields.next().unwrap().parse().unwrap();
        let micros = fields.next().unwrap().parse().unwrap();
        assert!(fields.next().is_none(), "{line}");
        Some((count, micros))
    })
}

#[test]
fn compile_time_vm_totals_only_count_interpreter_slices() {
    let root = TestRoot::new("cli-comptime-vm-timings");
    fs::write(root.join("main.jai"), "main :: () {}\n").unwrap();
    let empty = jai(&root, &["check", "main.jai", "--timings"]);
    assert_success(&empty);
    let timings = String::from_utf8(empty.stderr).unwrap();
    assert!(timing_row(&timings, "comptime").unwrap().0 > 0);
    assert_eq!(timing_row(&timings, "comptime_vm"), None, "{timings}");

    fs::write(
        root.join("main.jai"),
        "seed :: () -> s32 #no_context { return 7; }\nvalue :: #run seed();\nmain :: () {}\n",
    )
    .unwrap();
    let untimed = jai(&root, &["check", "main.jai"]);
    assert_success(&untimed);
    assert!(untimed.stderr.is_empty());
    let timed = jai(&root, &["check", "main.jai", "--timings"]);
    assert_success(&timed);
    let timings = String::from_utf8(timed.stderr).unwrap();
    let (slices, micros) = timing_row(&timings, "comptime_vm").unwrap();
    assert_eq!(slices, 1, "{timings}");
    assert!(micros > 0.0, "{timings}");
}

#[test]
fn compile_time_vm_totals_count_workspace_resumes() {
    let root = TestRoot::new("cli-comptime-vm-workspace-timings");
    let measure = |extra| {
        fs::write(
            root.join("build.jai"),
            format!(
                r#"#import "Compiler";
#run {{
    set_build_options_dc(.{{do_output=false}});
    {extra}
}}
"#
            ),
        )
        .unwrap();
        let out = jai(&root, &["meta", "build.jai", "--timings"]);
        assert_success(&out);
        let timings = String::from_utf8(out.stderr).unwrap();
        timing_row(&timings, "comptime_vm").unwrap().0
    };
    let one_reply = measure("");
    assert!(one_reply >= 2);
    assert_eq!(
        measure("set_build_options_dc(.{do_output=false});"),
        one_reply + 1
    );
}

#[test]
fn top_timings_extend_the_phase_table_and_name_frontend_events() {
    let root = TestRoot::new("cli-top-timings");
    fs::write(
        root.join("main.jai"),
        "seed :: () -> s32 #no_context { return 7; }\nvalue :: #run seed();\nmain :: () {}\n",
    )
    .unwrap();
    let build = jai(&root, &["build", "main.jai", "--timings=top"]);
    assert_success(&build);
    let top = String::from_utf8(build.stderr).unwrap();
    assert_timing_table(&top);
    assert!(
        top.contains("Slowest #run / #modify (coordinator time)") && top.contains("main.jai:2,"),
        "{top}"
    );
    let check = jai(&root, &[
        "check",
        "main.jai",
        "--trace",
        "trace.json",
        "--timings=top",
        "--dump-deps",
    ]);
    assert_success(&check);
    let dot = String::from_utf8(check.stdout).unwrap();
    let timings = String::from_utf8(check.stderr).unwrap();
    let trace: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("trace.json")).unwrap()).unwrap();
    assert_eq!(timing_row(&timings, "comptime_vm").unwrap().0, 1);
    let events = trace["traceEvents"].as_array().unwrap();
    assert!(!events.iter().any(|e| e["name"] == "comptime_vm"));
    let label = events
        .iter()
        .filter(|e| e["name"] == "comptime")
        .filter_map(|e| e["args"]["label"].as_str())
        .find(|label| label.starts_with("#run ") && label.contains("main.jai:2,"))
        .expect("named #run event");
    assert!(
        timings.contains(label) && dot.contains(label),
        "{timings}\n{dot}"
    );
}

#[test]
fn timings_without_trace_reports_frontend_and_native_totals() {
    let root = TestRoot::new("cli-timings");
    fs::write(root.join("main.jai"), "main :: () {}\n").unwrap();
    let out = jai(&root, &["build", "main.jai", "--timings"]);
    assert_success(&out);
    let timings = String::from_utf8(out.stderr).unwrap();
    assert_timing_table(&timings);
    for phase in ["check", "native_codegen", "link"] {
        let mut row = timings
            .lines()
            .map(str::split_whitespace)
            .find(|fields| fields.clone().next() == Some(phase))
            .expect("phase row");
        assert_eq!(row.next(), Some(phase));
        assert!(row.next().unwrap().parse::<u64>().unwrap() > 0);
        assert!(row.next().unwrap().parse::<f64>().unwrap() > 0.0);
    }
}

#[test]
fn timing_and_trace_include_actual_native_and_link_events() {
    let root = TestRoot::new("cli-trace");
    fs::write(root.join("main.jai"), "main :: () {}\n").unwrap();
    let out = jai(&root, &[
        "build",
        "main.jai",
        "--timings",
        "--trace",
        "trace.json",
    ]);
    assert_success(&out);
    let timings = String::from_utf8(out.stderr).unwrap();
    assert_timing_table(&timings);
    let trace: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("trace.json")).unwrap()).unwrap();
    for phase in ["check", "native_codegen", "link"] {
        assert!(timings.contains(phase), "{timings}");
        assert!(
            trace["traceEvents"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["name"] == phase && s["dur"].as_f64().unwrap() > 0.0),
            "missing {phase}"
        );
    }
}

#[test]
fn trace_orders_watched_library_and_unwatched_executable_on_one_clock() {
    let root = TestRoot::new("cli-workspace-trace");
    fs::write(
        root.join("build.jai"),
        r#"#import "Compiler";
#run {
    first := compiler_create_workspace();
    opts := get_build_options(first);
    opts.output_type = .DYNAMIC_LIBRARY;
    opts.output_executable_name = "dynlib";
    set_build_options(opts, first);
    compiler_begin_intercept(first);
    add_build_file("library.jai", first);
    while true {
        message := compiler_wait_for_message();
        if !message || message.kind == .COMPLETE break;
    }
    compiler_end_intercept(first);
    second := compiler_create_workspace();
    opts = get_build_options(second);
    opts.output_executable_name = "child";
    set_build_options(opts, second);
    add_build_file("child.jai", second);
    set_build_options_dc(.{do_output=false});
}
"#,
    )
    .unwrap();
    fs::write(
        root.join("library.jai"),
        r#"#program_export "answer" answer :: () -> s32 #c_call { return 7; }"#,
    )
    .unwrap();
    fs::write(root.join("child.jai"), "main :: () -> s32 { return 7; }").unwrap();
    assert_success(&jai(&root, &["meta", "build.jai", "--trace", "trace.json"]));
    assert!(
        fs::metadata(root.join(format!("dynlib{}", std::env::consts::DLL_SUFFIX)))
            .unwrap()
            .is_file()
    );
    assert_eq!(
        Command::new(root.join(host_executable("child")))
            .status()
            .unwrap()
            .code(),
        Some(7)
    );
    let trace: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("trace.json")).unwrap()).unwrap();
    let events = trace["traceEvents"].as_array().unwrap();
    let start = |e: &serde_json::Value| e["ts"].as_f64().unwrap();
    assert!(events.is_sorted_by(|a, b| start(a) <= start(b)));
    let links: Vec<_> = events.iter().filter(|e| e["name"] == "link").collect();
    let codegen: Vec<_> = events
        .iter()
        .filter(|e| e["name"] == "native_codegen")
        .collect();
    assert_eq!((links.len(), codegen.len()), (2, 2));
    // The metaprogram creates child #2 only after receiving COMPLETE for
    // child #1. File 0 is the first parse in each workspace. A late parse
    // in the parent must not stand in for the new workspace's first parse.
    let linked = start(links[0]) + links[0]["dur"].as_f64().unwrap();
    for phase in ["parse", "check"] {
        assert!(
            events.iter().any(|e| e["name"] == phase
                && (phase != "parse" || e["args"]["entity"] == 0)
                && start(e) >= linked
                && start(e) + e["dur"].as_f64().unwrap() <= start(codegen[1])),
            "second workspace {phase} must be between first link and second codegen"
        );
    }
}

#[test]
fn wasm_child_size_policy_survives_publication() {
    let root = TestRoot::new("cli-wasm-opts");
    fs::write(
        root.join("child.jai"),
        "#import \"Basic\"; main :: () {print(\"hello\\n\");}\n",
    )
    .unwrap();
    let mut sizes = Vec::new();
    for level in [0, 2] {
        fs::write(root.join("build.jai"),format!(r#"#import "Compiler"; #run {{w:=compiler_create_workspace(); o:=get_build_options(w); set_optimization(*o,.OPTIMIZED); o.llvm_options.code_gen_size_level={level}; o.output_executable_name="child.wasm"; set_build_options(o,w);add_build_file("child.jai",w);}}"#)).unwrap();
        assert_success(&jai(&root, &["meta", "build.jai", "-target", "wasm64"]));
        let image = fs::read(root.join("child.wasm")).unwrap();
        let size = wasmparser::Parser::new(0)
            .parse_all(&image)
            .find_map(|payload| match payload.unwrap() {
                wasmparser::Payload::CodeSectionStart { size, .. } => Some(size),
                _ => None,
            })
            .unwrap();
        sizes.push(size);
    }
    assert!(
        sizes[1] < sizes[0],
        "wasm code section (O2 vs O2+minsize): {sizes:?}"
    );
}

#[test]
fn workspace_cpu_and_cli_override_select_distinct_machine_instructions() {
    let root = TestRoot::new("cli-cpu");
    fs::write(root.join("pop.jai"), r#"#import "Basic"; B :: #import "Bit_Operations";
main :: () { s:u64=1789; for i:0..99 {s=((s<<7)^(s>>9))+cast(u64)B.popcount(s);} print("%\n",s); }"#).unwrap();
    fs::write(root.join("build.jai"),r#"#import "Compiler"; #run {w:=compiler_create_workspace(); o:=get_build_options(w); o.output_executable_name="pop"; set_optimization(*o,.OPTIMIZED); o.llvm_options.target_system_cpu="x86-64-v2"; set_build_options(o,w);add_build_file("pop.jai",w);}"#).unwrap();
    for (args, popcnt) in [
        (vec!["meta", "build.jai", "-target", "linux-x64"], true),
        (
            vec![
                "meta",
                "build.jai",
                "-target",
                "linux-x64",
                "-target-cpu",
                "x86-64",
            ],
            false,
        ),
    ] {
        assert_success(&jai(&root, &args));
        let assembly = Command::new(jai_test_support::require_host_tool("objdump"))
            .arg("-d")
            .arg(root.join("pop"))
            .output()
            .unwrap();
        assert_success(&assembly);
        let assembly = String::from_utf8(assembly.stdout).unwrap();
        assert_eq!(assembly.contains("\tpopcnt"), popcnt, "{assembly}");
    }
}

#[test]
fn jsonl_keeps_generated_ancestors_and_nonprimary_sources_with_their_references() {
    use jai_base::*;
    let span = TextRange::new(0, 1);
    // 0 is unrelated, diagnostic at 3 was generated from 2, itself from 1;
    // the cause points to a different source (4).
    let sources = (0..5)
        .map(|id| {
            let parent = match id {
                2 => Some(1),
                3 => Some(2),
                _ => None,
            };
            DiagnosticSource {
                source: DiagnosticSourceRef(id),
                file: FileId(id),
                revision: SourceRevision(0),
                path: format!("{id}.jai"),
                bytes: std::sync::Arc::from(&b"x"[..]),
                lines: LineIndex::new(b"x"),
                semantic_owner: None,
                source_origin: None,
                kind: if parent.is_some() {
                    SourceKind::Generated
                } else {
                    SourceKind::Physical
                },
                origin: parent.map(|p| DiagnosticSourceOrigin {
                    parent: DiagnosticSourceRef(p),
                    call_site: span,
                    definition_site: None,
                    label: "expansion".into(),
                }),
            }
        })
        .collect();
    let at = |id| DiagnosticReportRecord {
        diagnostic: Diagnostic::in_file(FileId(id), Severity::Error, span, "probe"),
        source: Some(DiagnosticSourceRef(id)),
    };
    let report = DiagnosticReport::new(
        DiagnosticSourceArena::from_sources(sources).unwrap(),
        DiagnosticGroupOrder {
            source_order: DiagnosticSourceOrder::Position(3),
            unit: None,
            sequence: 0,
        },
        DiagnosticCascadeGroup::new(at(3)).with_causes([at(4)]),
    );
    let mut out = Vec::new();
    jai_driver::write_diagnostic_report_jsonl_v1(&report, &mut out).unwrap();
    let rows = serde_json::Deserializer::from_slice(&out)
        .into_iter::<serde_json::Value>()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        rows.iter()
            .filter_map(|s| s["reference"].as_u64())
            .collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    assert_eq!(rows[1]["origin"]["parent_ref"], 1);
    assert_eq!(rows[2]["origin"]["parent_ref"], 2);
    assert_eq!(rows[4]["source_ref"], 3);
    assert_eq!(rows[5]["source_ref"], 4);
}

#[test]
fn native_cpu_builds_for_the_host_and_rejects_cross_targets() {
    let root = TestRoot::new("cli-native-cpu");
    fs::write(root.join("cpu.jai"), "main :: () -> s32 { return 7; }").unwrap();
    assert_success(&jai(&root, &["build", "cpu.jai", "-target-cpu", "native"]));
    assert_eq!(
        Command::new(root.join(host_executable("cpu")))
            .status()
            .unwrap()
            .code(),
        Some(7)
    );
    let other_linux = if cfg!(target_arch = "x86_64") {
        "linux-arm64"
    } else {
        "linux-x64"
    };
    for target in [other_linux, "wasm64"] {
        let output = jai(&root, &[
            "build",
            "cpu.jai",
            "--target",
            target,
            "-target-cpu",
            "native",
            "-o",
            "cross",
        ]);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(
            message.contains("-target-cpu native")
                && message.contains("host architecture")
                && message.contains("omit"),
            "{message}"
        );
        assert!(!root.join("cross").try_exists().unwrap());
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn release_counts_runtime_bits_with_popcnt_and_without_stack_traces() {
    let root = TestRoot::new("cli-release-popcnt");
    fs::write(
        root.join("population.jai"),
        r#"#import "Basic";
#import "Compiler";
BA :: #import "Bit_Array";
#run { if get_build_options().stack_trace compiler_report("release enabled stack traces"); }
main :: () -> s32 {
    word := cast(s64) get_command_line_arguments()[1][0];
    bits := BA.Bit_Array.{slots = .{1, *word}, count = 12};
    if context.stack_trace != null return 11;
    if BA.count_set_bits(*bits) != 2 return 12;
    return 0;
}
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["build", "population.jai", "-release"]));
    assert_success(
        &Command::new(root.join("population"))
            .arg("A")
            .output()
            .unwrap(),
    );
    // Inspect the Jai program, not POPCNTs brought in by the runtime archive.
    let disassembly = Command::new(jai_test_support::require_host_tool("objdump"))
        .arg("--disassemble=__jai_entry_point")
        .arg(root.join("population"))
        .output()
        .unwrap();
    assert_success(&disassembly);
    let assembly = String::from_utf8(disassembly.stdout).unwrap();
    assert!(assembly.contains("\tpopcnt"), "{assembly}");
}

#[test]
fn labeled_continue_restarts_the_named_while_loop() {
    let run = run_jai(
        r#"#import "Basic";
main :: () {
    x := 0;
    while cond := x < 5 {
        defer x += 1;
        for i: 0..1 {
            if x == 3 continue cond;
            print("%", x);
        }
        print(";");
    }
}
"#,
        "cli-while-label",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"00;11;22;44;");
}

#[test]
fn local_expand_loop_exits_unwind_to_the_defining_frame() {
    let run = run_jai(
        r#"#import "Basic";
visit :: () #expand {
    i := 0;
    while outer := i < 3 {
        i += 1;
        defer print("O");
        skip :: (stop: bool) #expand {
            defer print("M");
            if stop break outer;
            continue outer;
        }
        relay :: (stop: bool) #expand {
            defer print("R");
            for outer: 0..1 {
                defer print("I");
                skip(stop);
            }
            print("wrong");
        }
        for outer: 0..1 {
            defer print("C");
            relay(i == 2);
        }
        print("wrong");
    }
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-expand-lexical-loop",
    );
    assert_success(&run);
    // Continue, then break. Both pass through the relay's frame and a
    // same-labelled loop in the owner. Observe the same order in both engines.
    assert_eq!(run.stdout, b"MIRCOMIRCOMIRCOMIRCO");
}

#[test]
fn local_expand_distinguishes_its_defining_block_from_the_caller() {
    let run = run_jai(
        r#"#import "Basic";
visit :: () {
    base :: 7;
    total := 0;
    { base :: 2; total := 33; number(); print("% ", total); }
    number :: () #expand {
        amount :: #run base;
        total += amount;
        print("% % ", base, `base);
    }
    print("%;", total);
    #insert "read :: () -> int #expand { return base; } { base :: 2; print(\"%\", read()); }";
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-expand-defining-block",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"7 2 33 7;77 2 33 7;7");
}

#[test]
fn local_expand_calls_its_definition_site_overloads() {
    let run = run_jai(
        r#"#import "Basic";
visit :: (base: int) -> int {
    step :: () #expand { value, ok = step(base, 1, 2, 3); }
    value: int;
    ok: bool;
    {
        step :: (a: int, b: int, c: int, d: int) -> int, bool { return 0, false; }
        step();
    }
    if !ok return -1;
    return value;
}
step :: (a: int, b: int, c: int, d: int) -> int, bool { return a+b+c+d, true; }
answer :: #run visit(36);
#assert answer == 42;
main :: () { print("%\n", visit(18)); }
"#,
        "cli-expand-overloads",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"24\n");
}

#[test]
fn local_expand_keeps_sibling_overloads_at_equal_depth() {
    let run = run_jai(
        r#"main :: () {
    call :: (x: u8, y: u16) -> int { return 1; }
    call :: (x: u16, y: u8) -> int { return 2; }
    call :: () #expand { call(1, 1); }
    call();
}"#,
        "cli-expand-ambiguous",
    );
    let diagnostic = String::from_utf8_lossy(&run.stderr);
    assert_eq!(run.status.code(), Some(1), "{diagnostic}");
    for expected in [
        "4,26: Error: call is ambiguous between 2 overloads",
        "2,5: Note: `call(x: u8, y: u16)`",
        "3,5: Note: `call(x: u16, y: u8)`",
        "5,5: Note: expanded here",
    ] {
        assert_eq!(diagnostic.matches(expected).count(), 1, "{diagnostic}");
    }
}

#[test]
fn local_expand_cannot_reach_through_noncallable_shadows() {
    let run = run_jai(
        r#"call :: (x: int) -> int { return x; }
main :: () {
    call := 7;
    {
        call :: () #expand { call(1); }
        call();
    }
}"#,
        "cli-expand-shadow",
    );
    let diagnostic = String::from_utf8_lossy(&run.stderr);
    assert_eq!(run.status.code(), Some(1), "{diagnostic}");
    assert!(diagnostic.contains("too many arguments"), "{diagnostic}");
}

#[test]
fn local_expand_rejects_names_private_to_callers() {
    for body in [
        "example :: () #expand { bad = 1; } { bad := 0; example(); }",
        "#insert #code { example :: () #expand { bad = 1; } { bad := 0; example(); } }",
        "example :: () #expand { bad(); } { bad :: () {} example(); }",
        "example :: () #expand { bad = 1; } relay :: () #expand { bad := 0; example(); } relay();",
    ] {
        let run = run_jai(
            &format!("main :: () {{ {body} }}"),
            "cli-expand-private-name",
        );
        let diagnostic = String::from_utf8_lossy(&run.stderr);
        assert_eq!(run.status.code(), Some(1), "{diagnostic}");
        assert!(diagnostic.contains("undeclared name bad"), "{diagnostic}");
    }
}

#[test]
fn forward_local_constants_use_their_lexical_block() {
    let run = run_jai(
        r#"#import "Basic";
show :: (choices: []string) { print("%", choices[0]); }
render :: () #expand {
    #assert #exists(colors);
    show(colors);
    #if false { ignored :: unknown; }
    #if true { #assert active == 5; active :: 5; }
    code :: #code { code := 123; };
    colors :: string.["blue", "green"];
}
visit :: () {
    base :: 3;
    { base :: base + 6; #assert base == 9; print("%", result); }
    result :: base + amount;
    amount :: 4;
    { print("%", result); result :: 8; }
    print("%", result);
    render();
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-forward-constant",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"787blue787blue");
}

#[test]
fn detached_readers_share_the_lexical_constant_and_its_initializer() {
    let run = run_jai(
        r#"#import "Basic";
value :: () -> int { print("init;"); return 7; }
visit :: () {
    reader :: () -> int { return B.min(COUNT, 99); }
    reader :: (other: string) -> int { return 0; }
    unused :: () { missing(COUNT); }
    Weight :: struct { a: [COUNT]u8; }
    total :: #run reader() + OFFSET;
    #assert total == 10;
    #assert size_of(Weight) == COUNT;
    COUNT :: #run value();
    OFFSET :: 3;
    B :: #import "Basic";
    print("%;%;", reader(), total);
}
expanded :: () #expand {
    outer :: 2;
    { nested :: #run outer; outer :: outer + 1; print("%;", nested); }
}
main :: () { visit(); expanded(); }
"#,
        "cli-detached-constant",
    );
    assert_success(&run);
    // Native output may precede the compiler's buffered CTFE output.
    assert!(matches!(
        run.stdout.as_slice(),
        b"7;10;3;init;" | b"init;7;10;3;"
    ));
}

#[test]
fn forward_local_constants_reject_cycles_and_do_not_hoist_storage() {
    for (body, expected) in [
        ("a :: b; b :: a;", "cyclic local constant initializer"),
        (
            "a :: #run b; b :: #run a;",
            "cyclic local constant initializer",
        ),
        ("x := y; y := 1;", "undeclared name y"),
        ("{ inner :: 1; } x := inner;", "undeclared name inner"),
    ] {
        let output = run_jai(
            &format!("main :: () {{ {body} }}"),
            "cli-forward-constant-error",
        );
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{diagnostic}");
        assert!(diagnostic.contains(expected), "{diagnostic}");
    }
}

#[test]
fn aggregate_iteration_borrows_elements_but_scalars_have_their_own_slots() {
    let run = run_jai(
        r#"#import "Basic";
Row :: struct { n: int; }
make :: (n: int) -> [1]Row { return Row.[.{n}]; }
trace: int;
post :: () #expand {
    for i: 1..2 for row: make(i) { `defer trace = trace * 10 + row.n; }
}
probe :: () {
    trace = 0;
    { post(); }
    assert(trace == 21);
    cells: [2][3]int;
    for row: cells for *cell: row cell.* = 17;
    assert(cells[1][2] == 17);
    for cells[0] { assert(*it != *cells[0][it_index]); it += 1; assert(it == 18); }
    assert(cells[0][0] == 17);
    storage := Row.[.{4}, .{9}];
    view: []Row = storage;
    for view {
        assert(*it == *view[it_index]);
        if it.n == 4 { remove it; assert(it.n == 9); }
    }
    assert(view.count == 1);
}
#run { probe(); }
main :: () { probe(); }
"#,
        "cli-aggregate-iteration",
    );
    assert_success(&run);
}

#[test]
fn aggregate_iteration_rejects_writes_through_the_binding() {
    let root = TestRoot::new("iterator-write");
    for write in [
        "it.n += 1;",
        "it = .{3};",
        "using it; n = 1;",
        "it.n, x = pair();",
    ] {
        let source = format!(
            "Row :: struct {{ n: int; }} pair :: () -> int, int {{ return 1, 2; }} main :: () {{ rows: [2]Row; x: int; for rows {{ {write} }} }}"
        );
        fs::write(root.join("main.jai"), &source).unwrap();
        let output = jai(&root, &["check", "main.jai"]);
        let text = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success()
                && text.contains("aggregate iterator")
                && text.contains("local copy")
                && text.contains("for *"),
            "{write}: {text}"
        );
    }
}

#[test]
fn bare_exits_follow_the_invocation_through_relays_and_iterator_hooks() {
    let run = run_jai(
        r#"#import "Basic";
skip :: () #expand { defer print("S"); continue; }
Counter :: struct { limit: int; }
for_expansion :: (counter: *Counter, body: Code, flags: For_Flags) #expand {
    `it := 0;
    advance :: () #expand {
        defer print("A");
        if it == 1 return;
        if it >= counter.limit break;
        continue;
    }
    relay :: () #expand {
        defer print("R");
        for inner: 0..1 { advance(); print("+"); }
    }
    while it < counter.limit {
        defer print("W");
        it += 1;
        relay();
        #insert (continue = { print("C"); continue; }, break = { print("X"); break; }) body;
        print("wrong");
    }
    print("E");
}
visit :: () {
    stop :: () #expand {
        defer print("T");
        for own: 0..1 { if own == 0 continue; break; }
        break;
    }
    for Counter.{3} {
        defer print("B");
        print("%", it);
        if it < 3 skip();
        stop();
        print("wrong");
    }
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-expand-invocation-loop",
    );
    assert_success(&run);
    // advance returns, continues, then breaks in relay's loop. Hooks run
    // before transfers unwind the helper, inserted body and iterator loop.
    let trace = b"A+A+R1CSBWAAR2CSBWAR3XTBWE";
    assert_eq!(run.stdout, [trace.as_slice(), trace.as_slice()].concat());
}

#[test]
fn inserted_for_exits_resolve_the_authors_enclosing_labels() {
    let run = run_jai(
        r#"#import "Basic";
#import "Bucket_Array";
visit :: () {
    values: Bucket_Array(int, 2);
    defer bucket_array_reset(*values);
    bucket_array_add(*values, 7);
    bucket_array_add(*values, 8);
    numbers := int.[1, 2, 3];
    packets: []int = numbers;
    for packet: packets {
        defer print("P");
        print("%", packet);
        for* values {
            defer print("B");
            if it.* == 7 continue;
            if packet == 1 continue packet;
            break packet;
        }
        print("wrong");
    }
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-for-loops",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"1BBP2BBP1BBP2BBP");
}

#[test]
fn inserted_for_label_uses_its_hook_not_a_private_loop() {
    let run = run_jai(
        r#"#import "Basic";
Series :: struct { last: int; }
for_expansion :: (s: *Series, body: Code, flags: For_Flags) #expand {
    defer print("E");
    for packet: 1..s.last {
        defer print("W");
        `it := packet;
        #insert (continue = { print("C"); continue; }) body;
        print("wrong");
    }
}
visit :: () {
    for packet: Series.{2} {
        defer print("P");
        print("%", packet);
        skip :: () #expand { continue packet; }
        if packet == 1 skip();
        for inner: 0..0 {
            for other: Series.{2} {
                defer print("B");
                continue packet;
            }
        }
        print("wrong");
    }
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-for-nested",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"1CPW2CBWEPWE1CPW2CBWEPWE");
}

#[test]
fn local_expand_forward_call_and_backticked_label_select_the_inner_loop() {
    let run = run_jai(
        r#"#import "Basic";
main :: () {
    for value: 0..1 {
        for inner: 0..1 {
            print("%", value);
            skip();
            print("wrong");
        }
        print(";");
        skip :: () #expand { continue; }
    }
    for outer: 0..1 {
        stop :: () #expand { `break outer; }
        for outer: 0..1 { stop(); }
        print("ok");
    }
}
"#,
        "cli-expand-caller-loop",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"00;11;okok");
}

#[test]
fn local_expand_rejects_caller_only_labels_and_ordinary_procedures_cannot_jump_out() {
    let root = TestRoot::new("cli-no-lexical-loop");
    let no_label = "no enclosing loop named outer";
    let no_loop = "loop control outside a loop";
    for (source, expected) in [
        (
            "main :: () { stop :: () #expand { break outer; } for outer: 0..1 { stop(); } }",
            no_label,
        ),
        (
            "main :: () { while outer := true { stop :: () { break outer; } stop(); } }",
            no_label,
        ),
        (
            "main :: () { stop :: () #expand { break; } stop(); }",
            no_loop,
        ),
        (
            r#"Two :: struct {}
            for_expansion :: (t: *Two, body: Code, flags: For_Flags) #expand {
                `it := 0; `it_index := 0; #insert body; it = 1; #insert body;
            }
            main :: () { for outer: 0..2 { for Two.{} { break; } } }"#,
            no_loop,
        ),
        (
            "stop :: () #expand { break; } main :: () { stop(); }",
            no_loop,
        ),
        (
            "main :: () { for 0..1 { stop :: () #expand { break; } \
             later :: () #expand { for 0..1 { `defer { stop(); } } } later(); } }",
            "loop has ended before this caller defer runs",
        ),
        (
            "main :: () { while true { stop :: () { break; } stop(); } }",
            no_loop,
        ),
    ] {
        fs::write(root.join("main.jai"), source).unwrap();
        let check = jai(&root, &["check", "main.jai", "--no-color"]);
        assert!(!check.status.success());
        let error = String::from_utf8_lossy(&check.stderr);
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn adjacent_print_placeholders_consume_two_values_at_compile_time_and_runtime() {
    let run = run_jai(
        r#"#import "Basic";
#run { print("ctfe %%!\n", 12, 34); }
main :: () { print("native %%!\n", 56, 78); }
"#,
        "cli-adjacent-placeholders",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"ctfe 1234!\nnative 5678!\n");
}

#[test]
fn shared_body_selects_execution_stage_before_folding_guards() {
    let run = run_jai(
        r#"#import "Basic";
#import "Compiler";
AT_FILE :: #compile_time;
record :: (hits: *int) -> bool { hits.* += 1; return true; }
baked :: ($mode: bool = #compile_time) -> bool { return mode; }
report :: (actual := #compile_time) {
    #assert AT_FILE;
    at_check :: #compile_time;
    #if !at_check stage := "ctfe"; else absent();
    if !#compile_time stage = "native";
    x, y, checks: int;
    a := #compile_time && record(*x);
    b := #compile_time || record(*y);
    n := ifx !!#compile_time then 11 else 22;
    if record(*checks) && (!#compile_time == false) {
        options := get_build_options();
        print("args %\n", options.compile_time_command_line.count);
    }
    print("% % % % % % % %\n", stage, #compile_time, !#compile_time, a, b, x, y, n);
    print("checks %, default %, baked % %\n", checks, actual, baked(), baked(#compile_time));
}
#run report();
main :: () { report(); }
"#,
        "cli-execution-stage",
    );
    assert_success(&run);
    assert_eq!(
        run.stdout,
        b"args 0\nctfe true false true true 1 0 11\nchecks 1, default true, baked false false\n\
          native false true false true 0 1 22\nchecks 1, default false, baked false false\n"
    );
}

#[test]
fn no_reset_array_keeps_the_allocator_callable() {
    assert_success(&run_jai(
        r#"#import "Basic";
#no_reset sizes: [..]int;
#run { array_add(*sizes, 17); array_add(*sizes, 25); }
main :: () -> s32 {
    if sizes.allocator.proc != context.allocator.proc return 1;
    old := sizes.allocated;
    array_reserve(*sizes, old + 1);
    if sizes.allocated <= old || sizes.count != 2 || sizes[0] + sizes[1] != 42 return 2;
    array_reset(*sizes);
    if sizes.data != null || sizes.count != 0 || sizes.allocated != 0 return 3;
    return 0;
}
"#,
        "cli-retained-array",
    ));
}

#[test]
fn unused_insert_hooks_skip_inactive_and_inner_loop_transfers() {
    assert_success(&run_jai(
        r#"relay :: (body: Code) #expand {
    #insert (break=#assert(false), continue=#assert(false), remove=#assert(false)) body;
}
probe :: () -> s32 {
    n: s32;
    relay(#code {
        #if false { remove; }
        for i: 1..3 {
            if i == 1 continue;
            n += 1;
            break;
        }
        values := int.[1, 2];
        slice: []int = values;
        for x: slice if x == 2 remove x;
        n += cast(s32) slice.count;
    });
    return n - 2;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "insert-inactive",
    ));
}

#[test]
fn bare_hooks_follow_nested_transfers_once_per_use() {
    assert_success(&run_jai(
        r#"relay :: (p: *s32, body: Code) #expand {
    #insert (break=mark(p, 1), continue=mark(p, 10), remove=mark(p, 100)) body;
}
mark :: (p: *s32, amount: s32) { p.* += amount; }
probe :: () -> s32 {
    n: s32;
    for i: 1..1 { relay(*n, #code { #insert "break; continue;"; remove; remove; }); }
    return n - 211;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "insert-accepted",
    ));
}

#[test]
fn selected_bare_insert_assert_reports_the_authored_directive() {
    let run = run_jai(
        r#"relay :: (p: *s32, body: Code) #expand {
    #insert (remove=#assert(false)) body;
}
mark :: (p: *s32) { p.* += 43; }
probe :: () -> s32 {
    n: s32;
    for i: 1..1 { relay(*n, #code { remove; }); }
    return n - 43;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "insert-reject",
    );
    let errors = String::from_utf8_lossy(&run.stderr);
    assert!(!run.status.success());
    assert!(errors.contains("compile-time assertion failed"), "{errors}");
    assert!(errors.contains("#assert(false)"), "{errors}");
    assert!(errors.contains("expanded here"), "{errors}");
}

#[test]
fn named_remove_keeps_the_selected_cursor_across_nested_loop_kinds() {
    let run = run_jai(
        r#"#import "Basic";
report :: (mode: int) {
    left, right: [..]int;
    defer array_free(left);
    defer array_free(right);
    array_add(*left, 22); array_add(*left, 33);
    array_add(*right, 22); array_add(*right, 44);
    trace := 0;
    for x: left {
        trace = trace * 100 + x;
        for y: right {
            if x != y continue;
            if mode == 0 remove x;
            if mode == 1 remove y;
            if mode == 2 remove;
            if mode == 3 { remove x; remove y; }
            continue x;
        }
        trace = trace * 100 + 99;
    }
    print("mode %, counts % %, trace %\n", mode, left.count, right.count, trace);
}
visit :: () {
    report(0); report(1); report(2); report(3);
    store := int.[22, 33];
    rows: []int = store;
    exited := 0;
    for row: rows {
        for 0..0 {
            if row != 22 continue;
            defer exited = exited * 10 + 1;
            defer exited = exited * 10 + 3;
            remove row;
            continue row;
        }
        exited = exited * 10 + 2;
    }
    print("range %, survivor %, exits %\n", rows.count, rows[0], exited);
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-named-remove",
    );
    assert_success(&run);
    let expected = b"mode 0, counts 1 2, trace 223399\n\
             mode 1, counts 2 1, trace 223399\n\
             mode 2, counts 2 1, trace 223399\n\
             mode 3, counts 1 1, trace 223399\n\
             range 1, survivor 33, exits 312\n";
    assert_eq!(
        run.stdout,
        [expected.as_slice(), expected.as_slice()].concat()
    );
}

#[test]
fn named_remove_distinguishes_definition_and_caller_loops() {
    let run = run_jai(
        r#"#import "Basic";
visit :: () {
    store1 := int.[22, 33];
    store2 := int.[44, 55];
    left: []int = store1;
    right: []int = store2;
    for element: left {
        cut :: () #expand { remove element; }
        cut_caller :: () #expand { `remove element; }
        if element == 22 {
            for element: right {
                if element != 44 break;
                cut();
                cut_caller();
                continue;
            }
        }
    }
    print("counts % % survivors % %\n", left.count, right.count, left[0], right[0]);
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-lexical-remove",
    );
    assert_success(&run);
    let expected = b"counts 1 1 survivors 33 55\n";
    assert_eq!(
        run.stdout,
        [expected.as_slice(), expected.as_slice()].concat()
    );
}

#[test]
fn named_remove_does_not_confuse_custom_iterator_and_outer_bindings() {
    let run = run_jai(
        r#"#import "Basic";
Counter :: struct { removals: int; }
for_expansion :: (counter: *Counter, body: Code, flags: For_Flags) #expand {
    for private: 0..0 {
        `it := 44;
        `it_index := private;
        #insert (remove = { counter.removals += 1; }) body;
    }
}
visit :: () {
    store := int.[22, 33];
    items: []int = store;
    c: Counter;
    for row: items {
        for entry: c {
            if row == 22 {
                remove row;
                continue row;
            }
            #insert (remove = #assert(false)) #code { remove entry; };
            cut :: () #expand { `remove; }
            cut();
        }
    }
    print("count % survivor % removals %\n", items.count, items[0], c.removals);
}
#run { visit(); }
main :: () { visit(); }
"#,
        "cli-iterator-remove",
    );
    assert_success(&run);
    let expected = b"count 1 survivor 33 removals 2\n";
    assert_eq!(
        run.stdout,
        [expected.as_slice(), expected.as_slice()].concat()
    );
}

#[test]
fn remove_checks_that_the_explicit_target_is_active_and_removable() {
    let root = TestRoot::new("cli-remove-target-errors");
    for (source, expected) in [
        (
            "main :: () { xs: [..]int; for outer: 0..0 { for inner: xs { remove outer; } } }",
            "target loop does not support remove",
        ),
        (
            "main :: () { #insert (remove = {}) #code { remove other; }; }",
            "no enclosing loop named other",
        ),
        (
            "main :: () { xs: [..]int; for inner: xs { remove inner + 1; } }",
            "remove expects a loop binding name",
        ),
        (
            r#"#import "Basic";
Rows :: struct { data: []int; }
for_expansion :: (rows: *Rows, body: Code, flags: For_Flags) #expand {
    for private: rows.data { `it := private; #insert body; }
}
main :: () { rows: Rows; for item: rows { remove item; } }"#,
            "loop item does not support remove",
        ),
    ] {
        fs::write(root.join("main.jai"), source).unwrap();
        let check = jai(&root, &["check", "main.jai", "--no-color"]);
        assert!(!check.status.success());
        let error = String::from_utf8_lossy(&check.stderr);
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn repeated_table_removal_cannot_change_the_survivor_count() {
    let run = run_jai(
        r#"
#import "Basic";
#import "Hash_Table";
visit :: (table: *Table(int, int), again: bool) {
    for value, key: table if key == 19 {
        remove value;
        if again remove value;
    }
}
main :: () {
    t: Table(int, int);
    table_add(*t, 17, 100);
    table_add(*t, 19, 200);
    visit(*t, false);
    assert(t.count == 1 && table_contains(*t, 17) && !table_contains(*t, 19));
    table_add(*t, 19, 200);
    visit(*t, true);
}
"#,
        "table-double-remove",
    );
    assert!(!run.status.success());
    assert!(
        String::from_utf8_lossy(&run.stderr).contains("current entry was already removed"),
        "{run:?}"
    );
}

#[test]
fn hash_table_keeps_live_storage_and_does_not_bake_the_default_allocator() {
    let run = run_jai(
        r#"#import "Basic";
#import "Hash_Table";
#no_reset t: Table(int, int);
#run {
    table_add(*t, 1, 21);
    memory := t.entries.data;
    table_add(*t, 2, 22);
    print("same %, baked %, owns %\n", memory == t.entries.data, t.baked_storage, t.allocator.proc != null);
}
main :: () {
    defer deinit(*t);
    memory := t.entries.data;
    table_add(*t, 3, 23);
    found, result := table_find(*t, 2);
    print("same %, baked %, owns %, count %, found %, result %\n",
          memory == t.entries.data, t.baked_storage, t.allocator.proc != null, t.count, found, result);
}
"#,
        "cli-table-stage",
    );
    assert_success(&run);
    assert_eq!(
        run.stdout,
        b"same true, baked true, owns false\n\
          same false, baked false, owns true, count 3, found true, result 22\n"
    );
}

#[test]
fn braced_assertion_requires_a_condition_expression() {
    let out = run_jai("#assert { return true; }\nmain :: () {}", "braced-assert");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{out:?}");
    assert!(
        err.contains("#assert requires a condition expression, not a block"),
        "{err}"
    );
    assert!(err.contains("main.jai:1,9"), "{err}");
    assert!(err.contains("#assert valid();"), "{err}");
}

#[test]
fn basic_enum_helpers_distinguish_carrier_bits_from_numeric_extrema() {
    let run = run_jai(
        r#"#import "Basic";
Signed :: enum s64 { A :: -7; B :: 17; }
Unsigned :: enum u64 { A :: 2; B :: 0x7fffffffffffffff; }
Compact :: enum u16 { A; C :: 31; B :: 3; }
High :: enum u64 { HIGH :: 0x8000000000000000; }
round_trip :: () -> bool {
    values := enum_values_as_s64(High);
    return cast,no_check(u64) values[0] == 0x8000000000000000;
}
#assert #run round_trip();
#assert enum_highest_value(Compact) == 31;
#assert enum_highest_value(Unsigned) == 0x7fffffffffffffff;
main :: () -> s32 {
    if !round_trip() return 5;
    values := enum_values_as_s64(Signed);
    low, high := enum_range(Signed);
    print("%, %; %, %; %\n", values[0], values[1], low, high, enum_highest_value(Signed));
    values = enum_values_as_s64(Unsigned);
    low, high = enum_range(Unsigned);
    print("%, %; %, %; %\n", values[0], values[1], low, high, enum_highest_value(Unsigned));
    return 0;
}
"#,
        "enum-helpers-s64",
    );
    assert_success(&run);
    assert_eq!(
        run.stdout,
        b"-7, 17; -7, 17; 17\n\
          2, 9223372036854775807; 2, 9223372036854775807; 9223372036854775807\n"
    );
    for (source, diagnostic) in [
        (
            r#"#import "Basic";
Wide :: enum u128 { A :: 1; B :: 0x10000000000000001; }
main :: () {
    values := enum_values_as_s64(Wide);
    print("%, %\n", values[0], values[1]);
}
"#,
            "s64 enum helpers do not support 128-bit enums",
        ),
        (
            r#"#import "Basic";
Wide :: enum s128 { A :: -7; B :: 17; }
main :: () {
    low, high := enum_range(Wide);
    print("%, %\n", low, high);
}
"#,
            "s64 enum helpers do not support 128-bit enums",
        ),
        (
            r#"#import "Basic";
Wide :: enum_flags u128 { A :: 1; B :: 0x10000000000000000; }
Highest :: #run enum_highest_value(Wide);
main :: () { print("%\n", Highest); }
"#,
            "s64 enum helpers do not support 128-bit enums",
        ),
        (
            r#"#import "Basic";
Wide :: enum u64 { A :: 1; B :: 0x8000000000000000; }
main :: () { low, high := enum_range(Wide); print("%, %\n", low, high); }
"#,
            "enum has a declared value outside the s64 range",
        ),
        (
            r#"#import "Basic";
Wide :: enum_flags u64 { A :: 1; B :: 0x8000000000000000; }
main :: () { print("%\n", enum_highest_value(Wide)); }
"#,
            "enum has a declared value outside the s64 range",
        ),
    ] {
        let out = run_jai(source, "enum-helpers-out-of-range");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && err.contains(diagnostic), "{err}");
    }
}

#[test]
fn assertion_calls_run_once_in_their_lexical_scope() {
    let run = run_jai(
        r#"#import "Basic";
Tag :: enum u16 { A; C :: 31; B :: 3; }
#assert enum_highest_value(Tag) <= 32;
observe :: (x: int) -> int { print("%", x); return x; }
main :: () {
    limit :: 31;
    highest :: () -> int { return enum_highest_value(Tag); }
    value: Tag;
    #assert enum_highest_value(type_of(value)) == limit;
    #assert observe(1 + (#run observe(2))) + 28 == highest() && highest() == limit;
    #assert highest() == limit || observe(4) == 4;
}
"#,
        "assertion-calls",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"23");
    for (condition, diagnostic) in [
        (
            "#assert enum_highest_value(Tag) <= 30, \"tag overflow\";",
            "compile-time assertion failed: tag overflow",
        ),
        (
            "n: int; #assert accept(n);",
            "expected a compile-time condition",
        ),
        ("#if accept(1) {}", "expected a compile-time condition"),
    ] {
        let source = format!(
            r#"#import "Basic";
Tag :: enum u16 {{ A; C :: 31; B :: 3; }}
n :: 1;
accept :: (n: int) -> bool {{ return true; }}
main :: () {{ {condition} }}"#
        );
        let out = run_jai(&source, "invalid-assertion-call");
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(diagnostic),
            "{source}: {out:?}"
        );
    }
}

#[test]
fn qualified_enum_field_defaults_and_array_extents_match_at_compile_time_and_runtime() {
    let run = run_jai(
        r#"#import "Basic";
Event_Type :: enum u32 {
    UNINITIALIZED :: 0;
    READY :: 1;
}
Key_Code :: enum u32 {
    UNKNOWN :: 0;
    ENTER :: 13;
}
Event :: struct {
    type: Event_Type = Event_Type.READY;
    key_code: Key_Code = Key_Code.ENTER;
}
Button :: enum u32 {
    A;
    B;
    COUNT;
}
State :: struct {
    buttons: [Button.COUNT] bool;
}
check :: () -> s64 {
    e: Event;
    s: State;
    if e.type != .READY return 1;
    if e.key_code != .ENTER return 2;
    if s.buttons.count != 2 return 3;
    return 42;
}
#run { print("ctfe=%\n", check()); }
main :: () { print("native=%\n", check()); }
"#,
        "cli-qualified-enum-defaults-extents",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"ctfe=42\nnative=42\n");
}

#[test]
fn type_info_none_preserves_nested_identity_and_layout_without_demanding_members() {
    let run = run_jai(
        r#"#import "Basic";
observe :: (what: string) -> int { print("%\n", what); return 1; }
Hidden :: struct #type_info_none {
    n: int = 7;
    unused :: #run observe("constant");
    inspect :: (bytes: [#run observe("signature")]u8) { #run observe("body"); }
    identity :: (n: int) -> int { return n; }
}
Outer :: struct { payload: Hidden; tail: int; }
check :: () -> s32 {
    obj: Outer;
    if obj.payload.n != 7 return 8;
    obj.payload.n = Hidden.identity(42);
    obj.tail = 7;
    if obj.payload.n != 42 || obj.tail != 7 return 1;
    if size_of(Hidden) != size_of(int) || size_of(Outer) != 2 * size_of(int) return 2;
    rows := type_info(Outer).members;
    if rows.count != 2 || rows[1].offset_in_bytes != size_of(Hidden) return 3;
    inner := rows[0].type;
    if inner != type_info(Hidden) || inner.type != .STRUCT return 4;
    info := cast(*Type_Info_Struct) inner;
    if info.name != "Hidden" || info.runtime_size != size_of(Hidden) return 5;
    if !(info.textual_flags & .TYPE_INFO_NONE) return 6;
    if info.members.count != 0 || info.constant_storage.count != 0 return 7;
    if info.initializer == null return 9;
    info.initializer(*obj.payload);
    if obj.payload.n != 7 return 10;
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
        "type-info-none",
    );
    assert_success(&run);
    assert_eq!(run.stdout, b"");
}

#[test]
fn type_info_procedure_erasure_is_local_to_reflected_fields_and_overloads() {
    assert_success(&run_jai(
        r#"
Op :: #type (n: int) -> int;
increment :: (n: int) -> int { return n + 1; }
Ordinary :: struct { callback: Op; }
Packet :: struct #type_info_no_size_complaint { callback: Op; }
Table :: struct #type_info_procedures_are_void_pointers #type_info_no_size_complaint {
    callback: Op;
    data: *void;
    pick :: (n: int) -> int { return n + 1; }
    pick :: (n: bool) -> int { return 7; }
}
check :: () -> s32 {
    table: Table;
    table.callback = increment;
    n: int = 41;
    if table.callback(n) != 42 || Table.pick(n) != 42 || Table.pick(true) != 7 return 1;
    info := type_info(Table);
    if info.runtime_size != size_of(Table) || size_of(Table) != 2 * size_of(*void) return 2;
    if !(info.textual_flags & .TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS) return 3;
    if !(info.textual_flags & .TYPE_INFO_NO_SIZE_COMPLAINT) return 4;
    rows := info.members;
    if rows.count != 4 || rows[0].offset_in_bytes != 0 || rows[1].offset_in_bytes != size_of(Op) return 5;
    for row, i: rows {
        if row.type != type_info(*void) return 6;
        if i == 1 {
            if row.flags & .PROCEDURE_WITH_VOID_POINTER_TYPE_INFO return 7;
            continue;
        }
        if !(row.flags & .PROCEDURE_WITH_VOID_POINTER_TYPE_INFO) return 8;
        if i == 0 {
            if row.name != "callback" || row.flags & .CONSTANT return 9;
        } else {
            if row.name != "pick" || !(row.flags & .CONSTANT) || row.offset_in_bytes != -1 return 10;
        }
    }
    packet := type_info(Packet);
    if !(packet.textual_flags & .TYPE_INFO_NO_SIZE_COMPLAINT) return 11;
    if packet.runtime_size != size_of(Packet) || packet.members.count != 1 return 12;
    plain := type_info(Ordinary);
    if plain.textual_flags & .TYPE_INFO_NO_SIZE_COMPLAINT return 13;
    if plain.members[0].type.type != .PROCEDURE || packet.members[0].type != plain.members[0].type return 14;
    if plain.members[0].flags & .PROCEDURE_WITH_VOID_POINTER_TYPE_INFO return 15;
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
        "type-info-procedure-erasure",
    ));
}

#[test]
fn reflection_exposes_associated_signatures_without_activating_bodies() {
    assert_success(&run_jai(
        r#"
encode :: (value: *Sample) -> u8 { return value.id; }
Sample :: struct {
    id: u8;
    Reading :: struct { delta: s32; }
    apply :: (value: *Sample, r: Reading) -> s32 { return unavailable(value, r); }
    limit: u8;
    #if true apply :: (value: *Sample, units: u8) -> u8 { return units; }
    write :: encode;
}
#assert size_of(Sample) == 2 && type_info(Sample).members.count == 6;
check :: () -> s32 {
    rows := type_info(Sample).members;
    if rows.count != 6 || rows[0].offset_in_bytes != 0 || rows[3].offset_in_bytes != 1 return 1;
    if rows[1].name != "Reading" || rows[1].type.type != .TYPE return 2;
    for row, i: rows {
        if i == 0 || i == 3 continue;
        if !(row.flags & .CONSTANT) || row.offset_in_bytes != -1 return 3;
        if i == 1 continue;
        if row.type.type != .PROCEDURE return 4;
        proc := cast(*Type_Info_Procedure) row.type;
        if proc.argument_types[0] != type_info(*Sample) return 5;
        if i == 5 {
            if row.name != "write" || proc.argument_types.count != 1 return 6;
        } else {
            if row.name != "apply" || proc.argument_types.count != 2 return 7;
            if i == 2 && proc.argument_types[1] != type_info(Sample.Reading) return 8;
            if i == 4 && proc.argument_types[1] != type_info(u8) return 9;
        }
        if proc.return_types[0] != (ifx i == 2 then type_info(s32) else type_info(u8)) return 10;
    }
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
        "associated-signatures",
    ));
}

#[test]
fn reflected_method_can_supply_the_only_source_of_a_callback_type() {
    assert_success(&run_jai(
        r#"
Catalog :: struct {
    entry :: (x: s32) -> s32 { return x + 1; }
}
// Do not introduce a procedure Type literal in this product.
Callback :: #run -> Type {
    for row: type_info(Catalog).members {
        if row.name == "entry" return cast(Type) row.type;
    }
    return void;
};
main :: () -> s32 {
    f: Callback = Catalog.entry;
    return f(41) - 42;
}
"#,
        "reflected-method-callback",
    ));
}

#[test]
fn associated_procedure_descriptors_are_distinct_from_each_other_and_the_signature() {
    assert_success(&run_jai(
        r#"
Catalog :: struct {
    left :: (x: s32) -> s32 { return x; }
    right :: (x: s32) -> s32 { return x + 1; }
}
Signature :: #type (x: s32) -> s32;
check :: () -> s32 {
    rows := type_info(Catalog).members;
    if rows.count != 2 return 1;
    if rows[0].type == rows[1].type return 2;
    signature := cast(*Type_Info) type_info(Signature);
    if rows[0].type == signature || rows[1].type == signature return 3;
    t: Type = Signature;
    if cast(*Type_Info) t != signature return 4;
    if rows[0].type != type_info(Catalog).members[0].type return 5;
    return 0;
}
#assert #run check() == 0;
main :: () -> s32 { return check(); }
"#,
        "associated-procedure-identity",
    ));
}

#[test]
fn aggregate_notes_and_specified_flags_survive_reflection() {
    assert_success(&run_jai(
        r#"
Record :: struct @Kind(5) { amount: int; @Cell } @"second tag"
Box :: struct(T: Type) @Container { data: T; }
Mode :: enum u8 #specified { RAW :: 1; }
Other :: enum u8 { RAW :: 1; }
Bits :: enum_flags u8 #specified { RAW :: 1; }
verify :: () -> bool {
    Local :: union @LocalTag { word: u32; }
    r := type_info(Record);
    if r.notes.count != 2 || r.notes[0] != "Kind(5)" || r.notes[1] != "second tag" return false;
    if r.members[0].notes.count != 1 || r.members[0].notes[0] != "Cell" return false;
    if type_info(Local).notes.count != 1 || type_info(Local).notes[0] != "LocalTag" return false;
    b := type_info(Box(u16));
    src := b.polymorph_source_struct;
    if b.notes.count != 1 || b.notes[0] != "Container" return false;
    if !src || src.notes.count != 1 || src.notes[0] != "Container" return false;
    if !(type_info(Mode).enum_type_flags & .SPECIFIED) return false;
    if type_info(Other).enum_type_flags & .SPECIFIED return false;
    flags := type_info(Bits).enum_type_flags;
    return (flags & .SPECIFIED) != 0 && (flags & .FLAGS) != 0;
}
#assert #run verify();
main :: () -> s32 { if !verify() return 1; return 0; }
"#,
        "aggregate-metadata",
    ));
}

#[test]
fn enum_padding_retains_reflected_names_values_and_progression() {
    assert_success(&run_jai(
        r#"
Width :: enum u8 { X :: 1; _ :: 3; Y :: 1; _ :: 2; Z; }
Mode :: enum_flags u8 { A; _; _; B; }
verify :: () -> s32 {
    w := type_info(Width);
    if w.names.count != 5 || w.values.count != 5 return 1;
    if w.names[1] != "_" || w.names[3] != "_" || w.names[4] != "Z" return 2;
    if w.values[1] != 3 || w.values[3] != 2 || cast(int) Width.Z != 3 return 3;
    f := type_info(Mode);
    if f.names.count != 4 || f.values.count != 4 return 4;
    if f.names[1] != "_" || f.names[2] != "_" || f.names[3] != "B" return 5;
    if f.values[1] != 2 || f.values[2] != 4 || cast(int) Mode.B != 8 return 6;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "enum-padding",
    ));
}

#[test]
fn enum_padding_does_not_bind_or_relax_checks() {
    for (definition, use_site, diagnostic) in [
        (
            "enum_flags { _A; _; _; _A; }",
            "E._A",
            "duplicate enum member `_A`",
        ),
        ("enum { _; _; }", "E._", "unknown enum member _"),
        (
            "enum u8 { _ :: 1; _ :: 2; }",
            "E._",
            "unknown enum member _",
        ),
        ("enum u8 { A :: 254; _; _; }", "E.A", "automatic enum value"),
        (
            "enum u8 #specified { A :: 1; _; }",
            "E.A",
            "`#specified` requires an explicit value",
        ),
    ] {
        let source = format!("E :: {definition} main :: () {{ x := {use_site}; }}");
        let output = run_jai(&source, "invalid-enum-padding");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{source}: {output:?}"
        );
    }
}

#[test]
fn signed_enum_masks_use_the_backing_width_before_progression_and_reflection() {
    let source = r#"
EFI_ERROR_BIT :: 0x8000_0000_0000_0000;
EFI_STATUS :: enum s64 { Success :: 0; LoadError :: EFI_ERROR_BIT | 1; }
Small :: enum s8 { Mask :: 0xFF; Next; }
Cpu_Subtype :: enum s32 { MASK :: 0xff000000; }
verify :: () -> s32 {
    status: EFI_STATUS = .LoadError;
    if cast(s64) status != -9223372036854775807 return 1;
    if type_info(EFI_STATUS).values[1] != -9223372036854775807 return 2;
    if type_info(Small).values[0] != -1 return 3;
    if cast(s64) Small.Next != 0 return 4;
    if cast(s64) Cpu_Subtype.MASK != -16777216 return 5;
    high :: 0x8000;
    Mask :: enum_flags s16 { Both :: 1 | high; }
    if cast(s64) Mask.Both != -32767 return 6;
    return 0;
}
result :: #run verify();
main :: () -> s32 { if result != 0 return result; return verify(); }
"#;
    assert_success(&run_jai(source, "signed-enum-masks"));
}

#[test]
fn signed_enum_masks_do_not_relax_numeric_fit() {
    for (members, diagnostic) in [
        ("A :: 128;", "outside the range of `s8`"),
        ("A :: 128 | 0x01;", "outside the range of `s8`"),
        ("A :: 0x180;", "outside the range of `s8`"),
        ("A :: 0x7f + 1;", "outside the range of `s8`"),
        ("A :: 0x7f; Next;", "automatic enum value"),
    ] {
        let source = format!("E :: enum s8 {{ {members} }} main :: () {{ x: E = .A; }}");
        let output = run_jai(&source, "invalid-enum-mask");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{source}: {output:?}"
        );
    }
}

// A checked operation executed by both #run and main has two distinct reports.
fn assert_overflow_reports(output: &Output, ty: &str, expected: &[(&str, i32)]) {
    assert_success(output);
    let reports = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        reports.matches("arithmetic overflow:").count(),
        2 * expected.len(),
        "{reports}"
    );
    for (op, wrapped) in expected {
        let ctfe = format!("Warning: arithmetic overflow: {op} wraps to {wrapped} (`{ty}`)");
        let native = format!(
            "runtime warning: arithmetic overflow: {op} ({ty}); continuing with wrapped result"
        );
        assert_eq!(reports.matches(&ctfe).count(), 1, "{reports}");
        assert_eq!(reports.matches(&native).count(), 1, "{reports}");
    }
}

#[test]
fn enum_offsets_keep_the_nominal_type_and_backing_overflow_policy() {
    let output = run_jai(
        r#"
Priority :: enum s8 { Low; Normal; High; Count; Max :: 127; }
Register :: enum u64 { Base :: 0x100; Next :: 0x120; }
address :: (r: Register) -> u64 { return cast(u64) r; }
Task :: struct { priority: Priority; }
#assert Priority.High + 1 == Priority.Count;
#assert Priority.High + Priority.Normal == Priority.Count;
verify :: () -> s32 {
    previous := Task.{.High};
    limit: Priority;
    limit = previous.priority + 1;
    if limit != .Count return 1;
    lower := limit - 4;
    if cast(int) lower != -1 return 2;
    lower += 2;
    if lower != .Normal return 3;
    top := Priority.Max;
    wrapped := top + 1;
    if cast(int) wrapped != -128 return 4;
    #no_aoc { wrapped -= 1; }
    if wrapped != .Max return 5;
    offset := cast(Register) 0x20;
    if address(offset + .Base) != 0x120 return 6;
    offset += Register.Base;
    if offset != .Next return 7;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "enum-offsets",
    );
    assert_overflow_reports(&output, "s8", &[("127 + 1", -128)]);
}

#[test]
fn enum_offsets_check_both_operand_and_result_fit() {
    for (expression, diagnostic) in [
        ("p + typed", "operands do not share a compatible type"),
        ("p + Other.Low", "operands do not share a compatible type"),
        ("p + 128", "operands do not share a compatible type"),
        (
            "Priority.Max + 1",
            "constant binary expression: arithmetic overflow",
        ),
    ] {
        let source = format!(
            "Priority :: enum s8 {{ Low; Max :: 127; }} Other :: enum s8 {{ Low; }}
             main :: () {{ p := Priority.Low; typed: s8 = 1; result := {expression}; }}"
        );
        let output = run_jai(&source, "invalid-enum-offset");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{source}: {output:?}"
        );
    }
}

#[test]
fn enum_ranges_bind_the_enum_and_step_in_backing_order() {
    assert_success(&run_jai(
        r#"
Slot :: enum s8 { Before :: -1; First; Second; Third; Count; }
Channel :: enum u8 { Low :: 254; High; }
walk :: (before: Slot, high: Channel) -> s32 {
    values: [Slot.Count]s32 = .[1, 2, 4];
    previous: Slot;
    total: s32;
    ascending := 0;
    for cursor: 0..Slot.Count-1 {
        if type_of(cursor) != Slot || cast(int) cursor != ascending return 1;
        previous = cursor;
        total += values[cursor];
        ascending += 1;
    }
    if previous != .Third || total != 7 return 2;

    reversed := 0;
    for < cursor: before..Slot.Second {
        if cast(int) cursor != 1 - reversed return 3;
        reversed += 1;
    }
    if reversed != 3 return 4;

    ascending = 0;
    for cursor: Channel.Low..high {
        if type_of(cursor) != Channel || cast(int) cursor != 254 + ascending return 5;
        ascending += 1;
        if ascending > 2 return 6;
    }
    if ascending != 2 return 7;
    return 0;
}
#assert #run walk(.Before, .High) == 0;
main :: () -> s32 { return walk(.Before, .High); }
"#,
        "enum-ranges",
    ));
}

#[test]
fn ranges_preserve_an_enclosing_collections_implicit_index() {
    assert_success(&run_jai(
        r#"
Channel :: enum u8 { Low :: 4; High; }
visit :: () -> s32 {
    values := int.[10, 11];
    numeric := 0;
    enumerated := 0;
    for values {
        outer_value := it;
        for 2..3 {
            if it_index != outer_value - 10 return 1;
            numeric = 10 * numeric + it;
        }
        for Channel.Low..Channel.High {
            if it_index != outer_value - 10 return 2;
            enumerated = 10 * enumerated + cast(int) it;
        }
    }
    if numeric != 2323 || enumerated != 4545 return 3;
    return 0;
}
#assert #run visit() == 0;
main :: () -> s32 { return visit(); }
"#,
        "enclosing-collection-index",
    ));
}

#[test]
fn ranges_bind_only_the_value() {
    for range in ["1..2", "Slot.Zero..Slot.One"] {
        for (binding, body, diagnostic) in [
            ("value, ordinal: ", "", "range loops bind only the value"),
            (
                "* ",
                "",
                "a range produces values, not elements to point to",
            ),
            ("", "index := it_index;", "undeclared name it_index"),
        ] {
            let root = TestRoot::new("range-binding-rejection");
            let source = format!(
                "Slot :: enum {{ Zero; One; }} main :: () {{ for {binding}{range} {{ {body} }} }}"
            );
            fs::write(root.join("main.jai"), &source).unwrap();
            let output = jai(&root, &["check", "main.jai"]);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success()
                    && stderr.contains(diagnostic)
                    && (body.is_empty() || stderr.contains("use a separate counter")),
                "{source}: {output:?}"
            );
        }
    }
}

#[test]
fn enum_remainder_uses_backing_signedness_and_keeps_nominal_type() {
    assert_success(&run_jai(
        r#"
Step :: enum s8 { Back :: -5; Before :: -2; Stop :: 0; Count :: 3; }
Byte :: enum u8 { Low :: 1; Count :: 3; High :: 250; }
#assert type_of(Step.Back % Step.Count) == Step;
#assert Step.Back % Step.Count == Step.Before;
#assert Byte.High % Byte.Count == Byte.Low;
cycle :: (step: Step, count: Step, byte: Byte, divisor: Byte) -> s32 {
    previous := (step + Step.Count - 1) % count;
    if type_of(previous) != Step || previous != .Stop return 1;
    step %= count;
    if step != .Before return 2;
    if byte % divisor != .Low return 3;
    return 0;
}
#assert #run cycle(.Back, .Count, .High, .Count) == 0;
main :: () -> s32 { return cycle(.Back, .Count, .High, .Count); }
"#,
        "enum-remainder",
    ));
}

#[test]
fn enum_ranges_and_remainder_keep_operand_restrictions() {
    for (body, diagnostic) in [
        (
            "for 128..Slot.One {}",
            "operands do not share a compatible type",
        ),
        (
            "for cast(s8) 0..Slot.One {}",
            "operands do not share a compatible type",
        ),
        (
            "for Slot.One..Other.One {}",
            "operands do not share a compatible type",
        ),
        ("for Flags.A..Flags.B {}", "invalid binary operation"),
        ("range := Slot.Zero..Slot.One;", "invalid binary operation"),
        (
            "value := Slot.One % Other.One;",
            "operands do not share a compatible type",
        ),
        ("value := Slot.One % 1;", "invalid binary operation"),
        ("value := Flags.A % Flags.B;", "invalid binary operation"),
        (
            "value := Slot.One % Slot.Zero;",
            "integer modulo by a compile-time constant zero",
        ),
        (
            "value := Slot.One; value %= Slot.Zero;",
            "integer modulo by a compile-time constant zero",
        ),
    ] {
        let source = format!(
            "Slot :: enum s8 {{ Zero; One; }} Other :: enum s8 {{ Zero; One; }}
             Flags :: enum_flags u8 {{ A; B; }} main :: () {{ {body} }}"
        );
        let output = run_jai(&source, "invalid-enum-range-or-remainder");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{source}: {output:?}"
        );
    }
}

#[test]
fn variants_selected_through_type_fields_keep_their_nominal_enum() {
    assert_success(&run_jai(
        r#"
Mode :: enum u8 { ON :: 1; OFF :: 2; }
Config :: struct {
    mode: Mode;
    flags: enum_flags u32 { A :: 1; B :: 2; C :: 4; }
}
probe :: () -> bool {
    mask :: Config.flags.A | .B | .C;
    reversed :: .A | Config.flags.B;
    v: Config;
    v.flags = mask;
    v.mode = Config.mode.ON;
    return type_of(mask) == type_of(v.flags) && type_of(Config.mode.ON) == Mode
        && (v.flags & reversed) == (.A | .B) && cast(u32) v.flags == 7 && v.mode == .ON;
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
        "field-enum-variants",
    ));
    let output = run_jai(
        r#"
Box :: struct { a: enum_flags u32 { A :: 1; } b: enum_flags u32 { B :: 2; } }
main :: () { mask :: Box.a.A | Box.b.B; }
"#,
        "distinct-field-enums",
    );
    assert!(
        !output.status.success()
            && String::from_utf8_lossy(&output.stderr)
                .contains("operands do not share a compatible type"),
        "{output:?}"
    );
}

#[test]
fn ordinary_enum_comparisons_accept_fitting_integer_constants() {
    assert_success(&run_jai(
        r#"
#import "Basic";
State :: enum u8 { Low; High; }
Mode :: enum u16 { A; B; }
Delta :: enum s8 { Lower :: -128; Upper :: 127; }
Flags :: enum_flags u8 { One; }
index :: () -> u8 { return 1; }
LIMIT :: #run enum_highest_value(Mode) + 1;
probe :: (state: State, mode: Mode, delta: Delta, flags: Flags) -> s32 {
    k :: #run index();
    #assert type_of(k) == u8 && type_of(LIMIT) == s64;
    if !(state == k) || k != state return 1;
    if mode >= LIMIT || LIMIT <= mode return 2;
    if delta != cast(int) -128 || cast(u16) 127 <= delta return 3;
    if flags != cast(u8) 1 return 4;
    return 0;
}
#assert #run probe(.High, .B, .Lower, .One) == 0;
main :: () -> s32 { return probe(.High, .B, .Lower, .One); }
"#,
        "ordinary-enum-comparison",
    ));
}

#[test]
fn ordinary_enum_comparisons_require_constant_fit_without_relaxing_assignment() {
    let incompatible = "operands do not share a compatible type";
    for (body, diagnostic) in [
        ("value := s == n;", incompatible),
        ("value := s == cast(int) 256;", incompatible),
        ("value := cast(s8) -1 < s;", incompatible),
        ("value := d <= cast(int) 128;", incompatible),
        ("value := cast(int) -129 != d;", incompatible),
        ("value := s == Flags.One;", incompatible),
        ("value := Flags.One == cast(int) 1;", incompatible),
        ("s = cast(u8) 1;", "cannot convert `u8` to `State`"),
    ] {
        let source = format!(
            "State :: enum u8 {{ Low; High; }}
             Delta :: enum s8 {{ Low; High; }}
             Flags :: enum_flags u8 {{ One; }}
             main :: () {{ s: State; d: Delta; n: u8 = 1; {body} }}"
        );
        let output = run_jai(&source, "invalid-enum-comparison");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{source}: {output:?}"
        );
    }
}

#[test]
fn ordinary_enum_masks_retain_their_nominal_type_and_backing_bits() {
    assert_success(&run_jai(
        r#"
Attributes :: enum u64 { READ_ONLY :: 1; HIDDEN :: 2; SYSTEM :: 4; }
Signed :: enum s8 { HIGH :: 0x80; LOW :: 1; }
read :: (attributes: Attributes) -> u64 { return cast(u64) attributes; }
verify :: () -> s32 {
    attributes := Attributes.READ_ONLY | .HIDDEN | .SYSTEM;
    if read(attributes) != 7 return 1;
    attributes &= .HIDDEN;
    if attributes != .HIDDEN return 2;
    bits := Signed.HIGH;
    bits |= .LOW;
    if cast(s64) bits != -127 return 3;
    if cast(s64) (bits ^ .LOW) != -128 return 4;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "ordinary-enum-masks",
    ));
}

#[test]
fn ordinary_enum_bitfields_use_fitting_constant_masks_and_contextual_shift_counts() {
    assert_success(&run_jai(
        r#"
Bits :: enum u16 { Low :: 8; High :: 8; }
mask :: () -> int { return 1 << 8; }
update :: (bits: *$B, field: $F, count: int) -> bool #modify {
    F = B;
    return true;
} {
    bit_mask :: #run mask();
    bits.* |= bit_mask;
    value := bits.*;
    bits.* &= ~cast(B) bit_mask;
    value >>= xx count;
    if value != 0x81 return false;
    value <<= cast(B) count;
    return value & bit_mask > 0;
}
#assert cast(int) ~Bits.Low == 65527;
verify :: () -> s32 {
    bits: Bits = 0x8002;
    if !update(*bits, .High, 8) return 1;
    if cast(int) bits != 0x8002 return 2;
    high := bits >> 8;
    if type_of(high) != Bits || cast(int) high != 0x80 return 3;
    wide_count: u32 = 65536;
    bits >>= wide_count;
    if bits != 0 return 4;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "ordinary-enum-bitfield",
    ));
}

#[test]
fn primitive_masks_use_left_signedness_without_numeric_casts() {
    let output = run_jai(
        r#"
#assert (cast(u8) 0x80 & cast(s8) -1) == 128;
#assert (cast(s8) -1 & cast(u8) 0x80) == -128;
combine :: (word: u64, base: u64, level: int) -> u64 {
    mask := (1 << (12 + level * 9)) - 1;
    offset := word & mask;
    #assert type_of(mask) == int && type_of(offset) == u64;
    return base + offset;
}
probe :: (word: u64, sign: s64) -> s32 {
    if combine(word, 0x8000_0000_0000_0000, 1) != 0x8000_0000_001f_ffff return 1;
    if (word & sign) >> 63 != 1 || (sign & word) >> 63 != -1 return 2;
    bits := word;
    bits ^= sign;
    if bits != 0x7fff_ffff_ffff_ffff return 3;
    if (bits | sign) != word return 4;
    return 0;
}
#assert #run probe(0xffff_ffff_ffff_ffff, -9223372036854775808) == 0;
main :: () -> s32 { return probe(0xffff_ffff_ffff_ffff, -9223372036854775808); }
"#,
        "typed-mask",
    );
    assert_success(&output);
    assert!(output.stderr.is_empty(), "{output:?}");
}

#[test]
fn flag_conditions_convert_either_operand_before_testing_the_intersection() {
    assert_success(&run_jai(
        r#"
Bits :: enum_flags u16 { NONE :: 0; A :: 1; HIGH :: 0x8000; }
probe :: (bits: Bits) -> s32 {
    while 0 & bits return 1;
    if bits & 0 return 2;
    if Bits.A & bits return 3;
    while 0x8000 & bits {
        if bits & 0x8000 {
            if bits & .HIGH return 0;
        }
        break;
    }
    return 4;
}
#assert #run probe(.HIGH) == 0;
main :: () -> s32 { return probe(.HIGH); }
"#,
        "flag-conditions",
    ));
}

#[test]
fn flag_complement_keeps_the_inferred_type_and_all_unnamed_bits() {
    assert_success(&run_jai(
        r#"
State :: enum_flags u32 { DOWN :: 1; START :: 4; END :: 8; }
kind :: (x: State) -> int { return 1; }
kind :: (x: int) -> int { return 2; }
MASK :: State.END | .DOWN | .START;
#assert type_of(~MASK) == State;
probe :: (input: State) -> s32 {
    b :: State.END | .DOWN | .START;
    c :: ~b;
    live := ~input;
    #assert type_of(b) == State && type_of(c) == State && type_of(live) == State;
    if kind(c) != 1 || kind(~input) != 1 return 1;
    if cast(u32) c != 0xffff_fff2 || cast(u32) live != 0xffff_fff2 return 2;
    if ~live != MASK return 3;
    return 0;
}
#assert #run probe(MASK) == 0;
main :: () -> s32 { return probe(MASK); }
"#,
        "flag-complement",
    ));
}

#[test]
fn flag_complement_infers_dotless_members_from_either_operand() {
    assert_success(&run_jai(
        r#"
Flags :: enum_flags u32 { START; DOWN; END; }
Other :: enum_flags u32 { START :: 1; DOWN :: 16; }
probe :: (bits: Flags) -> s32 {
    left := ~.DOWN & bits;
    right := bits & ~.DOWN;
    #assert type_of(left) == Flags;
    #assert type_of(right) == Flags;
    if left != .END || .END != right return 1;
    if ~.DOWN != ~Flags.DOWN || ~Flags.DOWN != ~.DOWN return 2;
    if (~~.DOWN & bits) != .DOWN return 3;
    if (.START | .DOWN | bits) != 7 return 4;
    if cast(Flags) ~(.DOWN | .END) != ~bits return 5;
    if cast(u64) ~(bits | .START) != 0xffff_fff8 return 6;
    if cast(u8) (bits & ~.DOWN) != 4 return 7;
    if cast(u32) cast(Other) (Flags.START | .DOWN) != 3 return 8;
    wrapped: Any = bits | (.START | .END);
    if wrapped.type != type_info(Flags) || (cast(*Flags) wrapped.value_pointer).* != 7 return 9;
    return 0;
}
#assert #run probe(.DOWN | .END) == 0;
main :: () -> s32 { return probe(.DOWN | .END); }
"#,
        "flag-complement-type",
    ));
}

#[test]
fn flag_shifts_preserve_the_nominal_type_and_backing_width() {
    let output = run_jai(
        r#"
Caps :: enum_flags u32 { HIGH :: 0x8000_0000; }
#assert type_of(Caps.HIGH >> 8) == Caps;
#assert cast(u32) (Caps.HIGH >> 8) == 0x80_0000;
probe :: (caps: Caps, count: u64) -> s32 {
    slots := cast(int, (caps >> 8) & 0b11111) + 1;
    if slots != 32 || (caps >> 31) != 1 return 1;
    bits := caps << 1;
    if type_of(bits) != Caps || bits != 0x3e00 return 2;
    bits >>= count;
    if bits != 0 return 3;
    return 0;
}
#assert #run probe(0x8000_1f00, 0x1_0000_0000) == 0;
main :: () -> s32 { return probe(0x8000_1f00, 0x1_0000_0000); }
"#,
        "flag-shift-mask",
    );
    assert_success(&output);
    assert!(output.stderr.is_empty(), "{output:?}");
}

#[test]
fn mask_conversions_do_not_extend_to_assignment_other_widths_or_flag_arithmetic() {
    for (body, diagnostic) in [
        ("word = signed;", "cannot convert `s64` to `u64`"),
        (
            "x := word & narrow;",
            "operands do not share a compatible type",
        ),
        ("x := Caps.A + 1;", "invalid binary operation"),
        ("x: u64 = Caps.A >> 1;", "cannot convert `Caps` to `u64`"),
    ] {
        let source = format!(
            "Caps :: enum_flags u32 {{ A; }}
             main :: () {{ word: u64; signed: s64; narrow: s32; {body} }}"
        );
        let output = run_jai(&source, "invalid-mask-conversion");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{source}: {output:?}"
        );
    }
}

#[test]
fn ordinary_enum_shift_counts_keep_their_own_representation() {
    assert_success(&run_jai(
        r#"
Tag :: enum u16 { A :: 14; B; }
#assert (1 << Tag.A) == 16384;
matches :: (tag: Tag) -> bool {
    mask: u32;
    using Tag;
    mask |= (1 << A) | (1 << B);
    return mask & (1 << tag) > 0;
}
verify :: () -> s32 {
    if !matches(.A) || !matches(.B) || matches(12) return 1;
    bit: u32 = 1;
    tag := Tag.B;
    bit <<= tag;
    if bit != 32768 return 2;
    return 0;
}
#assert #run verify() == 0;
main :: () -> s32 { return verify(); }
"#,
        "enum-shift-counts",
    ));
}

#[test]
fn enum_shift_counts_reject_flags_unrelated_types_and_negative_constants() {
    for (expression, diagnostic) in [
        ("1 << Flags.A", "expected integer operand"),
        ("Tag.A >> Other.A", "expected integer operand"),
        ("1 << Tag.Neg", "shift count `-1` cannot be negative"),
    ] {
        let source = format!(
            "Tag :: enum s16 {{ Neg :: -1; A :: 3; }} Other :: enum s16 {{ A; }}
             Flags :: enum_flags u16 {{ A; }}
             main :: () {{ bits := {expression}; }}"
        );
        let output = run_jai(&source, "invalid-enum-shift-count");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr).contains(diagnostic),
            "{source}: {output:?}"
        );
    }
}

#[test]
fn ordinary_enum_masks_reject_other_types_and_nonfitting_integers() {
    for operand in ["Other.A", "Flags.A", "n", "cast(int) 256", "cast(int) -1"] {
        let source = format!(
            "Mask :: enum u8 {{ A :: 1; }} Other :: enum u8 {{ A :: 1; }}
             Flags :: enum_flags u8 {{ A; }}
             main :: () {{ n: u8 = 2; bits := Mask.A | {operand}; }}"
        );
        let output = run_jai(&source, "incompatible-enum-mask");
        assert!(
            !output.status.success()
                && String::from_utf8_lossy(&output.stderr)
                    .contains("operands do not share a compatible type"),
            "{source}: {output:?}"
        );
    }
}

#[test]
fn generated_diagnostics_link_nested_text_to_its_producer_and_use_once() {
    let root = TestRoot::new("generated-diagnostics");
    let source = r##"main :: () {
    #insert "#insert \"q :: #code missing;\";";
    x := #insert q;
}"##;
    fs::write(root.join("main.jai"), source).unwrap();
    let out = jai(&root, &["check", "main.jai", "--no-color"]);
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8_lossy(&out.stderr);
    for site in [".jai:1,12", ".jai:1,1:", "main.jai:2,5", "main.jai:3,10"] {
        assert_eq!(text.matches(site).count(), 1, "{site}: {text}");
    }
    let out = jai(&root, &["check", "main.jai", "--diagnostics-jsonl-v1"]);
    assert_eq!(out.status.code(), Some(1));
    let rows: Vec<serde_json::Value> = std::str::from_utf8(&out.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let (sources, records) = rows.split_at(3);
    let resolve = |reference: &serde_json::Value| {
        sources
            .iter()
            .find(|r| r["reference"] == *reference)
            .unwrap()
    };
    let primary = &records[0];
    assert_eq!(primary["role"], "primary");
    let mut child = resolve(&primary["source_ref"]);
    assert_eq!(child["bytes"], serde_json::json!(b"q :: #code missing;"));
    for _ in 0..2 {
        assert_eq!(child["kind"], "generated");
        let origin = &child["origin"];
        let parent = resolve(&origin["parent_ref"]);
        assert_eq!(
            parent["semantic_owner"],
            child["source_origin"]["parent_owner"]
        );
        assert_eq!(origin["label"], "#insert");
        assert_eq!(
            records
                .iter()
                .filter(|r| r["role"] == "related"
                    && r["source_ref"] == parent["reference"]
                    && r["range"] == origin["call_site"])
                .count(),
            1,
            "{records:?}"
        );
        child = parent;
    }
    assert_eq!(child["kind"], "physical");
    assert_eq!(child["bytes"], serde_json::json!(source.as_bytes()));
    assert_eq!(records.len(), 4);
}

#[test]
fn doc_resolves_project_roots_and_reads_source_without_building() {
    let root = TestRoot::new("doc");
    fs::create_dir(root.join("modules")).unwrap();
    fs::create_dir(root.join("explicit")).unwrap();
    fs::write(
        root.join("modules/Widgets.jai"),
        "project_widget :: 10; #run unknown();",
    )
    .unwrap();
    fs::write(root.join("explicit/Widgets.jai"), "explicit_widget :: 42;").unwrap();
    let page = jai(&root, &["doc", "Widgets.project_widget"]);
    assert_success(&page);
    assert!(String::from_utf8_lossy(&page.stdout).contains("project_widget :: 10"));
    let selected = jai(&root, &["doc", "Widgets", "-import_dir", "explicit"]);
    assert_success(&selected);
    assert!(String::from_utf8_lossy(&selected.stdout).contains("explicit_widget :: 42"));
    let search = jai(&root, &["doc", "--search", "reset_temporary_storage"]);
    assert_success(&search);
    assert!(String::from_utf8_lossy(&search.stdout).contains("Basic.reset_temporary_storage"));
    assert!(!search.stdout.contains(&0x1B));
    for (args, code) in [
        (&["doc", "Widgets.missing"][..], 1),
        (&["doc", "--search"], 2),
        (&["doc", "Widgets", "--search", ""], 2),
        (&["doc", "Widgets", "--search", "name", "Basic"], 2),
        (&["doc", "--search", "name", "--search", "other"], 2),
        (&["doc", "--release"], 2),
    ] {
        let error = jai(&root, args);
        assert_eq!(error.status.code(), Some(code), "{error:?}");
        assert!(error.stdout.is_empty());
        assert!(String::from_utf8_lossy(&error.stderr).contains("Error:"));
    }
}

#[test]
fn doc_search_finds_stdlib_operations_in_the_named_module() {
    let root = TestRoot::new("doc-stdlib-search");
    let split = jai(&root, &["doc", "String", "--search", "split"]);
    assert_success(&split);
    let split = String::from_utf8_lossy(&split.stdout);
    assert!(split.starts_with("String.split  "), "{split}");
    assert!(
        split
            .lines()
            .any(|line| line.starts_with("String.line_split  ")),
        "{split}"
    );
    assert!(
        split.lines().all(|line| line.starts_with("String.")),
        "{split}"
    );

    let global = jai(&root, &["doc", "--search", "split"]);
    assert_success(&global);
    let global = String::from_utf8_lossy(&global.stdout);
    assert!(global.starts_with("String.split  "), "{global}");
    let left = global.find("String.split_from_left  ").unwrap();
    let right = global.find("String.split_from_right  ").unwrap();
    let line = global.find("String.line_split  ").unwrap();
    let binding = global.find("ImGui.ImDrawListSplitter ").unwrap();
    assert!(
        left < binding && right < binding && line < binding,
        "{global}"
    );

    let miss = jai(&root, &["doc", "File.read"]);
    assert_eq!(miss.status.code(), Some(1), "{miss:?}");
    assert!(miss.stdout.is_empty());
    let hint = String::from_utf8_lossy(&miss.stderr);
    assert!(hint.contains("jai doc File --search read"), "{hint}");
    let read = jai(&root, &["doc", "File", "--search", "read"]);
    assert_success(&read);
    let read = String::from_utf8_lossy(&read.stdout);
    assert!(
        read.lines()
            .any(|line| line.starts_with("File.read_entire_file  ")),
        "{read}"
    );
    assert!(read.lines().all(|line| line.starts_with("File.")), "{read}");

    fs::create_dir(root.join("modules")).unwrap();
    fs::write(root.join("modules/With Space.jai"), "marker :: 42;").unwrap();
    let miss = jai(&root, &["doc", "With Space.missing"]);
    assert_eq!(miss.status.code(), Some(1), "{miss:?}");
    let hint = String::from_utf8_lossy(&miss.stderr);
    assert!(hint.contains("jai doc MODULE --search TEXT"), "{hint}");
}

#[test]
fn hook_and_caller_return_unwind_each_intervening_scope_once() {
    assert_success(&run_jai(
        r#"trace: int;
relay :: (body: Code) #expand { #insert (break={ `return 7; }) body; }
work :: () -> int {
    defer { trace = trace*10 + 3; return 2; }
    relay(#code { defer trace = trace*10 + 1; break; });
    return 0;
}
probe :: () -> s32 {
    trace = 0;
    if work() != 2 return 1;
    if trace != 13 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "hook-cleanup",
    ));
}
