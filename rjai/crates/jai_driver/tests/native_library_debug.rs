//! Installed compiler qualification: set JAI_BIN to the absolute path of the installed jai.
//! Run `cargo test -p jai_driver --test native_library_debug -- --ignored` on each host.

#![cfg(any(
    target_os = "macos",
    all(windows, target_arch = "x86_64", target_env = "msvc")
))]

use std::fs;
use std::path::Path;
use std::process::Command;

use jai_test_support::{TestRoot, resolve_external_tool};

// The first opaque call writes through the pointer. The second keeps the local
// live and addressable even when the library is optimized.
const SOURCE: &str = r#"Adjust :: #type (slot: *s32) #c_call;
private_step :: no_inline (seed: s32, adjust: Adjust) -> s32 #no_context {
    witness := seed;
    adjust(*witness);
    adjust(*witness); // live_slot_site
    return witness;
}
#program_export evaluate_slot :: (seed: s32, adjust: Adjust) -> s32 #c_call {
    result := private_step(seed, adjust);
    return result + 34;
}
"#;

const CALLER: &str = r#"#include <stdio.h>
typedef void (*Adjust)(int *);
#ifdef _WIN32
__declspec(dllimport)
#endif
int evaluate_slot(int, Adjust);
static void increment(int *slot) { *slot += 1; }
int main(void) {
    int answer = evaluate_slot(6, increment);
    printf("answer=%d", answer);
    return answer != 42;
}
"#;

fn run(command: &mut Command) -> String {
    let output = command
        .output()
        .unwrap_or_else(|e| panic!("{command:?}: {e}"));
    assert!(output.status.success(), "{command:?}: {output:?}");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
#[ignore = "requires installed JAI_BIN and native debugger tools on PATH (xcrun or clang/LLD and x64 CDB)"]
fn debug_moved_library_from_c() {
    qualify(false);
}

#[test]
#[ignore = "requires installed JAI_BIN and native debugger tools on PATH (xcrun or clang/LLD and x64 CDB)"]
fn debug_moved_optimized_library_from_c() {
    qualify(true);
}

fn installed_jai() -> Command {
    let installed =
        std::env::var_os("JAI_BIN").expect("set JAI_BIN to the installed jai executable");
    assert!(
        Path::new(&installed).is_absolute(),
        "expected absolute JAI_BIN"
    );
    let mut jai = Command::new(installed);
    jai.env_remove("JAI_MODULES_DIR");
    jai
}

fn qualify(optimized: bool) {
    let root = TestRoot::new("library-debug");
    let build = root.join("build");
    let moved = root.join("moved pair");
    fs::create_dir(&build).unwrap();
    fs::create_dir(&moved).unwrap();
    fs::write(build.join("boundary.jai"), SOURCE).unwrap();
    fs::write(build.join("consumer.c"), CALLER).unwrap();
    let output_name = if cfg!(windows) {
        "quantum.dll"
    } else {
        "quantum"
    };
    fs::write(
        build.join("build.jai"),
        format!(
            r#"#import "Compiler";
#run {{
    w := compiler_create_workspace();
    o := get_build_options(w);
    if o.emit_debug_info == .NONE || (o.optimization_level > 0) != {optimized}
        compiler_report("wrong library mode");
    o.output_type = .DYNAMIC_LIBRARY;
    o.output_executable_name = "{output_name}";
    set_build_options(o, w);
    add_build_file("boundary.jai", w);
    set_build_options_dc(.{{do_output=false}});
}}
"#
        ),
    )
    .unwrap();
    let mut jai = installed_jai();
    jai.current_dir(&build).args(["meta", "build.jai"]);
    if optimized {
        jai.arg("--release");
    }
    run(jai.args(["-g", "-j", "1"]));

    #[cfg(windows)]
    let (mut clang, artifacts) = (Command::new(resolve_external_tool("clang").unwrap()), [
        "consumer.exe",
        "consumer.pdb",
        "quantum.dll",
        "quantum.pdb",
    ]);
    #[cfg(target_os = "macos")]
    let (mut clang, artifacts) = (Command::new(resolve_external_tool("xcrun").unwrap()), [
        "consumer",
        "consumer.dSYM",
        "quantum.dylib",
        "quantum.dylib.dSYM",
    ]);
    #[cfg(windows)]
    clang.args([
        "-fuse-ld=lld",
        "-gcodeview",
        "-Wl,/debug,/pdb:consumer.pdb,/pdbaltpath:%_PDB%",
    ]);
    #[cfg(target_os = "macos")]
    clang.args(["clang", "-Wl,-rpath,@executable_path"]);
    let library = if cfg!(windows) {
        "quantum.lib"
    } else {
        "quantum.dylib"
    };
    run(clang
        .current_dir(&build)
        .args(["-g", "-O0", "consumer.c", library, "-o", artifacts[0]]));
    // Leave the sources in place, but never let a debugger consult build objects.
    for name in artifacts {
        fs::rename(build.join(name), moved.join(name)).unwrap();
    }
    let leftovers = root.join("link inputs");
    fs::rename(&build, &leftovers).unwrap();
    fs::create_dir(&build).unwrap();
    for source in ["boundary.jai", "consumer.c"] {
        fs::rename(leftovers.join(source), build.join(source)).unwrap();
    }
    let image = moved.join(artifacts[0]);
    assert_eq!(run(Command::new(&image).current_dir(&moved)), "answer=42");
    let line = SOURCE
        .lines()
        .position(|s| s.contains("live_slot_site"))
        .unwrap()
        + 1;
    debug(&moved, &image, line, optimized);
}

#[cfg(windows)]
fn cdb(directory: &Path, image: &Path, sources: &Path, commands: &str) -> String {
    fs::write(directory.join("commands.txt"), commands).unwrap();
    run(Command::new(resolve_external_tool("cdb").unwrap())
        .current_dir(directory)
        .args(["-sins", "-y"])
        .arg(image.parent().unwrap())
        .arg("-srcpath")
        .arg(sources)
        .args(["-lines", "-cf", "commands.txt"])
        .arg(image))
}

#[cfg(windows)]
#[test]
#[ignore = "requires installed JAI_BIN and x64 CDB on PATH"]
fn debug_generated_source_from_pdb() {
    let root = TestRoot::new("generated-debug");
    let build = root.join("build area");
    let empty = root.join("empty");
    fs::create_dir(&build).unwrap();
    fs::create_dir(&empty).unwrap();
    fs::write(build.join("build.jai"), r#"#import "Compiler";
#run {
    child := compiler_create_workspace();
    add_build_string("inner :: no_inline (input: s32) -> s32 {\n    a := input + 22;\n    return a; // generated_return\n}\nmain :: () -> s32 { return inner(7); }", child);
    set_build_options_dc(.{do_output=false});
}
"#).unwrap();
    let image = build.join("generate.exe");
    let output = installed_jai()
        .current_dir(&build)
        .args(["build", "build.jai", "-j", "1", "-g", "-no_color", "-o"])
        .arg(&image)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    let sources = stderr
        .lines()
        .filter_map(|s| s.strip_prefix("Debug source: "))
        .collect::<Vec<_>>();
    let [source] = sources.as_slice() else {
        panic!("{stderr}")
    };
    // Only the basename goes into the breakpoint. Even a malformed PDB path
    // can resolve that and show locals; CDB must also open the source itself.
    let name = Path::new(source).file_name().unwrap().to_str().unwrap();
    let report = cdb(
        &root,
        &image,
        &empty,
        &format!(".reload /f generate.exe\nl+s\nbp `{name}:3`\ng\ndv /t a\nq\n"),
    );
    let (_, stop) = report
        .split_once("Breakpoint 0 hit")
        .unwrap_or_else(|| panic!("{report}"));
    assert!(stop.contains("return a; // generated_return"), "{report}");
    assert!(
        stop.lines().any(|s| s.trim_end().ends_with(" a = 0n29")),
        "{report}"
    );
}

#[cfg(windows)]
fn debug(moved: &Path, image: &Path, line: usize, _optimized: bool) {
    let report = cdb(
        moved,
        image,
        &moved.with_file_name("build"),
        &format!(
            ".reload /f quantum.dll\n.reload /f consumer.exe\nl+s\nbp `boundary.jai:{line}`\ng\nln @rip\ndv /t witness\nk 6\nq\n"
        ),
    );
    let (_, stop) = report
        .split_once("Breakpoint 0 hit")
        .unwrap_or_else(|| panic!("{report}"));
    assert!(
        stop.contains("live_slot_site") && stop.contains(&format!("boundary.jai({line})")),
        "{report}"
    );
    assert!(
        stop.lines()
            .any(|s| s.trim_end().ends_with("witness = 0n7")),
        "{report}"
    );
    let (_, stack) = stop
        .split_once("Call Site")
        .unwrap_or_else(|| panic!("{report}"));
    let mut frames = stack.trim_start().lines();
    for symbol in [
        "quantum!private_step",
        "quantum!evaluate_slot",
        "consumer!main",
    ] {
        assert!(
            frames.next().is_some_and(|s| s.contains(symbol)),
            "{report}"
        );
    }
}

#[cfg(target_os = "macos")]
fn debug(moved: &Path, image: &Path, line: usize, optimized: bool) {
    let mut lldb = Command::new(resolve_external_tool("xcrun").unwrap());
    lldb.current_dir(moved)
        .args(["lldb", "-b", "-x", "-o"])
        .arg(format!(
            "breakpoint set -s quantum.dylib -f boundary.jai -l {line}"
        ))
        .args([
            "-o",
            "run",
            "-o",
            "thread backtrace",
            "-o",
            "image list -s quantum.dylib",
        ]);
    if !optimized {
        lldb.args(["-o", "frame variable witness"]);
    }
    let report = run(lldb.args(["-o", "continue"]).arg(image));
    let (_, stop) = report
        .split_once("stop reason = breakpoint")
        .unwrap_or_else(|| panic!("{report}"));
    for expected in [
        "live_slot_site",
        "/moved pair/quantum.dylib.dSYM/",
        "answer=42",
        "exited with status = 0",
    ] {
        assert!(stop.contains(expected), "{report}");
    }
    if !optimized {
        assert!(
            stop.lines().any(|s| s.trim_end().ends_with("witness = 7")),
            "{report}"
        );
    }
    for (frame, symbol, location) in [
        (
            "frame #0:",
            "quantum.dylib`private_step",
            format!("boundary.jai:{line}:"),
        ),
        (
            "frame #1:",
            "quantum.dylib`evaluate_slot",
            "boundary.jai:".into(),
        ),
        ("frame #2:", "consumer`main", "consumer.c:".into()),
    ] {
        assert!(
            stop.lines()
                .any(|s| s.contains(frame) && s.contains(symbol) && s.contains(&location)),
            "{report}"
        );
    }
}
