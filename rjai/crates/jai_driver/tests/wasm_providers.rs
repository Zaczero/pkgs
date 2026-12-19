//! Wasm64 provider checks use the archives named by JAI_NATIVE_PROVIDER_RECEIPTS.
use std::fmt::Write;
use std::fs;
use std::path::Path;
use std::process::Command;

use jai_test_support::TestRoot;

const CALLER: &str = include_str!("../../jai_native_providers/tests/fixtures/memory_codecs.jai");
const FONT: &[u8] = include_bytes!("../../jai_native_providers/tests/fixtures/Vera.ttf");
const AUDIO: &[u8] = include_bytes!("../../jai_native_providers/tests/fixtures/tone.ogg");

fn qualify(target: &str, release: bool) {
    let fixture = TestRoot::new(&format!("memory-codecs-{target}"));
    let mut source = CALLER.to_owned();
    for (name, bytes) in [("TONE", AUDIO), ("FONT", FONT)] {
        write!(source, "\n{name} :: \"").unwrap();
        for byte in bytes {
            write!(source, "\\x{byte:02x}").unwrap();
        }
        source.push_str("\";\n");
    }
    let check_only = target == "linux-arm64";
    if check_only && release {
        // `check` has no release mode. Typecheck the release caller without
        // asking a declaration-only control for an installed AArch64 runtime.
        source.push_str("\nC :: #import \"Compiler\"; #run { o := C.get_build_options(); o.do_output = false; C.set_build_options(o); }");
    }
    fs::write(fixture.join("caller.jai"), source).unwrap();
    let mut jai = Command::new(env!("CARGO_BIN_EXE_jai"));
    jai.current_dir(fixture.join(".")).args([
        if check_only && !release {
            "check"
        } else {
            "build"
        },
        "caller.jai",
        "-j",
        "1",
        "-target",
        target,
        "--no-color",
    ]);
    if !check_only {
        jai.args(["-o", "caller"]);
    }
    if release {
        jai.arg("-release");
    }
    let out = jai.output().unwrap();
    assert!(out.status.success(), "{target} release={release}: {out:?}");
    if check_only {
        return;
    }
    let program = fixture.join("caller");
    if target == "wasm64" {
        run_wasm(&program);
    } else {
        let out = Command::new(program).output().unwrap();
        assert_eq!(out.status.code(), Some(42), "{out:?}");
    }
}

fn run_wasm(program: &Path) {
    let bytes = fs::read(program).unwrap();
    for section in wasmparser::Parser::new(0).parse_all(&bytes) {
        if let wasmparser::Payload::ImportSection(imports) = section.unwrap() {
            for import in imports.into_imports() {
                let import = import.unwrap();
                assert!(
                    import.module == "env"
                        && matches!(import.name, "wasm_write_string" | "wasm_debug_break")
                        && matches!(import.ty, wasmparser::TypeRef::Func(_)),
                    "unexpected host dependency {import:?}"
                );
            }
        }
    }
    // These runtime hooks are never called on success. A call traps, rather
    // than being silently accepted by a permissive host.
    let out = Command::new("wasmtime")
        .args([
            "run",
            "-W",
            "memory64=y",
            "-W",
            "exceptions=y",
            "-W",
            "unknown-imports-trap=y",
            "--invoke",
            "main",
        ])
        .arg(program)
        .args(["0", "0"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "42", "{out:?}");
}
#[test]
fn native_memory_providers_checked() {
    qualify("linux-x64", false);
}
#[test]
fn native_memory_providers_release() {
    qualify("linux-x64", true);
}
#[test]
fn aarch64_memory_provider_api_checked() {
    qualify("linux-arm64", false);
}
#[test]
fn aarch64_memory_provider_api_release() {
    qualify("linux-arm64", true);
}
#[test]
fn guest_memory_providers_checked() {
    qualify("wasm64", false);
}
#[test]
fn guest_memory_providers_release() {
    qualify("wasm64", true);
}
