//! The same stock-module fixtures execute at compile time, on x64, and on wasm64.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use jai_test_support::TestRoot;

use super::checked_stdout as checked;

fn exercise(name: &str) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let cli = PathBuf::from(env!("CARGO_BIN_EXE_jai"));
    let source = root.join(format!(
        "crates/jai_driver/tests/fixtures/codecs_text/{name}.jai"
    ));
    let temp = TestRoot::new(name);
    fs::copy(source, temp.join("fixture.jai")).unwrap();
    for wasm in [false, true] {
        let exe = temp.join(if wasm { "fixture.wasm" } else { "fixture" });
        let mut build = Command::new(&cli);
        build
            .current_dir(&temp)
            .env("JAI_MODULES_DIR", root.join("modules"))
            .arg("build")
            .arg("fixture.jai")
            .args(["-quiet", "-j", "1", "-o"])
            .arg(&exe);
        if wasm {
            build.args(["--target", "wasm64"]);
        }
        checked(&mut build);
        if wasm {
            // No host effects are required: any call to an unimplemented import traps.
            let result = checked(
                Command::new("wasmtime")
                    .args(["run", "-W", "unknown-imports-trap=y", "--invoke", "main"])
                    .arg(exe)
                    .args(["0", "0"]),
            );
            assert_eq!(result.trim(), "0", "{name} returned a failure code");
        } else {
            checked(&mut Command::new(exe));
        }
    }
}

#[test]
fn checksums_and_encoding() {
    exercise("codecs");
}
#[test]
fn wav_and_text() {
    exercise("text");
}
#[test]
fn decimal_rounding() {
    exercise("decimal");
}
