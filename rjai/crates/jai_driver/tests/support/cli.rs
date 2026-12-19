//! Isolated Jai programs compiled with the built driver and stock modules.

use std::fs;
use std::path::Path;
use std::process::Command;

use jai_test_support::TestRoot;

pub(super) fn program(name: &str, body: &str, imports: &[(&str, &str)]) -> TestRoot {
    let scratch = TestRoot::new(name);
    fs::write(scratch.join("main.jai"), body).expect("write main");
    for (name, body) in imports {
        fs::write(scratch.join(name), body).expect("write source dependency");
    }
    scratch
}

pub(super) fn command(dir: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_jai"));
    command
        .current_dir(dir)
        .env(
            "JAI_MODULES_DIR",
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
        )
        .args(args);
    command
}

pub(super) fn run(dir: &Path, flags: &[&str]) {
    let outcome = command(dir, &["run", "main.jai"])
        .args(flags)
        .output()
        .expect("run Jai fixture");
    assert!(
        outcome.status.success(),
        "{}: {}\n{}\n{}",
        dir.display(),
        outcome.status,
        String::from_utf8_lossy(&outcome.stdout),
        String::from_utf8_lossy(&outcome.stderr),
    );
}
