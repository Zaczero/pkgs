//! Link and run desktop fixtures with real host X11/GL providers.
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Select the compiler and its stock modules together. Fixture sources and SDK
/// oracles stay in the checkout: the release intentionally excludes test trees.
pub fn toolchain() -> (PathBuf, PathBuf) {
    if let Some(home) = std::env::var_os("JAI_TEST_INSTALL") {
        let home = PathBuf::from(home);
        return (home.join("bin/jai"), home.join("modules"));
    }
    let modules = std::env::var_os("JAI_MODULES_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
        PathBuf::from,
    );
    (PathBuf::from(env!("CARGO_BIN_EXE_jai")), modules)
}

fn libdir(provider: &str) -> String {
    let output = Command::new("pkg-config")
        .args(["--variable=libdir", provider])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "pkg-config {provider}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

pub fn configure(c: &mut Command, scratch: &Path) {
    // Supply the *real* system providers on non-FHS hosts as well as
    // ordinary Linux. Keep link/load path changes local to this child.
    let wrapper = scratch.join("lld");
    fs::write(&wrapper, "#!/bin/sh\nexec \"$REAL_LLD\" -L\"$X11_LIB\" -L\"$GL_LIB\" -rpath \"$X11_LIB:$GL_LIB\" \"$@\"\n").unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    c.env(
        "REAL_LLD",
        std::env::var_os("JAI_LLD").unwrap_or_else(|| "ld.lld".into()),
    )
    .env("JAI_LLD", wrapper);
    for (env, provider) in [("X11_LIB", "x11"), ("GL_LIB", "gl")] {
        c.env(env, libdir(provider));
    }
}

pub const PRIVATE_DISPLAY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/support/private_display.bash"
);
