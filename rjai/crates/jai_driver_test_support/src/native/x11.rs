//! Private Xvfb command setup shared by native X11 tests.

use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Refuse the desktop display before starting an X client.
pub const DISPLAY_ZERO_GUARD: &str = r#"
display=${DISPLAY##*:}
display=${display%%.*}
if [ "$display" = 0 ]; then
    printf 'REFUSED_DISPLAY=%s\n' "$DISPLAY" >&2
    exit 73
fi
exec "$@"
"#;

/// Build a command that starts `executable` on a private software-rendered Xvfb.
///
/// `scratch` must be a fresh directory owned by the caller. The returned
/// `xvfb-run` process owns Xvfb and the client as descendants, so callers can
/// pass the command to `native::spawn_native_child` for process-group custody.
pub fn private_xvfb_command(
    executable: &Path,
    scratch: &Path,
    child_path: &OsStr,
    library_paths: &[PathBuf],
) -> Command {
    private_xvfb_command_with_screen(executable, scratch, child_path, library_paths, "640x480x24")
}

/// Like `private_xvfb_command`, with a screen large enough for the application.
pub fn private_xvfb_command_with_screen(
    executable: &Path,
    scratch: &Path,
    child_path: &OsStr,
    library_paths: &[PathBuf],
    screen: &str,
) -> Command {
    fs::create_dir_all(scratch).unwrap_or_else(|error| {
        panic!(
            "create private Xvfb directory {}: {error}",
            scratch.display()
        )
    });
    fs::set_permissions(scratch, fs::Permissions::from_mode(0o700)).unwrap_or_else(|error| {
        panic!(
            "make private Xvfb directory {} private: {error}",
            scratch.display()
        )
    });
    let config = scratch.join("config");
    let cache = scratch.join("cache");
    fs::create_dir(&config).expect("create private XDG config directory");
    fs::create_dir(&cache).expect("create private XDG cache directory");
    for path in [&config, &cache] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .unwrap_or_else(|error| panic!("make {} private: {error}", path.display()));
    }

    let xvfb_run = jai_test_support::resolve_external_tool_in_paths(
        "xvfb-run",
        std::env::split_paths(child_path),
    )
    .expect("required native test tool `xvfb-run`");
    let shell =
        jai_test_support::resolve_external_tool_in_paths("sh", std::env::split_paths(child_path))
            .expect("required native test tool `sh`");
    jai_test_support::resolve_external_tool_in_paths("Xvfb", std::env::split_paths(child_path))
        .expect("required native test tool `Xvfb`");
    jai_test_support::resolve_external_tool_in_paths("xauth", std::env::split_paths(child_path))
        .expect("required native test tool `xauth`");

    let library_path = std::env::join_paths(library_paths)
        .expect("join native X11, GLX, and provider library paths");
    let mut command = Command::new(xvfb_run);
    command
        .args(["-d", "-f"])
        .arg(scratch.join("Xauthority"))
        .args(["-e"])
        .arg(scratch.join("Xvfb.log"))
        .arg("-s")
        .arg(format!("-screen 0 {screen} -nolisten tcp +extension GLX"))
        .arg(shell)
        .args(["-c", DISPLAY_ZERO_GUARD, "x11-private-display"])
        .arg(executable)
        .env_clear()
        .env("PATH", child_path)
        .env("HOME", scratch)
        .env("TMPDIR", scratch)
        .env("XDG_CONFIG_HOME", config)
        .env("XDG_CACHE_HOME", cache)
        .env("MESA_SHADER_CACHE_DISABLE", "true")
        .env("LD_LIBRARY_PATH", library_path)
        .env("LIBGL_ALWAYS_SOFTWARE", "true")
        .env("GALLIUM_DRIVER", "llvmpipe")
        .env("__GLX_VENDOR_LIBRARY_NAME", "mesa");
    command
}
