#![forbid(unsafe_code)]
#![allow(
    clippy::disallowed_methods,
    reason = "test fixture path assertions and diagnostic fallbacks"
)]
#![cfg(target_os = "linux")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use jai_driver_test_support::native;
use jai_test_support::TestRoot;

const CONTROLLER: &str = include_str!("interactive_x11/controller.c");
const CONTROL_APP: &str = include_str!("interactive_x11/control_app.c");

#[test]
fn interactive_x11_oracle_discovers_injects_captures_and_closes() {
    let root = TestRoot::new("interactive-x11");
    let controller = build_controller(root.path());
    let path = std::env::var_os("PATH").expect("native PATH");
    let library_paths = x11_library_paths(&path);

    let mut command =
        native::x11::private_xvfb_command(&controller, root.path(), &path, &library_paths);
    command.args(["normal", "oracle-fixture"]);
    let output = native::run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(15),
        "interactive-x11-oracle",
    )
    .expect("interactive X11 process group must finish");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "interactive X11 oracle failed: stdout={stdout}\nstderr={stderr}\nXvfb={}",
        fs::read_to_string(root.path().join("Xvfb.log")).unwrap_or_default()
    );
    for receipt in [
        "WINDOW_FOUND|title=oracle-fixture",
        "PREMAP_KEY_ACK|consumed=0",
        "APP_PREMAP_KEY_COUNT|count=0",
        "MAP_NOTIFY|window=viewable",
        "EXPOSE|initial=1",
        "KEY_ACK|key=space",
        "PIXEL_CHANGED|",
        "WM_DELETE_ACK|",
        "APP_EXIT|status=0",
    ] {
        assert!(stdout.contains(receipt), "missing {receipt:?}: {stdout}");
    }
}

#[test]
fn interactive_x11_wrong_title_reports_find_window_deadline() {
    let root = TestRoot::new("interactive-x11-wrong-title");
    let controller = build_controller(root.path());
    let path = std::env::var_os("PATH").expect("native PATH");
    let library_paths = x11_library_paths(&path);
    let mut command =
        native::x11::private_xvfb_command(&controller, root.path(), &path, &library_paths);
    command.args(["wrong-title", "oracle-fixture"]);
    let output = native::run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(10),
        "interactive-x11-wrong-title",
    )
    .expect("wrong-title control must finish");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(2), "{stdout}");
    assert!(
        stdout.contains("STEP_TIMEOUT|find-window"),
        "the stalled operation must be named: {stdout}"
    );
}

#[test]
fn interactive_x11_refuses_display_zero_before_client_start() {
    let path = std::env::var_os("PATH").expect("native PATH");
    let shell =
        jai_test_support::resolve_external_tool_in_paths("sh", std::env::split_paths(&path))
            .expect("native sh");
    let root = TestRoot::new("interactive-x11-display-zero");
    let sentinel = root.path().join("client-ran");
    let touch =
        jai_test_support::resolve_external_tool_in_paths("touch", std::env::split_paths(&path))
            .expect("native touch");
    let mut command = Command::new(shell);
    command
        .args([
            "-c",
            native::x11::DISPLAY_ZERO_GUARD,
            "interactive-x11-display-zero",
        ])
        .arg(touch)
        .arg(&sentinel)
        .env_clear()
        .env("DISPLAY", ":0")
        .env("PATH", path);
    let output = native::run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(5),
        "interactive-x11-display-zero",
    )
    .expect("display guard must finish");
    assert_eq!(output.status.code(), Some(73));
    assert!(String::from_utf8_lossy(&output.stderr).contains("REFUSED_DISPLAY=:0"));
    assert!(!sentinel.exists(), "guard allowed an X client to start");
}

#[test]
fn interactive_x11_drags_an_external_application_and_observes_pixels() {
    let root = TestRoot::new("interactive-x11-external-drag");
    let controller = build_controller(root.path());
    let application = build_control_app(root.path());
    let path = std::env::var_os("PATH").expect("native PATH");
    let library_paths = x11_library_paths(&path);
    let mut command =
        native::x11::private_xvfb_command(&controller, root.path(), &path, &library_paths);
    command
        .arg("--application")
        .arg(&application)
        .args(["oracle-drag-app", "drag"]);
    let output = native::run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(20),
        "interactive-x11-external-drag",
    )
    .expect("external drag application must finish");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "external drag failed: stdout={stdout}\nstderr={stderr}\nXvfb={}",
        fs::read_to_string(root.path().join("Xvfb.log")).unwrap_or_default()
    );
    for receipt in [
        "CONTROL_APP_STARTED|windows=2",
        "EXTERNAL_WINDOW_FOUND|title=oracle-drag-app",
        "XTEST_DRAG|button=1|motions=5|target=application",
        "CONTROL_APP_DRAG|motions=5|released=1|value=100",
        "DRAG_PIXEL_CHANGED|",
        "DRAG_STATE_CHANGED|motions=5|released=1|value=100",
        "APP_EXIT|status=0",
        "APP_REAPED|",
        "EXTERNAL_WINDOW_DESTROYED|1",
    ] {
        assert!(stdout.contains(receipt), "missing {receipt:?}: {stdout}");
    }
}

#[test]
fn interactive_x11_drag_on_another_window_leaves_application_unchanged() {
    let root = TestRoot::new("interactive-x11-wrong-window-drag");
    let controller = build_controller(root.path());
    let application = build_control_app(root.path());
    let path = std::env::var_os("PATH").expect("native PATH");
    let library_paths = x11_library_paths(&path);
    let mut command =
        native::x11::private_xvfb_command(&controller, root.path(), &path, &library_paths);
    command
        .arg("--application")
        .arg(&application)
        .args(["oracle-drag-app", "wrong-window-drag"]);
    let output = native::run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(20),
        "interactive-x11-wrong-window-drag",
    )
    .expect("wrong-window drag application must finish");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "wrong-window drag failed: stdout={stdout}\nstderr={stderr}\nXvfb={}",
        fs::read_to_string(root.path().join("Xvfb.log")).unwrap_or_default()
    );
    for receipt in [
        "XTEST_DRAG|button=1|motions=5|target=decoy",
        "WRONG_WINDOW_NO_EFFECT|state=0|pixels=unchanged",
        "CONTROL_APP_EXIT|value=0|releases=0",
        "APP_EXIT|status=0",
        "APP_REAPED|",
        "EXTERNAL_WINDOW_DESTROYED|1",
    ] {
        assert!(stdout.contains(receipt), "missing {receipt:?}: {stdout}");
    }
}

#[test]
fn interactive_x11_missing_external_window_is_bounded_and_reaped() {
    let root = TestRoot::new("interactive-x11-missing-external-window");
    let controller = build_controller(root.path());
    let application = build_control_app(root.path());
    let path = std::env::var_os("PATH").expect("native PATH");
    let library_paths = x11_library_paths(&path);
    let mut command =
        native::x11::private_xvfb_command(&controller, root.path(), &path, &library_paths);
    command
        .arg("--application")
        .arg(&application)
        .args(["title-that-never-appears", "drag"]);
    let output = native::run_command_builder_with_timeout(
        &mut command,
        Duration::from_secs(10),
        "interactive-x11-missing-external-window",
    )
    .expect("missing-title controller must finish inside its step deadline");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(2),
        "missing-title status: stdout={stdout}\nstderr={stderr}"
    );
    assert!(
        stdout.contains("STEP_TIMEOUT|find-application-window"),
        "missing-title step was not identified: {stdout}"
    );
    assert!(
        stdout.contains("CONTROL_APP_STARTED|windows=2"),
        "external process did not start: {stdout}"
    );
    assert!(
        stderr.contains("CONTROL_APP_STDERR|started"),
        "external stderr was not retained: {stderr}"
    );
    assert!(
        stdout.contains("APP_REAPED|") && stdout.contains("|killed=1|waited=1|status=137"),
        "external application was not killed and reaped: {stdout}"
    );
}

fn build_controller(root: &Path) -> PathBuf {
    let source = root.join("interactive_x11.c");
    let binary = root.join("interactive_x11");
    fs::write(&source, CONTROLLER).expect("write interactive X11 controller and fixture");

    compile_x11_fixture(
        &source,
        &binary,
        &["x11", "xtst", "xi"],
        &["x11", "xtst"],
        "interactive-x11-compile",
    );
    binary
}

fn build_control_app(root: &Path) -> PathBuf {
    let source = root.join("control_app.c");
    let binary = root.join("control_app");
    fs::write(&source, CONTROL_APP).expect("write external drag control application");
    compile_x11_fixture(
        &source,
        &binary,
        &["x11"],
        &["x11"],
        "interactive-x11-control-app-compile",
    );
    binary
}

fn compile_x11_fixture(
    source: &Path,
    binary: &Path,
    cflags_packages: &[&str],
    library_packages: &[&str],
    purpose: &str,
) {
    let path = std::env::var_os("PATH").expect("native PATH");
    let pkg_config = jai_test_support::resolve_external_tool_in_paths(
        "pkg-config",
        std::env::split_paths(&path),
    )
    .expect("native pkg-config");
    let mut cflags = Command::new(&pkg_config);
    cflags.arg("--cflags").args(cflags_packages);
    let cflags = cflags.output().expect("query X11 C compiler flags");
    assert!(
        cflags.status.success(),
        "pkg-config --cflags failed: {}",
        String::from_utf8_lossy(&cflags.stderr)
    );
    let mut libraries = Command::new(pkg_config);
    libraries.arg("--libs").args(library_packages);
    let libraries = libraries.output().expect("query X11 libraries");
    assert!(
        libraries.status.success(),
        "pkg-config --libs failed: {}",
        String::from_utf8_lossy(&libraries.stderr)
    );

    let mut compile = Command::new(jai_test_support::require_llvm_tool("clang"));
    compile.args(["-std=c11", "-Wall", "-Wextra", "-Werror"]);
    compile.args(
        String::from_utf8(cflags.stdout)
            .expect("pkg-config C flags are UTF-8")
            .split_whitespace(),
    );
    compile.arg(source);
    compile.args(
        String::from_utf8(libraries.stdout)
            .expect("pkg-config libraries are UTF-8")
            .split_whitespace(),
    );
    compile.arg("-o").arg(binary);
    let output = jai_driver_test_support::native::run_command_builder_with_timeout(
        &mut compile,
        Duration::from_secs(30),
        purpose,
    )
    .expect("compile X11 oracle fixture");
    assert!(
        output.status.success(),
        "{purpose} compilation failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn x11_library_paths(path: &std::ffi::OsStr) -> Vec<PathBuf> {
    ["x11", "gl", "xtst", "xi"]
        .into_iter()
        .map(|package| {
            let pkg_config = jai_test_support::resolve_external_tool_in_paths(
                "pkg-config",
                std::env::split_paths(path),
            )
            .expect("native pkg-config");
            let output = Command::new(pkg_config)
                .args(["--variable=libdir", package])
                .output()
                .unwrap_or_else(|error| panic!("query {package} library directory: {error}"));
            assert!(output.status.success(), "pkg-config cannot find {package}");
            PathBuf::from(
                String::from_utf8(output.stdout)
                    .expect("pkg-config libdir is UTF-8")
                    .trim(),
            )
        })
        .collect()
}
