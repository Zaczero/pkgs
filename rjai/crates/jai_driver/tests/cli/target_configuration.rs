//! The metaprogram runs on the compiler host even when building for another target.

use super::{TestRoot, assert_success, fs, jai};

#[test]
fn metaprogram_host_and_child_targets_follow_the_invocation() {
    let root = TestRoot::new("meta-targets");
    let os = std::env::consts::OS.to_ascii_uppercase();
    let cpu = if cfg!(target_arch = "aarch64") {
        "ARM64"
    } else {
        "X64"
    };
    for (flags, child_os, child_cpu) in [
        (&[][..], os.as_str(), cpu),
        (&["--target", "linux-x64"][..], "LINUX", "X64"),
        (&["--target", "linux-arm64"][..], "LINUX", "ARM64"),
        (&["--target", "macos-x64"][..], "MACOS", "X64"),
        (&["--target", "macos-arm64"][..], "MACOS", "ARM64"),
        (&["--target", "windows-x64"][..], "WINDOWS", "X64"),
        (&["--target", "windows-arm64"][..], "WINDOWS", "ARM64"),
    ] {
        fs::write(
            root.join("build.jai"),
            format!(
                r#"
#import "Compiler";
#run {{
    host := get_host_build_options();
    if OS != .{os} || CPU != .{cpu} || host.os_target != OS || host.cpu_target != CPU
        compiler_report("wrong metaprogram host");
    w := compiler_create_workspace();
    child := get_build_options(w);
    if child.os_target != .{child_os} || child.cpu_target != .{child_cpu}
        compiler_report("expected {child_os}/{child_cpu} child");
    if child.llvm_options.target_system_triple.count != 0
        compiler_report("derived target triple became an explicit override");
    compiler_destroy_workspace(w);
}}
"#
            ),
        )
        .unwrap();
        let mut args = vec!["meta", "build.jai"];
        args.extend_from_slice(flags);
        assert_success(&jai(&root, &args));
    }
}

#[test]
fn macos_stock_spelling_shares_types_without_overriding_project_modules() {
    let root = TestRoot::new("macos-imports");
    let check = || jai(&root, &["check", "main.jai", "--target", "macos-x64"]);
    fs::write(
        root.join("main.jai"),
        r#"
A :: #import "macOS";
B :: #import "macos";
D :: #import "Darwin";
#assert A.stat_t == B.stat_t;
#assert A.dispatch_semaphore_s == D.dispatch_semaphore_s;
main :: () {}
"#,
    )
    .unwrap();
    assert_success(&check());
    fs::create_dir_all(root.join("modules/macOS")).unwrap();
    fs::write(root.join("modules/macOS/module.jai"), "project :: 37;").unwrap();
    fs::write(
        root.join("main.jai"),
        "#import \"macOS\"; #assert project == 37; main :: () {}",
    )
    .unwrap();
    assert_success(&check());
}

#[test]
fn macos_toolchain_reads_host_sdkroot_during_cross_check() {
    let root = TestRoot::new("sdk-discovery");
    let sdk = root.join("Developer β SDK");
    let check = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(root.join("."))
            .env_remove("JAI_MODULES_DIR")
            .env("SDKROOT", &sdk)
            .args(["check", "main.jai", "--target", "macos-arm64"])
            .output()
            .unwrap()
    };
    fs::write(
        root.join("main.jai"),
        r#"
#import "macOS/Toolchain";
missing :: () -> bool {
    path, ok := get_macos_sdk_path();
    return !ok && !path;
}
#assert #run missing();
main :: () {}
"#,
    )
    .unwrap();
    assert_success(&check());
    for name in [
        "SDKSettings.json",
        "usr/include/stdio.h",
        "System/Library/Frameworks/AppKit.framework/Headers/AppKit.h",
    ] {
        let file = sdk.join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "fixture").unwrap();
    }
    fs::write(
        root.join("main.jai"),
        include_str!("../../../../modules/macos/Toolchain/tests/sdk.jai"),
    )
    .unwrap();
    assert_success(&check());
}
