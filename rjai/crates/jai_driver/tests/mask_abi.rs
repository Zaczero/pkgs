//! The compiler host and the produced program must agree with the same native C peer.
use std::fs;
use std::process::Command;

use jai_test_support::TestRoot;

#[test]
fn flag_mask_crosses_c_callback_at_compile_time_and_runtime() {
    let root = TestRoot::new("mask-abi");
    fs::write(root.join("mask_abi.c"), include_bytes!("mask_abi.c")).unwrap();
    fs::write(root.join("mask_abi.jai"), include_bytes!("mask_abi.jai")).unwrap();
    let mut clang = Command::new("clang");
    // Optimized Clang can consume narrow arguments as already extended by the caller.
    clang.arg("-O2");
    clang.current_dir(root.join(".")).arg("mask_abi.c");
    if cfg!(windows) {
        clang.args([
            "-shared",
            "-o",
            "mask_peer.dll",
            "-Wl,/implib:mask_peer.lib",
        ]);
    } else if cfg!(target_os = "macos") {
        clang.args([
            "-dynamiclib",
            "-o",
            "mask_peer.dylib",
            "-Wl,-install_name,@executable_path/mask_peer.dylib",
        ]);
    } else {
        clang.args(["-shared", "-fPIC", "-o", "mask_peer.so"]);
    }
    let built = clang.output().unwrap();
    assert!(built.status.success(), "{clang:?}: {built:?}");
    let run = Command::new(env!("CARGO_BIN_EXE_jai"))
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .args(["run", "mask_abi.jai", "-o", "mask", "-quiet", "-j", "1"])
        .output()
        .unwrap();
    assert!(run.status.success(), "{run:?}");
    assert_eq!(run.stdout, b"mask ABI ok\n");
}
