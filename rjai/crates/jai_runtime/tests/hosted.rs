//! Link all three archives through the native SDK and enter from a C caller.
#![cfg(any(target_os = "macos", target_os = "windows"))]
#![forbid(unsafe_code)]

use std::path::Path;
use std::process::Command;

#[test]
fn hosted_archives_preserve_native_state_arithmetic_and_redirected_bytes() {
    let root = jai_test_support::TestRoot::new("runtime-hosted-archives");
    let executable = root.join(if cfg!(windows) { "probe.exe" } else { "probe" });
    // Context hooks come from startup, not the allocator archive. Use the
    // same host TLS model and object format as an authored main.
    let startup = root.join(if cfg!(windows) {
        "startup.obj"
    } else {
        "startup.o"
    });
    let object = jai_base::run_on_compiler_stack(|| {
        jai_codegen_llvm::NativeHostedStartup::for_external_main()
            .compile_object(
                &jai_codegen_llvm::LlvmToolchain::default(),
                &jai_semantic_model::FrozenTarget::default(),
                &Default::default(),
            )
            .expect("compile native startup")
    });
    std::fs::write(&startup, object).unwrap();
    let mut compiler = Command::new(env!("JAI_RUNTIME_TEST_CC"));
    compiler
        .current_dir(root.path())
        .arg(format!(
            "-DJAI_EXPECTED_RUNTIME_ABI_VERSION={}",
            jai_runtime_abi::RUNTIME_ABI_VERSION
        ))
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/native_fp_entry.c"))
        .arg(startup)
        .arg(jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH)
        .arg(jai_runtime::I128_BUILTINS_ARCHIVE_PATH)
        .arg(env!("CARGO_STATICLIB_FILE_JAI_RUNTIME_STATICLIB"));
    if cfg!(windows) {
        compiler
            .arg(if cfg!(target_feature = "crt-static") {
                "/MT"
            } else {
                "/MD"
            })
            .args([
                "/Feprobe.exe",
                "kernel32.lib",
                "psapi.lib",
                "shell32.lib",
                "user32.lib",
                "advapi32.lib",
                "bcrypt.lib",
            ]);
    } else {
        compiler.arg("-o").arg(&executable);
    }
    let link = compiler.output().expect("compile native runtime probe");
    assert!(link.status.success(), "{compiler:?}: {link:?}");
    let run = Command::new(&executable)
        .output()
        .expect("run native runtime probe");
    assert!(run.status.success(), "{run:?}");
    assert_eq!(run.stdout, b"A\0\xff\n");
    let overflow = Command::new(executable)
        .arg("context-overflow")
        .output()
        .expect("exercise hosted Context overflow");
    assert_eq!(overflow.status.code(), Some(127), "{overflow:?}");
}
