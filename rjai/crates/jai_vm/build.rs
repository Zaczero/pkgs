//! Build the runtime channel for the executing compiler's OS, never the Jai target.
#![forbid(unsafe_code)]

fn main() {
    let os = std::env::var("CARGO_CFG_TARGET_OS").unwrap();
    let src = "../jai_runtime/src";
    let source = format!("{src}/channel_{os}.c");
    println!("cargo:rerun-if-changed={source}");
    println!("cargo:rerun-if-changed={src}/channel.h");
    if os == "windows" {
        println!("cargo:rustc-link-lib=advapi32");
    } else {
        println!("cargo:rerun-if-changed={src}/channel_posix.h");
    }
    cc::Build::new()
        // Match jai_runtime: fortified libc headers need optimization even in debug builds.
        .opt_level(2)
        .prefer_clang_cl_over_msvc(true)
        .define("JAI_VM_CHANNEL", None)
        .file(source)
        .compile("jai_vm_channel");
}
