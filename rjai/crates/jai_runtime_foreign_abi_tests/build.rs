#![forbid(unsafe_code)]

use std::env;
use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let source = manifest_dir.join("foreign_test_support.c");
    println!("cargo:rerun-if-changed={}", source.display());

    let mut support = cc::Build::new();
    support
        .file(&source)
        .opt_level(2)
        .flag("-ffreestanding")
        .flag("-fno-builtin")
        .flag("-fno-stack-protector")
        .flag("-fno-asynchronous-unwind-tables")
        .flag("-fno-unwind-tables")
        .flag("-fno-exceptions")
        .cargo_metadata(false);
    support.compile("jai_foreign_test_support");
    println!("cargo:rustc-link-search=native={}", out_dir.display());
}
