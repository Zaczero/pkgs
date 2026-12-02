//! Build the private construction bridge and its bundled implementation libraries.

use std::env;
use std::error::Error;
use std::path::PathBuf;

mod link;

fn main() -> Result<(), Box<dyn Error>> {
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("Cargo manifest path"));
    let source = manifest.join("cpp");
    let vendor = manifest.join("../../vendor");
    let s2 = vendor.join("s2geometry/s2geometry-0.14.0.tar.gz");
    let abseil = vendor.join("abseil-cpp/abseil-cpp-20260817.0.tar.gz");
    // CMake, the compatibility patch, the bridge and all local headers
    // share an owned source tree; watch additions as well as edits.
    for input in [&source, &s2, &abseil] {
        println!("cargo:rerun-if-changed={}", input.display());
    }
    let target = env::var("CARGO_CFG_TARGET_OS")?;
    let environment = env::var("CARGO_CFG_TARGET_ENV")?;
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo build output path"));
    let mut config = cmake::Config::new(&source);
    config
        .define("GOMETRY_S2_ARCHIVE", &s2)
        .define("GOMETRY_ABSEIL_ARCHIVE", &abseil)
        .define("BUILD_SHARED_LIBS", "OFF")
        .define("CMAKE_POSITION_INDEPENDENT_CODE", "ON");
    cmake_flags::configure_path_remapping(&mut config);
    cmake_flags::configure_release_native_flags(&mut config)?;

    config.out_dir(cmake_flags::fresh_source_dir(&out_dir)?);
    let libraries = link::Libraries::read(&config.build(), &environment)?;
    libraries.emit(&target, &environment);
    Ok(())
}
