//! Select and pass the stock LLVM component archives to the final linker.

#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

// Match the release archive in tools/linux-ci/jammy.sh.
const RELEASE_LLVM: &str = "23.1.4";
const COMPONENTS: &[&str] = &[
    "x86",
    "aarch64",
    "webassembly",
    "passes",
    "linker",
    "bitwriter",
    "irreader",
];

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if env::var_os("CARGO_FEATURE_STATIC_LLVM").is_none() {
        return;
    }
    for name in ["LLVM_CONFIG", "JAI_LLVM_SYSTEM_LIB_DIR"] {
        println!("cargo::rerun-if-env-changed={name}");
    }
    if let Err(error) = configure_static_llvm() {
        println!("cargo::error=static LLVM configuration failed: {error}");
    }
}

fn configure_static_llvm() -> Result<(), String> {
    // TARGET is the compiler being linked, not the machine running build.rs.
    let target = env::var("TARGET").map_err(|error| format!("missing Cargo TARGET: {error}"))?;
    let (alternate_host, zstd) = match target.as_str() {
        "x86_64-unknown-linux-gnu" => (None, "/usr/lib/x86_64-linux-gnu/libzstd.a"),
        "aarch64-unknown-linux-gnu" => (
            Some("aarch64-linux-gnu"),
            "/usr/lib/aarch64-linux-gnu/libzstd.a",
        ),
        _ => {
            return Err(format!(
                "static-llvm is supported only for x86_64-unknown-linux-gnu and aarch64-unknown-linux-gnu, not {target}; on other hosts, build without static-llvm and install LLVM 20+ as a shared library"
            ));
        },
    };
    let llvm_config = absolute_env("LLVM_CONFIG")?;
    track(&llvm_config);
    let version = query(&llvm_config, "--version", &[])?;
    if version != RELEASE_LLVM {
        return Err(format!(
            "{} reports LLVM {version}; expected {RELEASE_LLVM}",
            llvm_config.display()
        ));
    }
    let host = query(&llvm_config, "--host-target", &[])?;
    if host != target && alternate_host != Some(host.as_str()) {
        return Err(format!(
            "{} reports host {host}; expected {target}",
            llvm_config.display()
        ));
    }
    let libdir = PathBuf::from(query(&llvm_config, "--libdir", &[])?);
    if !libdir.is_absolute() || !metadata(&libdir)?.is_dir() {
        return Err(format!(
            "LLVM archive directory is unavailable: {}",
            libdir.display()
        ));
    }
    let names = query(&llvm_config, "--libnames", COMPONENTS)?;
    if names.is_empty() {
        return Err("llvm-config reported no component archives".into());
    }
    println!("cargo::rustc-link-search=native={}", libdir.display());
    // Preserve llvm-config's link order. Keep the archives out of the Rust rlib;
    // their members should be selected only at the final executable link.
    for name in names.split_whitespace() {
        if !name.starts_with("libLLVM") || !name.ends_with(".a") || name.contains('/') {
            return Err(format!("unexpected LLVM archive name: {name}"));
        }
        link_archive(&libdir, name)?;
    }
    let libs = query(&llvm_config, "--system-libs", COMPONENTS)?;
    link_system_libraries(&libs, zstd)
}

fn absolute_env(name: &str) -> Result<PathBuf, String> {
    env::var_os(name)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| format!("set {name} to an absolute path"))
}

fn link_system_libraries(libs: &str, zstd: &str) -> Result<(), String> {
    let libdir = absolute_env("JAI_LLVM_SYSTEM_LIB_DIR")?;
    println!("cargo::rustc-link-search=native={}", libdir.display());
    for lib in libs.split_whitespace() {
        match lib {
            // These interfaces belong to the host C library, not the private LLVM closure.
            "-lrt" | "-ldl" | "-lm" => println!("cargo::rustc-link-lib=dylib={}", &lib[2..]),
            "-lz" => link_archive(&libdir, "libz.a")?,
            // 23.1.4 reports a global list, including XML for components outside
            // this selection (e.g. WindowsManifest). None of the chosen archives
            // reference XML; the final link rejects any newly required symbols.
            "-lxml2" => (),
            // llvm-config reports the zstd path used on LLVM's build host. It must
            // not select an ambient library on a different machine.
            path if path == zstd => link_archive(&libdir, "libzstd.a")?,
            _ => return Err(format!("unexpected stock LLVM system library flag: {lib}")),
        }
    }
    // llvm-config omits the C++ runtime normally supplied by the C++ link driver.
    link_archive(&libdir, "libstdc++.a")
}

fn link_archive(directory: &Path, name: &str) -> Result<(), String> {
    let archive = directory.join(name);
    if !metadata(&archive)?.is_file() {
        return Err(format!(
            "required static archive is not a regular file: {}",
            archive.display()
        ));
    }
    let backing = archive
        .canonicalize()
        .map_err(|error| format!("cannot resolve {}: {error}", archive.display()))?;
    track(&archive);
    if backing != archive {
        track(&backing);
    }
    println!("cargo::rustc-link-lib=static:-bundle,+verbatim={name}");
    Ok(())
}

fn metadata(path: &Path) -> Result<fs::Metadata, String> {
    fs::metadata(path).map_err(|error| format!("cannot inspect {}: {error}", path.display()))
}

fn track(path: &Path) {
    println!("cargo::rerun-if-changed={}", path.display());
}

fn query(config: &Path, argument: &str, components: &[&str]) -> Result<String, String> {
    let output = Command::new(config)
        .args(["--link-static", argument])
        .args(components)
        .output()
        .map_err(|error| format!("cannot run {}: {error}", config.display()))?;
    if !output.status.success() {
        return Err(format!(
            "{} {argument} failed ({}): {}",
            config.display(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim(),
        ));
    }
    String::from_utf8(output.stdout)
        .map(|text| text.trim().to_owned())
        .map_err(|error| {
            format!(
                "{} {argument} did not output UTF-8: {error}",
                config.display()
            )
        })
}
