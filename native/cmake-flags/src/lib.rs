//! Compiler flags shared by the workspace's CMake-built native dependencies.

#![forbid(unsafe_code)]

use std::error::Error;
use std::path::{Path, PathBuf};
use std::{env, fs, io};

/// Give every object CMake compiles the canonical paths Cargo gives rustc.
///
/// Under `trim-paths`, Cargo hands build scripts the source and build
/// directory remaps it applies to rustc. C and C++ objects embed `__FILE__`
/// and debug paths just as Rust objects do, so with the same mapping the
/// archives two checkouts produce are identical, and the compiler cache can
/// share them.
pub fn configure_path_remapping(config: &mut cmake::Config) {
    if env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        return;
    }
    if let Some(remap) = env::var_os("CARGO_TRIM_PATHS_REMAP") {
        for pair in env::split_paths(&remap).filter(|pair| !pair.as_os_str().is_empty()) {
            add_file_prefix_map(config, pair.display());
        }
    }
}

/// Allocate an empty private CMake source/build/install subtree on each Cargo rerun.
///
/// Old generated sources or installed archives must not participate in a newly
/// configured build. Cargo owns freshness of the build script itself.
pub fn fresh_source_dir(out_dir: &Path) -> io::Result<PathBuf> {
    let root = out_dir.join("bundled-source");
    match fs::remove_dir_all(&root) {
        Ok(()) => (),
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error),
    }
    fs::create_dir(&root)?;
    Ok(root)
}

pub fn add_file_prefix_map<M: std::fmt::Display>(config: &mut cmake::Config, mapping: M) {
    let flag = format!("-ffile-prefix-map={mapping}");
    config.cflag(&flag).cxxflag(&flag);
}

/// Default x86-64 microarchitecture level matching `.cargo/config.toml`.
const DEFAULT_X86_64_ARCH_FLAG: &str = "-march=x86-64-v2";

/// Apply the release flags the workspace declares through
/// `GOMETRY_RELEASE_CFLAGS` and `GOMETRY_RELEASE_CXXFLAGS`, unless the caller
/// set the ambient variables cmake-rs reads itself.
///
/// When no explicit `GOMETRY_RELEASE_*`, ambient `CFLAGS`/`CXXFLAGS`, or
/// target-suffixed override is set on non-MSVC `x86_64` targets, defaults to
/// `-march=x86-64-v2` so bundled native libraries match `.cargo/config.toml`.
pub fn configure_release_native_flags(config: &mut cmake::Config) -> Result<(), Box<dyn Error>> {
    if env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        // Select Cargo's CRT without replacing CMake's configuration-specific
        // optimization flags. This also keeps debug archives on Rust's CRT.
        let features = env::var("CARGO_CFG_TARGET_FEATURE")?;
        let runtime = if features.split(',').any(|feature| feature == "crt-static") {
            "MultiThreaded"
        } else {
            "MultiThreadedDLL"
        };
        config
            .define("CMAKE_POLICY_DEFAULT_CMP0091", "NEW")
            .define("CMAKE_MSVC_RUNTIME_LIBRARY", runtime);
    }
    if let Some(flags) = resolve_env_native_flags("CFLAGS")? {
        config.cflag(&flags);
    }
    if let Some(flags) = resolve_env_native_flags("CXXFLAGS")? {
        config.cxxflag(&flags);
    }
    Ok(())
}

fn resolve_env_native_flags(name: &str) -> Result<Option<String>, Box<dyn Error>> {
    let declared_name = format!("GOMETRY_RELEASE_{name}");
    println!("cargo:rerun-if-env-changed={declared_name}");
    println!("cargo:rerun-if-env-changed={name}");
    let target_suffix = env::var("TARGET").unwrap_or_default().replace('-', "_");
    let target_name = format!("{name}_{target_suffix}");
    if !target_suffix.is_empty() {
        println!("cargo:rerun-if-env-changed={target_name}");
    }
    let declared = env::var_os(&declared_name).map(|v| v.to_string_lossy().into_owned());
    let ambient = env::var_os(name).map(|v| v.to_string_lossy().into_owned());
    let target_ambient = (!target_suffix.is_empty())
        .then(|| env::var_os(&target_name).map(|v| v.to_string_lossy().into_owned()))
        .flatten();
    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").ok();
    let target_env = env::var("CARGO_CFG_TARGET_ENV").ok();
    resolve_native_flags(
        name,
        &declared_name,
        &target_name,
        declared.as_deref(),
        ambient.as_deref(),
        target_ambient.as_deref(),
        target_arch.as_deref(),
        target_env.as_deref(),
    )
    .map_err(Into::into)
}

fn resolve_native_flags(
    name: &str,
    declared_name: &str,
    target_name: &str,
    declared: Option<&str>,
    ambient: Option<&str>,
    target_ambient: Option<&str>,
    target_arch: Option<&str>,
    target_env: Option<&str>,
) -> Result<Option<String>, String> {
    if let Some(declared) = declared {
        for (ambient_name, value) in [(name, ambient), (target_name, target_ambient)] {
            if let Some(ambient) = value
                && ambient != declared
            {
                return Err(format!(
                    "release native flags disagree: {declared_name}={declared:?}, \
                     {ambient_name}={ambient:?}"
                ));
            }
        }
        return Ok((ambient.is_none() && !declared.is_empty()).then(|| declared.to_owned()));
    }
    if ambient.is_some() || target_ambient.is_some() {
        return Ok(None);
    }
    if target_arch == Some("x86_64") && target_env != Some("msvc") {
        return Ok(Some(DEFAULT_X86_64_ARCH_FLAG.to_owned()));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_X86_64_ARCH_FLAG, resolve_native_flags};

    #[test]
    fn defaults_to_x86_64_v2_on_non_msvc_x86_64_without_overrides() {
        assert_eq!(
            resolve_native_flags(
                "CFLAGS",
                "GOMETRY_RELEASE_CFLAGS",
                "CFLAGS_x86_64_unknown_linux_gnu",
                None,
                None,
                None,
                Some("x86_64"),
                Some("gnu"),
            )
            .unwrap(),
            Some(DEFAULT_X86_64_ARCH_FLAG.to_owned()),
        );
    }

    #[test]
    fn skips_default_arch_on_msvc_and_non_x86_64() {
        for (arch, env) in [
            (Some("x86_64"), Some("msvc")),
            (Some("aarch64"), Some("gnu")),
            (None, Some("gnu")),
        ] {
            assert_eq!(
                resolve_native_flags(
                    "CFLAGS",
                    "GOMETRY_RELEASE_CFLAGS",
                    "CFLAGS_target",
                    None,
                    None,
                    None,
                    arch,
                    env,
                )
                .unwrap(),
                None,
            );
        }
    }

    #[test]
    fn respects_explicit_ambient_or_release_overrides() {
        assert_eq!(
            resolve_native_flags(
                "CFLAGS",
                "GOMETRY_RELEASE_CFLAGS",
                "CFLAGS_x86_64_unknown_linux_gnu",
                None,
                Some("-march=native"),
                None,
                Some("x86_64"),
                Some("gnu"),
            )
            .unwrap(),
            None,
        );
        assert_eq!(
            resolve_native_flags(
                "CXXFLAGS",
                "GOMETRY_RELEASE_CXXFLAGS",
                "CXXFLAGS_x86_64_unknown_linux_gnu",
                None,
                None,
                Some("-O3"),
                Some("x86_64"),
                Some("gnu"),
            )
            .unwrap(),
            None,
        );
        assert_eq!(
            resolve_native_flags(
                "CFLAGS",
                "GOMETRY_RELEASE_CFLAGS",
                "CFLAGS_x86_64_unknown_linux_gnu",
                Some("-march=x86-64-v3"),
                None,
                None,
                Some("x86_64"),
                Some("gnu"),
            )
            .unwrap(),
            Some("-march=x86-64-v3".to_owned()),
        );
        resolve_native_flags(
            "CFLAGS",
            "GOMETRY_RELEASE_CFLAGS",
            "CFLAGS_x86_64_unknown_linux_gnu",
            Some("-march=x86-64-v3"),
            Some("-march=x86-64-v2"),
            None,
            Some("x86_64"),
            Some("gnu"),
        )
        .unwrap_err();
    }
}
