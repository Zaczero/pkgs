//! Discover and bind one development LLVM shared library per compiler process.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use libloading::Library;

use super::{LlvmError, LlvmSource, bindings, provider_version};

#[cfg_attr(target_os = "macos", path = "darwin.rs")]
#[cfg_attr(windows, path = "windows.rs")]
#[cfg_attr(not(any(windows, target_os = "macos")), path = "elf.rs")]
mod host;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(super) use host::prepare_thread;

const MINIMUM_LLVM_MAJOR: u32 = 20;

/// Library candidates in discovery order, without opening any of them.
pub fn library_search_candidates() -> Vec<PathBuf> {
    match std::env::var_os("JAI_LIBLLVM") {
        Some(path) => vec![PathBuf::from(path)],
        None => host::candidates().collect(),
    }
}

pub(super) fn load_configured() -> Result<(bindings::Api, LlvmSource), LlvmError> {
    load_selected(std::env::var_os("JAI_LIBLLVM"), host::candidates)
}

fn load_selected<I: Iterator<Item = PathBuf>>(
    override_path: Option<OsString>,
    discover: impl FnOnce() -> I,
) -> Result<(bindings::Api, LlvmSource), LlvmError> {
    match override_path {
        Some(path) => load_override(PathBuf::from(path)),
        None => load_candidates(discover()),
    }
}

fn load_override(path: PathBuf) -> Result<(bindings::Api, LlvmSource), LlvmError> {
    if path.as_os_str().is_empty()
        || (cfg!(any(windows, target_os = "macos")) && !path.is_absolute())
    {
        return Err(LlvmError::library_unavailable(format!(
            "JAI_LIBLLVM must specify a full shared-library path; got {path:?}"
        )));
    }
    let library = open_library(&path).map_err(|error| {
        LlvmError::library_unavailable(format!("JAI_LIBLLVM: {error}; {}", host::INSTALL_HINT))
    })?;
    bind_library(library, path)
}

fn load_candidates(
    candidates: impl Iterator<Item = PathBuf>,
) -> Result<(bindings::Api, LlvmSource), LlvmError> {
    let mut load_errors = Vec::new();
    for path in candidates {
        match open_library(&path) {
            // An opened provider is authoritative. Never mask a missing symbol
            // or unsupported ABI by loading another installation.
            Ok(library) => return bind_library(library, path),
            Err(error) => load_errors.push(error.to_string()),
        }
    }
    Err(LlvmError::library_unavailable(format!(
        "could not load libLLVM; {}; {}",
        host::INSTALL_HINT,
        if load_errors.is_empty() {
            "no shared-library candidates found".to_owned()
        } else {
            format!("tried: {}", load_errors.join("; "))
        }
    )))
}

fn open_library(path: &Path) -> Result<Library, LlvmError> {
    host::open(path).map_err(|error| {
        LlvmError::library_unavailable(format!(
            "failed to open {}: {}",
            path.display(),
            error.source().unwrap_or(error.as_ref())
        ))
    })
}

fn bind_library(library: Library, path: PathBuf) -> Result<(bindings::Api, LlvmSource), LlvmError> {
    // SAFETY: this library was selected as a trusted LLVM provider; the binding
    // constructor checks that every required C API entry point resolves.
    let api = unsafe { bindings::Api::from_library(library) }.map_err(|missing| {
        LlvmError::missing_symbols(format!(
            "missing required LLVM C API symbols in `{}`: {}; {}",
            path.display(),
            missing.join(", "),
            host::INSTALL_HINT
        ))
    })?;
    let (major, minor, patch) = provider_version(&api);
    if major < MINIMUM_LLVM_MAJOR {
        return Err(LlvmError::library_unavailable(format!(
            "`{}` reports LLVM {major}.{minor}.{patch}; LLVM {MINIMUM_LLVM_MAJOR} or newer is required",
            path.display()
        )));
    }
    Ok((api, LlvmSource::SharedLibrary(path)))
}

#[cfg(any(windows, target_os = "macos"))]
fn absolute_path_entries(value: Option<OsString>) -> impl Iterator<Item = PathBuf> {
    value
        .map(|value| {
            std::env::split_paths(&value)
                .filter(|path| path.is_absolute())
                .collect::<Vec<_>>()
        })
        .into_iter()
        .flatten()
}

#[cfg(unix)]
fn discover_llvm_libdir(config: &Path) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    let output = std::process::Command::new(config)
        .arg("--libdir")
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    // LLVM writes the host path followed by a newline, not necessarily UTF-8.
    let stdout = output.stdout.strip_suffix(b"\n").unwrap_or(&output.stdout);
    let directory = PathBuf::from(std::ffi::OsStr::from_bytes(stdout));
    directory.is_absolute().then_some(directory)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_library_override_precedes_discovery_and_disables_fallback() {
        let root = jai_test_support::TestRoot::new("jai-llvm-invalid-override");
        let path = root.join("missing LLVM — 名");
        let Err(error) = load_selected(
            Some(path.clone().into_os_string()),
            || -> std::iter::Empty<PathBuf> { panic!("discovered despite override") },
        ) else {
            panic!("accepted a missing explicit library");
        };
        assert_eq!(error.kind(), crate::LlvmErrorKind::LibraryUnavailable);
        let message = error.to_string();
        assert!(message.contains("JAI_LIBLLVM"), "{message}");
        assert!(message.contains(&path.display().to_string()), "{message}");
    }

    #[test]
    #[cfg(any(windows, target_os = "macos"))]
    fn path_entries_never_select_the_working_directory() {
        let root = jai_test_support::TestRoot::new("jai-llvm-absolute-path");
        let absolute = root.join("LLVM bin — 名");
        let path = std::env::join_paths([Path::new(""), Path::new("tools"), &absolute]).unwrap();
        assert_eq!(absolute_path_entries(Some(path)).collect::<Vec<_>>(), [
            absolute
        ]);
    }

    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn incomplete_provider_reports_the_selected_path_and_all_missing_entry_points() {
        let root = jai_test_support::TestRoot::new("jai-llvm-incomplete-provider");
        let source = root.join("incomplete.c");
        let library = root.join(if cfg!(target_os = "macos") {
            "libLLVM.dylib"
        } else {
            "libLLVM.so"
        });
        std::fs::write(&source, "void LLVMInitializeX86Target(void) {}\n").unwrap();
        let link_flag = if cfg!(target_os = "macos") {
            "-dynamiclib"
        } else {
            "-shared"
        };
        assert!(
            std::process::Command::new(jai_test_support::require_host_tool("cc"))
                .args([link_flag, "-fPIC", "-o"])
                .args([&library, &source])
                .status()
                .unwrap()
                .success()
        );

        let Err(error) =
            load_candidates([library.clone()].into_iter().chain(std::iter::from_fn(|| {
                panic!("discovered another provider after ABI rejection")
            })))
        else {
            panic!("accepted an incomplete provider");
        };
        assert_eq!(error.kind(), crate::LlvmErrorKind::MissingSymbols);
        let message = error.to_string();
        assert!(
            message.contains(&format!("`{}`", library.display())),
            "{message}"
        );
        assert!(message.contains("LLVMGetVersion"), "{message}");
        assert!(
            message.contains("LLVMPassBuilderOptionsSetLoopUnrolling"),
            "{message}"
        );
        let (_, details) = message.split_once(": ").unwrap();
        let (missing, _) = details.split_once("; ").unwrap();
        assert!(
            !missing
                .split(", ")
                .any(|name| matches!(name, "LLVMInitializeX86Target" | "LLVMGlobalAddMetadata")),
            "{message}"
        );
    }
}
