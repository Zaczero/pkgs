//! Find the Mach-O LLVM dylib in LLVM installations, not in the working directory.

use std::ffi::{CStr, c_void};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use libc::{Dl_info, RTLD_FIRST, RTLD_LOCAL, RTLD_NOW, dladdr};
use libloading::os::unix::Library;

pub(super) const INSTALL_HINT: &str = "install LLVM 20+ (Homebrew llvm or MacPorts llvm-22), put its bin directory on PATH, or set JAI_LIBLLVM to the full libLLVM dylib path";

// The dylib in a keg-only Homebrew formula need not be linked anywhere on PATH.
#[cfg(target_arch = "aarch64")]
const BREW_PREFIX: &str = "/opt/homebrew";
#[cfg(not(target_arch = "aarch64"))]
const BREW_PREFIX: &str = "/usr/local";

pub(super) fn candidates() -> impl Iterator<Item = PathBuf> {
    let configured = super::absolute_path_entries(std::env::var_os("PATH"))
        .flat_map(|bin| {
            std::iter::once(bin.join("llvm-config")).chain((20..=23).rev().flat_map(move |major| {
                [
                    bin.join(format!("llvm-config-{major}")),
                    bin.join(format!("llvm-config-mp-{major}")),
                ]
            }))
        })
        .filter(|config| config.is_file())
        .filter_map(|config| super::discover_llvm_libdir(&config));
    configured
        .chain(super::absolute_path_entries(std::env::var_os(
            "DYLD_LIBRARY_PATH",
        )))
        .chain(installation_libdirs(
            Path::new(BREW_PREFIX),
            Path::new("/opt/local"),
        ))
        .chain([PathBuf::from("/usr/local/lib")])
        .flat_map(|directory| library_candidates_in(&directory))
}

fn installation_libdirs(brew: &Path, macports: &Path) -> impl Iterator<Item = PathBuf> {
    std::iter::once(brew.join("opt/llvm/lib")).chain((20..=23).rev().flat_map(move |major| {
        [
            brew.join(format!("opt/llvm@{major}/lib")),
            macports.join(format!("libexec/llvm-{major}/lib")),
        ]
    }))
}

fn library_candidates_in(directory: &Path) -> Vec<PathBuf> {
    let mut names = Vec::new();
    if let Ok(entries) = std::fs::read_dir(directory) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            // LLVM's unversioned name is preferred to its compatibility links.
            if name == "libLLVM.dylib" {
                names.push((u32::MAX, entry.path()));
                continue;
            }
            let Some(version) = name.to_str().and_then(|name| {
                let stem = name.strip_suffix(".dylib")?;
                stem.strip_prefix("libLLVM-")
                    .or_else(|| stem.strip_prefix("libLLVM."))
            }) else {
                continue;
            };
            if version
                .split('.')
                .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
                && let Some(major) = version
                    .split('.')
                    .next()
                    .and_then(|part| part.parse::<u32>().ok())
                && major >= super::MINIMUM_LLVM_MAJOR
            {
                names.push((major, entry.path()));
            }
        }
    }
    names.sort_unstable_by(|left, right| right.cmp(left));
    names.into_iter().map(|(_, path)| path).collect()
}

pub(super) fn open(path: &Path) -> Result<libloading::Library, Box<dyn std::error::Error>> {
    let expected = std::fs::metadata(path)?;
    // SAFETY: this is an explicitly selected or discovered system installation;
    // opening the library may run its initializers. RTLD_FIRST constrains
    // dlsym to this handle's own exports.
    let library = unsafe { Library::open(Some(path), RTLD_LOCAL | RTLD_NOW | RTLD_FIRST) }?;
    // SAFETY: a live symbol's address only is used here, not its function signature.
    if let Ok(version) = unsafe { library.get::<*const c_void>(c"LLVMGetVersion") } {
        // Darwin may substitute a dylib even when given an absolute path, e.g.
        // with DYLD_LIBRARY_PATH. Reject a different image instead of binding it.
        let mut info = std::mem::MaybeUninit::<Dl_info>::uninit();
        // SAFETY: version is a live load address, and info points to writable Dl_info storage.
        if unsafe { dladdr(*version, info.as_mut_ptr()) } == 0 {
            return Err(
                std::io::Error::other("dyld did not identify the loaded LLVM image").into(),
            );
        }
        // SAFETY: on success dladdr wrote the structure and dli_fname points to
        // a NUL-terminated image path for the lifetime of the loaded library.
        let actual = unsafe { CStr::from_ptr(info.assume_init().dli_fname) };
        let actual = Path::new(std::ffi::OsStr::from_bytes(actual.to_bytes()));
        let metadata = std::fs::metadata(actual)?;
        if (expected.dev(), expected.ino()) != (metadata.dev(), metadata.ino()) {
            return Err(std::io::Error::other(format!(
                "dyld selected a different LLVM image at {}",
                actual.display()
            ))
            .into());
        }
    }
    Ok(library.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stock_package_layouts_find_versioned_and_unversioned_dylibs() {
        let root = jai_test_support::TestRoot::new("jai-llvm-macos-layout");
        let brew = root.join("Homebrew");
        let ports = root.join("MacPorts");
        let brew_lib = brew.join("opt/llvm@22/lib");
        let ports_lib = ports.join("libexec/llvm-22/lib");
        let canonical_name = brew_lib.join("libLLVM.dylib");
        let symlink_name = brew_lib.join("libLLVM-22.dylib");
        let versioned_name = ports_lib.join("libLLVM.22.1.dylib");
        for (dir, names) in [
            (&brew_lib, vec![&canonical_name, &symlink_name]),
            (&ports_lib, vec![&versioned_name]),
        ] {
            std::fs::create_dir_all(dir).unwrap();
            for name in names {
                std::fs::write(name, []).unwrap();
            }
        }
        std::fs::write(ports_lib.join("libLLVM.19.dylib"), []).unwrap();
        std::fs::write(ports_lib.join("libLLVM-C.dylib"), []).unwrap();
        let found = installation_libdirs(&brew, &ports)
            .flat_map(|dir| library_candidates_in(&dir))
            .collect::<Vec<_>>();
        assert_eq!(found, [canonical_name, symlink_name, versioned_name]);
    }
}
