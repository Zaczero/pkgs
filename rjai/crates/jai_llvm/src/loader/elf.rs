//! Find ELF libLLVM through llvm-config and the system loader.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

pub(super) const INSTALL_HINT: &str = "install an LLVM 20+ shared library and matching tools (Ubuntu/Debian: llvm-N and lld-N for the selected major N; Fedora: llvm-devel and llvm-libs; Arch: llvm and llvm-libs), put llvm-config-N or llvm-config on PATH, or set JAI_LIBLLVM to the full shared-library path";

const LLVM_MAJORS: std::ops::RangeInclusive<u32> = super::MINIMUM_LLVM_MAJOR..=23;

pub(super) fn candidates() -> impl Iterator<Item = PathBuf> {
    library_candidates(|name| super::discover_llvm_libdir(Path::new(name)))
}

fn library_candidates(
    mut libdir: impl FnMut(&str) -> Option<PathBuf>,
) -> impl Iterator<Item = PathBuf> {
    LLVM_MAJORS
        .rev()
        .map(|n| format!("llvm-config-{n}"))
        .chain([String::from("llvm-config")])
        .filter_map(move |name| libdir(&name))
        .flat_map(|directory| {
            library_names_in(&directory)
                .into_iter()
                .map(move |name| directory.join(name))
        })
        .chain(std::iter::once(PathBuf::from("libLLVM.so")))
        // Debian-style runtime packages install the numbered library in the
        // system loader's multiarch directory, outside llvm-config --libdir.
        .chain(
            LLVM_MAJORS
                .rev()
                .map(|n| PathBuf::from(format!("libLLVM-{n}.so"))),
        )
}

fn library_names_in(directory: &Path) -> Vec<OsString> {
    let mut names = Vec::new();
    if let Ok(entries) = std::fs::read_dir(directory) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let text = name.as_encoded_bytes();
            if text == b"libLLVM.so"
                || (text.starts_with(b"libLLVM-") && text.ends_with(b".so"))
                || text
                    .strip_prefix(b"libLLVM.so.")
                    .is_some_and(|suffix| suffix.iter().any(u8::is_ascii_digit))
            {
                names.push(name);
            }
        }
    }
    names.sort_by(|left, right| (left != "libLLVM.so", left).cmp(&(right != "libLLVM.so", right)));
    names
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(super) fn open(path: &Path) -> Result<libloading::Library, Box<dyn std::error::Error>> {
    use std::ffi::{CStr, CString, c_char, c_int, c_void};
    use std::io;
    use std::os::unix::ffi::OsStrExt;
    use std::ptr::{self, NonNull};

    use libc::{
        LM_ID_BASE, LM_ID_NEWLM, Lmid_t, RTLD_DI_LINKMAP, RTLD_DI_LMID, RTLD_LAZY, RTLD_LOCAL,
        RTLD_NOLOAD, RTLD_NOW, dlinfo, dlmopen,
    };
    use libloading::os::unix::{Library, with_dlerror};

    // libc binds dlinfo but not glibc's link_map. Only its public prefix is needed.
    #[repr(C)]
    struct LinkMap {
        address: usize,
        name: *const c_char,
    }

    fn checked<T>(call: impl FnOnce() -> Option<T>) -> io::Result<T> {
        with_dlerror(call, |error| error.to_string_lossy().into_owned()).map_err(|error| {
            io::Error::other(error.unwrap_or_else(|| "unknown dynamic loader error".into()))
        })
    }

    // libloading owns the reference; dlinfo also needs the raw handle.
    fn open_in(namespace: Lmid_t, path: &CStr, flags: c_int) -> io::Result<(Library, *mut c_void)> {
        let handle = checked(|| {
            // SAFETY: the only callers load the process C runtime or the trusted
            // LLVM provider. Both may run initializers. The path lives through the call.
            NonNull::new(unsafe { dlmopen(namespace, path.as_ptr(), RTLD_LOCAL | flags) })
        })?
        .as_ptr();
        // SAFETY: each successful dlmopen transfers one dlclose obligation.
        Ok((unsafe { Library::from_raw(handle) }, handle))
    }

    let path = CString::new(path.as_os_str().as_bytes())?;
    // Anchor the new namespace to the C runtime that initialized this process.
    // A provider's RUNPATH may otherwise select an incompatible glibc build
    // before we even reach an LLVM entry point.
    let (_base, base) = open_in(LM_ID_BASE, c"libc.so.6", RTLD_LAZY | RTLD_NOLOAD)?;
    let mut map = ptr::null::<LinkMap>();
    checked(|| {
        // SAFETY: `_base` is live. This request writes a borrowed link-map pointer.
        (unsafe { dlinfo(base, RTLD_DI_LINKMAP, (&raw mut map).cast()) } == 0).then_some(())
    })?;
    // SAFETY: glibc exposes this prefix and its NUL-terminated name while
    // `_base` is held. A relative name cannot be trusted after a chdir.
    let runtime = unsafe {
        map.as_ref()
            .filter(|map| !map.name.is_null())
            .map(|map| CStr::from_ptr(map.name))
    }
    .filter(|path| path.to_bytes().starts_with(b"/"))
    .ok_or_else(|| io::Error::other("process C runtime has no absolute loader path"))?;
    let (_anchor, anchor) = open_in(LM_ID_NEWLM, runtime, RTLD_NOW)?;
    let mut namespace: Lmid_t = 0;
    checked(|| {
        // SAFETY: `_anchor` is live. This request writes its Lmid_t identifier.
        (unsafe { dlinfo(anchor, RTLD_DI_LMID, (&raw mut namespace).cast()) } == 0).then_some(())
    })?;
    // Keep the compiler backend in its own ELF namespace. Native libraries used
    // by #run can depend on a different LLVM whose C++ registries and GNU-unique
    // data are not ABI-compatible, even though both handles were opened LOCAL.
    let (library, _) = open_in(namespace, &path, RTLD_NOW)?;
    Ok(library.into())
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(super) fn open(path: &Path) -> Result<libloading::Library, Box<dyn std::error::Error>> {
    // SAFETY: LLVM is a trusted native provider from the user or system loader.
    // Loading it may run its initializers.
    Ok(unsafe { libloading::Library::new(path) }?)
}

// Rust workers start through the base libc, which initializes only its own
// ctype tables. Install the default locale in the isolated libc as well.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(in crate::loader) fn prepare_thread(
    library: &'static libloading::Library,
) -> Result<(), super::LlvmError> {
    use libc::locale_t;
    type UseLocale = unsafe extern "C" fn(locale_t) -> locale_t;
    const LC_GLOBAL_LOCALE: locale_t = std::ptr::without_provenance_mut(usize::MAX);
    thread_local! {
        static READY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    if !READY.get() {
        // SAFETY: this is glibc's public uselocale ABI. Resolve through the
        // process-lifetime LLVM handle, not the compiler's own libc.
        let use_locale = unsafe { library.get::<UseLocale>(c"uselocale") }.map_err(|error| {
            super::LlvmError::missing_symbols(format!("LLVM provider lacks uselocale: {error}"))
        })?;
        // SAFETY: glibc defines LC_GLOBAL_LOCALE as (locale_t)-1. It always
        // installs this locale, even if the previous TLS slot was null.
        unsafe { use_locale(LC_GLOBAL_LOCALE) };
        READY.set(true);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn configured_llvm_uses_an_independent_link_map() {
        use std::ffi::c_void;

        let root = jai_test_support::TestRoot::new("jai-llvm-link-map");
        let source = root.join("identity.c");
        let library = root.join("libidentity.so");
        std::fs::write(
            &source,
            "static unsigned char identity;\nvoid *identity_address(void) { return &identity; }\n",
        )
        .unwrap();
        assert!(
            std::process::Command::new(jai_test_support::require_host_tool("cc"))
                .args(["-shared", "-fPIC", "-o"])
                .arg(&library)
                .arg(&source)
                .status()
                .unwrap()
                .success()
        );

        // SAFETY: this test owns both handles and requests a function with the
        // exact signature defined by the source above.
        unsafe {
            let native = libloading::Library::new(&library).unwrap();
            let compiler = open(&library).unwrap();
            let native_identity = native
                .get::<unsafe extern "C" fn() -> *mut c_void>(b"identity_address\0")
                .unwrap();
            let compiler_identity = compiler
                .get::<unsafe extern "C" fn() -> *mut c_void>(b"identity_address\0")
                .unwrap();
            assert_ne!(native_identity(), compiler_identity());
        }
    }

    #[test]
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn isolated_ctype_tables_are_ready_on_codegen_workers() {
        let process = crate::CodegenProcess::claim(crate::CodegenMode::Normal, &[]).unwrap();
        std::thread::spawn(move || {
            let context = process.context().unwrap();
            let library = &context.llvm().api().library;
            type CtypeTable = unsafe extern "C" fn() -> *const *const u16;
            // SAFETY: glibc's <ctype.h> accessor returns the address of the
            // calling thread's table pointer, which can itself be null.
            unsafe {
                let table = library.get::<CtypeTable>(c"__ctype_b_loc").unwrap();
                assert!(!(*table()).is_null());
            }
        })
        .join()
        .unwrap();
    }

    #[test]
    fn runtime_only_packages_follow_configured_and_unversioned_libraries() {
        let root = jai_test_support::TestRoot::new("jai-llvm-runtime-only");
        let library = root.join("libLLVM.so");
        std::fs::write(&library, []).unwrap();
        let mut paths = library_candidates(|name| {
            (name == "llvm-config").then(|| library.parent().unwrap().to_owned())
        });
        assert_eq!(paths.next(), Some(library.clone()));
        assert_eq!(paths.next(), Some(PathBuf::from("libLLVM.so")));
        assert!(paths.any(|path| path == Path::new("libLLVM-22.so")));
    }

    #[test]
    fn discovers_versioned_config_when_unversioned_config_is_absent() {
        let root = jai_test_support::TestRoot::new("jai-llvm-versioned-config");
        let library = root.join("libLLVM.so.20.1");
        std::fs::write(&library, []).unwrap();
        let first = library_candidates(|name| {
            (name == "llvm-config-20").then(|| library.parent().unwrap().to_owned())
        })
        .next();
        assert_eq!(first, Some(library));
    }
}
