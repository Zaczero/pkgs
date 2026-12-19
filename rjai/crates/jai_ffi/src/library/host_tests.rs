//! Exercise a real project library on the host, independent of the output target.

use std::process::Command;

use jai_semantic_model::{LinkerLibraryIdentity, PrimitiveType, ResolvedLibraryRequest};

use super::LibraryStore;
use crate::test_support::{Types, scalar};

#[test]
fn a_system_name_cannot_select_a_project_path() {
    let mut store = LibraryStore::new();
    for identity in [
        LinkerLibraryIdentity::LogicalName("../local".into()),
        LinkerLibraryIdentity::SystemFilename("dir/local.dll".into()),
    ] {
        assert!(matches!(
            store.prepare_load(&ResolvedLibraryRequest::External(identity)),
            Err(crate::FfiError::InvalidLibraryPath(_))
        ));
    }
    assert!(store.libraries.is_empty());
}

#[test]
fn project_image_loads_in_place_and_unloads_after_the_last_store_closes() {
    let root = jai_test_support::TestRoot::new("ffi-project");
    std::fs::write(
        root.join("probe.c"),
        r#"
#ifdef _WIN32
__declspec(dllexport)
#endif
int probe(void) {
#if defined(__arm64__) || defined(__aarch64__)
    return 31;
#else
    return 73;
#endif
}
"#,
    )
    .unwrap();
    #[cfg(windows)]
    let mut compile = Command::new(jai_test_support::require_llvm_tool("clang"));
    #[cfg(all(windows, target_arch = "aarch64"))]
    compile.arg("--target=aarch64-pc-windows-msvc");
    #[cfg(windows)]
    compile.args(["-shared", "-o", "probe.dll", "probe.c"]);
    #[cfg(target_os = "macos")]
    let mut compile = Command::new(jai_test_support::require_host_tool("cc"));
    #[cfg(target_os = "macos")]
    compile.args([
        "-dynamiclib",
        "-arch",
        "x86_64",
        "-arch",
        "arm64",
        "-o",
        "probe.dylib",
        "probe.c",
    ]);
    let output = compile.current_dir(root.path()).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let stem = root.join("plugin 漢 𠮷");
    let path = stem.with_extension(std::env::consts::DLL_EXTENSION);
    std::fs::rename(
        root.join("probe")
            .with_extension(std::env::consts::DLL_EXTENSION),
        &path,
    )
    .unwrap();
    let mut first = LibraryStore::new();
    let mut second = LibraryStore::new();
    let one = first
        .load_request(&ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::Path(stem),
        ))
        .unwrap();
    let exact = ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(path.clone()));
    assert_eq!(first.load_request(&exact).unwrap(), one);
    let two = second.load_request(&exact).unwrap();
    first.unload(one).unwrap();
    let symbol = second.symbol(two, "probe").unwrap();
    let mut types = Types::new();
    let integer = types.primitive(PrimitiveType::S32);
    // SAFETY: the retained fixture exports int probe(void) on each architecture.
    let value = unsafe {
        crate::call(
            &types.signature(&[], Some(integer), None),
            symbol.address(),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        scalar::<i32>(value),
        if cfg!(target_arch = "aarch64") {
            31
        } else {
            73
        }
    );
    drop(symbol);
    second.unload(two).unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn host_system_names_resolve_os_exports() {
    #[cfg(windows)]
    let (name, symbol) = ("kernel32", "GetCurrentProcessId");
    #[cfg(target_os = "macos")]
    let (name, symbol) = ("CoreFoundation", "CFGetTypeID");
    let mut store = LibraryStore::new();
    let id = store
        .load_request(&ResolvedLibraryRequest::External(
            LinkerLibraryIdentity::LogicalName(name.into()),
        ))
        .unwrap();
    assert_ne!(store.symbol(id, symbol).unwrap().address().as_u64(), 0);
    store.unload(id).unwrap();
}

#[cfg(target_os = "macos")]
#[test]
fn explicit_framework_selects_only_its_install_name() {
    let request = LinkerLibraryIdentity::LogicalName("CoreServices.framework".into());
    assert_eq!(super::filename::candidates(&request).unwrap(), [
        std::path::PathBuf::from("/System/Library/Frameworks/CoreServices.framework/CoreServices")
    ]);
    let mut store = LibraryStore::new();
    let id = store
        .load_request(&ResolvedLibraryRequest::External(request))
        .unwrap();
    store.unload(id).unwrap();
    for invalid in [".framework", "..framework", "...framework"] {
        assert!(
            super::filename::candidates(&LinkerLibraryIdentity::LogicalName(invalid.into()))
                .is_err()
        );
    }
}
