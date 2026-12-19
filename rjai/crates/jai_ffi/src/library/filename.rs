//! Admit compiler-selected literal filenames before the platform loader sees them.

use std::path::{Path, PathBuf};

use jai_semantic_model::LinkerLibraryIdentity;

use crate::FfiError;

/// The host, not the program target, owns these spellings. Source-relative
/// paths have already been joined to the declaring file's directory.
pub(super) fn candidates(request: &LinkerLibraryIdentity) -> Result<Vec<PathBuf>, FfiError> {
    #[cfg(any(windows, target_os = "macos"))]
    if let LinkerLibraryIdentity::LogicalName(name) | LinkerLibraryIdentity::SystemFilename(name) =
        request
    {
        // A system library is a leaf, never an alternate path or a dyld token.
        if matches!(name.as_str(), "." | "..")
            || name.contains(['/', '\\', '\0'])
            || (cfg!(windows) && name.contains(':'))
        {
            return Err(FfiError::InvalidLibraryPath(name.into()));
        }
        #[cfg(target_os = "macos")]
        if matches!(request, LinkerLibraryIdentity::LogicalName(_))
            && let Some(stem) = name.strip_suffix(".framework")
        {
            if matches!(stem, "" | "." | "..") {
                return Err(FfiError::InvalidLibraryPath(name.into()));
            }
            // Explicit framework requests must never select a same-name dylib.
            return Ok(vec![framework_image(stem)]);
        }
    }
    Ok(match request {
        LinkerLibraryIdentity::LogicalName(name) => logical_name_candidates(name),
        #[cfg(target_os = "macos")]
        LinkerLibraryIdentity::SystemFilename(name) => vec![Path::new("/usr/lib").join(name)],
        #[cfg(not(target_os = "macos"))]
        LinkerLibraryIdentity::SystemFilename(name) => vec![PathBuf::from(name)],
        #[cfg(any(windows, target_os = "macos"))]
        LinkerLibraryIdentity::Path(path)
        | LinkerLibraryIdentity::PreferArchive(path)
        | LinkerLibraryIdentity::ImportLibrary(path) => {
            vec![project_image(path)?]
        },
        #[cfg(not(any(windows, target_os = "macos")))]
        LinkerLibraryIdentity::Path(path)
        | LinkerLibraryIdentity::PreferArchive(path)
        | LinkerLibraryIdentity::ImportLibrary(path) => {
            vec![path.clone()]
        },
    })
}

/// Resolve an extensionless project stem before computing its cache key. An
/// absolute operand avoids both platform filename search and dyld's expansion
/// of a leading @loader_path or @rpath.
#[cfg(any(windows, target_os = "macos"))]
fn project_image(path: &Path) -> Result<PathBuf, FfiError> {
    let load_error = |error: std::io::Error| FfiError::Load {
        identity: jai_base::path_to_string(path),
        message: error.to_string(),
    };
    let absolute = std::path::absolute(path).map_err(load_error)?;
    if absolute.extension().is_some() {
        return Ok(absolute);
    }
    #[cfg(target_os = "macos")]
    // Framework binaries are extensionless, possibly present only in dyld's
    // cache. Also respect a directly supplied Mach-O file with no suffix.
    if absolute
        .ancestors()
        .any(|part| part.extension().is_some_and(|ext| ext == "framework"))
        || absolute.try_exists().map_err(load_error)?
    {
        return Ok(absolute);
    }
    Ok(absolute.with_extension(std::env::consts::DLL_EXTENSION))
}

#[cfg(windows)]
fn logical_name_candidates(requested: &str) -> Vec<PathBuf> {
    // As on the MSVC link line, the CRT provides both C and math symbols.
    let filename = if requested.eq_ignore_ascii_case("libc")
        || requested.eq_ignore_ascii_case("c")
        || matches!(requested, "libm" | "m")
    {
        "ucrtbase.dll".into()
    } else if requested.eq_ignore_ascii_case("OpenGL") {
        "opengl32.dll".into()
    } else if requested.eq_ignore_ascii_case("d3dcompiler") {
        // The Windows SDK's D3DCompiler.lib imports a versioned system DLL.
        "d3dcompiler_47.dll".into()
    } else if Path::new(requested)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("dll"))
    {
        PathBuf::from(requested)
    } else {
        PathBuf::from(format!("{requested}.dll"))
    };
    vec![filename]
}

#[cfg(all(test, windows))]
#[test]
fn logical_math_uses_the_crt_without_rewriting_exact_dll_requests() {
    use LinkerLibraryIdentity::{LogicalName, SystemFilename};
    for name in ["m", "libm"] {
        assert_eq!(candidates(&LogicalName(name.into())).unwrap(), [
            PathBuf::from("ucrtbase.dll")
        ]);
    }
    assert_eq!(candidates(&SystemFilename("libm.dll".into())).unwrap(), [
        PathBuf::from("libm.dll")
    ]);
}

#[cfg(all(test, windows))]
#[test]
fn d3dcompiler_maps_only_the_sdk_logical_name() {
    use LinkerLibraryIdentity::{LogicalName, SystemFilename};
    for name in ["d3dcompiler", "D3DCompiler"] {
        assert_eq!(candidates(&LogicalName(name.into())).unwrap(), [
            PathBuf::from("d3dcompiler_47.dll")
        ]);
    }
    assert_eq!(
        candidates(&SystemFilename("d3dcompiler.dll".into())).unwrap(),
        [PathBuf::from("d3dcompiler.dll")]
    );
}

#[cfg(target_os = "macos")]
fn logical_name_candidates(requested: &str) -> Vec<PathBuf> {
    // System images may only exist in the dyld shared cache. Pass install
    // names directly; dyld also owns universal image slice selection.
    let lib = Path::new("/usr/lib");
    if matches!(requested, "libc" | "c" | "System" | "libSystem") {
        return vec![lib.join("libSystem.B.dylib")];
    }
    if requested.ends_with(".dylib") {
        return vec![lib.join(requested)];
    }
    let mut candidates = Vec::new();
    if !requested.starts_with("lib") {
        candidates.push(lib.join(format!("lib{requested}.dylib")));
    }
    candidates.push(lib.join(format!("{requested}.dylib")));
    candidates.push(framework_image(requested));
    candidates
}

#[cfg(target_os = "macos")]
fn framework_image(stem: &str) -> PathBuf {
    PathBuf::from(format!(
        "/System/Library/Frameworks/{stem}.framework/{stem}"
    ))
}

#[cfg(not(any(windows, target_os = "macos")))]
pub(super) const LAST_SONAME_VERSION: u8 = 9;

/// Logical names try the request, then each applicable stem's `.so`
/// and `.so.0` through `.so.9`. An unversioned `.so` can be a linker script,
/// so retain the versioned soname candidates after it. Exact filename and path
/// variants bypass this search.
#[cfg(not(any(windows, target_os = "macos")))]
fn logical_name_candidates(requested: &str) -> Vec<PathBuf> {
    let mut stems = vec![requested.to_owned()];
    if !requested.starts_with("lib") {
        stems.push(format!("lib{requested}"));
    }
    let mut candidates = vec![PathBuf::from(requested)];
    for stem in &stems {
        candidates.push(PathBuf::from(format!("{stem}.so")));
        candidates.extend(
            (0..=LAST_SONAME_VERSION).map(|version| PathBuf::from(format!("{stem}.so.{version}"))),
        );
    }
    candidates
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn dotted_logical_names_still_search_for_shared_objects() {
    use LinkerLibraryIdentity::{LogicalName, SystemFilename};
    let names = candidates(&LogicalName("org.socket".into())).unwrap();
    assert!(names.contains(&PathBuf::from("liborg.socket.so")));
    assert!(names.contains(&PathBuf::from("liborg.socket.so.1")));
    let exact = "libSomething.so.thing";
    assert_eq!(candidates(&SystemFilename(exact.into())).unwrap(), [
        PathBuf::from(exact)
    ]);
}

/// Check the Linux loader's literal-filename domain without changing path bytes.
/// Application-authored loader expressions must not pass this literal boundary.
pub(super) fn validate_literal(path: &Path) -> Result<(), crate::FfiError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;

        let bytes = path.as_os_str().as_bytes();
        // CString admission owns malformed NUL inputs; they cannot reach dlopen.
        if !bytes.contains(&0)
            && let Some(token) = loader_token(bytes)
        {
            return Err(crate::FfiError::LoaderTokenInLiteralPath {
                path: path.to_owned(),
                token,
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = path;
    Ok(())
}

/// Return the first recognized dynamic string token, using loader identifiers
/// rather than treating every dollar sign as a token.
#[cfg(target_os = "linux")]
fn loader_token(bytes: &[u8]) -> Option<&'static str> {
    for (index, byte) in bytes.iter().enumerate() {
        if *byte != b'$' {
            continue;
        }
        let suffix = &bytes[index + 1..];
        for token in ["ORIGIN", "LIB", "PLATFORM"] {
            if let Some(braced) = suffix.strip_prefix(b"{") {
                if braced
                    .strip_prefix(token.as_bytes())
                    .is_some_and(|tail| tail.starts_with(b"}"))
                {
                    return Some(token);
                }
            } else if let Some(tail) = suffix.strip_prefix(token.as_bytes())
                && tail
                    .first()
                    .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
            {
                return Some(token);
            }
        }
    }
    None
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn literal_tokens_follow_loader_identifier_boundaries() {
        for (path, expected) in [
            (&b"/opt/$ORIGIN/lib.so"[..], Some("ORIGIN")),
            (&b"/opt/${ORIGIN}suffix/lib.so"[..], Some("ORIGIN")),
            (&b"/opt/$LIB/lib.so"[..], Some("LIB")),
            (&b"/opt/${LIB}suffix/lib.so"[..], Some("LIB")),
            (&b"/opt/$PLATFORM/lib.so"[..], Some("PLATFORM")),
            (&b"/opt/${PLATFORM}suffix/lib.so"[..], Some("PLATFORM")),
            (&b"$LIB.so"[..], Some("LIB")),
            (&b"/opt/$LIBRARY/lib.so"[..], None),
            (&b"/opt/$ORIGIN2/lib.so"[..], None),
            (&b"/opt/$PLATFORM_name/lib.so"[..], None),
            (&b"/opt/${LIBRARY}/lib.so"[..], None),
            (&b"/opt/${LIB/lib.so"[..], None),
            (&b"/opt/$unknown/lib.so"[..], None),
            (&b"/opt/$/lib.so"[..], None),
            (&b"/opt/$$LIB/lib.so"[..], Some("LIB")),
            (&b"/opt/\xff/$LIB/lib.so"[..], Some("LIB")),
            (&b"/opt/\xff/$cash/lib.so"[..], None),
        ] {
            assert_eq!(loader_token(path), expected, "{path:?}");
        }
    }

    #[test]
    fn literal_admission_retains_raw_path_and_leaves_nul_to_cstring_admission() {
        use std::os::unix::ffi::OsStrExt;

        let path = Path::new(std::ffi::OsStr::from_bytes(b"/opt/\xff/${LIB}/plugin.so"));
        let Err(crate::FfiError::LoaderTokenInLiteralPath {
            path: retained,
            token,
        }) = validate_literal(path)
        else {
            panic!("the selected literal filename must be refused");
        };
        assert_eq!(retained, path);
        assert_eq!(token, "LIB");
        let nul = Path::new(std::ffi::OsStr::from_bytes(b"/opt/$LIB\0/plugin.so"));
        assert!(validate_literal(nul).is_ok());
        assert!(std::ffi::CString::new(nul.as_os_str().as_bytes()).is_err());
    }
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
mod native_tests {
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;
    use std::process::Command;

    use jai_semantic_model::{LinkerLibraryIdentity, PrimitiveType, ResolvedLibraryRequest};

    use crate::test_support::Types;
    use crate::{FfiArgument, FfiValue, LibraryStore, NativeEnvironment, ScalarValue};

    fn compile_library(path: &Path, source: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let input = path.with_extension("c");
        std::fs::write(&input, source).unwrap();
        let output = Command::new(jai_test_support::require_host_tool("cc"))
            .args(["-shared", "-fPIC", "-o"])
            .arg(path)
            .arg(input)
            .arg("-ldl")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn constructor_fixture(marker: &Path) -> String {
        let marker_bytes = marker
            .as_os_str()
            .as_bytes()
            .iter()
            .map(|byte| format!("\\{byte:03o}"))
            .collect::<String>();
        format!(
            r#"
#include <stdio.h>
__attribute__((constructor)) static void record_entry(void) {{
    FILE *file = fopen("{marker_bytes}", "ab");
    if (file) {{ fputc(7, file); fclose(file); }}
}}
int selected_value(void) {{ return 73; }}
"#
        )
    }

    #[test]
    fn literal_rejection_precedes_wrong_expanded_constructors_and_warm_cache_hits() {
        let root = jai_test_support::TestRoot::new("ffi-literal-token");
        let marker = root.join("constructor-effects");
        let literal = root.join("$ORIGIN/libliteral.so");
        compile_library(&literal, &constructor_fixture(&marker));
        // The FFI loader edge lives in this test executable. Supply both the
        // requested file and the file dlopen would select after token expansion.
        let executable = std::env::current_exe().unwrap();
        let origin = executable.parent().unwrap().strip_prefix("/").unwrap();
        let expanded = root.join(origin).join("libliteral.so");
        std::fs::create_dir_all(expanded.parent().unwrap()).unwrap();
        std::fs::copy(&literal, &expanded).unwrap();
        assert!(literal.metadata().unwrap().is_file() && expanded.metadata().unwrap().is_file());

        let mut store = LibraryStore::new();
        let request =
            ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(literal.clone()));
        let Err(crate::FfiError::LoaderTokenInLiteralPath { path, token }) =
            store.prepare_load(&request)
        else {
            panic!("an existing literal token filename must be refused before loading");
        };
        assert_eq!(path, literal);
        assert_eq!(token, "ORIGIN");
        assert!(
            !marker.try_exists().unwrap(),
            "neither literal nor expanded constructors may run"
        );
        assert!(
            store.libraries.is_empty(),
            "refusal must precede load reservation"
        );

        let plain = root.join("libwarm.so");
        std::fs::copy(&literal, &plain).unwrap();
        let library = store
            .load_request(&ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::Path(plain.clone()),
            ))
            .unwrap();
        assert_eq!(std::fs::read(&marker).unwrap(), [7]);
        let alias = root.join("${LIB}/libwarm.so");
        std::fs::create_dir_all(alias.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&plain, &alias).unwrap();
        assert_eq!(alias.canonicalize().unwrap(), plain.canonicalize().unwrap());
        let Err(crate::FfiError::LoaderTokenInLiteralPath { path, token }) = store.prepare_load(
            &ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(alias.clone())),
        ) else {
            panic!("canonical cache identity cannot authorize the literal load operand");
        };
        assert_eq!(path, alias);
        assert_eq!(token, "LIB");
        assert_eq!(std::fs::read(&marker).unwrap(), [7]);
        store.unload(library).unwrap();
    }

    #[test]
    fn exact_and_constructed_filename_candidates_are_checked_before_loading() {
        let mut store = LibraryStore::new();
        for identity in [
            LinkerLibraryIdentity::SystemFilename("lib${LIB}selected.so".into()),
            LinkerLibraryIdentity::LogicalName("selected${PLATFORM}".into()),
        ] {
            assert!(matches!(
                store.prepare_load(&ResolvedLibraryRequest::External(identity)),
                Err(crate::FfiError::LoaderTokenInLiteralPath { .. }),
            ));
        }
        assert!(store.libraries.is_empty());
    }

    #[test]
    fn ordinary_dollars_and_application_dlopen_expressions_keep_loader_semantics() {
        let root = jai_test_support::TestRoot::new("ffi-loader-expression");
        let marker = root.join("constructor-effects");
        let fixture = constructor_fixture(&marker);
        let ordinary = root.join("$LIBRARY/libordinary.so");
        compile_library(&ordinary, &fixture);
        let expression_target = root.join("origin/libselected.so");
        compile_library(&expression_target, &fixture);
        let proxy = root.join("origin/libapplication.so");
        compile_library(
            &proxy,
            r#"
#include <dlfcn.h>
int application_load(const char *expression) {
    void *image = dlopen(expression, RTLD_NOW | RTLD_LOCAL);
    if (!image) return -1;
    int (*selected_value)(void) = (int (*)(void)) dlsym(image, "selected_value");
    int answer = selected_value ? selected_value() : -2;
    return dlclose(image) == 0 ? answer : -3;
}
"#,
        );
        let mut store = LibraryStore::new();
        let ordinary_id = store
            .load_request(&ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::Path(ordinary),
            ))
            .unwrap();
        let mut types = Types::new();
        let integer = types.primitive(PrimitiveType::S32);
        let scalar = types.signature(&[], Some(integer), None);
        // SAFETY: this fixture exports exactly int selected_value(void).
        let value = unsafe {
            crate::call(
                &scalar,
                store.symbol(ordinary_id, "selected_value").unwrap(),
                &[],
                0,
                &NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        let FfiValue::Scalar(value) = value else {
            panic!("integer result")
        };
        assert_eq!(value.get::<i32>(), Some(73));
        assert_eq!(std::fs::read(&marker).unwrap(), [7]);
        store.unload(ordinary_id).unwrap();

        let proxy_id = store
            .load_request(&ResolvedLibraryRequest::External(
                LinkerLibraryIdentity::Path(proxy),
            ))
            .unwrap();
        let pointer = types.pointer();
        let signature = types.signature(&[pointer], Some(integer), None);
        let expression = std::ffi::CString::new("$ORIGIN/libselected.so").unwrap();
        // SAFETY: the C proxy takes one live C string and returns int. It performs
        // the application's own dlopen, using the actual caller DSO's origin.
        let value = unsafe {
            crate::call(
                &signature,
                store.symbol(proxy_id, "application_load").unwrap(),
                &[FfiArgument::Scalar(ScalarValue::pointer(
                    expression.as_ptr() as usize as u64,
                ))],
                0,
                &NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        let FfiValue::Scalar(value) = value else {
            panic!("integer result")
        };
        assert_eq!(value.get::<i32>(), Some(73));
        assert_eq!(std::fs::read(&marker).unwrap(), [7, 7]);
        store.unload(proxy_id).unwrap();
    }
}
