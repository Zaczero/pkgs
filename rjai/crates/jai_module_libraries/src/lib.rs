#![feature(once_cell_try)]

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};

mod module_libraries;
mod providers;
mod target_environment;

pub use module_libraries::ModuleLibraryIdentity;
pub use providers::{
    ArtifactKind, BuildEnvironment, BuildReceipt, CompletedProviderBindings, ElfLoaderProfile,
    FREETYPE_CONFIGURE_ARGUMENTS, FileIdentity, FreeTypeRecipeConfiguration,
    GeneratedBindingsIdentity, GenerationError, GenerationRunnerError, HeaderTree,
    INSTALLED_PROVIDER_MANIFEST_PATH, InstallationFile, InstalledManifest, InstalledProvider,
    LoaderProfile, NativeArtifact, PROVIDER_RECEIPT_ENV, PROVIDER_SCHEMA_VERSION, ProviderAbi,
    ProviderBuild, ProviderCatalog, ProviderCleanupFailure, ProviderConfiguration,
    ProviderDocumentKind, ProviderEnvironment, ProviderError, ProviderErrorContext,
    ProviderFailure, ProviderInputs, ProviderInstallationPlan, ProviderRecipeConfiguration,
    ProviderUse, STB_ARCHIVE_ARGUMENTS, STB_COMPILE_ARGUMENTS, STB_SHARED_ARGUMENTS,
    SelectedProviderArtifact, StbRecipeConfiguration, ToolIdentity, ToolchainFileIdentity,
    configured_freetype_headers_id, file_identity, freetype_configure_arguments,
    freetype_sysroot_identity, hash_source_files, header_tree_id, payload_identity,
    stb_compile_arguments, validate_native_artifact, validate_provider_configuration,
    validate_provider_headers,
};
pub use target_environment::{
    AARCH64_LINUX_TRIPLE, Aarch64Environment, Aarch64RuntimeArchives, Aarch64Sysroot,
    RuntimeArchiveNames, RuntimeEnvironmentError, RuntimeReceipt,
};

/// Recognize one bundled declaration by its canonical owning module directory
/// and its complete declaration-relative library path.
///
/// Returns an input I/O error when a matching path's directory identity cannot
/// be resolved. A missing module directory is allowed when its parent exists,
/// since installed artifacts need not include the source module.
pub fn module_library_for_path(
    requested: &Path,
    modules_root: &Path,
) -> Result<Option<ModuleLibraryIdentity>, ProviderError> {
    for identity in ModuleLibraryIdentity::ALL.iter().copied() {
        let relative_library = identity.relative_library_path();
        let Some(module_directory) = module_directory_for_library_path(requested, relative_library)
        else {
            continue;
        };
        let Some(expected_module_directory) =
            module_directory_identity(&modules_root.join(identity.module_name()))?
        else {
            continue;
        };
        if module_directory_identity(module_directory)?.as_deref()
            == Some(expected_module_directory.as_path())
        {
            return Ok(Some(identity));
        }
    }
    Ok(None)
}

fn module_directory_identity(directory: &Path) -> Result<Option<PathBuf>, ProviderError> {
    match directory.canonicalize() {
        Ok(directory) => Ok(Some(directory)),
        // Build artifacts do not require the corresponding source module to be installed.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let (Some(parent), Some(name)) = (directory.parent(), directory.file_name()) else {
                return Ok(None);
            };
            let parent = parent
                .canonicalize()
                .map_err(|error| ProviderError::input_io(parent, error))?;
            // Windows can report PATH_NOT_FOUND for a child of a regular file.
            // Only a missing leaf under a real directory admits a synthetic identity.
            #[cfg(windows)]
            if !parent
                .metadata()
                .map_err(|error| ProviderError::input_io(&parent, error))?
                .is_dir()
            {
                return Err(ProviderError::input_io(
                    directory,
                    std::io::Error::new(std::io::ErrorKind::NotADirectory, error),
                ));
            }
            Ok(Some(parent.join(name)))
        },
        Err(error) => Err(ProviderError::input_io(directory, error)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LibraryPathUse {
    /// Use the output ABI, even when linking on a different host.
    NativeLink(ProviderAbi),
    /// Native link with `no_dll`: try all archive spellings before shared ones.
    PreferArchive(ProviderAbi),
    /// An MSVC import library for a shared-only project stem.
    ImportLibrary,
    /// Resolve a library for the compiler process.
    DynamicLoad,
}

#[derive(Debug, thiserror::Error)]
pub enum LibraryPathResolutionError {
    #[error("library path `{}` was not found; tried: {}", requested.display(), tried_paths(requested, tried))]
    NotFound {
        requested: PathBuf,
        tried: Vec<PathBuf>,
    },
    #[error("cannot inspect library path `{}`: {source}", path.display())]
    Inspect {
        path: PathBuf,
        source: std::io::Error,
    },
}

fn tried_paths(requested: &Path, paths: &[PathBuf]) -> impl fmt::Display {
    fmt::from_fn(move |f| {
        for (index, path) in paths.iter().enumerate() {
            if index != 0 {
                f.write_str(", ")?;
            }
            let display = if path.parent() == requested.parent() {
                path.file_name().map(Path::new).unwrap_or(path)
            } else {
                path
            };
            write!(f, "`{}`", display.display())?;
        }
        Ok(())
    })
}

fn library_file_exists(path: &Path) -> Result<bool, LibraryPathResolutionError> {
    jai_base::if_present(std::fs::metadata(path))
        .map(|metadata| metadata.is_some_and(|metadata| metadata.is_file()))
        .map_err(|source| LibraryPathResolutionError::Inspect {
            path: path.to_owned(),
            source,
        })
}

fn module_directory_for_library_path<'a>(
    requested: &'a Path,
    relative_library: &Path,
) -> Option<&'a Path> {
    let mut module_directory = requested;
    for _ in relative_library.components() {
        module_directory = module_directory.parent()?;
    }
    if requested.strip_prefix(module_directory).ok()? != relative_library {
        return None;
    }
    Some(module_directory)
}

/// Resolve a file-shaped library path for native linking or dynamic loading.
/// Native links prefer the exact file, then shared libraries before archives
/// where supported, unless `PreferArchive` reverses the inference order.
/// MSVC project stems prefer `.dll.lib` for imports and `.lib` for archives.
/// A conventional `.lib` can supply either kind of input;
/// only the bundled-provider validator requires a static archive. Dynamic loads
/// infer the host shared-library suffix. Explicit filenames are never rewritten.
pub fn resolve_library_path(
    requested: &Path,
    usage: LibraryPathUse,
) -> Result<PathBuf, LibraryPathResolutionError> {
    let mut tried = Vec::new();
    if project_library_stem(requested).is_none() {
        tried.push(requested.to_owned());
    } else {
        if matches!(
            usage,
            LibraryPathUse::NativeLink(_) | LibraryPathUse::PreferArchive(_)
        ) && library_file_exists(requested)?
        {
            return Ok(requested.to_owned());
        }
        let (prefix, extensions) = match usage {
            LibraryPathUse::NativeLink(
                ProviderAbi::WindowsX86_64Msvc | ProviderAbi::WindowsAarch64Msvc,
            )
            | LibraryPathUse::ImportLibrary => ("", [Some("dll.lib"), Some("lib")]),
            LibraryPathUse::PreferArchive(
                ProviderAbi::WindowsX86_64Msvc | ProviderAbi::WindowsAarch64Msvc,
            ) => ("", [Some("lib"), Some("dll.lib")]),
            LibraryPathUse::NativeLink(abi) => ("lib", [abi.shared_extension(), Some("a")]),
            LibraryPathUse::PreferArchive(abi) => ("lib", [Some("a"), abi.shared_extension()]),
            LibraryPathUse::DynamicLoad => (std::env::consts::DLL_PREFIX, [
                Some(std::env::consts::DLL_EXTENSION),
                None,
            ]),
        };
        let prefixed = requested
            .file_name()
            .filter(|name| !name.as_encoded_bytes().starts_with(prefix.as_bytes()))
            .map(|filename| {
                let mut name = OsString::from(prefix);
                name.push(filename);
                requested.with_file_name(name)
            });
        let stems = std::iter::once(requested).chain(prefixed.as_deref());
        let extensions = extensions.into_iter().flatten();
        if matches!(usage, LibraryPathUse::PreferArchive(_)) {
            for extension in extensions {
                tried.extend(stems.clone().map(|stem| append_extension(stem, extension)));
            }
        } else {
            for stem in stems {
                tried.extend(
                    extensions
                        .clone()
                        .map(|extension| append_extension(stem, extension)),
                );
            }
        }
    }

    for candidate in &tried {
        if library_file_exists(candidate)? {
            return Ok(candidate.clone());
        }
    }
    Err(LibraryPathResolutionError::NotFound {
        requested: requested.to_owned(),
        tried,
    })
}

fn append_extension(path: &Path, extension: &str) -> PathBuf {
    let mut file_name = path.file_name().unwrap_or_default().to_os_string();
    file_name.push(OsString::from(format!(".{extension}")));
    path.with_file_name(file_name)
}

/// Return the full leaf if project library suffix inference applies. System
/// search names have their own rules: a dotted name can still be logical.
pub fn project_library_stem(requested: &Path) -> Option<&OsStr> {
    let leaf = requested.file_name()?;
    let file_name = leaf.as_encoded_bytes();
    if requested
        .extension()
        .is_some_and(|ext| ext.is_empty() || !ext.as_encoded_bytes().iter().all(u8::is_ascii_digit))
        || matches!(file_name, b".a" | b".lib" | b".dylib" | b".dll" | b".so")
    {
        return None;
    }
    // SDL2-2.0 and peer.so.debug.2 are stems, but peer.so.1.2 is exact.
    if let Some(version) = file_name
        .windows(4)
        .rposition(|part| part == b".so.")
        .map(|index| &file_name[index + 4..])
        && !version.is_empty()
        && version
            .iter()
            .copied()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return None;
    }
    // Peer.framework/Peer and Peer.framework/Versions/A/Peer name
    // actual binaries even though their filenames have no suffix.
    let directory = requested.parent()?;
    let framework = |dir: &Path| {
        dir.extension().is_some_and(|ext| ext == "framework")
            && dir.file_stem() == requested.file_name()
    };
    if framework(directory)
        || directory.parent().is_some_and(|versions| {
            versions.file_name().is_some_and(|name| name == "Versions")
                && versions.parent().is_some_and(framework)
        })
    {
        return None;
    }
    Some(leaf)
}

#[cfg(test)]
mod test_support;

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests {
    use super::*;
    use crate::test_support::TestDirectory;
    const LINUX_LINK: LibraryPathUse = LibraryPathUse::NativeLink(ProviderAbi::LinuxX86_64Gnu);

    #[test]
    fn link_stems_use_the_output_abi() {
        let directory = TestDirectory::new();
        let stem = directory.path("fixture");
        let linux = directory.file("fixture.so");
        let prefer = LibraryPathUse::PreferArchive;
        let linux_archive = prefer(ProviderAbi::LinuxX86_64Gnu);
        assert_eq!(resolve_library_path(&stem, linux_archive).unwrap(), linux);
        let archive = directory.file("libfixture.a");
        assert_eq!(resolve_library_path(&stem, linux_archive).unwrap(), archive);
        assert_eq!(resolve_library_path(&linux, linux_archive).unwrap(), linux);
        directory.file("fixture.dll");
        directory.file("libfixture.lib");
        let windows = LibraryPathUse::NativeLink(ProviderAbi::WindowsX86_64Msvc);
        let error = resolve_library_path(&stem, windows).unwrap_err();
        let LibraryPathResolutionError::NotFound { tried, .. } = error else {
            panic!("unexpected inspection error")
        };
        assert_eq!(tried, [
            directory.path("fixture.dll.lib"),
            directory.path("fixture.lib")
        ]);
        let library = directory.file("fixture.lib");
        assert_eq!(resolve_library_path(&stem, windows).unwrap(), library);
        assert_eq!(resolve_library_path(&stem, LINUX_LINK).unwrap(), linux);
        assert_eq!(
            resolve_library_path(&stem, prefer(ProviderAbi::WindowsX86_64Msvc)).unwrap(),
            library
        );
        let intel = LibraryPathUse::NativeLink(ProviderAbi::MacosX86_64);
        assert_eq!(resolve_library_path(&stem, intel).unwrap(), archive);
        let dylib = directory.file("libfixture.dylib");
        for abi in [ProviderAbi::MacosX86_64, ProviderAbi::MacosAarch64] {
            assert_eq!(resolve_library_path(&stem, prefer(abi)).unwrap(), archive);
            assert_eq!(
                resolve_library_path(&stem, LibraryPathUse::NativeLink(abi)).unwrap(),
                dylib
            );
        }
    }

    #[test]
    fn msvc_infers_import_libraries_only_for_stems() {
        let directory = TestDirectory::new();
        let windows = ProviderAbi::WindowsX86_64Msvc;
        let default = LibraryPathUse::NativeLink(windows);
        let archive = LibraryPathUse::PreferArchive(windows);
        let shared = LibraryPathUse::ImportLibrary;
        let stem = directory.path("peer-2.0");
        let dll = directory.file("peer-2.0.dll");
        let conventional = directory.file("peer-2.0.lib");
        assert_eq!(resolve_library_path(&stem, shared).unwrap(), conventional);
        let import = directory.file("peer-2.0.dll.lib");
        for usage in [default, shared, archive] {
            for exact in [&dll, &conventional, &import] {
                assert_eq!(&resolve_library_path(exact, usage).unwrap(), exact);
            }
        }
        assert_eq!(resolve_library_path(&stem, default).unwrap(), import);
        assert_eq!(resolve_library_path(&stem, shared).unwrap(), import);
        assert_eq!(resolve_library_path(&stem, archive).unwrap(), conventional);
        directory.file("invalid..dll.lib");
        assert!(resolve_library_path(&directory.path("invalid."), default).is_err());
        let exact = directory.file("peer-2.0");
        assert_eq!(resolve_library_path(&stem, default).unwrap(), exact);
        assert_eq!(resolve_library_path(&stem, archive).unwrap(), exact);
        assert_eq!(resolve_library_path(&stem, shared).unwrap(), import);
    }

    #[test]
    fn external_paths_keep_generic_library_resolution() {
        let directory = TestDirectory::new();
        let external = directory
            .0
            .join("project/modules/stb_image/linux/stb_image");
        let shared_object = directory.file_at(&append_extension(&external, "so"));
        assert_eq!(
            resolve_library_path(&external, LINUX_LINK).unwrap(),
            shared_object
        );
    }

    #[test]
    fn resolves_shared_object_only_path_for_native_linking() {
        let directory = TestDirectory::new();
        let requested = directory.0.join("libfixture");
        let shared = directory.file("libfixture.so");

        assert_eq!(
            resolve_library_path(&requested, LINUX_LINK).unwrap(),
            shared
        );
    }

    #[test]
    fn preserves_explicit_archive_and_shared_object_paths() {
        let directory = TestDirectory::new();
        let archive = directory.file("libfixture.a");
        let shared = directory.file("libfixture.so");

        assert_eq!(resolve_library_path(&archive, LINUX_LINK).unwrap(), archive);
        assert_eq!(
            resolve_library_path(&shared, LibraryPathUse::DynamicLoad).unwrap(),
            shared
        );
    }

    #[test]
    fn resolves_archive_only_path_for_native_linking() {
        let directory = TestDirectory::new();
        let requested = directory.0.join("libfixture");
        let archive = directory.file("libfixture.a");

        assert_eq!(
            resolve_library_path(&requested, LINUX_LINK).unwrap(),
            archive
        );
    }

    #[test]
    fn prefers_shared_object_when_both_library_forms_exist() {
        let directory = TestDirectory::new();
        let requested = directory.0.join("libfixture");
        let shared = directory.file("libfixture.so");
        directory.file("libfixture.a");

        assert_eq!(
            resolve_library_path(&requested, LINUX_LINK).unwrap(),
            shared
        );
    }

    #[test]
    fn prefers_an_existing_exact_file() {
        let directory = TestDirectory::new();
        let exact = directory.file("libfixture");
        directory.file("libfixture.so");
        directory.file("libfixture.a");

        assert_eq!(resolve_library_path(&exact, LINUX_LINK).unwrap(), exact);
    }

    #[test]
    fn appends_shared_extension_after_a_dotted_library_stem() {
        let directory = TestDirectory::new();
        let requested = directory.0.join("libSDL2-2.0");
        let shared = directory.file("libSDL2-2.0.so");

        assert_eq!(
            resolve_library_path(&requested, LINUX_LINK).unwrap(),
            shared
        );
    }

    #[test]
    fn explicit_library_paths_do_not_infer_sibling_images() {
        for path in [
            "peer.",
            "peer.so.1.2",
            "Peer.framework/Peer",
            "Peer.framework/Versions/A/Peer",
        ] {
            assert_eq!(project_library_stem(Path::new(path)), None, "{path}");
        }
    }

    #[test]
    fn missing_library_error_names_each_candidate_tried() {
        let directory = TestDirectory::new();
        let requested = directory.0.join("libmissing");
        let shared = directory.0.join("libmissing.so");
        let archive = directory.0.join("libmissing.a");

        let error = resolve_library_path(&requested, LINUX_LINK).unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "library path `{}` was not found; tried: `{}`, `{}`",
                requested.display(),
                shared.file_name().unwrap().to_string_lossy(),
                archive.file_name().unwrap().to_string_lossy()
            )
        );
    }

    #[test]
    fn dynamic_loading_tries_only_the_shared_object_candidate() {
        let directory = TestDirectory::new();
        let requested = directory.0.join("libfixture");
        directory.file("libfixture.a");

        let error = resolve_library_path(&requested, LibraryPathUse::DynamicLoad).unwrap_err();

        assert!(
            error
                .to_string()
                .contains(&format!("libfixture.{}", std::env::consts::DLL_EXTENSION))
        );
        assert!(!error.to_string().contains("libfixture.a"));
    }
}
