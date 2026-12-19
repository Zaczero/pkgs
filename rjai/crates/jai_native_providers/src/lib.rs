#![forbid(unsafe_code)]
#![cfg_attr(not(test), no_std)]
//! Explicit Cargo producer for the bundled C providers.
//!
//! Metadata consumers depend on `jai_module_libraries`; only callers that
//! intentionally request native recipes depend on this package. Its target
//! library needs only `core`, including for freestanding provider builds.
//!
//! Outside MSVC targets, select a cross compiler and archiver using `CC_<target>` and `AR_<target>`;
//! both the Cargo target triple and its underscore spelling are accepted.
//! They take precedence over unqualified `CC` and `AR`, which still support
//! native builds. For cross-target FreeType binding generation, supply the
//! same SDK contents (possibly relocated) to the distribution stager. macOS
//! records the SDK selected by absolute `SDKROOT` or `xcrun --sdk macosx
//! --show-sdk-path`. Linux cross builds select `CMAKE_SYSROOT` through
//! `CMAKE_TOOLCHAIN_FILE`.
//!
//! For a native build, run `cargo build -p jai_native_providers`. Windows x64
//! needs a developer shell with MSVC, the Windows SDK (including rc), Clang
//! and LLVM tools, CMake and Ninja. To produce ARM64 libraries from x64,
//! pass `--target aarch64-pc-windows-msvc` to Cargo. Keep `LIB` native for
//! host tools and set `JAI_WINDOWS_ARM64_LIB` to the `LIB` value from an
//! x64_arm64 MSVC developer shell. Without this override, target Clang and
//! CMake inherit `LIB` from the developer shell.
//! macOS needs the SDK, Clang, llvm-ar,
//! CMake and Make. Each Darwin Cargo target selects a single architecture
//! for both providers. If neither target-specific nor generic `CC`/`AR` is
//! set, macOS uses `/usr/bin/cc` and `JAI_LLVM_AR` (default `llvm-ar`).
//! `JAI_CLANG` selects generator Clang, not the macOS provider compiler.
//! Put LLVM's bin directory on PATH. Use the clang driver,
//! not clang-cl; both STB and FreeType use GNU-style command lines. For an
//! MSVC target set `JAI_CLANG` and `JAI_LLVM_AR` to override `clang` and
//! `llvm-ar`. `CC` and `AR` (including target-qualified forms) are reserved
//! for Cargo dependencies using the MSVC command line on that target.

/// The exact receipt path published by this build script for runtime consumers.
pub const BUILD_RECEIPT_PATH: &str = env!("JAI_NATIVE_PROVIDER_BUILD_RECEIPT_PATH");

#[cfg(test)]
#[path = "freetype_build.rs"]
mod freetype_build;
#[cfg(test)]
mod provider_tools;
#[cfg(test)]
#[path = "stb_build.rs"]
mod stb_build;

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use jai_module_libraries::{
        ArtifactKind, BuildReceipt, ModuleLibraryIdentity, ProviderAbi, ProviderCatalog,
        ProviderUse,
    };

    use crate::BUILD_RECEIPT_PATH;

    fn expected_providers() -> Vec<ModuleLibraryIdentity> {
        let mut expected = Vec::new();
        if cfg!(feature = "stb-image") {
            expected.push(ModuleLibraryIdentity::StbImage);
        }
        if cfg!(feature = "stb-image-write") {
            expected.push(ModuleLibraryIdentity::StbImageWrite);
        }
        if cfg!(feature = "stb-image-resize") {
            expected.push(ModuleLibraryIdentity::StbImageResize);
        }
        if cfg!(feature = "stb-vorbis") {
            expected.push(ModuleLibraryIdentity::StbVorbis);
        }
        if cfg!(feature = "freetype") {
            expected.push(ModuleLibraryIdentity::FreeType);
        }
        expected.sort();
        expected
    }

    #[test]
    fn build_receipt_contains_exactly_the_selected_provider_features() {
        let receipt: BuildReceipt =
            serde_json::from_slice(&std::fs::read(BUILD_RECEIPT_PATH).unwrap()).unwrap();
        assert_eq!(
            receipt.schema_version,
            jai_module_libraries::PROVIDER_SCHEMA_VERSION
        );
        assert_eq!(
            receipt.document_kind,
            jai_module_libraries::ProviderDocumentKind::BuildReceipt
        );
        let mut actual = receipt
            .providers
            .iter()
            .map(|provider| provider.provider)
            .collect::<Vec<_>>();
        actual.sort();
        assert_eq!(actual, expected_providers());
    }

    #[test]
    fn selected_receipts_admit_exact_archive_dso_headers_and_notices() {
        let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules");
        let catalog = Arc::new(
            ProviderCatalog::development(
                &modules_root,
                &[PathBuf::from(BUILD_RECEIPT_PATH)],
                Path::new(BUILD_RECEIPT_PATH).parent().unwrap(),
            )
            .unwrap(),
        );
        for provider in expected_providers() {
            let archive = catalog
                .select(
                    provider,
                    ProviderUse::TargetLink(ProviderAbi::current_process().unwrap()),
                )
                .unwrap();
            let shared = catalog.select(provider, ProviderUse::HostLoad).unwrap();
            #[cfg(target_os = "macos")]
            if provider == ModuleLibraryIdentity::FreeType {
                let jai_module_libraries::ProviderRecipeConfiguration::FreeType(recipe) =
                    &archive.configuration().recipe
                else {
                    panic!("expected FreeType recipe");
                };
                let configuration = &recipe.static_configuration;
                assert!(configuration["CMAKE_SYSROOT"].starts_with("tree-blake3-v1:"));
                assert_eq!(
                    configuration["CMAKE_SYSROOT"],
                    configuration["CMAKE_SYSROOT_LINK"]
                );
            }
            assert_eq!(archive.kind(), ArtifactKind::StaticArchive);
            assert_eq!(shared.kind(), ArtifactKind::SharedObject);
            assert!(archive.path().is_file(), "{}", archive.path().display());
            assert!(shared.path().is_file(), "{}", shared.path().display());
            assert!(!archive.header_tree().files.is_empty());
            assert!(archive.build().source_id.iter().any(|byte| *byte != 0));
        }
    }

    #[cfg(feature = "stb-image")]
    #[test]
    fn nonempty_receipt_admission_and_installation_projection_keep_frozen_inputs() {
        let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules");
        let receipt: BuildReceipt =
            serde_json::from_slice(&std::fs::read(BUILD_RECEIPT_PATH).unwrap()).unwrap();
        assert!(!receipt.providers.is_empty());
        let scratch = Path::new(BUILD_RECEIPT_PATH).parent().unwrap();
        let catalog = Arc::new(
            ProviderCatalog::development(
                &modules_root,
                &[PathBuf::from(BUILD_RECEIPT_PATH)],
                scratch,
            )
            .unwrap(),
        );
        let selected = std::collections::BTreeSet::from([(
            ModuleLibraryIdentity::StbImage,
            ProviderAbi::current_process().unwrap(),
        )]);
        let plan = catalog
            .prepare_installation(&selected, Vec::new(), scratch)
            .unwrap();
        let manifest: jai_module_libraries::InstalledManifest =
            serde_json::from_slice(&std::fs::read(plan.manifest().source_path()).unwrap()).unwrap();
        assert_eq!(
            manifest.schema_version,
            jai_module_libraries::PROVIDER_SCHEMA_VERSION
        );
        assert_eq!(manifest.providers.len(), 1);
        let provider = &manifest.providers[0];
        assert_eq!(provider.build.provider, ModuleLibraryIdentity::StbImage);
        assert_eq!(
            provider.build.headers.include_root,
            PathBuf::from("modules/stb_image/include").join(provider.build.abi.canonical_name())
        );
        assert_eq!(provider.build.notices.len(), 2);
        for file in plan.files() {
            assert_eq!(
                *blake3::hash(&std::fs::read(file.source_path()).unwrap()).as_bytes(),
                file.installed_identity().blake3
            );
        }
        let archive_path = if provider.build.abi == ProviderAbi::LinuxX86_64Gnu {
            PathBuf::from("modules/stb_image/linux/stb_image")
        } else {
            PathBuf::from("modules/stb_image/providers")
                .join(provider.build.abi.canonical_name())
                .join(if provider.build.abi.is_msvc() {
                    "stb_image.lib"
                } else {
                    "stb_image"
                })
        };
        let archive = plan
            .files()
            .iter()
            .find(|file| file.installed_identity().relative_path == archive_path)
            .unwrap()
            .source_path()
            .to_owned();
        drop(catalog);
        assert!(archive.is_file());
        let transport: serde_json::Value =
            serde_json::from_slice(&std::fs::read(plan.transport_path()).unwrap()).unwrap();
        assert_eq!(transport["file_mode"], 0o644);
        assert_eq!(
            transport["files"].as_array().unwrap().len(),
            plan.files().len()
        );
        let destination = archive_path.to_str().unwrap().replace('\\', "/");
        let expected = serde_json::to_value(destination.as_bytes()).unwrap();
        assert!(
            transport["files"]
                .as_array()
                .unwrap()
                .iter()
                .any(|file| file["destination"] == expected)
        );
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let installation = scratch.join(format!(
            "provider-projection-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir(&installation).unwrap();
        struct InstalledCopy(PathBuf);
        impl Drop for InstalledCopy {
            fn drop(&mut self) {
                std::fs::remove_dir_all(&self.0).unwrap();
            }
        }
        let _copy = InstalledCopy(installation.clone());
        for file in plan.files() {
            let destination = installation.join(&file.installed_identity().relative_path);
            std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
            // Install the contents, not the private snapshot's Windows read-only attribute.
            std::fs::write(destination, std::fs::read(file.source_path()).unwrap()).unwrap();
        }
        std::fs::create_dir(installation.join("bin")).unwrap();
        std::fs::create_dir_all(installation.join("modules/Preload")).unwrap();
        std::fs::write(installation.join("modules/Preload/module.jai"), b"").unwrap();
        let distribution = jai_base::CompilerDistribution::installed(&installation).unwrap();
        let inputs = jai_module_libraries::ProviderInputs::capture(
            distribution,
            jai_module_libraries::ProviderEnvironment::new(None, scratch.to_owned()),
            &std::env::current_dir().unwrap(),
        )
        .unwrap();
        let installed = inputs
            .select(
                ModuleLibraryIdentity::StbImage,
                ProviderUse::TargetLink(ProviderAbi::current_process().unwrap()),
            )
            .unwrap();
        assert_eq!(installed.build().source_id, provider.build.source_id);
        assert_eq!(
            std::fs::read(installed.path()).unwrap(),
            std::fs::read(&archive).unwrap()
        );
        drop(plan);
        assert!(!archive.exists());
    }

    #[cfg(feature = "freetype")]
    #[test]
    fn freetype_receipt_carries_the_configured_public_header_closure() {
        let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules");
        let catalog = ProviderCatalog::development(
            &modules_root,
            &[PathBuf::from(BUILD_RECEIPT_PATH)],
            Path::new(BUILD_RECEIPT_PATH).parent().unwrap(),
        )
        .unwrap();
        let receipt: BuildReceipt =
            serde_json::from_slice(&std::fs::read(BUILD_RECEIPT_PATH).unwrap()).unwrap();
        let build = receipt
            .providers
            .iter()
            .find(|provider| provider.provider == ModuleLibraryIdentity::FreeType)
            .unwrap();
        assert_eq!(build.abi, ProviderAbi::current_process().unwrap());
        let include = Path::new(BUILD_RECEIPT_PATH)
            .parent()
            .unwrap()
            .join(&build.headers.include_root);
        let options = std::fs::read_to_string(include.join("freetype/config/ftoption.h")).unwrap();
        let defined = |name: &str| {
            options.lines().any(|line| {
                let mut words = line.split_whitespace();
                words.next() == Some("#define") && words.next() == Some(name)
            })
        };
        for name in [
            "FT_CONFIG_OPTION_ENVIRONMENT_PROPERTIES",
            "FT_CONFIG_OPTION_USE_ZLIB",
            "TT_CONFIG_OPTION_GX_VAR_SUPPORT",
            "TT_CONFIG_OPTION_COLOR_LAYERS",
        ] {
            assert!(defined(name), "configured headers lost {name}");
        }
        for name in [
            "FT_CONFIG_OPTION_SUBPIXEL_RENDERING",
            "FT_CONFIG_OPTION_SYSTEM_ZLIB",
            "FT_CONFIG_OPTION_USE_BZIP2",
            "FT_CONFIG_OPTION_USE_PNG",
            "FT_CONFIG_OPTION_USE_HARFBUZZ",
            "FT_CONFIG_OPTION_USE_HARFBUZZ_DYNAMIC",
            "FT_CONFIG_OPTION_USE_BROTLI",
        ] {
            assert!(
                !defined(name),
                "configured headers unexpectedly enable {name}"
            );
        }
        assert!(catalog.providers().any(|provider| {
            provider.build.provider == ModuleLibraryIdentity::FreeType
                && provider
                    .build
                    .headers
                    .files
                    .iter()
                    .any(|file| file.relative_path.ends_with("freetype/config/ftconfig.h"))
        }));
    }
}
