#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

use jai_module_libraries::{
    ArtifactKind, BuildEnvironment, BuildReceipt, FreeTypeRecipeConfiguration, HeaderTree,
    LoaderProfile, ModuleLibraryIdentity, NativeArtifact, PROVIDER_SCHEMA_VERSION, ProviderAbi,
    ProviderBuild, ProviderConfiguration, ProviderDocumentKind, ProviderRecipeConfiguration,
    STB_ARCHIVE_ARGUMENTS, StbRecipeConfiguration, ToolIdentity, ToolchainFileIdentity,
    configured_freetype_headers_id, file_identity, freetype_configure_arguments, hash_source_files,
    payload_identity, stb_compile_arguments, validate_native_artifact,
    validate_provider_configuration, validate_provider_headers,
};

struct DirectoryGuard(Option<PathBuf>);

impl DirectoryGuard {
    fn cleanup(&mut self) -> Result<(), String> {
        let Some(path) = self.0.take() else {
            return Ok(());
        };
        match fs::remove_dir_all(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!(
                "cannot remove provider scratch {}: {error}",
                path.display()
            )),
        }
    }
}

impl Drop for DirectoryGuard {
    #[expect(
        clippy::let_underscore_must_use,
        reason = "unwinding cannot replace the original panic with scratch cleanup failure"
    )]
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_dir_all(path);
        }
    }
}

fn owned_arguments(arguments: &[&str]) -> Vec<String> {
    arguments
        .iter()
        .map(|argument| (*argument).to_owned())
        .collect()
}

fn main() {
    if let Err(error) = build() {
        panic!("{error}");
    }
}

fn build() -> Result<(), String> {
    let manifest_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").ok_or("missing CARGO_MANIFEST_DIR")?);
    let output_dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?);
    let repo_root = manifest_dir.join("../..");
    let host = env::var("HOST").map_err(|error| format!("missing Cargo HOST: {error}"))?;
    let target = env::var("TARGET").map_err(|error| format!("missing Cargo TARGET: {error}"))?;
    let selected = ModuleLibraryIdentity::ALL
        .iter()
        .copied()
        .filter(|&provider| feature_enabled(provider))
        .collect::<Vec<_>>();

    emit_rerun_inputs(&repo_root, &manifest_dir, &selected);
    if selected.is_empty() {
        return publish_receipt(&output_dir, BuildReceipt {
            document_kind: ProviderDocumentKind::BuildReceipt,
            schema_version: PROVIDER_SCHEMA_VERSION,
            cargo_host: host,
            cargo_target: target,
            providers: Vec::new(),
        });
    }

    let abi = ProviderAbi::from_target_triple(&target)
        .map_err(|error| format!("cannot build requested native providers: {error}"))?;
    if abi == ProviderAbi::WindowsAarch64Msvc {
        println!(
            "cargo:rerun-if-env-changed={}",
            provider_tools::WINDOWS_ARM64_LIB
        );
    }
    let freetype_selected = selected.contains(&ModuleLibraryIdentity::FreeType);
    let environment = build_environment_identity(freetype_selected)?;
    if selected.iter().any(|provider| {
        matches!(
            provider,
            ModuleLibraryIdentity::StbImage
                | ModuleLibraryIdentity::StbImageWrite
                | ModuleLibraryIdentity::StbImageResize
                | ModuleLibraryIdentity::StbVorbis
        )
    }) {
        stb_build::require_stock_environment(&environment.cflags, &environment.ldflags)?;
    }

    let tools = provider_tools::ProviderTools::for_target(abi, &target);
    let cc = resolved_target_tool(tools.compiler)?;
    let ar = resolved_target_tool(tools.archiver)?;
    let cmake = freetype_selected
        .then(|| resolved_tool("CMAKE", "cmake"))
        .transpose()?;
    let cc_identity = tool_identity(&cc)?;
    let ar_identity = tool_identity(&ar)?;
    let cmake_identity = cmake.as_deref().map(tool_identity).transpose()?;
    let cc_target = compiler_target(&cc, abi)?;
    let cc_abi = ProviderAbi::from_compiler_target(&cc_target)
        .map_err(|error| format!("selected C compiler target is unsupported: {error}"))?;
    if cc_abi != abi {
        return Err(format!(
            "selected C compiler target {cc_target} does not match Cargo TARGET {target} ({})",
            abi.canonical_name()
        ));
    }

    let candidate = new_candidate_directory(&output_dir)?;
    let mut candidate_guard = DirectoryGuard(Some(candidate.clone()));
    let mut freetype_scratch_guard = None;
    let result = (|| {
        let freetype_scratch = (freetype_selected || abi == ProviderAbi::Wasm64)
            .then(|| new_candidate_directory(&output_dir))
            .transpose()?;
        freetype_scratch_guard = freetype_scratch
            .as_ref()
            .map(|directory| DirectoryGuard(Some(directory.clone())));
        let support = if abi == ProviderAbi::Wasm64 {
            Some(wasm::Support::compile(
                &manifest_dir,
                freetype_scratch.as_deref().unwrap(),
                &cc,
            )?)
        } else {
            None
        };
        let mut provider_builds = Vec::with_capacity(selected.len());
        for provider in selected {
            let provider_root = candidate.join(provider.module_name());
            fs::create_dir_all(&provider_root).map_err(|error| {
                format!(
                    "cannot create provider candidate {}: {error}",
                    provider_root.display()
                )
            })?;
            let build = match provider {
                ModuleLibraryIdentity::StbImage
                | ModuleLibraryIdentity::StbImageWrite
                | ModuleLibraryIdentity::StbImageResize
                | ModuleLibraryIdentity::StbVorbis => build_stb(
                    provider,
                    abi,
                    &repo_root,
                    &provider_root,
                    &cc,
                    &ar,
                    &environment,
                    &cc_identity,
                    &ar_identity,
                    &cc_target,
                    support.as_ref(),
                )?,
                ModuleLibraryIdentity::FreeType => build_freetype(
                    provider,
                    abi,
                    &repo_root,
                    &manifest_dir,
                    freetype_scratch
                        .as_deref()
                        .expect("FreeType scratch was selected"),
                    &provider_root,
                    &cc,
                    &ar,
                    cmake.as_deref().expect("selected FreeType has CMake"),
                    &environment,
                    &cc_identity,
                    &ar_identity,
                    cmake_identity
                        .as_ref()
                        .expect("selected FreeType has CMake"),
                    &cc_target,
                    support.as_ref(),
                )?,
            };
            provider_builds.push(build);
        }
        provider_builds.sort_by_key(|provider| (provider.provider, provider.abi));
        let payload_id = payload_identity(&candidate).map_err(|error| error.to_string())?;
        let payload_name = hex(&payload_id);
        let payload_directory = PathBuf::from("payload").join(&payload_name);
        let payload_destination = output_dir.join(&payload_directory);
        fs::create_dir_all(
            payload_destination
                .parent()
                .expect("payload directory has parent"),
        )
        .map_err(|error| format!("cannot create provider payload directory: {error}"))?;
        if payload_destination.try_exists().map_err(|error| {
            format!(
                "cannot inspect provider payload {}: {error}",
                payload_destination.display()
            )
        })? {
            let existing_id =
                payload_identity(&payload_destination).map_err(|error| error.to_string())?;
            if existing_id != payload_id || !payload_trees_equal(&candidate, &payload_destination)?
            {
                return Err(format!(
                    "immutable provider payload directory {} already exists with different contents",
                    payload_destination.display()
                ));
            }
            fs::remove_dir_all(&candidate).map_err(|error| {
                format!(
                    "cannot discard duplicate provider candidate {}: {error}",
                    candidate.display()
                )
            })?;
        } else {
            fs::rename(&candidate, &payload_destination).map_err(|error| {
                format!(
                    "cannot publish immutable provider payload {}: {error}",
                    payload_destination.display()
                )
            })?;
        }
        for provider in &mut provider_builds {
            let provider_prefix = payload_directory.join(provider.provider.module_name());
            prefix_provider_paths(provider, &provider_prefix);
        }
        publish_receipt(&output_dir, BuildReceipt {
            document_kind: ProviderDocumentKind::BuildReceipt,
            schema_version: PROVIDER_SCHEMA_VERSION,
            cargo_host: host,
            cargo_target: target,
            providers: provider_builds,
        })
    })();
    let mut cleanup_errors = Vec::new();
    if let Some(guard) = &mut freetype_scratch_guard
        && let Err(error) = guard.cleanup()
    {
        cleanup_errors.push(error);
    }
    if let Err(error) = candidate_guard.cleanup() {
        cleanup_errors.push(error);
    }
    match (result, cleanup_errors.is_empty()) {
        (Ok(()), true) => Ok(()),
        (Err(error), true) => Err(error),
        (Ok(()), false) => Err(cleanup_errors.join("; ")),
        (Err(error), false) => Err(format!("{error}; {}", cleanup_errors.join("; "))),
    }
}

fn feature_enabled(identity: ModuleLibraryIdentity) -> bool {
    let feature = match identity {
        ModuleLibraryIdentity::StbImage => "CARGO_FEATURE_STB_IMAGE",
        ModuleLibraryIdentity::StbImageWrite => "CARGO_FEATURE_STB_IMAGE_WRITE",
        ModuleLibraryIdentity::StbImageResize => "CARGO_FEATURE_STB_IMAGE_RESIZE",
        ModuleLibraryIdentity::StbVorbis => "CARGO_FEATURE_STB_VORBIS",
        ModuleLibraryIdentity::FreeType => "CARGO_FEATURE_FREETYPE",
    };
    env::var_os(feature).is_some()
}

fn emit_rerun_inputs(repo_root: &Path, manifest_dir: &Path, selected: &[ModuleLibraryIdentity]) {
    for path in [
        manifest_dir.join("build.rs"),
        manifest_dir.join("build/wasm.rs"),
        manifest_dir.join("wasm64"),
        manifest_dir.join("src/stb_build.rs"),
        manifest_dir.join("src/provider_tools.rs"),
        manifest_dir.join("src/freetype_build.rs"),
        manifest_dir.join("build/stb.rs"),
        manifest_dir.join("build/freetype.rs"),
        manifest_dir.join("build/capture-sysroots.cmake"),
        manifest_dir.join("build/payload.rs"),
        manifest_dir.join("build/publication.rs"),
        manifest_dir.join("build/toolchain.rs"),
        manifest_dir.join("src/windows"),
        manifest_dir.join("src/stb_image.c"),
        manifest_dir.join("src/stb_vorbis.c"),
        manifest_dir.join("src/stb_image_write.c"),
        manifest_dir.join("src/stb_image_resize.c"),
        repo_root.join("crates/jai_module_libraries/src/module_libraries.rs"),
    ] {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    for variable in [
        "CMAKE",
        "PATH",
        "CFLAGS",
        "LDFLAGS",
        "CMAKE_TOOLCHAIN_FILE",
        "SDKROOT",
        "MACOSX_DEPLOYMENT_TARGET",
        "INCLUDE",
        "LIB",
        "RC",
    ] {
        println!("cargo:rerun-if-env-changed={variable}");
    }
    for provider in selected {
        match provider {
            ModuleLibraryIdentity::StbImage
            | ModuleLibraryIdentity::StbImageWrite
            | ModuleLibraryIdentity::StbImageResize
            | ModuleLibraryIdentity::StbVorbis => {
                let vendor = repo_root.join("vendor/stb");
                println!("cargo:rerun-if-changed={}", vendor.display());
            },
            ModuleLibraryIdentity::FreeType => {
                let vendor = repo_root.join("vendor/freetype");
                println!("cargo:rerun-if-changed={}", vendor.display());
            },
        }
    }
}

#[path = "build/freetype.rs"]
mod freetype;
#[path = "src/freetype_build.rs"]
mod freetype_build;
#[path = "build/payload.rs"]
mod payload;
#[path = "src/provider_tools.rs"]
mod provider_tools;
#[path = "build/publication.rs"]
mod publication;
#[path = "build/stb.rs"]
mod stb;
#[path = "src/stb_build.rs"]
mod stb_build;
#[path = "build/toolchain.rs"]
mod toolchain;
#[path = "build/wasm.rs"]
mod wasm;
use freetype::build_freetype;
use payload::{
    collect_relative_files, copy_file, copy_freetype_notices, copy_public_headers,
    copy_stb_notices, create_header_tree, create_provider_build, inspect_native_artifact,
};
use publication::{
    hex, new_candidate_directory, payload_trees_equal, prefix_provider_paths, publish_receipt,
};
use stb::build_stb;
use toolchain::{
    build_environment_identity, compiler_target, resolved_target_tool, resolved_tool,
    selected_cmake_cache, tool_identity, tool_path,
};
