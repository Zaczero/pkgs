//! Native link inputs retain admitted provider receipts and preserve library identity.

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::native::append_resolved_library_request;

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
fn fixture_stb_provider(
    root: &Path,
) -> (
    Arc<jai_module_libraries::ProviderInputs>,
    PathBuf,
    PathBuf,
    PathBuf,
    PathBuf,
) {
    let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../modules")
        .canonicalize()
        .unwrap();
    let receipt_path = stb_receipt_with_kinds(root, &[
        jai_module_libraries::ArtifactKind::StaticArchive,
        jai_module_libraries::ArtifactKind::SharedObject,
    ]);
    let catalog = Arc::new(
        jai_module_libraries::ProviderCatalog::development(
            &modules_root,
            std::slice::from_ref(&receipt_path),
            root,
        )
        .unwrap(),
    );
    let build = catalog
        .providers()
        .find(|provider| {
            provider.build.provider == jai_module_libraries::ModuleLibraryIdentity::StbImage
                && provider.build.abi == jai_module_libraries::ProviderAbi::LinuxX86_64Gnu
        })
        .expect("the producer receipt has the x86-64 STB provider")
        .build
        .clone();
    let original_archive = receipt_path
        .parent()
        .unwrap()
        .join(&build.artifacts[0].file.relative_path);
    let selected_archive = catalog
        .select(
            jai_module_libraries::ModuleLibraryIdentity::StbImage,
            jai_module_libraries::ProviderUse::TargetLink(
                jai_module_libraries::ProviderAbi::LinuxX86_64Gnu,
            ),
        )
        .unwrap()
        .path()
        .to_owned();
    let selected_shared = catalog
        .select(
            jai_module_libraries::ModuleLibraryIdentity::StbImage,
            jai_module_libraries::ProviderUse::HostLoad,
        )
        .unwrap()
        .path()
        .to_owned();
    let inputs = jai_module_libraries::ProviderInputs::supplied(catalog);
    (
        inputs,
        modules_root.join("stb_image/linux/stb_image"),
        original_archive,
        selected_archive,
        selected_shared,
    )
}

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
fn stb_receipt_with_kinds(root: &Path, kinds: &[jai_module_libraries::ArtifactKind]) -> PathBuf {
    use jai_module_libraries::{BuildReceipt, ModuleLibraryIdentity, ProviderAbi};

    let source_receipt_path = PathBuf::from(jai_native_providers::BUILD_RECEIPT_PATH);
    let mut source_receipt: BuildReceipt =
        serde_json::from_slice(&std::fs::read(&source_receipt_path).unwrap()).unwrap();
    let mut provider = source_receipt
        .providers
        .drain(..)
        .find(|provider| {
            provider.provider == ModuleLibraryIdentity::StbImage
                && provider.abi == ProviderAbi::LinuxX86_64Gnu
        })
        .unwrap();
    provider
        .artifacts
        .retain(|artifact| kinds.contains(&artifact.kind));

    let mut old_root = PathBuf::new();
    for component in provider.configuration.relative_path.components().take(2) {
        old_root.push(component.as_os_str());
    }
    let receipt_root = root.join("stb-receipt");
    std::fs::create_dir_all(&receipt_root).unwrap();
    let candidate = receipt_root.join(".candidate");
    std::fs::create_dir_all(&candidate).unwrap();
    let mut identities = vec![provider.configuration.clone()];
    identities.extend(provider.headers.files.iter().cloned());
    identities.extend(
        provider
            .artifacts
            .iter()
            .map(|artifact| artifact.file.clone()),
    );
    identities.extend(provider.notices.iter().cloned());
    for identity in &identities {
        let source = source_receipt_path
            .parent()
            .unwrap()
            .join(&identity.relative_path);
        let relative = identity.relative_path.strip_prefix(&old_root).unwrap();
        let destination = candidate.join(relative);
        std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
        std::fs::copy(source, destination).unwrap();
    }

    let payload_id = jai_module_libraries::payload_identity(&candidate).unwrap();
    let payload_name = payload_id
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let new_root = PathBuf::from("payload").join(payload_name);
    let published = receipt_root.join(&new_root);
    std::fs::create_dir_all(published.parent().unwrap()).unwrap();
    std::fs::rename(&candidate, &published).unwrap();
    let prefix = |identity: &mut jai_module_libraries::FileIdentity| {
        identity.relative_path =
            new_root.join(identity.relative_path.strip_prefix(&old_root).unwrap());
    };
    prefix(&mut provider.configuration);
    provider.headers.include_root = new_root.join(
        provider
            .headers
            .include_root
            .strip_prefix(&old_root)
            .unwrap(),
    );
    for header in &mut provider.headers.files {
        prefix(header);
    }
    for artifact in &mut provider.artifacts {
        prefix(&mut artifact.file);
    }
    for notice in &mut provider.notices {
        prefix(notice);
    }

    let receipt_path = receipt_root.join("native-providers.json");
    std::fs::write(
        &receipt_path,
        serde_json::to_vec(&BuildReceipt {
            document_kind: jai_module_libraries::ProviderDocumentKind::BuildReceipt,
            schema_version: jai_module_libraries::PROVIDER_SCHEMA_VERSION,
            cargo_host: source_receipt.cargo_host,
            cargo_target: source_receipt.cargo_target,
            providers: vec![provider],
        })
        .unwrap(),
    )
    .unwrap();
    receipt_path
}

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
fn install_stb_distribution(root: &Path, receipt_path: &Path) -> PathBuf {
    use jai_module_libraries::{
        BuildReceipt, FileIdentity, InstalledManifest, InstalledProvider, ModuleLibraryIdentity,
        ProviderAbi,
    };

    let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../modules")
        .canonicalize()
        .unwrap();
    let mut receipt: BuildReceipt =
        serde_json::from_slice(&std::fs::read(receipt_path).unwrap()).unwrap();
    let mut build = receipt
        .providers
        .drain(..)
        .find(|provider| {
            provider.provider == ModuleLibraryIdentity::StbImage
                && provider.abi == ProviderAbi::LinuxX86_64Gnu
        })
        .unwrap();
    let mut payload_root = PathBuf::new();
    for component in build.configuration.relative_path.components().take(2) {
        payload_root.push(component.as_os_str());
    }
    let provider_root = payload_root.join("stb_image");
    let source_root = receipt_path.parent().unwrap();
    let installation = root.join("installed-provider");
    let installed_module_root = PathBuf::from("modules/stb_image");
    std::fs::create_dir_all(installation.join("bin")).unwrap();
    std::fs::create_dir_all(installation.join("modules/Preload")).unwrap();
    std::fs::write(installation.join("modules/Preload/module.jai"), b"").unwrap();

    let copy_identity = |identity: &FileIdentity, destination: PathBuf| -> FileIdentity {
        let source = source_root.join(&identity.relative_path);
        let output = installation.join(&destination);
        std::fs::create_dir_all(output.parent().unwrap()).unwrap();
        std::fs::copy(source, output).unwrap();
        FileIdentity {
            relative_path: destination,
            blake3: identity.blake3,
        }
    };
    build.configuration = copy_identity(
        &build.configuration,
        installed_module_root.join("providers/linux-x86_64-gnu/configuration.json"),
    );
    let old_header_root = build.headers.include_root.clone();
    let installed_header_root = installed_module_root.join("include/linux-x86_64-gnu");
    build.headers.include_root = installed_header_root.clone();
    for header in &mut build.headers.files {
        let suffix = header
            .relative_path
            .strip_prefix(&old_header_root)
            .unwrap()
            .to_owned();
        *header = copy_identity(header, installed_header_root.join(suffix));
    }
    let archive_basename = build
        .provider
        .relative_library_path()
        .file_name()
        .unwrap()
        .to_owned();
    for artifact in &mut build.artifacts {
        let path = match artifact.kind {
            jai_module_libraries::ArtifactKind::StaticArchive => {
                installed_module_root.join("linux").join(&archive_basename)
            },
            jai_module_libraries::ArtifactKind::SharedObject => {
                installed_module_root.join("linux").join(
                    Path::new(&archive_basename)
                        .with_extension("so")
                        .file_name()
                        .unwrap(),
                )
            },
        };
        artifact.file = copy_identity(&artifact.file, path);
    }
    let old_notices_root = provider_root.join("notices");
    for notice in &mut build.notices {
        let suffix = notice
            .relative_path
            .strip_prefix(&old_notices_root)
            .unwrap()
            .to_owned();
        *notice = copy_identity(notice, installed_module_root.join("notices").join(suffix));
    }

    let module_source = modules_root.join("stb_image/module.jai");
    let module_destination = installation.join("modules/stb_image/module.jai");
    std::fs::create_dir_all(module_destination.parent().unwrap()).unwrap();
    std::fs::copy(&module_source, &module_destination).unwrap();
    let module_file = jai_module_libraries::file_identity(
        &installation,
        PathBuf::from("modules/stb_image/module.jai"),
    )
    .unwrap();
    let manifest_path = installation.join("lib/jai/native-providers.json");
    std::fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
    std::fs::write(
        &manifest_path,
        serde_json::to_vec(&InstalledManifest {
            document_kind: jai_module_libraries::ProviderDocumentKind::InstalledManifest,
            schema_version: jai_module_libraries::PROVIDER_SCHEMA_VERSION,
            providers: vec![InstalledProvider {
                build,
                module_files: vec![module_file],
                bindings: None,
            }],
        })
        .unwrap(),
    )
    .unwrap();
    installation
}

#[test]
fn lowers_typed_library_identities_into_ordered_link_plan_inputs() {
    jai_base::run_on_compiler_stack(|| {
        let provider_inputs = jai_module_libraries::ProviderInputs::external_only();
        let root = jai_test_support::TestRoot::new("driver-native-link-plan-library-path");
        let archive = root.join("vendor/libfoo.a");
        std::fs::create_dir_all(archive.parent().unwrap()).unwrap();
        std::fs::write(&archive, []).unwrap();
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            "output",
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        for identity in [
            jai_semantic_model::LinkerLibraryIdentity::LogicalName("libfirst".into()),
            jai_semantic_model::LinkerLibraryIdentity::SystemFilename("libc.so.6".into()),
            jai_semantic_model::LinkerLibraryIdentity::Path(archive.clone()),
            jai_semantic_model::LinkerLibraryIdentity::LogicalName("libsecond".into()),
            jai_semantic_model::LinkerLibraryIdentity::LogicalName("libfirst".into()),
        ] {
            append_resolved_library_request(
                &mut plan,
                &jai_semantic_model::ResolvedLibraryRequest::External(identity),
                &provider_inputs,
            )
            .unwrap();
        }
        assert_eq!(plan.libraries, vec![
            "first",
            ":libc.so.6",
            "second",
            "first"
        ]);
        assert_eq!(plan.archive_inputs, vec![jai_link::ArchiveInput::External(
            archive
        )]);
    });
}

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
#[test]
fn admitted_archive_survives_deletion_of_its_receipt_source() {
    jai_base::run_on_compiler_stack(|| {
        let root = jai_test_support::TestRoot::new("driver-bundled-provider-retained-archive");
        let (provider_inputs, _requested, source_archive, image_archive, image_shared) =
            fixture_stb_provider(root.path());
        std::fs::remove_file(&source_archive).unwrap();
        assert!(!source_archive.exists());
        assert!(image_archive.is_file());
        let identity = jai_semantic_model::ResolvedLibraryRequest::Bundled(
            jai_module_libraries::ModuleLibraryIdentity::StbImage,
        );
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            "output",
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        append_resolved_library_request(&mut plan, &identity, &provider_inputs).unwrap();
        assert!(matches!(
            plan.archive_inputs.as_slice(),
            [jai_link::ArchiveInput::Bundled(selected)]
                if selected.kind() == jai_module_libraries::ArtifactKind::StaticArchive
                    && selected.path() == image_archive.as_path()
        ));
        assert_ne!(image_archive, image_shared);
    });
}

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
#[test]
fn missing_bundled_archive_kind_does_not_fall_back_to_its_dso() {
    jai_base::run_on_compiler_stack(|| {
        let root = jai_test_support::TestRoot::new("driver-bundled-provider-missing-archive-kind");
        let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../modules")
            .canonicalize()
            .unwrap();
        let receipt = stb_receipt_with_kinds(root.path(), &[
            jai_module_libraries::ArtifactKind::SharedObject,
        ]);
        let catalog = Arc::new(
            jai_module_libraries::ProviderCatalog::development(
                &modules_root,
                &[receipt],
                root.path(),
            )
            .unwrap(),
        );
        let shared = catalog
            .select(
                jai_module_libraries::ModuleLibraryIdentity::StbImage,
                jai_module_libraries::ProviderUse::HostLoad,
            )
            .unwrap();
        assert_eq!(
            shared.kind(),
            jai_module_libraries::ArtifactKind::SharedObject
        );
        let error = catalog
            .select(
                jai_module_libraries::ModuleLibraryIdentity::StbImage,
                jai_module_libraries::ProviderUse::TargetLink(
                    jai_module_libraries::ProviderAbi::LinuxX86_64Gnu,
                ),
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains("has no static archive"), "{error}");
        assert!(error.contains("linux-x86_64-gnu"), "{error}");
    });
}

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
#[test]
fn provider_payload_change_before_admission_preserves_its_hash_failure() {
    jai_base::run_on_compiler_stack(|| {
        let root = jai_test_support::TestRoot::new("driver-provider-image-hash-failure");
        let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../modules")
            .canonicalize()
            .unwrap();
        let receipt = stb_receipt_with_kinds(root.path(), &[
            jai_module_libraries::ArtifactKind::StaticArchive,
            jai_module_libraries::ArtifactKind::SharedObject,
        ]);
        let record: jai_module_libraries::BuildReceipt =
            serde_json::from_slice(&std::fs::read(&receipt).unwrap()).unwrap();
        let header = &record.providers[0].headers.files[0];
        std::fs::write(
            receipt.parent().unwrap().join(&header.relative_path),
            b"changed after provider receipt creation",
        )
        .unwrap();

        let error = jai_module_libraries::ProviderCatalog::development(
            &modules_root,
            &[receipt],
            root.path(),
        )
        .unwrap_err();
        assert!(matches!(
            error.cause.as_ref(),
            jai_module_libraries::ProviderFailure::ContentMismatch { .. }
        ));
        assert!(
            std::fs::read_dir(root.path()).unwrap().all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".jai-provider-inputs-")),
            "failed admission left a private image behind"
        );
    });
}

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
#[test]
fn relocated_installed_provider_uses_its_manifest_image_after_source_removal() {
    jai_base::run_on_compiler_stack(|| {
        let root = jai_test_support::TestRoot::new("driver-installed-provider-image");
        let receipt = stb_receipt_with_kinds(root.path(), &[
            jai_module_libraries::ArtifactKind::StaticArchive,
            jai_module_libraries::ArtifactKind::SharedObject,
        ]);
        let installation = install_stb_distribution(root.path(), &receipt);
        let distribution = jai_base::CompilerDistribution::installed(&installation).unwrap();
        let provider_inputs = jai_module_libraries::ProviderInputs::capture(
            distribution,
            jai_module_libraries::ProviderEnvironment::new(None, root.path().to_owned()),
            &std::env::current_dir().unwrap(),
        )
        .unwrap();
        let selected = provider_inputs
            .select(
                jai_module_libraries::ModuleLibraryIdentity::StbImage,
                jai_module_libraries::ProviderUse::TargetLink(
                    jai_module_libraries::ProviderAbi::LinuxX86_64Gnu,
                ),
            )
            .unwrap();
        let image_archive = selected.path().to_owned();
        let source_archive = installation.join("modules/stb_image/linux/stb_image");
        let module_source = installation.join("modules/stb_image/module.jai");
        let module_bytes = std::fs::read(&module_source).unwrap();
        let manifest = installation.join("lib/jai/native-providers.json");
        assert_ne!(image_archive, source_archive);
        provider_inputs
            .verify_module_source(
                jai_module_libraries::ModuleLibraryIdentity::StbImage,
                &module_source,
                &module_bytes,
            )
            .unwrap();
        let mut changed_module = module_bytes.clone();
        changed_module.push(b'\n');
        assert!(
            provider_inputs
                .verify_module_source(
                    jai_module_libraries::ModuleLibraryIdentity::StbImage,
                    &module_source,
                    &changed_module,
                )
                .is_err()
        );
        std::fs::remove_file(&source_archive).unwrap();
        std::fs::remove_file(&module_source).unwrap();
        std::fs::remove_file(&manifest).unwrap();

        let selected_again = provider_inputs
            .select(
                jai_module_libraries::ModuleLibraryIdentity::StbImage,
                jai_module_libraries::ProviderUse::TargetLink(
                    jai_module_libraries::ProviderAbi::LinuxX86_64Gnu,
                ),
            )
            .unwrap();
        assert_eq!(selected_again.path(), image_archive);
        assert!(image_archive.is_file());
    });
}

#[test]
fn module_library_paths_outside_distribution_keep_ordinary_resolution() {
    jai_base::run_on_compiler_stack(|| {
        let root = jai_test_support::TestRoot::new("driver-module-library-path-override");
        let physical_root = root.path().canonicalize().unwrap();
        let modules_root = physical_root.join("prefix/modules");
        let library = jai_module_libraries::ModuleLibraryIdentity::StbImage;
        std::fs::create_dir_all(
            modules_root
                .join(library.module_name())
                .join(library.relative_library_path().parent().unwrap()),
        )
        .unwrap();
        let empty_catalog = Arc::new(
            jai_module_libraries::ProviderCatalog::development(&modules_root, &[], &physical_root)
                .unwrap(),
        );
        let provider_inputs = jai_module_libraries::ProviderInputs::supplied(empty_catalog);

        let requested = root
            .join("project/modules")
            .join(library.module_name())
            .join(library.relative_library_path());
        std::fs::create_dir_all(requested.parent().unwrap()).unwrap();
        let shared_object = requested.with_extension("so");
        std::fs::write(&shared_object, b"project override").unwrap();

        let identity = jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(requested),
        );
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            "output",
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        append_resolved_library_request(&mut plan, &identity, &provider_inputs).unwrap();
        assert_eq!(plan.archive_inputs, [jai_link::ArchiveInput::External(
            shared_object
        )]);
    });
}

#[cfg(all(
    feature = "provider-qualification",
    target_os = "linux",
    target_arch = "x86_64",
    target_env = "gnu"
))]
#[test]
fn development_module_paths_still_select_the_exact_cargo_archive_first() {
    jai_base::run_on_compiler_stack(|| {
        let modules_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../modules")
            .canonicalize()
            .unwrap();
        let root = jai_test_support::TestRoot::new("driver-development-provider-receipt");
        let catalog = Arc::new(
            jai_module_libraries::ProviderCatalog::development(
                &modules_root,
                &[PathBuf::from(jai_native_providers::BUILD_RECEIPT_PATH)],
                root.path(),
            )
            .unwrap(),
        );
        let provider_inputs = jai_module_libraries::ProviderInputs::supplied(catalog);

        for library in &[
            jai_module_libraries::ModuleLibraryIdentity::StbImage,
            jai_module_libraries::ModuleLibraryIdentity::StbImageWrite,
        ] {
            let identity = jai_semantic_model::ResolvedLibraryRequest::Bundled(*library);
            let mut plan = jai_link::LinkPlan::new(
                jai_link::OutputKind::Executable,
                "output",
                jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
            );

            append_resolved_library_request(&mut plan, &identity, &provider_inputs).unwrap();
            let selected = provider_inputs
                .select(
                    *library,
                    jai_module_libraries::ProviderUse::TargetLink(
                        jai_module_libraries::ProviderAbi::from_target_triple(
                            plan.target.codegen_triple(),
                        )
                        .unwrap(),
                    ),
                )
                .unwrap();
            assert_eq!(plan.archive_inputs, [jai_link::ArchiveInput::Bundled(
                selected
            )]);
        }
        let missing = provider_inputs
            .select(
                jai_module_libraries::ModuleLibraryIdentity::FreeType,
                jai_module_libraries::ProviderUse::TargetLink(
                    jai_module_libraries::ProviderAbi::from_target_triple(
                        "x86_64-unknown-linux-gnu",
                    )
                    .unwrap(),
                ),
            )
            .unwrap_err();
        assert!(
            missing
                .to_string()
                .contains("bundled provider `freetype` has no receipt"),
            "{missing}"
        );
    });
}
