use super::*;

type ProviderKey = (ModuleLibraryIdentity, ProviderAbi);

#[derive(Clone, Copy)]
enum Role {
    Plain,
    Configuration(ProviderKey),
    Artifact(ProviderKey, ArtifactKind),
}

fn build_inputs(build: &ProviderBuild) -> impl Iterator<Item = (&FileIdentity, Role)> {
    let key = (build.provider, build.abi);
    std::iter::once((&build.configuration, Role::Configuration(key)))
        .chain(
            build
                .artifacts
                .iter()
                .map(move |a| (&a.file, Role::Artifact(key, a.kind))),
        )
        .chain(
            build
                .headers
                .files
                .iter()
                .chain(&build.notices)
                .map(|id| (id, Role::Plain)),
        )
}

/// The ordered capture and payload hash share exactly one set of admitted paths.
/// Installed plain inputs (e.g. headers also used by a recipe) may alias only
/// identical bytes; configuration and native artifact paths have exclusive roles.
type ProviderCapturePlan<'a> = BTreeMap<&'a Path, (&'a FileIdentity, Role)>;

fn capture_plan(providers: &[InstalledProvider]) -> Result<ProviderCapturePlan<'_>, ProviderError> {
    use std::collections::btree_map::Entry;
    let mut plan = ProviderCapturePlan::new();
    for provider in providers {
        super::receipt::validate_empty_dependencies(&provider.build)?;
        let bindings = provider.bindings.iter().flat_map(|b| {
            b.recipe_files
                .iter()
                .chain(&b.parsed_sources)
                .chain([&b.output])
        });
        for (id, role) in build_inputs(&provider.build).chain(
            provider
                .module_files
                .iter()
                .chain(bindings)
                .map(|id| (id, Role::Plain)),
        ) {
            let path = id.relative_path.as_path();
            validate_relative(path)?;
            match plan.entry(path) {
                Entry::Vacant(slot) => {
                    slot.insert((id, role));
                },
                Entry::Occupied(slot) => {
                    let (prior, previous_role) = slot.get();
                    if id.blake3 != prior.blake3 {
                        return Err(ProviderError::content_mismatch(
                            path.to_owned(),
                            prior.blake3,
                            id.blake3,
                        ));
                    }
                    if !matches!((role, previous_role), (Role::Plain, Role::Plain)) {
                        return Err(ProviderError::new(format!(
                            "provider document repeats exclusive input path {}",
                            path.display()
                        )));
                    }
                },
            }
        }
    }
    Ok(plan)
}

struct CapturedProviderInputs {
    configurations: BTreeMap<(ModuleLibraryIdentity, ProviderAbi), ProviderConfiguration>,
    profiles: BTreeMap<(ModuleLibraryIdentity, ProviderAbi), LoaderProfile>,
}

fn capture_provider_plan(
    source: &SourceDirectory,
    files: &mut OwnedProviderFiles,
    plan: &ProviderCapturePlan,
    payload_root: Option<&Path>,
) -> Result<CapturedProviderInputs, ProviderError> {
    let mut payload_hasher = payload_root.map(|_| {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-native-provider-payload-v1\0");
        hasher
    });
    let mut configurations = BTreeMap::new();
    let mut loader_profiles = BTreeMap::new();
    for (&path, &(identity, role)) in plan {
        files.capture_file(source, identity, |bytes| {
            if let Some(hasher) = payload_hasher.as_mut() {
                let payload_root = payload_root.expect("hasher exists only for a payload");
                let name = path.strip_prefix(payload_root).map_err(|_| {
                    ProviderError::new(format!(
                        "provider input {} is outside payload {}",
                        path.display(),
                        payload_root.display()
                    ))
                })?;
                hash_field(hasher, &payload_path_bytes(name)?);
                hash_field(hasher, bytes);
            }
            match role {
                Role::Configuration(key) => {
                    let configuration = serde_json::from_slice(bytes).map_err(|error| {
                        ProviderError::document(source.path().join(path), error)
                    })?;
                    configurations.insert(key, configuration);
                },
                Role::Artifact(key, kind) => {
                    if let Some(profile) = validate_native_artifact(bytes, kind, key.1, path)? {
                        loader_profiles.insert(key, profile);
                    }
                },
                Role::Plain => {},
            }
            Ok(())
        })?;
    }
    if let (Some(payload_root), Some(hasher)) = (payload_root, payload_hasher) {
        let actual = *hasher.finalize().as_bytes();
        let name = payload_root
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                ProviderError::new(format!(
                    "provider payload directory has no UTF-8 identity: {}",
                    payload_root.display()
                ))
            })?;
        let expected = parse_hex_digest(name).ok_or_else(|| {
            ProviderError::new(format!(
                "provider payload directory has invalid identity: {}",
                payload_root.display()
            ))
        })?;
        if actual != expected {
            return Err(ProviderError::content_mismatch(
                payload_root.to_owned(),
                expected,
                actual,
            ));
        }
    }
    Ok(CapturedProviderInputs {
        configurations,
        profiles: loader_profiles,
    })
}

pub(super) fn validate_receipt_metadata(
    receipt: &BuildReceipt,
    receipt_path: &Path,
) -> Result<Option<PathBuf>, ProviderError> {
    if receipt.document_kind != ProviderDocumentKind::BuildReceipt {
        return Err(ProviderError::new(format!(
            "native provider receipt {} has the wrong document kind",
            receipt_path.display()
        )));
    }
    if receipt.schema_version != PROVIDER_SCHEMA_VERSION {
        return Err(ProviderError::new(format!(
            "native provider receipt {} has schema version {}, expected {}",
            receipt_path.display(),
            receipt.schema_version,
            PROVIDER_SCHEMA_VERSION
        )));
    }
    if receipt.cargo_host.is_empty() || receipt.cargo_target.is_empty() {
        return Err(ProviderError::new(format!(
            "native provider receipt {} omits Cargo HOST or TARGET",
            receipt_path.display()
        )));
    }
    let mut previous = None;
    let mut payload_root = None;
    let mut listed = BTreeSet::new();
    for build in &receipt.providers {
        let key = (build.provider, build.abi);
        if previous.is_some_and(|previous| previous >= key) {
            return Err(ProviderError::new(format!(
                "native provider receipt {} is not in deterministic provider/ABI order",
                receipt_path.display()
            )));
        }
        previous = Some(key);
        if !ModuleLibraryIdentity::ALL.contains(&build.provider) {
            return Err(ProviderError::new(format!(
                "native provider receipt {} contains unknown provider {:?}",
                receipt_path.display(),
                build.provider
            )));
        }
        let target_abi = ProviderAbi::from_target_triple(&receipt.cargo_target)?;
        if build.abi != target_abi {
            return Err(ProviderError::new(format!(
                "native provider receipt {} tags `{}` for ABI {}, but Cargo TARGET {} identifies {}",
                receipt_path.display(),
                build.provider.module_name(),
                build.abi.canonical_name(),
                receipt.cargo_target,
                target_abi.canonical_name()
            )));
        }
        for (identity, _) in build_inputs(build) {
            validate_relative(&identity.relative_path)?;
            let root = payload_root_for_file(&identity.relative_path).ok_or_else(|| {
                ProviderError::new(format!(
                    "native provider receipt {} contains a payload outside its immutable payload directory: {}",
                    receipt_path.display(),
                    identity.relative_path.display()
                ))
            })?;
            if payload_root
                .as_ref()
                .is_some_and(|existing| existing != &root)
            {
                return Err(ProviderError::new(format!(
                    "native provider receipt {} refers to multiple payload directories",
                    receipt_path.display()
                )));
            }
            payload_root = Some(root);
            if !listed.insert(&identity.relative_path) {
                return Err(ProviderError::new(format!(
                    "native provider receipt {} repeats payload path {}",
                    receipt_path.display(),
                    identity.relative_path.display()
                )));
            }
        }
        if build
            .configuration
            .relative_path
            .file_name()
            .is_none_or(|name| name != "configuration.json")
        {
            return Err(ProviderError::new(format!(
                "provider `{}` configuration payload must be named configuration.json",
                build.provider.module_name()
            )));
        }
    }
    Ok(payload_root)
}

pub(super) fn validate_installed_manifest_metadata(
    manifest: &InstalledManifest,
    manifest_root: &Path,
) -> Result<(), ProviderError> {
    if manifest.document_kind != ProviderDocumentKind::InstalledManifest {
        return Err(ProviderError::new(format!(
            "installed native provider manifest under {} has the wrong document kind",
            manifest_root.display()
        )));
    }
    if manifest.schema_version != PROVIDER_SCHEMA_VERSION {
        return Err(ProviderError::new(format!(
            "installed native provider manifest under {} has schema version {}, expected {}",
            manifest_root.display(),
            manifest.schema_version,
            PROVIDER_SCHEMA_VERSION
        )));
    }
    let mut previous = None;
    for provider in &manifest.providers {
        let key = (provider.build.provider, provider.build.abi);
        if previous.is_some_and(|previous| previous >= key) {
            return Err(ProviderError::new(
                "installed native provider manifest is not in deterministic provider/ABI order",
            ));
        }
        previous = Some(key);
        if !ModuleLibraryIdentity::ALL.contains(&provider.build.provider) {
            return Err(ProviderError::new(format!(
                "installed native provider manifest contains unknown provider {:?}",
                provider.build.provider
            )));
        }
        super::receipt::validate_installed_artifact_paths(&provider.build)?;
        validate_module_inputs(provider)?;
    }
    Ok(())
}

pub(super) fn capture_build_receipt(
    parsed: ParsedReceipt,
    files: &mut OwnedProviderFiles,
    entries: &mut BTreeMap<(ModuleLibraryIdentity, ProviderAbi), AdmittedProvider>,
) -> Result<(), ProviderError> {
    let payload_root = validate_receipt_metadata(&parsed.receipt, &parsed.path)?;
    let providers = parsed
        .receipt
        .providers
        .into_iter()
        .map(|build| InstalledProvider {
            build,
            module_files: Vec::new(),
            bindings: None,
        })
        .collect::<Vec<_>>();
    let plan = capture_plan(&providers)?;
    if let Some(payload_root) = &payload_root {
        // The plan and directory listing are both in Path order. Stripping
        // their common payload prefix preserves that order.
        let expected = plan
            .keys()
            .map(|path| {
                path.strip_prefix(payload_root).map_err(|_| {
                    ProviderError::new(format!(
                        "provider input {} is outside payload {}",
                        path.display(),
                        payload_root.display()
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let actual = parsed.source.list_regular_files(payload_root)?;
        if !actual.iter().map(PathBuf::as_path).eq(expected) {
            return Err(ProviderError::new(format!(
                "native provider receipt {} does not enumerate the complete immutable payload {}",
                parsed.path.display(),
                payload_root.display()
            )));
        }
    }
    let mut captured =
        capture_provider_plan(&parsed.source, files, &plan, payload_root.as_deref())?;
    for provider in providers {
        let key = (provider.build.provider, provider.build.abi);
        validate_header_closure(&parsed.source, key, &provider.build.headers)?;
        let configuration = captured.configurations.remove(&key).ok_or_else(|| {
            ProviderError::new(format!(
                "provider `{}` has no captured configuration",
                provider.build.provider.module_name()
            ))
        })?;
        if configuration.cargo_host != parsed.receipt.cargo_host
            || configuration.cargo_target != parsed.receipt.cargo_target
        {
            return Err(ProviderError::new(format!(
                "provider `{}` configuration Cargo HOST/TARGET does not match receipt {}",
                provider.build.provider.module_name(),
                parsed.path.display()
            )));
        }
        let configuration_path = parsed
            .source
            .path()
            .join(&provider.build.configuration.relative_path);
        let admitted = validate_provider_record(
            provider,
            configuration,
            captured.profiles.remove(&key),
            false,
        )
        .map_err(|error| error.for_provider(key.0, key.1, Some(configuration_path)))?;
        merge_entry(entries, key, admitted)?;
    }
    Ok(())
}

pub(super) fn capture_installed_manifest(
    manifest: InstalledManifest,
    source: &SourceDirectory,
    files: &mut OwnedProviderFiles,
    entries: &mut BTreeMap<(ModuleLibraryIdentity, ProviderAbi), AdmittedProvider>,
) -> Result<(), ProviderError> {
    let plan = capture_plan(&manifest.providers)?;
    let mut captured = capture_provider_plan(source, files, &plan, None)?;
    for provider in manifest.providers {
        let key = (provider.build.provider, provider.build.abi);
        validate_header_closure(source, key, &provider.build.headers)?;
        let configuration = captured.configurations.remove(&key).ok_or_else(|| {
            ProviderError::new(format!(
                "installed provider `{}` has no captured configuration",
                provider.build.provider.module_name()
            ))
        })?;
        let configuration_path = source
            .path()
            .join(&provider.build.configuration.relative_path);
        let admitted = validate_provider_record(
            provider,
            configuration,
            captured.profiles.remove(&key),
            true,
        )
        .map_err(|error| error.for_provider(key.0, key.1, Some(configuration_path)))?;
        merge_entry(entries, key, admitted)?;
    }
    Ok(())
}

fn validate_header_closure(
    source: &SourceDirectory,
    key: ProviderKey,
    headers: &HeaderTree,
) -> Result<(), ProviderError> {
    validate_relative(&headers.include_root)?;
    // Header inventories must be strictly sorted, just like list_regular_files.
    let mut expected = Vec::with_capacity(headers.files.len());
    for identity in &headers.files {
        let relative = identity
            .relative_path
            .strip_prefix(&headers.include_root)
            .map_err(|_| {
                ProviderError::new(format!(
                    "provider header {} is outside include root {}",
                    identity.relative_path.display(),
                    headers.include_root.display()
                ))
            })?;
        validate_relative(relative)?;
        expected.push(relative);
    }
    let actual = source.list_regular_files(&headers.include_root)?;
    if !actual.iter().map(PathBuf::as_path).eq(expected) {
        // An invalid inventory (e.g. unsorted paths) can look like missing
        // files. On this terminal path only, diagnose it here instead of
        // in validate_provider_record, which runs after a successful match.
        validate_header_inventory(key.0, headers).map_err(|error| {
            error.for_provider(
                key.0,
                key.1,
                Some(source.path().join(&headers.include_root)),
            )
        })?;
        return Err(ProviderError::new(format!(
            "provider header inventory does not match the complete include tree at {}",
            headers.include_root.display()
        )));
    }
    Ok(())
}

pub(super) fn document_image_path(bytes: &[u8], kind: &str) -> PathBuf {
    PathBuf::from("documents").join(kind).join(format!(
        "{}.json",
        digest_hex(blake3::hash(bytes).as_bytes())
    ))
}

#[cfg(all(test, unix))]
#[test]
fn header_closure_requires_exact_nested_inventory() {
    let root = crate::test_support::TestDirectory::new();
    root.file("include/stb_image.h");
    let nested = root.file("include/stb_image/b.h");
    let source = SourceDirectory::open(&root.0).unwrap();
    let key = (ModuleLibraryIdentity::StbImage, ProviderAbi::Wasm64);
    let mut headers = HeaderTree {
        include_root: PathBuf::from("include"),
        files: ["include/stb_image/b.h", "include/stb_image.h"]
            .map(|path| FileIdentity {
                relative_path: PathBuf::from(path),
                blake3: [0; 32],
            })
            .into(),
    };
    validate_header_closure(&source, key, &headers).unwrap();
    headers.files.reverse();
    let error = validate_header_closure(&source, key, &headers).unwrap_err();
    assert!(error.to_string().contains("not in deterministic order"));
    headers.files.reverse();
    let extra = root.file("include/z.h");
    assert!(
        validate_header_closure(&source, key, &headers)
            .unwrap_err()
            .to_string()
            .contains("complete include tree")
    );
    std::fs::remove_file(nested).unwrap();
    assert!(validate_header_closure(&source, key, &headers).is_err());
    std::fs::remove_file(extra).unwrap();
    assert!(validate_header_closure(&source, key, &headers).is_err());
}
