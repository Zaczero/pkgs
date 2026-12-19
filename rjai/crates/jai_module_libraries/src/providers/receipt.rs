use super::*;

pub(super) fn validate_provider_record(
    provider: InstalledProvider,
    configuration: ProviderConfiguration,
    loader_profile: Option<LoaderProfile>,
    installed: bool,
) -> Result<AdmittedProvider, ProviderError> {
    let build = &provider.build;
    if !ModuleLibraryIdentity::ALL.contains(&build.provider) {
        return Err(ProviderError::new(format!(
            "native provider document contains unknown provider {:?}",
            build.provider
        )));
    }
    if build.artifacts.is_empty() {
        return Err(ProviderError::new(format!(
            "provider `{}` has no native artifacts",
            build.provider.module_name()
        )));
    }
    if build
        .artifacts
        .array_windows()
        .any(|[first, second]| first.kind >= second.kind)
        || build
            .notices
            .array_windows()
            .any(|[first, second]| first.relative_path >= second.relative_path)
    {
        return Err(ProviderError::new(format!(
            "provider `{}` artifact and notice inventories are not in deterministic order",
            build.provider.module_name()
        )));
    }
    validate_empty_dependencies(build)?;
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
    validate_configuration(build, &configuration, loader_profile.as_ref())?;
    validate_header_inventory(build.provider, &build.headers)?;
    validate_notice_inventory(build.provider, build.abi, &build.notices)?;
    if installed {
        let notice_root = PathBuf::from("modules")
            .join(build.provider.module_name())
            .join("notices");
        if build
            .notices
            .iter()
            .any(|notice| !notice.relative_path.starts_with(&notice_root))
        {
            return Err(ProviderError::new(format!(
                "installed provider `{}` notice files must be under {}",
                build.provider.module_name(),
                notice_root.display()
            )));
        }
    } else {
        validate_development_paths(build)?;
        if !provider.module_files.is_empty() || provider.bindings.is_some() {
            return Err(ProviderError::new(format!(
                "development receipt for `{}` must not contain installed module inputs",
                build.provider.module_name()
            )));
        }
    }
    Ok(AdmittedProvider {
        record: provider,
        configuration,
    })
}

pub(super) fn validate_development_paths(build: &ProviderBuild) -> Result<(), ProviderError> {
    let root = payload_root_for_file(&build.configuration.relative_path).ok_or_else(|| {
        ProviderError::new(format!(
            "provider `{}` configuration is outside its immutable payload",
            build.provider.module_name()
        ))
    })?;
    let module_root = root.join(build.provider.module_name());
    let expected_configuration = module_root.join("configuration.json");
    let expected_headers = module_root.join("include");
    if build.configuration.relative_path != expected_configuration {
        return Err(ProviderError::new(format!(
            "development provider `{}` configuration path must be {}, found {}",
            build.provider.module_name(),
            expected_configuration.display(),
            build.configuration.relative_path.display()
        )));
    }
    if build.headers.include_root != expected_headers {
        return Err(ProviderError::new(format!(
            "development provider `{}` header root must be {}, found {}",
            build.provider.module_name(),
            expected_headers.display(),
            build.headers.include_root.display()
        )));
    }
    let expected_notice_root = module_root.join("notices");
    for notice in &build.notices {
        if !notice.relative_path.starts_with(&expected_notice_root) {
            return Err(ProviderError::new(format!(
                "development provider `{}` notice files must be under {}",
                build.provider.module_name(),
                expected_notice_root.display()
            )));
        }
    }
    for artifact in &build.artifacts {
        let expected = module_root.join("native").join(
            build
                .provider
                .development_artifact_filename(artifact.kind, build.abi)
                .ok_or_else(|| {
                    ProviderError::new("freestanding providers must be static archives")
                })?,
        );
        if artifact.file.relative_path != expected {
            return Err(ProviderError::new(format!(
                "development provider `{}` {} path must be {}, found {}",
                build.provider.module_name(),
                kind_name(artifact.kind),
                expected.display(),
                artifact.file.relative_path.display()
            )));
        }
    }
    Ok(())
}

pub(super) fn installed_archive_path(
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
) -> Result<PathBuf, ProviderError> {
    let module_root = PathBuf::from("modules").join(provider.module_name());
    let declared = provider.relative_library_path();
    let basename = declared.file_name().ok_or_else(|| {
        ProviderError::new(format!(
            "provider `{}` has no declaration-relative library basename",
            provider.module_name()
        ))
    })?;
    Ok(if abi == ProviderAbi::LinuxX86_64Gnu {
        module_root.join(declared)
    } else {
        let path = module_root
            .join("providers")
            .join(abi.canonical_name())
            .join(basename);
        if abi.is_msvc() {
            path.with_extension("lib")
        } else {
            path
        }
    })
}

pub(super) fn installed_header_root(provider: ModuleLibraryIdentity, abi: ProviderAbi) -> PathBuf {
    PathBuf::from("modules")
        .join(provider.module_name())
        .join("include")
        .join(abi.canonical_name())
}

pub(super) fn installed_configuration_path(
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
) -> PathBuf {
    PathBuf::from("modules")
        .join(provider.module_name())
        .join("providers")
        .join(abi.canonical_name())
        .join("configuration.json")
}

pub(super) fn validate_installed_artifact_paths(
    build: &ProviderBuild,
) -> Result<(), ProviderError> {
    let archive = installed_archive_path(build.provider, build.abi)?;
    let shared = build
        .abi
        .shared_extension()
        .map(|ext| archive.with_extension(ext));
    for artifact in &build.artifacts {
        let expected = match artifact.kind {
            ArtifactKind::StaticArchive => Some(&archive),
            ArtifactKind::SharedObject => shared.as_ref(),
        };
        if expected != Some(&artifact.file.relative_path) {
            return Err(ProviderError::new(format!(
                "installed provider `{}` {} path must match ABI {} layout; found {}",
                build.provider.module_name(),
                kind_name(artifact.kind),
                build.abi.canonical_name(),
                artifact.file.relative_path.display()
            )));
        }
    }
    let expected_include = installed_header_root(build.provider, build.abi);
    if build.headers.include_root != expected_include {
        return Err(ProviderError::new(format!(
            "installed provider `{}` header root must be {}, found {}",
            build.provider.module_name(),
            expected_include.display(),
            build.headers.include_root.display()
        )));
    }
    let expected_configuration = installed_configuration_path(build.provider, build.abi);
    if build.configuration.relative_path != expected_configuration {
        return Err(ProviderError::new(format!(
            "installed provider `{}` configuration path must be {}, found {}",
            build.provider.module_name(),
            expected_configuration.display(),
            build.configuration.relative_path.display()
        )));
    }
    Ok(())
}

pub(super) fn validate_empty_dependencies(build: &ProviderBuild) -> Result<(), ProviderError> {
    if !build.link_dependencies.is_empty() || !build.runtime_dependencies.is_empty() {
        return Err(ProviderError::new(
            "provider dependency inventories must be empty",
        ));
    }
    Ok(())
}
