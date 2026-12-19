use super::*;

pub(super) fn validate_configuration(
    build: &ProviderBuild,
    configuration: &ProviderConfiguration,
    loader_profile: Option<&LoaderProfile>,
) -> Result<(), ProviderError> {
    if configuration.provider != build.provider
        || configuration.abi != build.abi
        || configuration.relative_library != build.provider.relative_library_path()
    {
        return Err(ProviderError::new(format!(
            "provider `{}` configuration does not match its declared source identity, library path and ABI",
            build.provider.module_name()
        )));
    }
    if configuration.cargo_host.is_empty() || configuration.cargo_target.is_empty() {
        return Err(ProviderError::new(format!(
            "provider `{}` configuration omits Cargo host or target",
            build.provider.module_name()
        )));
    }
    let cargo_target = ProviderAbi::from_target_triple(&configuration.cargo_target)?;
    if cargo_target != build.abi {
        return Err(ProviderError::new(format!(
            "provider `{}` configuration Cargo TARGET {} does not match ABI {}",
            build.provider.module_name(),
            configuration.cargo_target,
            build.abi.canonical_name()
        )));
    }
    let has_shared = build
        .artifacts
        .iter()
        .any(|artifact| artifact.kind == ArtifactKind::SharedObject);
    let matches_target = match (build.abi, loader_profile) {
        (
            ProviderAbi::LinuxX86_64Gnu | ProviderAbi::LinuxAarch64Gnu,
            Some(LoaderProfile::Elf(_)),
        )
        | (
            ProviderAbi::WindowsX86_64Msvc | ProviderAbi::WindowsAarch64Msvc,
            Some(LoaderProfile::Pe { .. }),
        )
        | (ProviderAbi::Wasm64 | ProviderAbi::Aarch64Freestanding, None) => true,
        (
            ProviderAbi::MacosX86_64 | ProviderAbi::MacosAarch64,
            Some(LoaderProfile::MachO { install_name, .. }),
        ) => {
            install_name.strip_prefix("@rpath/")
                == build
                    .provider
                    .development_artifact_filename(ArtifactKind::SharedObject, build.abi)
                    .as_deref()
        },
        _ => false,
    };
    if !matches_target
        || configuration.loader.as_ref() != loader_profile
        || configuration.loader.is_some() != has_shared
    {
        return Err(ProviderError::new(format!(
            "provider `{}` loader profile does not match its captured shared object",
            build.provider.module_name()
        )));
    }
    match (build.provider, &configuration.recipe) {
        (
            ModuleLibraryIdentity::StbImage
            | ModuleLibraryIdentity::StbImageWrite
            | ModuleLibraryIdentity::StbImageResize
            | ModuleLibraryIdentity::StbVorbis,
            ProviderRecipeConfiguration::Stb(recipe),
        ) => {
            if recipe.cc.filename.is_empty() || recipe.ar.filename.is_empty() {
                return Err(ProviderError::new(format!(
                    "provider `{}` configuration omits a selected native tool",
                    build.provider.module_name()
                )));
            }
            if !recipe.environment.cflags.is_empty() || !recipe.environment.ldflags.is_empty() {
                return Err(ProviderError::new(
                    "STB recipe configuration contains unsupported native flags",
                ));
            }
            if ProviderAbi::from_compiler_target(&recipe.target)? != build.abi {
                return Err(ProviderError::new(format!(
                    "provider `{}` C compiler target {} does not match ABI {}",
                    build.provider.module_name(),
                    recipe.target,
                    build.abi.canonical_name()
                )));
            }
            if recipe.environment.toolchain_file.is_some()
                || !recipe.environment.relevant_variables.is_empty()
                || recipe.sysroot_id.is_some()
                || recipe.compile_arguments != stb_compile_arguments(build.provider, build.abi)
                || !same_arguments(&recipe.archive_arguments, &STB_ARCHIVE_ARGUMENTS)
                || !same_arguments(&recipe.shared_arguments, build.abi.stb_shared_arguments())
            {
                return Err(ProviderError::new(format!(
                    "provider `{}` configuration does not describe the supported fixed STB recipe",
                    build.provider.module_name()
                )));
            }
        },
        (ModuleLibraryIdentity::FreeType, ProviderRecipeConfiguration::FreeType(recipe)) => {
            if recipe.cc.filename.is_empty()
                || recipe.ar.filename.is_empty()
                || recipe.cmake.filename.is_empty()
            {
                return Err(ProviderError::new(
                    "FreeType configuration omits a selected native tool",
                ));
            }
            let shared_configuration = recipe.shared_configuration.as_ref();
            if shared_configuration.is_some() != has_shared {
                return Err(ProviderError::new(
                    "FreeType shared configuration does not match the target artifact",
                ));
            }
            for (name, value) in [
                ("BUILD_SHARED_LIBS", "OFF"),
                ("CMAKE_BUILD_TYPE", "Release"),
                ("CMAKE_POSITION_INDEPENDENT_CODE", "ON"),
                ("FT_DISABLE_ZLIB", "ON"),
                ("FT_DISABLE_BZIP2", "ON"),
                ("FT_DISABLE_PNG", "ON"),
                ("FT_DISABLE_HARFBUZZ", "ON"),
                ("FT_DISABLE_BROTLI", "ON"),
                ("FT_DYNAMIC_HARFBUZZ", "OFF"),
                ("FT_ENABLE_ERROR_STRINGS", "OFF"),
            ] {
                if recipe.static_configuration.get(name).map(String::as_str) != Some(value) {
                    return Err(ProviderError::new(format!(
                        "FreeType static configuration requires {name}={value}"
                    )));
                }
            }
            for (name, value) in [
                ("BUILD_SHARED_LIBS", "ON"),
                ("CMAKE_BUILD_TYPE", "Release"),
                ("CMAKE_POSITION_INDEPENDENT_CODE", "ON"),
                ("FT_DISABLE_ZLIB", "ON"),
                ("FT_DISABLE_BZIP2", "ON"),
                ("FT_DISABLE_PNG", "ON"),
                ("FT_DISABLE_HARFBUZZ", "ON"),
                ("FT_DISABLE_BROTLI", "ON"),
                ("FT_DYNAMIC_HARFBUZZ", "OFF"),
                ("FT_ENABLE_ERROR_STRINGS", "OFF"),
            ] {
                if shared_configuration
                    .is_some_and(|config| config.get(name).map(String::as_str) != Some(value))
                {
                    return Err(ProviderError::new(format!(
                        "FreeType shared configuration requires {name}={value}"
                    )));
                }
            }
            let mut static_configuration = recipe.static_configuration.clone();
            if let Some(shared_configuration) = shared_configuration {
                let mut shared_configuration = shared_configuration.clone();
                static_configuration.remove("BUILD_SHARED_LIBS");
                shared_configuration.remove("BUILD_SHARED_LIBS");
                if static_configuration != shared_configuration {
                    return Err(ProviderError::new(
                        "FreeType static/shared configurations differ outside BUILD_SHARED_LIBS",
                    ));
                }
            }
            if ProviderAbi::from_compiler_target(&recipe.cc_target)? != build.abi {
                return Err(ProviderError::new(format!(
                    "FreeType C compiler target {} does not match ABI {}",
                    recipe.cc_target,
                    build.abi.canonical_name()
                )));
            }
            if !recipe.environment.relevant_variables.is_empty() {
                return Err(ProviderError::new(
                    "FreeType recipe configuration contains unrecognized environment variables",
                ));
            }
            if has_compiler_target_override(&recipe.environment.cflags)
                || has_compiler_target_override(&recipe.environment.ldflags)
            {
                return Err(ProviderError::new(
                    "FreeType build environment overrides the captured compiler target",
                ));
            }
            for cache in std::iter::once(&recipe.static_configuration).chain(shared_configuration) {
                validate_cmake_tool(cache, "CMAKE_C_COMPILER", Some(&recipe.cc))?;
                validate_cmake_tool(cache, "CMAKE_AR", Some(&recipe.ar))?;
                validate_cmake_tool(cache, "CMAKE_MAKE_PROGRAM", None)?;
                if let Some(target) = cache
                    .get("CMAKE_C_COMPILER_TARGET")
                    .filter(|target| !target.is_empty())
                    && ProviderAbi::from_compiler_target(target)? != build.abi
                {
                    return Err(ProviderError::new(format!(
                        "FreeType CMake compiler target {target} does not match ABI {}",
                        build.abi.canonical_name()
                    )));
                }
                for key in [
                    "CMAKE_C_COMPILER_ARG1",
                    "CMAKE_C_FLAGS",
                    "CMAKE_C_FLAGS_RELEASE",
                ] {
                    if cache
                        .get(key)
                        .is_some_and(|argument| has_compiler_target_override(argument))
                    {
                        return Err(ProviderError::new(format!(
                            "FreeType CMake configuration overrides the compiler target in {key}"
                        )));
                    }
                }
                match (
                    &recipe.environment.toolchain_file,
                    cache.get("CMAKE_TOOLCHAIN_FILE"),
                ) {
                    (Some(expected), Some(value)) => {
                        let actual: ToolchainFileIdentity =
                            serde_json::from_str(value).map_err(|error| {
                                ProviderError::new(format!(
                                    "FreeType CMake toolchain identity is invalid: {error}"
                                ))
                            })?;
                        if &actual != expected {
                            return Err(ProviderError::new(
                                "FreeType CMake cache toolchain identity differs from the captured environment",
                            ));
                        }
                    },
                    (Some(_), None) => {
                        return Err(ProviderError::new(
                            "FreeType CMake cache omits the captured toolchain file",
                        ));
                    },
                    (None, Some(_)) => {
                        return Err(ProviderError::new(
                            "FreeType CMake cache has a toolchain file not captured from the environment",
                        ));
                    },
                    (None, None) => {},
                }
            }
            if recipe.configure_arguments
                != freetype_configure_arguments(build.abi, &configuration.cargo_host)
                || !same_arguments(&recipe.build_arguments, &[
                    "--build",
                    "<build-directory>",
                    "--target",
                    "freetype",
                ])
            {
                return Err(ProviderError::new(
                    "FreeType configuration does not describe the supported CMake recipe",
                ));
            }
            let header_id = configured_freetype_headers_id(&build.headers)?;
            if recipe.static_configured_headers_id != header_id
                || recipe.shared_configured_headers_id != shared_configuration.map(|_| header_id)
            {
                return Err(ProviderError::new(
                    "FreeType static/shared configured header identities do not match the admitted headers",
                ));
            }
        },
        (..) => {
            return Err(ProviderError::new(format!(
                "provider `{}` is paired with the wrong native recipe configuration",
                build.provider.module_name()
            )));
        },
    }
    Ok(())
}

pub(super) fn same_arguments(actual: &[String], expected: &[&str]) -> bool {
    actual.len() == expected.len()
        && actual
            .iter()
            .zip(expected)
            .all(|(actual, expected)| actual == *expected)
}

pub(super) fn validate_cmake_tool(
    configuration: &BTreeMap<String, String>,
    key: &str,
    expected: Option<&ToolIdentity>,
) -> Result<(), ProviderError> {
    let encoded = configuration.get(key).ok_or_else(|| {
        ProviderError::new(format!(
            "FreeType CMake configuration omits selected tool {key}"
        ))
    })?;
    let actual: ToolIdentity = serde_json::from_str(encoded).map_err(|error| {
        ProviderError::new(format!(
            "FreeType CMake tool identity {key} is invalid: {error}"
        ))
    })?;
    if expected.is_some_and(|expected| expected != &actual) {
        return Err(ProviderError::new(format!(
            "FreeType CMake tool identity {key} differs from the captured recipe"
        )));
    }
    Ok(())
}

pub(super) fn has_compiler_target_override(flags: &str) -> bool {
    flags.split_whitespace().any(|flag| {
        matches!(flag, "-target" | "--target")
            || flag.starts_with("-target=")
            || flag.starts_with("--target=")
    })
}

pub fn validate_provider_configuration(
    build: &ProviderBuild,
    configuration: &ProviderConfiguration,
    actual_loader_profile: Option<&LoaderProfile>,
) -> Result<(), ProviderError> {
    validate_configuration(build, configuration, actual_loader_profile)
}
