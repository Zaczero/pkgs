use super::*;

// Pin the SDK before project() configures the Apple compiler. Newer CMake
// versions can otherwise leave CMAKE_OSX_SYSROOT empty for native builds.
fn macos_sdk() -> Result<PathBuf, String> {
    println!("cargo:rerun-if-env-changed=DEVELOPER_DIR");
    let path = if let Some(value) = env::var_os("SDKROOT").filter(|value| !value.is_empty()) {
        PathBuf::from(value)
    } else {
        let output = Command::new("/usr/bin/xcrun")
            .args(["--sdk", "macosx", "--show-sdk-path"])
            .output()
            .map_err(|error| format!("cannot locate macOS SDK with xcrun: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "xcrun failed with {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        let text = std::str::from_utf8(&output.stdout)
            .map_err(|error| format!("expected a UTF-8 macOS SDK path from xcrun: {error}"))?;
        PathBuf::from(text.strip_suffix('\n').unwrap_or(text))
    };
    if !path.is_absolute() || path.to_str().is_none() {
        return Err(format!(
            "expected an absolute UTF-8 macOS SDK path: {path:?}"
        ));
    }
    let canonical = fs::canonicalize(&path)
        .map_err(|error| format!("cannot resolve macOS SDK {path:?}: {error}"))?;
    if canonical.parent().is_none() {
        return Err("macOS SDK must not be the host root".into());
    }
    Ok(path)
}

pub(super) fn build_freetype(
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
    repo_root: &Path,
    manifest_dir: &Path,
    scratch: &Path,
    output: &Path,
    cc: &Path,
    ar: &Path,
    cmake: &Path,
    environment: &BuildEnvironment,
    cc_identity: &ToolIdentity,
    ar_identity: &ToolIdentity,
    cmake_identity: &ToolIdentity,
    cc_target: &str,
    support: Option<&wasm::Support>,
) -> Result<ProviderBuild, String> {
    let vendor = repo_root.join("vendor/freetype");
    let mut source_files = recursive_source_files(&vendor, "vendor/freetype")?;
    source_files.push((
        "recipe/freetype_build.rs".into(),
        fs::read(manifest_dir.join("src/freetype_build.rs"))
            .map_err(|error| format!("cannot read FreeType recipe source: {error}"))?,
    ));
    source_files.push((
        "recipe/freetype.rs".into(),
        fs::read(manifest_dir.join("build/freetype.rs"))
            .map_err(|error| format!("cannot read FreeType producer: {error}"))?,
    ));
    source_files.push((
        "recipe/build.rs".into(),
        fs::read(manifest_dir.join("build.rs"))
            .map_err(|error| format!("cannot read provider build recipe: {error}"))?,
    ));
    source_files.push((
        "recipe/capture-sysroots.cmake".into(),
        include_bytes!("capture-sysroots.cmake").to_vec(),
    ));
    let source_id = hash_source_files(source_files).map_err(|error| error.to_string())?;

    let cc_path = tool_path(cc)?;
    let ar_path = tool_path(ar)?;
    let static_build = scratch.join("freetype-static-build");
    let shared_build = scratch.join("freetype-shared-build");
    let sysroot_capture = scratch.join("capture-sysroots.cmake");
    fs::write(&sysroot_capture, include_str!("capture-sysroots.cmake"))
        .map_err(|error| format!("cannot write {}: {error}", sysroot_capture.display()))?;
    let freestanding = !abi.supports_shared_objects();
    let cargo_host = env::var("HOST").map_err(|error| format!("missing Cargo HOST: {error}"))?;
    let configure_arguments = freetype_configure_arguments(abi, &cargo_host);
    let sdk = provider_tools::macos_arch(abi)
        .map(|_| macos_sdk())
        .transpose()?;
    for (build, shared) in [(&static_build, false), (&shared_build, true)] {
        if freestanding && shared {
            continue;
        }
        let mut configure = freetype_build::configure(
            cmake,
            &vendor,
            build,
            &cc_path,
            &ar_path,
            shared,
            abi,
            &configure_arguments,
        );
        configure.arg(freetype_build::cmake_path(
            "CMAKE_PROJECT_INCLUDE",
            &sysroot_capture,
        ));
        if let Some(sdk) = &sdk {
            configure.arg(freetype_build::cmake_path("CMAKE_OSX_SYSROOT", sdk));
        }
        run(&mut configure, cmake, "configure FreeType")?;
        if freestanding {
            let options = freetype_build::configured_header(build, "ftoption.h");
            let text = fs::read_to_string(&options)
                .map_err(|error| format!("cannot read {}: {error}", options.display()))?;
            let before = "/* #define FT_CONFIG_OPTION_DISABLE_STREAM_SUPPORT */";
            if !text.contains(before) {
                return Err("FreeType configuration has no stream-support option".into());
            }
            fs::write(
                &options,
                text.replace(before, "#define FT_CONFIG_OPTION_DISABLE_STREAM_SUPPORT"),
            )
            .map_err(|error| format!("cannot configure {}: {error}", options.display()))?;
        }
        run(
            provider_tools::target_command(cmake, abi)
                .arg("--build")
                .arg(build)
                .args(["--target", "freetype"]),
            cmake,
            "build FreeType",
        )?;
    }
    if !freestanding {
        freetype_build::require_equal_headers(&static_build, &shared_build)?;
    }
    let native = output.join("native");
    let archive = provider
        .development_artifact_filename(ArtifactKind::StaticArchive, abi)
        .expect("every provider has a static archive");
    let archive_path = native.join(&archive);
    let shared = provider.development_artifact_filename(ArtifactKind::SharedObject, abi);
    fs::create_dir_all(archive_path.parent().unwrap()).map_err(|error| {
        format!(
            "cannot create FreeType artifact directory {}: {error}",
            archive_path.parent().unwrap().display()
        )
    })?;
    freetype_build::copy_artifact(&static_build.join(archive), &archive_path)?;
    let source_id = match support {
        Some(support) => support.attach(ar, &archive_path, output, source_id)?,
        None => source_id,
    };
    inspect_native_artifact(&archive_path, ArtifactKind::StaticArchive, abi)?;
    let mut artifacts = vec![(ArtifactKind::StaticArchive, archive_path)];
    let loader = if let Some(filename) = shared {
        let path = native.join(&filename);
        freetype_build::copy_artifact(&shared_build.join(filename), &path)?;
        let loader = inspect_native_artifact(&path, ArtifactKind::SharedObject, abi)?
            .ok_or_else(|| "shared FreeType object has no loader profile".to_owned())?;
        artifacts.push((ArtifactKind::SharedObject, path));
        Some(loader)
    } else {
        None
    };

    let include_root = output.join("include");
    copy_public_headers(&vendor.join("include"), &include_root)?;
    for name in ["ftconfig.h", "ftoption.h"] {
        fs::copy(
            freetype_build::configured_header(&static_build, name),
            include_root.join("freetype/config").join(name),
        )
        .map_err(|error| format!("cannot copy configured FreeType header {}: {error}", name))?;
    }
    copy_freetype_notices(&vendor, output)?;
    let headers = create_header_tree(output, &include_root)?;
    let configured_headers_id =
        configured_freetype_headers_id(&headers).map_err(|error| error.to_string())?;

    let mut sysroots = BTreeMap::new();
    let static_cache = selected_cmake_cache(&static_build, &mut sysroots)?;
    let shared_cache = (!freestanding)
        .then(|| selected_cmake_cache(&shared_build, &mut sysroots))
        .transpose()?;
    if let Some(shared_cache) = &shared_cache
        && static_cache != *shared_cache
    {
        let mut static_compare = static_cache.clone();
        let mut shared_compare = shared_cache.clone();
        static_compare.remove("BUILD_SHARED_LIBS");
        shared_compare.remove("BUILD_SHARED_LIBS");
        if static_compare != shared_compare {
            return Err(
                "FreeType static/shared CMake configurations differ outside BUILD_SHARED_LIBS"
                    .into(),
            );
        }
    }
    let config = ProviderConfiguration {
        provider,
        abi,
        cargo_host,
        cargo_target: env::var("TARGET")
            .map_err(|error| format!("missing Cargo TARGET: {error}"))?,
        relative_library: provider.relative_library_path().to_owned(),
        recipe: ProviderRecipeConfiguration::FreeType(FreeTypeRecipeConfiguration {
            cc: cc_identity.clone(),
            cc_target: cc_target.to_owned(),
            ar: ar_identity.clone(),
            cmake: cmake_identity.clone(),
            configure_arguments,
            build_arguments: ["--build", "<build-directory>", "--target", "freetype"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            static_configuration: static_cache,
            shared_configuration: shared_cache,
            static_configured_headers_id: configured_headers_id,
            shared_configured_headers_id: (!freestanding).then_some(configured_headers_id),
            environment: environment.clone(),
        }),
        loader,
    };
    create_provider_build(output, source_id, config, headers, artifacts)
}

pub(super) fn recursive_source_files(
    root: &Path,
    label: &str,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut files = Vec::new();
    collect_relative_files(root, Path::new(""), &mut files)?;
    files
        .into_iter()
        .map(|relative| {
            let source = root.join(&relative);
            let bytes = fs::read(&source).map_err(|error| {
                format!("cannot read provider source {}: {error}", source.display())
            })?;
            let name = relative.to_str().ok_or_else(|| {
                format!("provider source path is not UTF-8: {}", relative.display())
            })?;
            #[cfg(windows)]
            let portable = name.replace('\\', "/");
            #[cfg(windows)]
            let name = portable.as_str();
            let logical_path = if label.is_empty() {
                name.to_owned()
            } else {
                format!("{label}/{name}")
            };
            Ok((logical_path, bytes))
        })
        .collect()
}

pub(super) fn run(command: &mut Command, tool: &Path, operation: &str) -> Result<(), String> {
    let status = command
        .status()
        .map_err(|error| format!("failed to spawn {} to {operation}: {error}", tool.display()))?;
    if !status.success() {
        return Err(format!("{} failed to {operation}", tool.display()));
    }
    Ok(())
}
