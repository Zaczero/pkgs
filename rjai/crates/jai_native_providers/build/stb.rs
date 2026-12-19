use super::*;

pub(super) fn build_stb(
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
    repo_root: &Path,
    output: &Path,
    cc: &Path,
    ar: &Path,
    environment: &BuildEnvironment,
    cc_identity: &ToolIdentity,
    ar_identity: &ToolIdentity,
    cc_target: &str,
    support: Option<&wasm::Support>,
) -> Result<ProviderBuild, String> {
    let native_name = provider
        .relative_library_path()
        .file_name()
        .and_then(OsStr::to_str)
        .expect("provider library basename");
    let source_name = format!("{native_name}.c");
    let source = PathBuf::from("crates/jai_native_providers/src").join(&source_name);
    let vendor = repo_root.join("vendor/stb");
    let vendor_header = if provider == ModuleLibraryIdentity::StbVorbis {
        source_name.clone()
    } else {
        format!("{native_name}.h")
    };
    let wrapper_path = repo_root
        .join("crates/jai_native_providers")
        .join("src")
        .join(&source_name);
    let vendor_header_path = vendor.join(&vendor_header);
    let mut sources = vec![
        (
            format!("src/{source_name}"),
            fs::read(&wrapper_path).map_err(|error| {
                format!(
                    "cannot read provider wrapper {}: {error}",
                    wrapper_path.display()
                )
            })?,
        ),
        (
            format!("vendor/stb/{vendor_header}"),
            fs::read(&vendor_header_path).map_err(|error| {
                format!(
                    "cannot read provider source {}: {error}",
                    vendor_header_path.display()
                )
            })?,
        ),
        (
            "recipe/stb_build.rs".into(),
            fs::read(repo_root.join("crates/jai_native_providers/src/stb_build.rs"))
                .map_err(|error| format!("cannot read stb recipe source: {error}"))?,
        ),
        (
            "recipe/stb.rs".into(),
            fs::read(repo_root.join("crates/jai_native_providers/build/stb.rs"))
                .map_err(|error| format!("cannot read stb producer: {error}"))?,
        ),
        (
            "recipe/build.rs".into(),
            fs::read(repo_root.join("crates/jai_native_providers/build.rs"))
                .map_err(|error| format!("cannot read provider build recipe: {error}"))?,
        ),
    ];
    if abi.is_msvc() {
        let mut files = vec![format!("{native_name}.def")];
        if provider != ModuleLibraryIdentity::StbImageResize {
            files.push("utf8_stdio.h".to_owned());
        }
        for file in files {
            let path = wrapper_path.with_file_name("windows").join(&file);
            let bytes = fs::read(&path)
                .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
            sources.push((format!("src/windows/{file}"), bytes));
        }
    }
    let source_id = hash_source_files(sources).map_err(|error| error.to_string())?;

    let source_path = repo_root.join(&source);
    let output_files = output.join("native");
    let compile_arguments = stb_compile_arguments(provider, abi);
    let archive_path = output_files.join(
        provider
            .development_artifact_filename(ArtifactKind::StaticArchive, abi)
            .expect("every provider has a static archive"),
    );
    let shared_path = provider
        .development_artifact_filename(ArtifactKind::SharedObject, abi)
        .map(|name| output_files.join(name));
    stb_build::build(
        cc,
        ar,
        &vendor,
        &output_files,
        native_name,
        &source_path,
        &archive_path,
        shared_path.as_deref(),
        abi,
        &compile_arguments,
        &repo_root.join("crates/jai_native_providers/wasm64/sysroot/include"),
    )?;
    let source_id = match support {
        Some(support) => support.attach(ar, &archive_path, output, source_id)?,
        None => source_id,
    };
    inspect_native_artifact(&archive_path, ArtifactKind::StaticArchive, abi)?;
    let loader = if let Some(shared_path) = &shared_path {
        Some(
            inspect_native_artifact(shared_path, ArtifactKind::SharedObject, abi)?
                .ok_or_else(|| "shared provider object has no loader profile".to_owned())?,
        )
    } else {
        None
    };
    fs::remove_file(output_files.join(format!("{native_name}.o"))).map_err(|error| {
        format!(
            "cannot remove intermediate provider object {}: {error}",
            output_files.join(format!("{native_name}.o")).display()
        )
    })?;

    let include_root = output.join("include");
    fs::create_dir_all(&include_root).map_err(|error| {
        format!(
            "cannot create provider include tree {}: {error}",
            include_root.display()
        )
    })?;
    copy_file(&vendor_header_path, &include_root.join(&vendor_header))?;
    copy_stb_notices(&vendor, output)?;
    let headers = create_header_tree(output, &include_root)?;

    let cargo_target =
        env::var("TARGET").map_err(|error| format!("missing Cargo TARGET: {error}"))?;
    let config = ProviderConfiguration {
        provider,
        abi,
        cargo_host: env::var("HOST").map_err(|error| format!("missing Cargo HOST: {error}"))?,
        cargo_target: cargo_target.clone(),
        relative_library: provider.relative_library_path().to_owned(),
        recipe: ProviderRecipeConfiguration::Stb(StbRecipeConfiguration {
            cc: cc_identity.clone(),
            ar: ar_identity.clone(),
            compile_arguments,
            archive_arguments: owned_arguments(&STB_ARCHIVE_ARGUMENTS),
            shared_arguments: owned_arguments(abi.stb_shared_arguments()),
            sysroot_id: None,
            target: cc_target.to_owned(),
            environment: BuildEnvironment {
                cflags: environment.cflags.clone(),
                ldflags: environment.ldflags.clone(),
                ..BuildEnvironment::default()
            },
        }),
        loader,
    };
    let mut artifacts = vec![(ArtifactKind::StaticArchive, archive_path)];
    if let Some(shared_path) = shared_path {
        artifacts.push((ArtifactKind::SharedObject, shared_path));
    }
    create_provider_build(output, source_id, config, headers, artifacts)
}
