use super::*;

pub(super) fn inspect_native_artifact(
    path: &Path,
    kind: ArtifactKind,
    abi: ProviderAbi,
) -> Result<Option<LoaderProfile>, String> {
    let bytes = fs::read(path)
        .map_err(|error| format!("cannot read provider artifact {}: {error}", path.display()))?;
    validate_native_artifact(&bytes, kind, abi, path).map_err(|error| error.to_string())
}

pub(super) fn create_provider_build(
    output: &Path,
    source_id: [u8; 32],
    config: ProviderConfiguration,
    headers: HeaderTree,
    artifacts: impl IntoIterator<Item = (ArtifactKind, PathBuf)>,
) -> Result<ProviderBuild, String> {
    let provider = config.provider;
    let abi = config.abi;
    let config_path = output.join("configuration.json");
    let config_bytes = serde_json::to_vec_pretty(&config)
        .map_err(|error| format!("cannot serialize provider configuration: {error}"))?;
    fs::write(&config_path, config_bytes).map_err(|error| {
        format!(
            "cannot write provider configuration {}: {error}",
            config_path.display()
        )
    })?;
    validate_provider_headers(provider, &headers).map_err(|error| error.to_string())?;
    let mut paths = notice_paths(provider);
    if abi == ProviderAbi::Wasm64 {
        paths.push("notices/wasm-math-COPYRIGHT".into());
    }
    let mut notices = paths
        .into_iter()
        .map(|path| file_identity(output, path).map_err(|error| error.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    notices.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    let mut native_artifacts = Vec::with_capacity(2);
    for (kind, path) in artifacts {
        let relative = path
            .strip_prefix(output)
            .map_err(|_| {
                format!(
                    "provider artifact escaped its candidate: {}",
                    path.display()
                )
            })?
            .to_owned();
        native_artifacts.push(NativeArtifact {
            kind,
            file: file_identity(output, relative).map_err(|error| error.to_string())?,
        });
    }
    native_artifacts.sort_by_key(|artifact| artifact.kind);
    let config_relative = config_path
        .strip_prefix(output)
        .map_err(|_| "provider configuration escaped its candidate".to_owned())?
        .to_owned();
    let build = ProviderBuild {
        provider,
        abi,
        source_id,
        configuration: file_identity(output, config_relative).map_err(|error| error.to_string())?,
        headers,
        artifacts: native_artifacts,
        link_dependencies: Vec::new(),
        runtime_dependencies: Vec::new(),
        notices,
    };
    validate_provider_configuration(&build, &config, config.loader.as_ref())
        .map_err(|error| error.to_string())?;
    Ok(build)
}

pub(super) fn create_header_tree(output: &Path, include_root: &Path) -> Result<HeaderTree, String> {
    let include_relative = include_root
        .strip_prefix(output)
        .map_err(|_| "provider include root escaped its candidate".to_owned())?
        .to_owned();
    let mut files = recursive_candidate_files(output, &include_relative)?
        .into_iter()
        .map(|path| file_identity(output, path).map_err(|error| error.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    Ok(HeaderTree {
        include_root: include_relative,
        files,
    })
}

pub(super) fn copy_stb_notices(vendor: &Path, output: &Path) -> Result<(), String> {
    let notices = output.join("notices");
    fs::create_dir_all(&notices)
        .map_err(|error| format!("cannot create stb notice directory: {error}"))?;
    for name in ["LICENSE", "README.md"] {
        copy_file(&vendor.join(name), &notices.join(name))?;
    }
    Ok(())
}

pub(super) fn copy_freetype_notices(vendor: &Path, output: &Path) -> Result<(), String> {
    let notices = output.join("notices");
    for relative in freetype_notice_names() {
        copy_file(&vendor.join(relative), &notices.join(relative))?;
    }
    Ok(())
}

pub(super) fn freetype_notice_names() -> &'static [&'static str] {
    &[
        "LICENSE.TXT",
        "PROVENANCE.md",
        "docs/FTL.TXT",
        "src/dlg/LICENSE",
        "docs/GPLv2.TXT",
        "src/bdf/README",
        "src/pcf/README",
        "src/base/fthash.c",
        "include/freetype/internal/fthash.h",
        "src/gzip/zlib.h",
        "src/autofit/ft-hb-ft.c",
        "src/autofit/ft-hb-decls.h",
        "src/autofit/ft-hb-types.h",
        "src/autofit/hb-script-list.h",
    ]
}

pub(super) fn notice_paths(identity: ModuleLibraryIdentity) -> Vec<PathBuf> {
    match identity {
        ModuleLibraryIdentity::StbImage
        | ModuleLibraryIdentity::StbImageWrite
        | ModuleLibraryIdentity::StbImageResize
        | ModuleLibraryIdentity::StbVorbis => {
            vec![
                PathBuf::from("notices/LICENSE"),
                PathBuf::from("notices/README.md"),
            ]
        },
        ModuleLibraryIdentity::FreeType => freetype_notice_names()
            .iter()
            .map(|path| PathBuf::from("notices").join(path))
            .collect(),
    }
}

pub(super) fn copy_public_headers(source: &Path, destination: &Path) -> Result<(), String> {
    fs::create_dir_all(destination).map_err(|error| {
        format!(
            "cannot create provider include directory {}: {error}",
            destination.display()
        )
    })?;
    let mut entries = fs::read_dir(source)
        .map_err(|error| format!("cannot read public headers {}: {error}", source.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("cannot enumerate public headers: {error}"))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        if entry.file_name() == "internal" {
            continue;
        }
        let target = destination.join(entry.file_name());
        let kind = entry.file_type().map_err(|error| {
            format!(
                "cannot inspect public header {}: {error}",
                entry.path().display()
            )
        })?;
        if kind.is_dir() {
            copy_public_headers(&entry.path(), &target)?;
        } else if kind.is_file() {
            copy_file(&entry.path(), &target)?;
        } else {
            return Err(format!(
                "public header tree contains a non-file entry: {}",
                entry.path().display()
            ));
        }
    }
    Ok(())
}

pub(super) fn recursive_candidate_files(
    root: &Path,
    directory: &Path,
) -> Result<Vec<PathBuf>, String> {
    let mut files = Vec::new();
    collect_relative_files(&root.join(directory), Path::new(""), &mut files)?;
    Ok(files.into_iter().map(|path| directory.join(path)).collect())
}

pub(super) fn collect_relative_files(
    root: &Path,
    relative: &Path,
    files: &mut Vec<PathBuf>,
) -> Result<(), String> {
    let directory = root.join(relative);
    let mut entries = fs::read_dir(&directory)
        .map_err(|error| format!("cannot enumerate {}: {error}", directory.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("cannot enumerate {}: {error}", directory.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name();
        if name == OsStr::new(".git") {
            continue;
        }
        let child = relative.join(name);
        let kind = entry
            .file_type()
            .map_err(|error| format!("cannot inspect {}: {error}", entry.path().display()))?;
        if kind.is_dir() {
            collect_relative_files(root, &child, files)?;
        } else if kind.is_file() {
            files.push(child);
        } else {
            return Err(format!(
                "provider source contains a non-file entry: {}",
                entry.path().display()
            ));
        }
    }
    Ok(())
}

pub(super) fn copy_file(source: &Path, destination: &Path) -> Result<(), String> {
    let parent = destination.parent().ok_or_else(|| {
        format!(
            "provider destination has no parent: {}",
            destination.display()
        )
    })?;
    fs::create_dir_all(parent).map_err(|error| {
        format!(
            "cannot create provider payload directory {}: {error}",
            parent.display()
        )
    })?;
    fs::copy(source, destination).map(|_| ()).map_err(|error| {
        format!(
            "cannot copy provider input {} to {}: {error}",
            source.display(),
            destination.display()
        )
    })
}
