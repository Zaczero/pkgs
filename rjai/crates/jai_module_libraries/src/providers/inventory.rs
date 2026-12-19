use super::*;

pub(super) fn digest_hex(digest: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(64);
    for byte in digest {
        text.push(HEX[(byte >> 4) as usize] as char);
        text.push(HEX[(byte & 0x0F) as usize] as char);
    }
    text
}

/// Hash a header inventory relative to its include root, independent of install location.
pub fn header_tree_id(headers: &HeaderTree) -> [u8; 32] {
    let mut files = headers.files.iter().collect::<Vec<_>>();
    files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-native-provider-header-tree-v1\0");
    for file in files {
        let path = file
            .relative_path
            .strip_prefix(&headers.include_root)
            .unwrap_or(&file.relative_path);
        hash_field(&mut hasher, &portable_path_bytes(path));
        hasher.update(&file.blake3);
    }
    *hasher.finalize().as_bytes()
}

/// Read and identify one file beneath a receipt or installation base.
pub fn file_identity(base: &Path, relative_path: PathBuf) -> Result<FileIdentity, ProviderError> {
    validate_relative(&relative_path)?;
    let bytes = SourceDirectory::open(base)?.read_regular_file(&relative_path)?;
    Ok(FileIdentity {
        relative_path,
        blake3: *blake3::hash(&bytes).as_bytes(),
    })
}

/// Hash an ordered set of logical source paths and contents.
pub fn hash_source_files(
    files: impl IntoIterator<Item = (String, Vec<u8>)>,
) -> Result<[u8; 32], ProviderError> {
    let mut files = files.into_iter().collect::<Vec<_>>();
    files.sort_by(|left, right| left.0.cmp(&right.0));
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-native-provider-source-v1\0");
    let mut previous: Option<&str> = None;
    for (path, bytes) in &files {
        if previous == Some(path.as_str()) {
            return Err(ProviderError::new(format!(
                "source identity repeats path `{path}`"
            )));
        }
        previous = Some(path);
        hash_field(&mut hasher, path.as_bytes());
        hash_field(&mut hasher, bytes);
    }
    Ok(*hasher.finalize().as_bytes())
}

/// Compute the content-address identity used for an immutable producer payload.
pub fn payload_identity(root: &Path) -> Result<[u8; 32], ProviderError> {
    let source = SourceDirectory::open(root)?;
    let files = source.list_regular_files(Path::new(""))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-native-provider-payload-v1\0");
    for relative in files {
        let name = payload_path_bytes(&relative)?;
        let bytes = source.read_regular_file(&relative)?;
        hash_field(&mut hasher, &name);
        hash_field(&mut hasher, &bytes);
    }
    Ok(*hasher.finalize().as_bytes())
}

pub fn validate_provider_headers(
    provider: ModuleLibraryIdentity,
    headers: &HeaderTree,
) -> Result<(), ProviderError> {
    validate_header_inventory(provider, headers)
}

pub fn configured_freetype_headers_id(headers: &HeaderTree) -> Result<[u8; 32], ProviderError> {
    let mut selected = BTreeMap::new();
    for header in &headers.files {
        let Some(relative) = header
            .relative_path
            .strip_prefix(&headers.include_root)
            .ok()
        else {
            continue;
        };
        if relative == Path::new("freetype/config/ftconfig.h")
            || relative == Path::new("freetype/config/ftoption.h")
        {
            selected.insert(relative.to_owned(), header.blake3);
        }
    }
    let config = selected
        .get(Path::new("freetype/config/ftconfig.h"))
        .ok_or_else(|| ProviderError::new("FreeType configured headers omit ftconfig.h"))?;
    let options = selected
        .get(Path::new("freetype/config/ftoption.h"))
        .ok_or_else(|| ProviderError::new("FreeType configured headers omit ftoption.h"))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"jai-freetype-configured-headers-v1\0");
    hash_field(&mut hasher, b"freetype/config/ftconfig.h");
    hasher.update(config);
    hash_field(&mut hasher, b"freetype/config/ftoption.h");
    hasher.update(options);
    Ok(*hasher.finalize().as_bytes())
}

pub(super) fn validate_header_inventory(
    provider: ModuleLibraryIdentity,
    headers: &HeaderTree,
) -> Result<(), ProviderError> {
    validate_relative(&headers.include_root)?;
    if headers.files.is_empty()
        || headers
            .files
            .array_windows()
            .any(|[first, second]| first.relative_path >= second.relative_path)
    {
        return Err(ProviderError::new(format!(
            "provider `{}` header inventory is empty or not in deterministic order",
            provider.module_name()
        )));
    }
    let relative = headers
        .files
        .iter()
        .map(|file| {
            validate_relative(&file.relative_path)?;
            file.relative_path
                .strip_prefix(&headers.include_root)
                .map(Path::to_path_buf)
                .map_err(|_| {
                    ProviderError::new(format!(
                        "provider header {} is outside include root {}",
                        file.relative_path.display(),
                        headers.include_root.display()
                    ))
                })
        })
        .collect::<Result<BTreeSet<_>, _>>()?;
    let required: &[&str] = match provider {
        ModuleLibraryIdentity::StbImage => &["stb_image.h"],
        ModuleLibraryIdentity::StbImageWrite => &["stb_image_write.h"],
        ModuleLibraryIdentity::StbImageResize => &["stb_image_resize.h"],
        ModuleLibraryIdentity::StbVorbis => &["stb_vorbis.c"],
        ModuleLibraryIdentity::FreeType => &[
            "ft2build.h",
            "freetype/config/ftconfig.h",
            "freetype/config/ftoption.h",
            "freetype/config/ftmodule.h",
            "freetype/freetype.h",
            "freetype/ftbitmap.h",
            "freetype/ftcolor.h",
            "freetype/ftglyph.h",
            "freetype/ftlcdfil.h",
            "freetype/ftmodapi.h",
            "freetype/ftmm.h",
            "freetype/ftoutln.h",
            "freetype/tttables.h",
        ],
    };
    for path in required {
        if !relative.contains(Path::new(path)) {
            return Err(ProviderError::new(format!(
                "provider `{}` configured public headers omit {}",
                provider.module_name(),
                path
            )));
        }
    }
    Ok(())
}

pub(super) fn validate_notice_inventory(
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
    notices: &[FileIdentity],
) -> Result<(), ProviderError> {
    let mut expected = expected_notices(provider);
    if abi == ProviderAbi::Wasm64 {
        expected.insert("wasm-math-COPYRIGHT".into());
    }
    let mut actual = BTreeSet::new();
    for notice in notices {
        let suffix = notice_suffix(&notice.relative_path).ok_or_else(|| {
            ProviderError::new(format!(
                "provider notice {} is not under a notices directory",
                notice.relative_path.display()
            ))
        })?;
        if !actual.insert(suffix.clone()) {
            return Err(ProviderError::new(format!(
                "provider `{}` repeats notice {}",
                provider.module_name(),
                suffix.display()
            )));
        }
    }
    if actual != expected {
        return Err(ProviderError::new(format!(
            "provider `{}` notice inventory is incomplete: expected {}, found {}",
            provider.module_name(),
            display_paths(&expected),
            display_paths(&actual)
        )));
    }
    Ok(())
}

pub(super) fn payload_root_for_file(path: &Path) -> Option<PathBuf> {
    let mut components = path.components();
    if components.next()?.as_os_str() != std::ffi::OsStr::new("payload") {
        return None;
    }
    let identity = components.next()?.as_os_str().to_str()?;
    if identity.len() != 64
        || !identity
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return None;
    }
    Some(PathBuf::from("payload").join(identity))
}

pub(super) fn parse_hex_digest(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return None;
    }
    let mut digest = [0; 32];
    for (index, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(digest)
}

pub(super) fn validate_module_inputs(provider: &InstalledProvider) -> Result<(), ProviderError> {
    let identity = provider.build.provider;
    let expected = expected_module_files(identity, provider.build.abi);
    let mut actual = BTreeSet::new();
    if provider
        .module_files
        .array_windows()
        .any(|[first, second]| first.relative_path >= second.relative_path)
    {
        return Err(ProviderError::new(format!(
            "installed provider `{}` module inputs are not in deterministic order",
            identity.module_name()
        )));
    }
    for file in &provider.module_files {
        if !actual.insert(file.relative_path.clone()) {
            return Err(ProviderError::new(format!(
                "installed provider `{}` repeats module input {}",
                identity.module_name(),
                file.relative_path.display()
            )));
        }
        validate_relative(&file.relative_path)?;
    }
    if actual != expected {
        return Err(ProviderError::new(format!(
            "installed provider `{}` module input inventory is incomplete: expected {}, found {}",
            identity.module_name(),
            display_paths(&expected),
            display_paths(&actual)
        )));
    }
    let module_files = provider
        .module_files
        .iter()
        .map(|file| (file.relative_path.clone(), file))
        .collect::<BTreeMap<_, _>>();
    match (
        generated_bindings_output(identity, provider.build.abi),
        provider.bindings.as_ref(),
    ) {
        (Some(output), Some(bindings)) => {
            if !bindings.parsed_sources.is_empty() {
                return Err(ProviderError::new(
                    "generated binding parsed source inventory is invalid",
                ));
            }
            if bindings.abi != provider.build.abi
                || bindings.provider_source_id != provider.build.source_id
                || bindings.provider_configuration_id != provider.build.configuration.blake3
                || bindings.header_tree_id != header_tree_id(&provider.build.headers)
            {
                return Err(ProviderError::new(format!(
                    "{} generated declaration stamp does not match its selected provider source, configuration, ABI and headers",
                    identity.module_name()
                )));
            }
            let recipe_files = expected
                .iter()
                .filter(|path| path.as_path() != output.as_path())
                .cloned()
                .collect::<BTreeSet<_>>();
            let actual_recipe_files = bindings
                .recipe_files
                .iter()
                .map(|file| file.relative_path.clone())
                .collect::<BTreeSet<_>>();
            if bindings.recipe_files.len() != actual_recipe_files.len()
                || bindings
                    .recipe_files
                    .array_windows()
                    .any(|[first, second]| first.relative_path >= second.relative_path)
                || actual_recipe_files != recipe_files
            {
                return Err(ProviderError::new(format!(
                    "{} generated declaration stamp does not enumerate the complete recipe input set",
                    identity.module_name()
                )));
            }
            if bindings.output.relative_path != output {
                return Err(ProviderError::new(format!(
                    "{} generated declaration output must be {}, found {}",
                    identity.module_name(),
                    output.display(),
                    bindings.output.relative_path.display()
                )));
            }
            for file in &bindings.recipe_files {
                if module_files.get(&file.relative_path).copied() != Some(file) {
                    return Err(ProviderError::new(format!(
                        "{} generated declaration stamp does not match module input {}",
                        identity.module_name(),
                        file.relative_path.display()
                    )));
                }
            }
            if module_files.get(&bindings.output.relative_path).copied() != Some(&bindings.output) {
                return Err(ProviderError::new(format!(
                    "{} generated declaration stamp does not match {}",
                    identity.module_name(),
                    output.display()
                )));
            }
        },
        (Some(output), None) => {
            return Err(ProviderError::new(format!(
                "complete {} installation requires generated {} paired with its provider source, configuration and headers",
                identity.module_name(),
                output.display()
            )));
        },
        (None, Some(_)) => {
            return Err(ProviderError::new(format!(
                "provider `{}` does not own generated bindings",
                identity.module_name()
            )));
        },
        (None, None) => {},
    }
    Ok(())
}

/// Provider digests use slash-separated logical paths regardless of the host
/// spelling. Linux v1 digests of normalized paths retain exactly the same bytes.
pub(crate) fn portable_path_bytes(path: &Path) -> Vec<u8> {
    let mut bytes = jai_base::path_to_bytes(path);
    if cfg!(windows) {
        for byte in &mut bytes {
            if *byte == b'\\' {
                *byte = b'/';
            }
        }
    }
    bytes
}

/// Always write receipt-relative paths with the portable separator. Reading a
/// receipt still uses the host Path parser, followed by `validate_relative`.
pub(super) fn serialize_relative<S: serde::Serializer>(
    path: &Path,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let name = path.to_str().ok_or_else(|| {
        <S::Error as serde::ser::Error>::custom("provider receipt path must be UTF-8")
    })?;
    if cfg!(windows) {
        serializer.serialize_str(&name.replace('\\', "/"))
    } else {
        serializer.serialize_str(name)
    }
}

/// The receipt/payload document schema identifies logical paths in UTF-8. A
/// non-Unicode native parent directory is not part of this serialized identity.
pub(super) fn payload_path_bytes(path: &Path) -> Result<Vec<u8>, ProviderError> {
    if path.to_str().is_none() {
        return Err(ProviderError::new(format!(
            "provider payload path is not UTF-8: {}",
            path.display()
        )));
    }
    Ok(portable_path_bytes(path))
}

pub(super) fn validate_relative(path: &Path) -> Result<(), ProviderError> {
    let bytes = path.as_os_str().as_encoded_bytes();
    if path
        .components()
        .any(|component| !matches!(component, Component::Normal(_)))
        || bytes
            .split(|&byte| byte == b'/' || (cfg!(windows) && byte == b'\\'))
            .any(|part| {
                part.is_empty()
                    || part == b"."
                    || part == b".."
                    || part.contains(&0)
                    || (cfg!(windows)
                        && (part.contains(&b':') || matches!(part.last(), Some(b'.' | b' '))))
            })
    {
        return Err(ProviderError::new(format!(
            "provider path must be a nonempty relative path without dot, parent or invalid native components: {}",
            path.display()
        )));
    }
    Ok(())
}

pub(super) fn notice_suffix(path: &Path) -> Option<PathBuf> {
    let mut components = path.components();
    while let Some(component) = components.next() {
        if component.as_os_str() == std::ffi::OsStr::new("notices") {
            let suffix = components.as_path().to_owned();
            return (!suffix.as_os_str().is_empty()).then_some(suffix);
        }
    }
    None
}

pub(super) fn expected_notices(provider: ModuleLibraryIdentity) -> BTreeSet<PathBuf> {
    let paths: &[&str] = match provider {
        ModuleLibraryIdentity::StbImage
        | ModuleLibraryIdentity::StbImageWrite
        | ModuleLibraryIdentity::StbImageResize
        | ModuleLibraryIdentity::StbVorbis => &["LICENSE", "README.md"],
        ModuleLibraryIdentity::FreeType => &[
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
        ],
    };
    paths.iter().map(PathBuf::from).collect()
}

pub(super) fn expected_module_files(
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
) -> BTreeSet<PathBuf> {
    let mut result = module_inputs(provider);
    if let Some(output) = generated_bindings_output(provider, abi) {
        result.insert(output);
    }
    result
}

pub(super) fn module_inputs(provider: ModuleLibraryIdentity) -> BTreeSet<PathBuf> {
    let module_root = PathBuf::from("modules").join(provider.module_name());
    let paths: &[&str] = match provider {
        ModuleLibraryIdentity::StbImage
        | ModuleLibraryIdentity::StbImageWrite
        | ModuleLibraryIdentity::StbImageResize
        | ModuleLibraryIdentity::StbVorbis => &["module.jai"],
        ModuleLibraryIdentity::FreeType => &[
            "module.jai",
            "helpers.jai",
            "generate.jai",
            "recipe.jai",
            "headers.h",
            "carriers.h",
            "constants.def",
            "README.md",
        ],
    };
    paths.iter().map(|path| module_root.join(path)).collect()
}

pub(super) fn display_paths(paths: &BTreeSet<PathBuf>) -> String {
    paths
        .iter()
        .map(|path| format!("`{}`", path.display()))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn hash_field(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

pub(super) fn generated_bindings_output(
    provider: ModuleLibraryIdentity,
    abi: ProviderAbi,
) -> Option<PathBuf> {
    match provider {
        ModuleLibraryIdentity::FreeType => Some(PathBuf::from(match abi {
            ProviderAbi::LinuxX86_64Gnu => "modules/freetype/linux_x64.jai",
            ProviderAbi::LinuxAarch64Gnu => "modules/freetype/linux_arm64.jai",
            ProviderAbi::WindowsX86_64Msvc => "modules/freetype/windows_x64.jai",
            ProviderAbi::WindowsAarch64Msvc => "modules/freetype/windows_arm64.jai",
            ProviderAbi::MacosX86_64 => "modules/freetype/macos_x64.jai",
            ProviderAbi::MacosAarch64 => "modules/freetype/macos_arm64.jai",
            ProviderAbi::Aarch64Freestanding => "modules/freetype/arm64_freestanding.jai",
            ProviderAbi::Wasm64 => "modules/freetype/wasm64.jai",
        })),
        _ => None,
    }
}
