use super::*;

pub(super) fn selected_cmake_cache(
    build: &Path,
    sysroots: &mut BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, String> {
    let path = build.join("CMakeCache.txt");
    let content = fs::read_to_string(&path).map_err(|error| {
        format!(
            "cannot read effective CMake configuration {}: {error}",
            path.display()
        )
    })?;
    let selected = [
        "BUILD_SHARED_LIBS",
        "CMAKE_BUILD_TYPE",
        "CMAKE_C_FLAGS",
        "CMAKE_C_FLAGS_RELEASE",
        "CMAKE_EXE_LINKER_FLAGS",
        "CMAKE_SHARED_LINKER_FLAGS",
        "CMAKE_MODULE_LINKER_FLAGS",
        "CMAKE_POSITION_INDEPENDENT_CODE",
        "CMAKE_C_COMPILER",
        "CMAKE_C_COMPILER_ARG1",
        "CMAKE_C_COMPILER_TARGET",
        "CMAKE_OSX_ARCHITECTURES",
        "CMAKE_AR",
        "CMAKE_MAKE_PROGRAM",
        "CMAKE_LINKER",
        "CMAKE_RANLIB",
        "CMAKE_NM",
        "CMAKE_TOOLCHAIN_FILE",
        "CMAKE_SYSTEM_NAME",
        "CMAKE_SYSTEM_PROCESSOR",
        "CMAKE_TRY_COMPILE_TARGET_TYPE",
        "FT_DISABLE_ZLIB",
        "FT_DISABLE_BZIP2",
        "FT_DISABLE_PNG",
        "FT_DISABLE_HARFBUZZ",
        "FT_DISABLE_BROTLI",
        "FT_DYNAMIC_HARFBUZZ",
        "FT_ENABLE_ERROR_STRINGS",
    ];
    let mut values = BTreeMap::new();
    for line in content
        .lines()
        .filter(|line| !line.starts_with("//") && !line.starts_with('#'))
    {
        let Some((name, value)) = line.split_once('=') else {
            continue;
        };
        let Some((key, _kind)) = name.split_once(':') else {
            continue;
        };
        if !selected.contains(&key) {
            continue;
        }
        let value = match key {
            "CMAKE_C_COMPILER" | "CMAKE_AR" | "CMAKE_MAKE_PROGRAM" | "CMAKE_LINKER"
            | "CMAKE_RANLIB" | "CMAKE_NM"
                if !value.is_empty() =>
            {
                serde_json::to_string(&tool_identity(&tool_path(Path::new(value))?)?)
                    .map_err(|error| format!("cannot serialize selected CMake tool: {error}"))?
            },
            "CMAKE_TOOLCHAIN_FILE" if !value.is_empty() => {
                serde_json::to_string(&cache_file_identity(Path::new(value))?).map_err(|error| {
                    format!("cannot serialize selected CMake toolchain: {error}")
                })?
            },
            _ => value.to_owned(),
        };
        values.insert(key.to_owned(), value);
    }
    for required in [
        "BUILD_SHARED_LIBS",
        "CMAKE_BUILD_TYPE",
        "CMAKE_POSITION_INDEPENDENT_CODE",
        "FT_DISABLE_ZLIB",
        "FT_DISABLE_BZIP2",
        "FT_DISABLE_PNG",
        "FT_DISABLE_HARFBUZZ",
        "FT_DISABLE_BROTLI",
        "FT_DYNAMIC_HARFBUZZ",
        "FT_ENABLE_ERROR_STRINGS",
    ] {
        if !values.contains_key(required) {
            return Err(format!(
                "effective FreeType CMake configuration omits {required}"
            ));
        }
    }
    // Read effective values, not the cache: ordinary toolchain variables can
    // shadow cache entries or be absent from CMakeCache.txt altogether.
    for (name, filename) in [
        ("CMAKE_SYSROOT", "jai-compile-sysroot"),
        ("CMAKE_SYSROOT_LINK", "jai-link-sysroot"),
    ] {
        let record = build.join(filename);
        let path = fs::read_to_string(&record)
            .map_err(|error| format!("cannot read {}: {error}", record.display()))?;
        if path.is_empty() {
            continue;
        }
        let id = match sysroots.entry(path) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let root = Path::new(entry.key());
                let id = jai_module_libraries::freetype_sysroot_identity(root)
                    .map_err(|error| error.to_string())?;
                println!("cargo:rerun-if-changed={}", root.display());
                entry.insert(id)
            },
        };
        values.insert(name.to_owned(), id.clone());
    }
    Ok(values)
}

pub(super) fn cache_file_identity(path: &Path) -> Result<ToolchainFileIdentity, String> {
    let canonical = fs::canonicalize(path).map_err(|error| {
        format!(
            "cannot resolve selected CMake configuration file {}: {error}",
            path.display()
        )
    })?;
    let bytes = fs::read(&canonical).map_err(|error| {
        format!(
            "cannot read selected CMake configuration file {}: {error}",
            canonical.display()
        )
    })?;
    let filename = canonical
        .file_name()
        .and_then(OsStr::to_str)
        .ok_or_else(|| {
            format!(
                "selected CMake configuration filename is not UTF-8: {}",
                canonical.display()
            )
        })?;
    let path_text = canonical.to_str().ok_or_else(|| {
        format!(
            "selected CMake configuration path is not UTF-8: {}",
            canonical.display()
        )
    })?;
    Ok(ToolchainFileIdentity {
        filename: filename.to_owned(),
        blake3: *blake3::hash(&bytes).as_bytes(),
        path_id: *blake3::hash(path_text.as_bytes()).as_bytes(),
    })
}

pub(super) fn build_environment_identity(include_cmake: bool) -> Result<BuildEnvironment, String> {
    let cflags = environment_string("CFLAGS")?;
    let ldflags = environment_string("LDFLAGS")?;
    let toolchain_file = include_cmake
        .then(|| env::var_os("CMAKE_TOOLCHAIN_FILE"))
        .flatten()
        .map(PathBuf::from)
        .map(|path| cache_file_identity(&path))
        .transpose()?;
    Ok(BuildEnvironment {
        cflags,
        ldflags,
        toolchain_file,
        relevant_variables: BTreeMap::new(),
    })
}

pub(super) fn environment_string(variable: &str) -> Result<String, String> {
    env::var_os(variable).map_or_else(
        || Ok(String::new()),
        |value| {
            value.into_string().map_err(|_| {
                format!("selected native provider configuration has a non-UTF-8 {variable} value")
            })
        },
    )
}

pub(super) fn tool_identity(path: &Path) -> Result<ToolIdentity, String> {
    let canonical = fs::canonicalize(path)
        .map_err(|error| format!("cannot resolve selected tool {}: {error}", path.display()))?;
    let bytes = fs::read(&canonical)
        .map_err(|error| format!("cannot read selected tool {}: {error}", canonical.display()))?;
    let filename = canonical
        .file_name()
        .and_then(OsStr::to_str)
        .ok_or_else(|| {
            format!(
                "selected tool filename is not UTF-8: {}",
                canonical.display()
            )
        })?;
    Ok(ToolIdentity {
        filename: filename.to_owned(),
        blake3: *blake3::hash(&bytes).as_bytes(),
    })
}

pub(super) fn resolved_tool(variable: &str, fallback: &str) -> Result<PathBuf, String> {
    let configured = env::var_os(variable)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(fallback));
    tool_path(&configured)
}

pub(super) fn resolved_target_tool(tool: provider_tools::Tool) -> Result<PathBuf, String> {
    for variable in &tool.variables {
        println!("cargo:rerun-if-env-changed={variable}");
    }
    let configured = tool
        .variables
        .into_iter()
        .find_map(env::var_os)
        .map_or_else(|| PathBuf::from(tool.default), PathBuf::from);
    tool_path(&configured)
}

/// Locates the command to invoke for `tool`: an explicit path made absolute,
/// or the first `PATH` entry naming a file.
///
/// The result keeps the invoked file name rather than resolving symlinks.
/// Multicall tools and wrappers (ccache, busybox, build-service shims)
/// dispatch on `argv[0]`, so running the symlink target would run a
/// different program. `tool_identity` canonicalizes separately when it needs
/// the underlying binary.
pub(super) fn tool_path(tool: &Path) -> Result<PathBuf, String> {
    // Resolve the executable that Command will invoke, including when hashing
    // a bare clang, llvm-ar or cmake selected from a Windows developer shell.
    #[cfg(windows)]
    let executable = if tool.extension().is_none() {
        tool.with_extension("exe")
    } else {
        tool.to_owned()
    };
    #[cfg(windows)]
    let tool = executable.as_path();
    if tool.components().count() > 1 {
        if !tool_is_file(tool)? {
            return Err(format!("selected tool {} is not a file", tool.display()));
        }
        return std::path::absolute(tool)
            .map_err(|error| format!("cannot resolve selected tool {}: {error}", tool.display()));
    }
    for candidate in env::split_paths(&env::var_os("PATH").unwrap_or_default())
        .map(|directory| directory.join(tool))
    {
        if tool_is_file(&candidate)? {
            return std::path::absolute(&candidate).map_err(|error| {
                format!(
                    "cannot resolve selected tool {}: {error}",
                    candidate.display()
                )
            });
        }
    }
    Err(format!(
        "required tool {} was not found on PATH",
        tool.display()
    ))
}

fn tool_is_file(path: &Path) -> Result<bool, String> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("cannot inspect tool {}: {error}", path.display())),
    }
}

pub(super) fn compiler_target(cc: &Path, abi: ProviderAbi) -> Result<String, String> {
    let mut command = provider_tools::compiler_command(cc, abi);
    if abi == ProviderAbi::Wasm64 {
        command.arg("--target=wasm64-unknown-unknown");
    }
    let output = command
        .arg("-dumpmachine")
        .output()
        .map_err(|error| format!("cannot query selected C compiler {}: {error}", cc.display()))?;
    if !output.status.success() {
        return Err(format!(
            "selected C compiler {} rejected -dumpmachine: {}",
            cc.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let target = String::from_utf8(output.stdout)
        .map_err(|error| format!("selected C compiler target is not UTF-8: {error}"))?
        .trim()
        .to_owned();
    if target.is_empty() {
        return Err(format!(
            "selected C compiler {} returned an empty target",
            cc.display()
        ));
    }
    Ok(target)
}
