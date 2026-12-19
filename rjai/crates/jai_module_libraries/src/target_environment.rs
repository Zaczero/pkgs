//! Staged target runtime receipts, and the AArch64 sysroot and execution tools.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use object::Object;
use serde_json::Value;

pub const AARCH64_LINUX_TRIPLE: &str = "aarch64-unknown-linux-gnu";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aarch64Environment {
    pub distribution_root: PathBuf,
    pub target_directory: PathBuf,
    /// Candidate setup directory. Installed runtime archives need not include a C SDK.
    pub sysroot: PathBuf,
    /// Candidate runner in a managed SDK. Distro setups and installations
    /// use the existing QEMU override or PATH discovery.
    pub qemu: Option<PathBuf>,
    pub headers: Option<PathBuf>,
    pub xxhsum: Option<PathBuf>,
    pub runtime: Aarch64RuntimeArchives,
    pub layout: jai_base::DistributionLayout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aarch64RuntimeArchives {
    pub runtime: PathBuf,
    pub runtime_identity: String,
    pub runtime_source_identity: String,
    pub foreign_support: PathBuf,
    pub i128_builtins: PathBuf,
}

/// Linker sysroot and selected C and GCC search directories. Cross GCC may
/// keep both directories outside the sysroot.
pub struct Aarch64Sysroot {
    pub root: PathBuf,
    pub libc_directory: PathBuf,
    pub gcc_directory: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RuntimeEnvironmentError {
    #[error("{}", missing_runtime(directory, distribution_root, *layout, message))]
    Missing {
        directory: PathBuf,
        distribution_root: PathBuf,
        layout: jai_base::DistributionLayout,
        message: String,
    },
    #[error("{}", invalid_receipt(path, distribution_root, *layout, message))]
    Invalid {
        path: PathBuf,
        distribution_root: PathBuf,
        layout: jai_base::DistributionLayout,
        message: String,
    },
    #[error("AArch64 sysroot {} selected by JAI_AARCH64_SYSROOT is invalid: {message}; correct or unset JAI_AARCH64_SYSROOT", path.display())]
    InvalidSysroot { path: PathBuf, message: String },
    #[error("AArch64 runtime set at {} for checkout {} is stale (receipt source hash {recorded}, current source hash {current}); rerun tools/setup-aarch64.sh for Nix or `python3 tools/setup_source.py --aarch64` for a distro cross GCC", directory.display(), distribution_root.display())]
    Stale {
        directory: PathBuf,
        distribution_root: PathBuf,
        recorded: String,
        current: String,
    },
}

fn missing_runtime<'a>(
    directory: &'a Path,
    distribution_root: &'a Path,
    layout: jai_base::DistributionLayout,
    message: &'a str,
) -> impl std::fmt::Display + 'a {
    std::fmt::from_fn(move |f| {
        if layout == jai_base::DistributionLayout::Installed {
            write!(
                f,
                "installed compiler distribution {} has no complete AArch64 runtime at {}: {message}; reinstall the compiler with its matching AArch64 runtime",
                distribution_root.display(),
                directory.display()
            )
        } else {
            write!(
                f,
                "AArch64 runtime set is missing or incomplete at {}: {message}; install an AArch64 GNU cross compiler and glibc development files, then run `python3 tools/setup_source.py --aarch64` (Nix: run tools/setup-aarch64.sh)",
                directory.display()
            )
        }
    })
}

fn invalid_receipt<'a>(
    path: &'a Path,
    distribution_root: &'a Path,
    layout: jai_base::DistributionLayout,
    message: &'a str,
) -> impl std::fmt::Display + 'a {
    std::fmt::from_fn(move |f| {
        if layout == jai_base::DistributionLayout::Installed {
            write!(
                f,
                "installed compiler distribution {} has an invalid AArch64 runtime receipt {}: {message}; reinstall the compiler with its matching AArch64 runtime",
                distribution_root.display(),
                path.display()
            )
        } else {
            write!(
                f,
                "AArch64 runtime receipt {} is invalid: {message}; install an AArch64 GNU cross compiler and glibc development files, then run `python3 tools/setup_source.py --aarch64` (Nix: run tools/setup-aarch64.sh)",
                path.display()
            )
        }
    })
}

/// Distribution names, not Cargo build output names. Receipt fields can only
/// confirm these names; they cannot redirect a compiler to arbitrary paths.
#[derive(Clone, Copy, Debug)]
pub struct RuntimeArchiveNames {
    pub runtime: &'static str,
    pub foreign_support: &'static str,
    pub i128_builtins: &'static str,
}

impl RuntimeArchiveNames {
    pub fn for_target(rust_triple: &str) -> Self {
        if matches!(
            rust_triple,
            "x86_64-pc-windows-msvc" | "aarch64-pc-windows-msvc"
        ) {
            Self {
                runtime: "jai_runtime.lib",
                foreign_support: "jai_foreign_support.lib",
                i128_builtins: "jai_i128_builtins.lib",
            }
        } else {
            Self {
                runtime: "libjai_runtime.a",
                foreign_support: "libjai_foreign_support.a",
                i128_builtins: "libjai_i128_builtins.a",
            }
        }
    }
}

#[derive(Debug)]
pub struct RuntimeReceipt {
    source_hash_xxh3: Option<String>,
    pub runtime_identity: String,
    pub runtime_source_identity: String,
    pub names: RuntimeArchiveNames,
}

impl Aarch64Environment {
    fn development_sdk(distribution: &jai_base::CompilerDistribution) -> Option<PathBuf> {
        (distribution.layout() == jai_base::DistributionLayout::Development)
            .then(|| distribution.root().join("target/aarch64-environment"))
    }

    /// The runner is a host tool; discovering its location does not require a guest SDK.
    pub fn managed_qemu_for(distribution: &jai_base::CompilerDistribution) -> Option<PathBuf> {
        Self::development_sdk(distribution).map(|sdk| {
            sdk.join("bin")
                .join(format!("qemu-aarch64{}", std::env::consts::EXE_SUFFIX))
        })
    }

    pub fn target_directory_for(distribution: &jai_base::CompilerDistribution) -> PathBuf {
        Self::development_sdk(distribution)
            .or_else(|| distribution.archive_directory())
            .expect("installed distributions have archive directory")
            .join(AARCH64_LINUX_TRIPLE)
    }

    pub fn resolve(
        distribution: &jai_base::CompilerDistribution,
    ) -> Result<Self, RuntimeEnvironmentError> {
        let environment = Self::resolve_for_link(distribution)?;
        let archives = &environment.runtime;
        for path in [
            &archives.runtime,
            &archives.foreign_support,
            &archives.i128_builtins,
        ] {
            if !optional_metadata(path)
                .map_err(|message| invalid(distribution, path.clone(), message))?
                .is_some_and(|metadata| metadata.is_file())
            {
                return Err(missing(
                    distribution,
                    environment.target_directory.clone(),
                    format!("archive `{}` is absent", path.display()),
                ));
            }
        }
        Ok(environment)
    }

    /// Resolve receipt and SDK paths; the linker checks only selected archives.
    pub fn resolve_for_link(
        distribution: &jai_base::CompilerDistribution,
    ) -> Result<Self, RuntimeEnvironmentError> {
        let target_directory = Self::target_directory_for(distribution);
        let sdk_root = Self::development_sdk(distribution);
        let qemu = Self::managed_qemu_for(distribution);
        let headers = sdk_root
            .as_deref()
            .map(|sdk| sdk_component(sdk, "headers"))
            .transpose()
            .map_err(|message| {
                invalid(
                    distribution,
                    distribution
                        .root()
                        .join("target/aarch64-environment/sdk.json"),
                    message,
                )
            })?;
        let receipt = read_receipt(distribution, &target_directory)?;
        // Only the managed Linux ARM64 development SDK checks the live
        // checkout in addition to the compiler's own archive marker checks.
        let xxhsum = sdk_root.map(|sdk| {
            sdk.join("bin")
                .join(format!("xxhsum{}", std::env::consts::EXE_SUFFIX))
        });
        if let Some(tool) = &xxhsum {
            validate_checkout_hash(
                distribution.root(),
                &target_directory,
                receipt
                    .source_hash_xxh3
                    .as_deref()
                    .expect("validated Linux ARM64 receipt"),
                tool,
            )?;
        }
        let sysroot = target_directory.join("sysroot");
        let runtime_archive = target_directory.join(receipt.names.runtime);
        let foreign_support = target_directory.join(receipt.names.foreign_support);
        let i128_builtins = target_directory.join(receipt.names.i128_builtins);
        Ok(Self {
            distribution_root: distribution.root().to_owned(),
            target_directory,
            sysroot,
            qemu,
            headers,
            xxhsum,
            runtime: Aarch64RuntimeArchives {
                runtime: runtime_archive,
                runtime_identity: receipt.runtime_identity,
                runtime_source_identity: receipt.runtime_source_identity,
                foreign_support,
                i128_builtins,
            },
            layout: distribution.layout(),
        })
    }

    /// Source setup can supply a self-contained SDK. The existing managed
    /// SDK override applies only to trees with that layout.
    pub fn staged_c_sysroot(&self) -> Result<Option<Aarch64Sysroot>, RuntimeEnvironmentError> {
        let missing = |message| RuntimeEnvironmentError::Missing {
            directory: self.sysroot.clone(),
            distribution_root: self.distribution_root.clone(),
            layout: self.layout,
            message,
        };
        if jai_base::if_present(std::fs::symlink_metadata(&self.sysroot))
            .map_err(|error| missing(error.to_string()))?
            .is_none()
        {
            return Ok(None);
        }
        let explicit = std::env::var_os("JAI_AARCH64_SYSROOT").map(PathBuf::from);
        let invalid = |message| match &explicit {
            Some(path) => RuntimeEnvironmentError::InvalidSysroot {
                path: path.clone(),
                message,
            },
            None => missing(message),
        };
        let selected = explicit.as_ref().unwrap_or(&self.sysroot);
        let root = std::fs::canonicalize(selected).map_err(|error| invalid(error.to_string()))?;
        validate_sysroot(&root).map(Some).map_err(invalid)
    }
}

fn sdk_component(sdk: &Path, component: &str) -> Result<PathBuf, String> {
    let manifest = sdk.join("sdk.json");
    let bytes = std::fs::read(&manifest)
        .map_err(|error| format!("cannot read SDK manifest {}: {error}", manifest.display()))?;
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid SDK manifest {}: {error}", manifest.display()))?;
    let path = value
        .get("components")
        .and_then(|components| components.get(component))
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .ok_or_else(|| format!("SDK manifest has no `{component}` component"))?;
    let include = path.join("include");
    if !path.is_absolute()
        || !optional_metadata(&include)?.is_some_and(|metadata| metadata.is_dir())
    {
        return Err(format!(
            "SDK `{component}` component is missing or not absolute: {}",
            include.display()
        ));
    }
    Ok(include)
}

fn validate_checkout_hash(
    distribution_root: &Path,
    directory: &Path,
    recorded: &str,
    xxhsum: &Path,
) -> Result<(), RuntimeEnvironmentError> {
    let current = xxh3_source_hash(distribution_root, xxhsum).map_err(|message| {
        RuntimeEnvironmentError::Invalid {
            path: distribution_root.join("tools/aarch64-runtime-inputs.txt"),
            distribution_root: distribution_root.to_owned(),
            layout: jai_base::DistributionLayout::Development,
            message,
        }
    })?;
    if recorded != current {
        return Err(RuntimeEnvironmentError::Stale {
            directory: directory.to_owned(),
            distribution_root: distribution_root.to_owned(),
            recorded: recorded.to_owned(),
            current,
        });
    }
    Ok(())
}

fn missing(
    distribution: &jai_base::CompilerDistribution,
    directory: PathBuf,
    message: String,
) -> RuntimeEnvironmentError {
    RuntimeEnvironmentError::Missing {
        directory,
        distribution_root: distribution.root().to_owned(),
        layout: distribution.layout(),
        message,
    }
}

fn invalid(
    distribution: &jai_base::CompilerDistribution,
    path: PathBuf,
    message: String,
) -> RuntimeEnvironmentError {
    RuntimeEnvironmentError::Invalid {
        path,
        distribution_root: distribution.root().to_owned(),
        layout: distribution.layout(),
        message,
    }
}

fn read_receipt(
    distribution: &jai_base::CompilerDistribution,
    directory: &Path,
) -> Result<RuntimeReceipt, RuntimeEnvironmentError> {
    let receipt_path = directory.join("runtime.receipt");
    let bytes = std::fs::read(&receipt_path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            missing(
                distribution,
                directory.to_owned(),
                format!("receipt {} is absent", receipt_path.display()),
            )
        } else {
            invalid(distribution, receipt_path.clone(), error.to_string())
        }
    })?;
    RuntimeReceipt::parse(&bytes, AARCH64_LINUX_TRIPLE)
        .map_err(|message| invalid(distribution, receipt_path, message))
}

impl RuntimeReceipt {
    /// Validate the complete receipt before using any field. The caller owns
    /// discovery, I/O diagnostics and any checkout freshness check.
    pub fn parse(bytes: &[u8], rust_triple: &'static str) -> Result<Self, String> {
        let contents = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
        let mut fields = BTreeMap::new();
        for (line_number, line) in contents.lines().enumerate() {
            let (key, value) = line
                .split_once('=')
                .ok_or_else(|| format!("line {} is not a key=value pair", line_number + 1))?;
            if fields.insert(key, value).is_some() {
                return Err(format!("duplicate field `{key}`"));
            }
        }
        let names = RuntimeArchiveNames::for_target(rust_triple);
        let archives = [
            ("runtime", names.runtime),
            ("foreign_support", names.foreign_support),
            ("i128_builtins", names.i128_builtins),
        ];
        let mismatch = || "receipt fields do not match the target runtime contract".to_owned();
        let managed = rust_triple == AARCH64_LINUX_TRIPLE;
        if fields.len() != 3 + archives.len() + usize::from(managed) {
            return Err(mismatch());
        }
        if *fields.get("target").ok_or_else(mismatch)? != rust_triple {
            return Err("receipt target triple does not match".into());
        }
        let source_hash_xxh3 = if managed {
            let hash = fields.get("source_hash_xxh3").ok_or_else(mismatch)?;
            if hash.len() != 16 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err("source_hash_xxh3 must contain 16 hexadecimal digits".into());
            }
            Some(hash.to_ascii_lowercase())
        } else {
            None
        };
        let runtime_identity = *fields
            .get("runtime_archive_identity")
            .ok_or_else(mismatch)?;
        if runtime_identity.len() != 64
            || !runtime_identity
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err("runtime archive identity must contain 64 hexadecimal digits".into());
        }
        let runtime_source_identity =
            *fields.get("runtime_source_identity").ok_or_else(mismatch)?;
        if runtime_source_identity.len() != 64
            || !runtime_source_identity
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(
                "runtime_source_identity must contain 64 lowercase hexadecimal digits".into(),
            );
        }
        for (key, expected_name) in archives {
            let value = *fields.get(key).ok_or_else(mismatch)?;
            if value != expected_name {
                return Err(format!(
                    "archive `{key}` must be `{expected_name}`, found `{value}`"
                ));
            }
        }
        Ok(Self {
            source_hash_xxh3,
            runtime_identity: runtime_identity.to_owned(),
            runtime_source_identity: runtime_source_identity.to_owned(),
            names,
        })
    }
}

fn validate_sysroot(sysroot: &Path) -> Result<Aarch64Sysroot, String> {
    for relative in [
        "lib/ld-linux-aarch64.so.1",
        "lib/libc.so.6",
        "lib/libc.so",
        "lib/crt1.o",
        "lib/crti.o",
        "lib/crtn.o",
        "usr/lib/gcc",
    ] {
        let path = sysroot.join(relative);
        if !path
            .try_exists()
            .map_err(|error| format!("cannot inspect {}: {error}", path.display()))?
        {
            return Err(format!("target linker/runtime file `{relative}` is absent"));
        }
    }
    let gcc_root = sysroot.join("usr/lib/gcc").join(AARCH64_LINUX_TRIPLE);
    let versions = std::fs::read_dir(&gcc_root)
        .map_err(|error| {
            format!(
                "cannot inspect target GCC files at {}: {error}",
                gcc_root.display()
            )
        })?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let [version] = versions.as_slice() else {
        return Err(format!(
            "target GCC directory {} must contain exactly one version",
            gcc_root.display()
        ));
    };
    for filename in ["libgcc.a", "libgcc_eh.a"] {
        if !optional_metadata(&version.join(filename))?.is_some_and(|metadata| metadata.is_file()) {
            return Err(format!(
                "target GCC archive `{}` is absent",
                version.join(filename).display()
            ));
        }
    }
    let sdk = Aarch64Sysroot {
        root: sysroot.to_owned(),
        libc_directory: sysroot.join("lib"),
        gcc_directory: version.clone(),
    };
    sdk.validate_elf(
        &sdk.libc_directory.join("ld-linux-aarch64.so.1"),
        &sdk.libc_directory.join("libc.so.6"),
    )?;
    Ok(sdk)
}

impl Aarch64Sysroot {
    /// Reject host startup and runtime files before invoking the linker.
    pub fn validate_elf(&self, loader: &Path, libc: &Path) -> Result<(), String> {
        for (kind, path) in [
            ("library", loader.to_owned()),
            ("library", libc.to_owned()),
            ("startup object", self.libc_directory.join("crt1.o")),
        ] {
            let file = std::fs::File::open(&path).map_err(|error| {
                format!("cannot read target {kind} {}: {error}", path.display())
            })?;
            let cache = object::read::ReadCache::new(file);
            let image = object::File::parse(&cache)
                .map_err(|error| format!("invalid target {kind} {}: {error}", path.display()))?;
            if image.architecture() != object::Architecture::Aarch64 {
                return Err(format!(
                    "target {kind} {} is {:?}, expected AArch64",
                    path.display(),
                    image.architecture()
                ));
            }
        }
        Ok(())
    }
}

fn optional_metadata(path: &Path) -> Result<Option<std::fs::Metadata>, String> {
    jai_base::if_present(std::fs::metadata(path))
        .map_err(|error| format!("cannot inspect {}: {error}", path.display()))
}

fn is_link(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;

        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}

fn runtime_source_payload(repository: &Path) -> Result<Vec<u8>, String> {
    let manifest = repository.join("tools/aarch64-runtime-inputs.txt");
    let contents = std::fs::read_to_string(&manifest).map_err(|error| {
        format!(
            "cannot read runtime input manifest {}: {error}",
            manifest.display()
        )
    })?;
    // The installer sorts full POSIX spellings, not Path components:
    // `src.rs` precedes `src/lib.rs`, even on Windows.
    let mut inputs = BTreeMap::new();
    for line in contents
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let relative = Path::new(line);
        if relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
            || (cfg!(windows) && line.contains(':'))
        {
            return Err(format!("invalid path in runtime input manifest: {line}"));
        }
        let source = repository.join(relative);
        let metadata = std::fs::symlink_metadata(&source)
            .map_err(|error| format!("runtime build input {}: {error}", source.display()))?;
        if is_link(&metadata) {
            return Err(format!(
                "runtime build input is a symlink: {}",
                source.display()
            ));
        }
        if metadata.is_file() {
            insert_runtime_file(repository, source, &mut inputs);
        } else if metadata.is_dir() {
            collect_runtime_files(repository, &source, &mut inputs)?;
        } else {
            return Err(format!(
                "runtime input is not a file or directory: {}",
                source.display()
            ));
        }
    }
    if inputs.is_empty() {
        return Err("runtime source manifest selected no inputs".into());
    }
    let mut payload = b"jai-aarch64-runtime-source-v1\0".to_vec();
    for (relative, source) in inputs {
        let bytes = std::fs::read(&source).map_err(|error| {
            format!(
                "cannot read runtime build input {}: {error}",
                source.display()
            )
        })?;
        payload.extend_from_slice(&(relative.len() as u64).to_be_bytes());
        payload.extend_from_slice(&relative);
        payload.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
        payload.extend_from_slice(&bytes);
    }
    Ok(payload)
}

fn xxh3_source_hash(repository: &Path, xxhsum: &Path) -> Result<String, String> {
    let payload = runtime_source_payload(repository)?;
    let mut child = Command::new(xxhsum)
        .args(["-H3", "--tag", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("cannot run XXH3 tool {}: {error}", xxhsum.display()))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| format!("XXH3 tool {} has no stdin", xxhsum.display()))?;
    let write_result = stdin.write_all(&payload);
    drop(stdin);
    if let Err(error) = write_result {
        let mut message = format!("cannot send runtime inputs to XXH3 tool: {error}");
        if let Err(kill_error) = child.kill() {
            message.push_str(&format!("; cannot terminate XXH3 tool: {kill_error}"));
        }
        if let Err(wait_error) = child.wait() {
            message.push_str(&format!("; cannot reap XXH3 tool: {wait_error}"));
        }
        return Err(message);
    }
    let output = child
        .wait_with_output()
        .map_err(|error| format!("cannot wait for XXH3 tool {}: {error}", xxhsum.display()))?;
    if !output.status.success() {
        return Err(format!(
            "XXH3 tool {} failed: {}",
            xxhsum.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    // Match the producer's --tag format. Jammy's xxhsum rejects --binary.
    let hash = text
        .trim()
        .strip_prefix("XXH3 (")
        .and_then(|record| record.split_once(") = "))
        .map_or("", |(_, digest)| digest);
    if hash.len() != 16 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!(
            "XXH3 tool {} returned an invalid digest: {text:?}",
            xxhsum.display()
        ));
    }
    Ok(hash.to_ascii_lowercase())
}

fn insert_runtime_file(repository: &Path, path: PathBuf, files: &mut BTreeMap<Vec<u8>, PathBuf>) {
    let relative = path
        .strip_prefix(repository)
        .expect("runtime input is under the checkout");
    files.insert(crate::providers::portable_path_bytes(relative), path);
}

fn collect_runtime_files(
    repository: &Path,
    directory: &Path,
    files: &mut BTreeMap<Vec<u8>, PathBuf>,
) -> Result<(), String> {
    let entries = std::fs::read_dir(directory).map_err(|error| {
        format!(
            "cannot enumerate runtime sources {}: {error}",
            directory.display()
        )
    })?;
    for entry in entries {
        let path = entry.map_err(|error| error.to_string())?.path();
        let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
            format!("cannot inspect runtime source {}: {error}", path.display())
        })?;
        if is_link(&metadata) {
            return Err(format!(
                "runtime source tree contains a symlink: {}",
                path.display()
            ));
        }
        if metadata.is_dir() {
            collect_runtime_files(repository, &path, files)?;
        } else if metadata.is_file() {
            insert_runtime_file(repository, path, files);
        } else {
            return Err(format!(
                "runtime source is not a regular file: {}",
                path.display()
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn windows_arm64_runtime_uses_msvc_archive_names() {
        let names = RuntimeArchiveNames::for_target("aarch64-pc-windows-msvc");
        assert_eq!(names.runtime, "jai_runtime.lib");
        assert_eq!(names.foreign_support, "jai_foreign_support.lib");
        assert_eq!(names.i128_builtins, "jai_i128_builtins.lib");
    }

    #[test]
    fn checkout_hash_is_required_only_for_linux_arm64_and_forbidden_elsewhere() {
        for triple in [
            AARCH64_LINUX_TRIPLE,
            "aarch64-apple-darwin",
            "x86_64-unknown-linux-gnu",
            "x86_64-pc-windows-msvc",
            "aarch64-pc-windows-msvc",
        ] {
            let names = RuntimeArchiveNames::for_target(triple);
            let receipt = format!(
                "target={triple}\nruntime_archive_identity={}\nruntime={}\nforeign_support={}\ni128_builtins={}\nruntime_source_identity={}\n",
                "a".repeat(64),
                names.runtime,
                names.foreign_support,
                names.i128_builtins,
                "c".repeat(64)
            );
            let parse =
                |extra: &str| RuntimeReceipt::parse(format!("{receipt}{extra}").as_bytes(), triple);
            assert_eq!(parse("").is_ok(), triple != AARCH64_LINUX_TRIPLE);
            assert_eq!(
                parse("source_hash_xxh3=0123456789abcdef\n").is_ok(),
                triple == AARCH64_LINUX_TRIPLE
            );
            assert!(parse("source_hash_xxh3=not-a-hash\n").is_err());
            let mut valid = receipt.clone();
            if triple == AARCH64_LINUX_TRIPLE {
                valid.push_str("source_hash_xxh3=0123456789abcdef\n");
            }
            let field = format!("runtime_source_identity={}\n", "c".repeat(64));
            assert!(RuntimeReceipt::parse(valid.replace(&field, "").as_bytes(), triple).is_err());
            for bad in [
                "C".repeat(64),
                "g".repeat(64),
                "c".repeat(63),
                "c".repeat(65),
            ] {
                let invalid = valid.replace(&field, &format!("runtime_source_identity={bad}\n"));
                assert!(RuntimeReceipt::parse(invalid.as_bytes(), triple).is_err());
            }
        }
    }

    fn runtime_source_fixture(label: &str) -> jai_test_support::TestRoot {
        let root = jai_test_support::TestRoot::new(label);
        std::fs::create_dir_all(root.join("tools")).unwrap();
        std::fs::create_dir_all(root.join("runtime/src")).unwrap();
        std::fs::write(
            root.join("tools/aarch64-runtime-inputs.txt"),
            "tools/aarch64-runtime-inputs.txt\nCargo.lock\nruntime/src\n",
        )
        .unwrap();
        std::fs::write(root.join("Cargo.lock"), "lock-input-71\n").unwrap();
        std::fs::write(
            root.join("runtime/src/lib.rs"),
            "pub const VALUE: u8 = 43;\n",
        )
        .unwrap();
        root
    }

    #[test]
    fn runtime_source_payload_is_deterministic_and_covers_listed_inputs() {
        let root = runtime_source_fixture("aarch64-runtime-source-hash");
        std::fs::create_dir(root.join("runtime/src/a")).unwrap();
        std::fs::write(root.join("runtime/src/a/空.rs"), "nested").unwrap();
        std::fs::write(root.join("runtime/src/a.rs"), "flat").unwrap();
        let first = runtime_source_payload(root.path()).unwrap();
        let position = |name: &str| {
            first
                .windows(name.len())
                .position(|bytes| bytes == name.as_bytes())
                .unwrap()
        };
        assert!(position("runtime/src/a.rs") < position("runtime/src/a/空.rs"));
        let repeated = runtime_source_payload(root.path()).unwrap();
        assert_eq!(first, repeated);
        std::fs::write(root.join("Cargo.lock"), "lock-input-72\n").unwrap();
        assert_ne!(runtime_source_payload(root.path()).unwrap(), first);
    }

    #[cfg(unix)]
    #[test]
    fn checkout_runtime_receipt_rejects_stale_source_inputs_with_setup_action() {
        let root = runtime_source_fixture("aarch64-runtime-stale-source");
        let directory = root.join("target/aarch64-environment/aarch64-unknown-linux-gnu");
        std::fs::create_dir_all(&directory).unwrap();
        let xxhsum = root.join("tools/xxhsum");
        std::fs::write(
            &xxhsum,
            b"#!/bin/sh\n[ \"$1\" = \"-H3\" ] && [ \"$2\" = \"--tag\" ] && [ \"$3\" = \"-\" ] || exit 41\ncat >/dev/null\nprintf 'XXH3 (stdin) = 1111111111111111\\n'\n",
        )
        .unwrap();
        std::fs::set_permissions(&xxhsum, std::fs::Permissions::from_mode(0o755)).unwrap();
        let error = validate_checkout_hash(root.path(), &directory, "0000000000000000", &xxhsum)
            .unwrap_err();
        assert!(matches!(error, RuntimeEnvironmentError::Stale { .. }));
        validate_checkout_hash(root.path(), &directory, "1111111111111111", &xxhsum).unwrap();
        assert!(
            error.to_string().contains("rerun tools/setup-aarch64.sh"),
            "{error}"
        );
        assert!(
            error.to_string().contains(directory.to_str().unwrap()),
            "{error}"
        );
    }

    #[test]
    fn installed_missing_runtime_names_the_distribution_to_reinstall() {
        let root = jai_test_support::TestRoot::new("aarch64-installed-runtime-missing");
        std::fs::create_dir_all(root.join("bin")).unwrap();
        std::fs::create_dir_all(root.join("modules/Preload")).unwrap();
        std::fs::write(root.join("modules/Preload/module.jai"), b"").unwrap();
        let distribution =
            jai_base::CompilerDistribution::installed(root.path()).expect("installed fixture");
        let error = Aarch64Environment::resolve(&distribution).unwrap_err();
        assert!(matches!(error, RuntimeEnvironmentError::Missing { .. }));
        assert!(
            error.to_string().contains(root.path().to_str().unwrap()),
            "{error}"
        );
        assert!(
            error.to_string().contains("reinstall the compiler"),
            "{error}"
        );
    }
}
