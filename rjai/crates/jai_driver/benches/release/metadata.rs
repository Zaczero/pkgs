//! Per-run source, artifact, host, toolchain, and layout identity.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

use object::Object;
use serde_json::{Map, Value, json};

use super::cli::Config;
use super::repository_root;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ArtifactIdentity {
    pub(crate) path: PathBuf,
    pub(crate) blake3: String,
    pub(crate) build_id: Option<String>,
    pub(crate) build_id_reason: Option<String>,
}

impl ArtifactIdentity {
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "path": self.path.display().to_string(),
            "path_bytes": hex_bytes(self.path.as_os_str().as_encoded_bytes()),
            "blake3": self.blake3.as_str(),
            "build_id": self.build_id.as_deref(),
            "build_id_reason": self.build_id_reason.as_deref(),
        })
    }
}

pub(crate) struct RunMetadata {
    pub(crate) values: Map<String, Value>,
    pub(crate) compiler_identity: Option<ArtifactIdentity>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SourceState {
    Clean,
    Dirty { patch_blake3: String },
    Unknown { reason: String },
}

impl SourceState {
    fn dirty_flag(&self) -> Option<bool> {
        match self {
            Self::Clean => Some(false),
            Self::Dirty { .. } => Some(true),
            Self::Unknown { .. } => None,
        }
    }

    fn to_value(&self) -> Value {
        match self {
            Self::Clean => json!({ "state": "clean" }),
            Self::Dirty { patch_blake3 } => {
                json!({ "state": "dirty", "patch_blake3": patch_blake3 })
            },
            Self::Unknown { reason } => json!({ "state": "unknown", "reason": reason }),
        }
    }
}

pub(crate) fn run_metadata(config: &Config) -> Result<RunMetadata, String> {
    let revision = git_revision();
    let source_state = git_working_tree_state();
    let benchmark_executable = env::current_exe()
        .map_err(|error| format!("cannot determine benchmark executable: {error}"))?;
    let benchmark_identity = artifact_identity(&benchmark_executable)?;
    let compiler_identity = config
        .compiler_executable
        .as_deref()
        .map(artifact_identity)
        .transpose()?;
    let lockfile_hash = hash_file(&repository_root().join("Cargo.lock"));
    let affinity = read_trimmed("/proc/self/status").and_then(|status| {
        status
            .lines()
            .find(|line| line.starts_with("Cpus_allowed_list:"))
            .map(|line| {
                line.trim_start_matches("Cpus_allowed_list:")
                    .trim()
                    .to_owned()
            })
    });
    let mut metadata = Map::new();
    metadata.insert("revision".into(), json!(revision.0));
    metadata.insert("revision_reason".into(), json!(revision.1));
    metadata.insert("dirty".into(), json!(source_state.dirty_flag()));
    metadata.insert("source_state".into(), source_state.to_value());
    metadata.insert(
        "cargo_lock_blake3".into(),
        json!(lockfile_hash.as_ref().ok()),
    );
    metadata.insert(
        "cargo_lock_hash_reason".into(),
        json!(lockfile_hash.as_ref().err()),
    );
    metadata.insert(
        "side".into(),
        json!(env::var("JAI_BENCH_SIDE").unwrap_or_else(|_| "current".into())),
    );
    metadata.insert(
        "benchmark_artifact".into(),
        json!(benchmark_identity.path.display().to_string()),
    );
    metadata.insert(
        "benchmark_artifact_identity".into(),
        benchmark_identity.to_value(),
    );
    metadata.insert("compiler".into(), json!(jai_base::COMPILER_NAME));
    metadata.insert(
        "compiler_version".into(),
        json!(jai_base::compiler_version_number()),
    );
    metadata.insert(
        "compiler_build_date".into(),
        json!(jai_base::COMPILER_BUILD_DATE_UTC),
    );
    metadata.insert(
        "compiler_executable".into(),
        compiler_identity
            .as_ref()
            .map_or(Value::Null, ArtifactIdentity::to_value),
    );
    metadata.insert(
        "profile".into(),
        json!(env::var("JAI_BENCH_PROFILE").unwrap_or_else(|_| "release".into())),
    );
    metadata.insert(
        "target".into(),
        json!(env::var("JAI_TARGET_TRIPLE").unwrap_or_else(|_| format!(
            "{}-{}",
            env::consts::ARCH,
            env::consts::OS
        ))),
    );
    metadata.insert(
        "process_state".into(),
        json!(env::var("JAI_BENCH_PROCESS_STATE").unwrap_or_else(|_| "cold".into())),
    );
    metadata.insert(
        "storage_state".into(),
        json!(env::var("JAI_BENCH_STORAGE_STATE").unwrap_or_else(|_| "unknown".into())),
    );
    metadata.insert(
        "kernel".into(),
        json!(read_trimmed("/proc/sys/kernel/osrelease")),
    );
    metadata.insert(
        "microcode".into(),
        json!(read_trimmed("/sys/devices/system/cpu/microcode/version")),
    );
    metadata.insert("affinity".into(), json!(affinity));
    metadata.insert(
        "environment_padding_bytes".into(),
        json!(config.env_padding),
    );
    metadata.insert("layouts".into(), json!(&config.layouts));
    metadata.insert(
        "storage_root".into(),
        json!(config.output_dir.display().to_string()),
    );
    Ok(RunMetadata {
        values: metadata,
        compiler_identity,
    })
}

pub(crate) fn artifact_identity(path: &Path) -> Result<ArtifactIdentity, String> {
    let path = fs::canonicalize(path)
        .map_err(|error| format!("cannot resolve artifact {}: {error}", path.display()))?;
    let bytes = fs::read(&path)
        .map_err(|error| format!("cannot read artifact {}: {error}", path.display()))?;
    let (build_id, build_id_reason) = match object::File::parse(bytes.as_slice()) {
        Ok(file) => match file.build_id() {
            Ok(Some(build_id)) => (Some(hex_bytes(build_id)), None),
            Ok(None) => (None, Some("artifact has no embedded build ID".into())),
            Err(error) => (
                None,
                Some(format!("cannot read artifact build ID: {error}")),
            ),
        },
        Err(error) => (
            None,
            Some(format!("artifact has no readable object build ID: {error}")),
        ),
    };
    Ok(ArtifactIdentity {
        path,
        blake3: blake3::hash(&bytes).to_hex().to_string(),
        build_id,
        build_id_reason,
    })
}

pub(crate) fn require_matching_executable_identity(
    expected: &ArtifactIdentity,
    actual: &ArtifactIdentity,
) -> Result<(), String> {
    if expected == actual {
        Ok(())
    } else {
        Err(format!(
            "compiler executable identity changed: expected {} ({}), found {} ({})",
            expected.path.display(),
            expected.blake3,
            actual.path.display(),
            actual.blake3
        ))
    }
}

fn git_revision() -> (Option<String>, Option<String>) {
    match git_output(&["rev-parse", "HEAD"]) {
        Ok(output) => match String::from_utf8(output) {
            Ok(revision) => (Some(revision.trim().to_owned()), None),
            Err(error) => (None, Some(format!("git revision is not UTF-8: {error}"))),
        },
        Err(error) => (None, Some(error)),
    }
}

fn git_working_tree_state() -> SourceState {
    state_from_status(
        git_output(&[
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ]),
        &repository_root(),
    )
}

fn state_from_status(status: Result<Vec<u8>, String>, root: &Path) -> SourceState {
    let status = match status {
        Ok(status) => status,
        Err(reason) => return SourceState::Unknown { reason },
    };
    if status.is_empty() {
        return SourceState::Clean;
    }

    let diff = match git_output(&["diff", "--binary", "--ignore-submodules=none", "HEAD", "--"]) {
        Ok(diff) => diff,
        Err(reason) => return SourceState::Unknown { reason },
    };
    if diff
        .windows(b"-dirty".len())
        .any(|window| window == b"-dirty")
    {
        return SourceState::Unknown {
            reason:
                "a modified submodule is reported, but its contents are outside the top-level diff"
                    .into(),
        };
    }
    let untracked = match git_output(&["ls-files", "--others", "--exclude-standard", "-z"]) {
        Ok(untracked) => untracked,
        Err(reason) => return SourceState::Unknown { reason },
    };
    match dirty_patch_digest(root, &status, &diff, &untracked) {
        Ok(patch_blake3) => SourceState::Dirty { patch_blake3 },
        Err(reason) => SourceState::Unknown { reason },
    }
}

fn dirty_patch_digest(
    root: &Path,
    status: &[u8],
    diff: &[u8],
    untracked: &[u8],
) -> Result<String, String> {
    let mut hasher = blake3::Hasher::new();
    hash_component(&mut hasher, b"jai-release-benchmark-dirty-patch-v1");
    hash_component(&mut hasher, status);
    hash_component(&mut hasher, diff);

    for path_bytes in untracked
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
    {
        let relative = path_from_git_bytes(path_bytes);
        let full_path = root.join(&relative);
        let metadata = fs::symlink_metadata(&full_path).map_err(|error| {
            format!(
                "cannot inspect untracked source {}: {error}",
                full_path.display()
            )
        })?;
        hash_component(&mut hasher, path_bytes);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            hasher.update(&(metadata.permissions().mode() & 0o7777).to_le_bytes());
        }
        if metadata.file_type().is_symlink() {
            hasher.update(b"symlink");
            let target = fs::read_link(&full_path).map_err(|error| {
                format!(
                    "cannot read untracked symlink {}: {error}",
                    full_path.display()
                )
            })?;
            hash_component(&mut hasher, target.as_os_str().as_encoded_bytes());
        } else if metadata.is_file() {
            hasher.update(b"file");
            let contents = fs::read(&full_path).map_err(|error| {
                format!(
                    "cannot read untracked source {}: {error}",
                    full_path.display()
                )
            })?;
            hash_component(&mut hasher, &contents);
        } else {
            return Err(format!(
                "untracked source {} is not a regular file or symlink",
                full_path.display()
            ));
        }
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn hash_component(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

#[cfg(unix)]
fn path_from_git_bytes(bytes: &[u8]) -> PathBuf {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    PathBuf::from(OsStr::from_bytes(bytes))
}

#[cfg(not(unix))]
fn path_from_git_bytes(bytes: &[u8]) -> PathBuf {
    PathBuf::from(String::from_utf8_lossy(bytes).into_owned())
}

fn git_output(arguments: &[&str]) -> Result<Vec<u8>, String> {
    let root = repository_root();
    let root = root
        .to_str()
        .ok_or_else(|| format!("repository path is not UTF-8: {}", root.display()))?;
    let output = Command::new("git")
        .args(["-C", root])
        .args(arguments)
        .output()
        .map_err(|error| format!("cannot run git {}: {error}", arguments.join(" ")))?;
    if output.status.success() {
        Ok(output.stdout)
    } else {
        Err(format!(
            "git {} failed with {}: {}",
            arguments.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

fn hash_file(path: &Path) -> Result<String, String> {
    fs::read(path)
        .map(|bytes| blake3::hash(&bytes).to_hex().to_string())
        .map_err(|error| format!("cannot hash {}: {error}", path.display()))
}

fn hex_bytes(bytes: &[u8]) -> String {
    let mut value = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        write!(value, "{byte:02x}").expect("writing to a String cannot fail");
    }
    value
}

fn read_trimmed(path: &str) -> Option<String> {
    fs::read_to_string(path)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

#[cfg(test)]
#[path = "../../tests/release_controls/metadata.rs"]
mod tests;
