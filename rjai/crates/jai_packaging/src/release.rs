//! Private release-candidate orchestration. Python lends the installed bootstrap
//! to Rust and consumes the existing provider plan in the same admission.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use jai_module_libraries::{GenerationRunnerError, ProviderCatalog, ProviderInstallationPlan};

use super::{
    ProviderTargetOptions, RecipeInputs, prepare_providers, repository_root,
    run_generation_command, validate_provider_targets,
};

const ADMISSION_BOUND: Duration = Duration::from_secs(600);
// Bounds the complete admission, known serial recipes and final publication.
const CHILD_BOUND: Duration = Duration::from_secs(10_800);
const PUBLICATION_BOUND: Duration = Duration::from_secs(900);
const CLEANUP_BOUND: Duration = Duration::from_secs(5);
const MAX_PATH: u64 = 4096;

/// Exact pathname and SHA-256 from the trusted, same-build Cargo capture.
pub struct ReleaseArtifact {
    pub path: PathBuf,
    pub sha256: [u8; 32],
}

/// The guarded static compiler and its target-qualified runtime artifact trio.
pub struct ReleaseBuild {
    pub compiler: ReleaseArtifact,
    pub runtime: ReleaseArtifact,
    pub foreign_support: ReleaseArtifact,
    pub i128_builtins: ReleaseArtifact,
}

/// Immutable inputs for a private release candidate. No input is selected by
/// Cargo profile or ambient tool/provider overrides. Keep caller-owned inputs
/// alive through this operation and any reported unresolved child custody.
pub struct ReleaseCandidate {
    pub build: ReleaseBuild,
    pub python: PathBuf,
    /// The explicit host SDK compiler (or its admitted SDK launcher) for CRT queries.
    pub host_cc: PathBuf,
    pub llvm_root: PathBuf,
    pub clang_notice: PathBuf,
    pub llvm_notice: PathBuf,
    /// Immutable same-build third-party notices and covered sources.
    pub notices: PathBuf,
    /// Hosted cross runtime, required on x64 and absent on native ARM64.
    pub aarch64_runtime: Option<PathBuf>,
    pub lld: PathBuf,
    pub llvm_ar: PathBuf,
    pub readelf: PathBuf,
    pub provider_receipts: Vec<PathBuf>,
    /// SDK roots matching the selected provider receipts by content.
    pub provider_sysroots: BTreeMap<jai_module_libraries::ProviderAbi, PathBuf>,
    pub scratch_parent: PathBuf,
    pub source_date_epoch: u32,
}

/// Assemble a private candidate for qualification, not a publishable release.
/// Require the full bundled provider target census before generating bindings;
/// external project libraries and host debuggers are not release inputs.
pub fn stage_release_candidate(
    inputs: &ReleaseCandidate,
    destination: &Path,
    archive: Option<&Path>,
) -> Result<PathBuf, String> {
    stage_candidate(inputs, destination, archive, false)
}

/// Stage for three-target runtime qualification with only the hosted Linux
/// provider ABIs. This does not qualify the full release provider closure.
pub fn stage_hosted_release_candidate(
    inputs: &ReleaseCandidate,
    destination: &Path,
    archive: Option<&Path>,
) -> Result<PathBuf, String> {
    stage_candidate(inputs, destination, archive, true)
}

fn stage_candidate(
    inputs: &ReleaseCandidate,
    destination: &Path,
    archive: Option<&Path>,
    hosted_only: bool,
) -> Result<PathBuf, String> {
    if cfg!(target_arch = "aarch64") {
        if inputs.aarch64_runtime.is_some() || hosted_only {
            return Err("--aarch64-runtime and --hosted-providers are for x64 hosts only".into());
        }
    } else if inputs.aarch64_runtime.is_none() {
        return Err("missing --aarch64-runtime".into());
    }
    if !inputs.python.is_absolute()
        || !inputs.host_cc.is_absolute()
        || !jai_base::if_present(std::fs::metadata(&inputs.host_cc))
            .map_err(|error| {
                format!(
                    "cannot inspect host C compiler {}: {error}",
                    inputs.host_cc.display()
                )
            })?
            .is_some_and(|metadata| metadata.is_file())
        || !inputs.scratch_parent.is_absolute()
        || !jai_base::if_present(std::fs::metadata(&inputs.scratch_parent))
            .map_err(|error| {
                format!(
                    "cannot inspect scratch parent {}: {error}",
                    inputs.scratch_parent.display()
                )
            })?
            .is_some_and(|metadata| metadata.is_dir())
        || inputs.provider_receipts.is_empty()
        || inputs
            .provider_receipts
            .iter()
            .any(|path| !path.is_absolute())
    {
        return Err(
            "release requires explicit Python, host C compiler, scratch and provider receipt paths"
                .into(),
        );
    }
    let targets = ProviderTargetOptions {
        sysroots: inputs.provider_sysroots.clone(),
        require_catalog_targets: true,
    };
    validate_provider_targets(&targets)?;
    let repository = repository_root()?;
    let scratch = inputs
        .scratch_parent
        .canonicalize()
        .map_err(|error| format!("resolve release scratch parent: {error}"))?;
    let mut command = Command::new(&inputs.python);
    command
        .env_clear()
        .env("LC_ALL", "C")
        .env("TMPDIR", &scratch)
        .env("SOURCE_DATE_EPOCH", inputs.source_date_epoch.to_string())
        .arg("-IB")
        .arg(repository.join("tools/stage_dist.py"))
        .arg("--release-child")
        .arg(&repository)
        .arg(destination)
        .arg(archive.unwrap_or_else(|| Path::new("")));
    for artifact in [
        &inputs.build.compiler,
        &inputs.build.runtime,
        &inputs.build.foreign_support,
        &inputs.build.i128_builtins,
    ] {
        use std::fmt::Write as _;
        let mut digest = String::with_capacity(64);
        for byte in artifact.sha256 {
            write!(digest, "{byte:02x}").expect("writing a string cannot fail");
        }
        command.arg(&artifact.path).arg(digest);
    }
    command.args([
        inputs.llvm_root.as_path(),
        &inputs.clang_notice,
        &inputs.llvm_notice,
        &inputs.notices,
        inputs
            .aarch64_runtime
            .as_deref()
            .unwrap_or_else(|| Path::new("")),
        &inputs.lld,
        &inputs.llvm_ar,
        &inputs.readelf,
    ]);
    exchange(command, |bootstrap, unknown| {
        let home = bootstrap
            .compiler
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| "release admission returned an invalid compiler path".to_owned())?;
        let catalog = ProviderCatalog::development(
            &home.join("modules"),
            &inputs.provider_receipts,
            &scratch,
        )
        .and_then(|catalog| {
            catalog.with_installed_generator(
                bootstrap.compiler.clone(),
                bootstrap.parser,
                bootstrap.resources,
                inputs.host_cc.clone(),
            )
        })
        .map_err(|error| format!("admit release provider receipts: {error}"))?;
        prepare_providers(
            &Arc::new(catalog),
            &bootstrap.compiler,
            &scratch,
            &targets,
            RecipeInputs::Release { hosted_only },
            |command, bounds, label| {
                let result = run_generation_command(command, bounds, label);
                if matches!(result, Err(GenerationRunnerError::OutcomeUnknown(_))) {
                    unknown.set(true);
                }
                result
            },
        )
    })?;
    Ok(destination.to_path_buf())
}

/// Ready is a borrow, not a publication result. Its containing directory is
/// retained by the child if the borrower cannot explicitly settle.
struct Bootstrap {
    compiler: PathBuf,
    parser: PathBuf,
    resources: PathBuf,
}

fn receive_ready(channel: &mut impl BufRead) -> io::Result<Bootstrap> {
    fn line(channel: &mut impl BufRead) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        channel.take(MAX_PATH + 1).read_until(b'\n', &mut bytes)?;
        if bytes.pop() != Some(b'\n') || bytes.contains(&0) {
            return Err(io::Error::other(
                "invalid or incomplete release control frame",
            ));
        }
        Ok(bytes)
    }
    fn path(channel: &mut impl BufRead) -> io::Result<PathBuf> {
        let path = PathBuf::from(OsString::from_vec(line(channel)?));
        if !path.is_absolute() {
            return Err(io::Error::other("release control path is not absolute"));
        }
        Ok(path)
    }
    if line(channel)? != b"ready" {
        return Err(io::Error::other("release publisher did not send ready"));
    }
    Ok(Bootstrap {
        compiler: path(channel)?,
        parser: path(channel)?,
        resources: path(channel)?,
    })
}

fn request(channel: &mut impl Write, transport: &Path) -> io::Result<()> {
    let bytes = transport.as_os_str().as_encoded_bytes();
    if !transport.is_absolute() || bytes.len() as u64 > MAX_PATH || bytes.contains(&b'\n') {
        return Err(io::Error::other("invalid release provider transport path"));
    }
    channel.write_all(b"publish ")?;
    channel.write_all(bytes)?;
    channel.write_all(b"\n")
}

fn exchange(
    mut command: Command,
    prepare: impl FnOnce(Bootstrap, &Cell<bool>) -> Result<ProviderInstallationPlan, String>,
) -> Result<(), String> {
    let (peer, child_socket) = UnixStream::pair().map_err(|error| error.to_string())?;
    peer.set_read_timeout(Some(ADMISSION_BOUND))
        .map_err(|error| error.to_string())?;
    peer.set_write_timeout(Some(CLEANUP_BOUND))
        .map_err(|error| error.to_string())?;
    command
        .stdin(Stdio::from(OwnedFd::from(child_socket)))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = jai_process::spawn_native_child(&mut command)
        .map_err(|error| format!("start release publisher: {error}"))?;
    // Command owns another copy of the child socket until dropped.
    drop(command);
    let (sender, completion) = mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("release-publisher-lifecycle".into())
        .spawn(move || {
            drop(sender.send(jai_process::run_child_with_timeout_named(
                child,
                CHILD_BOUND,
                "release-publisher",
            )));
        })
        .map_err(|error| format!("supervise release publisher: {error}"))?;
    let mut reader = BufReader::new(peer);
    let unknown = Cell::new(false);
    let prepared = receive_ready(&mut reader)
        .map_err(|error| format!("release bootstrap not ready: {error}"))
        .and_then(|bootstrap| prepare(bootstrap, &unknown));
    let transfer = match &prepared {
        Ok(plan) => request(reader.get_mut(), plan.transport_path()),
        Err(_) if unknown.get() => reader.get_mut().write_all(b"preserve\n"),
        Err(_) => reader.get_mut().write_all(b"abort\n"),
    };
    drop(reader);
    let settlement_bound = if prepared.is_ok() && transfer.is_ok() {
        PUBLICATION_BOUND
    } else {
        CLEANUP_BOUND
    };
    match completion.recv_timeout(settlement_bound) {
        Ok(Ok(output)) if output.status.success() => {
            if unknown.get() {
                eprint!("{}", String::from_utf8_lossy(&output.stderr));
            }
        },
        // The Python publisher only starts synchronous tools in its own
        // process group. A captured exit includes successful group cleanup;
        // unlike a native generator, it cannot leave detached tool owners.
        Ok(Ok(output)) => {
            return Err(with_preparation_error(
                &prepared,
                format!(
                    "release publisher exited with {}\n{}{}",
                    output.status,
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr),
                ),
            ));
        },
        unavailable => {
            let error = match unavailable {
                Ok(Err(error)) => format!("release publisher outcome unavailable: {error}"),
                Err(error) => format!("release publisher did not settle: {error}"),
                Ok(Ok(_)) => unreachable!("captured status handled above"),
            };
            return Err(match prepared {
                Ok(plan) => format!(
                    "{error}; provider backing retained at {:?}",
                    plan.preserve_backing()
                ),
                Err(preparation) => format!("{preparation}; {error}"),
            });
        },
    }
    prepared?;
    transfer.map_err(|error| format!("transfer release provider plan: {error}"))
}

fn with_preparation_error<T>(preparation: &Result<T, String>, error: String) -> String {
    match preparation {
        Ok(_) => error,
        Err(preparation) => format!("{preparation}; {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_child_gets_abort_only_when_the_borrow_is_settled() {
        for (unknown_outcome, expected) in [(false, "abort"), (true, "preserve")] {
            let mut command = Command::new("python3");
            command.args([
                "-c",
                r#"
import os, socket, sys
with socket.socket(fileno=os.dup(0)) as control:
    control.settimeout(5)
    control.sendall(b'ready\n/private/bin/jai\n/private/parser\n/private/headers\n')
    with control.makefile('rb') as protocol:
        request = protocol.readline()
        if request != sys.argv[1].encode() + b'\n':
            sys.exit(f'unexpected disposition: {request!r}')
"#,
                expected,
            ]);
            let error = exchange(command, |bootstrap, unknown| {
                assert_eq!(bootstrap.compiler, Path::new("/private/bin/jai"));
                assert_eq!(bootstrap.parser, Path::new("/private/parser"));
                assert_eq!(bootstrap.resources, Path::new("/private/headers"));
                unknown.set(unknown_outcome);
                Err("provider generation did not finish".to_owned())
            })
            .unwrap_err();
            assert_eq!(error, "provider generation did not finish");
        }
    }

    #[test]
    fn release_child_controlled_failure_after_transfer_releases_provider_backing() {
        let root = jai_test_support::TestRoot::new("settled-release-publisher");
        let modules = root.path().join("modules");
        std::fs::create_dir(&modules).unwrap();
        let catalog = Arc::new(ProviderCatalog::development(&modules, &[], root.path()).unwrap());
        let plan = catalog
            .prepare_installation(&Default::default(), Vec::new(), root.path())
            .unwrap();
        let transport = plan.transport_path().to_owned();
        let mut command = Command::new("python3");
        command
            .args([
                "-c",
                r#"
import os, socket, sys
with socket.socket(fileno=os.dup(0)) as control:
    control.settimeout(5)
    control.sendall(b'ready\n/private/bin/jai\n/private/parser\n/private/headers\n')
    with control.makefile('rb') as protocol:
        request = protocol.readline()
    assert request == b'publish ' + os.fsencode(sys.argv[1]) + b'\n'
    assert os.path.isfile(sys.argv[1])
    sys.exit('publisher rejected the destination')
"#,
            ])
            .arg(&transport);
        let error = exchange(command, |_, _| Ok(plan)).unwrap_err();
        assert!(
            error.contains("publisher rejected the destination"),
            "{error}"
        );
        assert!(
            !transport.try_exists().expect("inspect removed transport"),
            "transport should be removed after failure"
        );
    }

    #[test]
    fn release_child_failure_before_ready_never_invokes_generation() {
        let mut command = Command::new("python3");
        command.args(["-c", "import sys; sys.exit('missing admitted parser')"]);
        let error = exchange(command, |_, _| panic!("never borrowed a bootstrap")).unwrap_err();
        assert!(
            error.contains("not ready") && error.contains("missing admitted parser"),
            "{error}"
        );
    }
}
