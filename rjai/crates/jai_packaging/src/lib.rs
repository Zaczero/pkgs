#![forbid(unsafe_code)]
//! Typed build-artifact and provider bridge for `tools/stage_dist.py`.
//!
//! Python owns distribution policy and publication. This bridge retains the
//! canonical provider plan until its consumer has terminated.

#[cfg(target_os = "linux")]
mod release;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

use jai_module_libraries::ProviderAbi;
#[cfg(target_os = "linux")]
pub use release::{
    ReleaseArtifact, ReleaseBuild, ReleaseCandidate, stage_hosted_release_candidate,
    stage_release_candidate,
};

pub fn stage_distribution(destination: &Path, compiler: &Path) -> Result<PathBuf, String> {
    stage_distribution_with_tools(destination, compiler, None, None)
}

/// Selected linker, when the caller resolved it before Cargo work.
pub fn stage_distribution_with_tools(
    destination: &Path,
    compiler: &Path,
    lld_source: Option<&Path>,
    archive: Option<&Path>,
) -> Result<PathBuf, String> {
    stage_distribution_with_options(
        destination,
        compiler,
        lld_source,
        archive,
        &ProviderTargetOptions::default(),
    )
}

/// Explicit target inputs for generating and staging bundled provider artifacts.
#[derive(Default)]
pub struct ProviderTargetOptions {
    /// SDK roots matching the receipts by content, keyed by provider ABI.
    /// In development on macOS, supplying the other Mac CPU’s SDK requests
    /// its full provider set from the explicitly supplied build receipts.
    pub sysroots: BTreeMap<jai_module_libraries::ProviderAbi, PathBuf>,
    /// Require the target set for every family in the current provider catalog.
    pub require_catalog_targets: bool,
}

/// Stage with explicit target sysroots and an optional provider-catalog census.
pub fn stage_distribution_with_options(
    destination: &Path,
    compiler: &Path,
    lld_source: Option<&Path>,
    archive: Option<&Path>,
    targets: &ProviderTargetOptions,
) -> Result<PathBuf, String> {
    validate_provider_targets(targets)?;
    let repository = repository_root()?;
    let runtime_output = Path::new(jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH)
        .parent()
        .ok_or_else(|| "runtime support archive has no build output directory".to_owned())?;
    if Path::new(jai_runtime::I128_BUILTINS_ARCHIVE_PATH).parent() != Some(runtime_output) {
        return Err("runtime support archives have different build output directories".into());
    }
    let compiler_distribution = jai_base::CompilerDistribution::from_executable(compiler)?;
    let target_directory =
        jai_module_libraries::Aarch64Environment::target_directory_for(&compiler_distribution);
    let aarch64_runtime = match jai_base::if_present(std::fs::symlink_metadata(&target_directory))
        .map_err(|error| {
        format!(
            "cannot inspect staged AArch64 runtime set {}: {error}",
            target_directory.display()
        )
    })? {
        Some(_) => Some(
            jai_module_libraries::Aarch64Environment::resolve(&compiler_distribution)
                .map_err(|error| error.to_string())?
                .target_directory
                .canonicalize()
                .map_err(|error| {
                    format!(
                        "cannot resolve staged AArch64 runtime set {}: {error}",
                        target_directory.display()
                    )
                })?,
        ),
        None => None,
    };
    let scratch_parent = std::env::temp_dir()
        .canonicalize()
        .map_err(|error| format!("resolve staging scratch parent: {error}"))?;
    let mut receipts = vec![PathBuf::from(jai_native_providers::BUILD_RECEIPT_PATH)];
    if let Some(paths) = std::env::var_os(jai_module_libraries::PROVIDER_RECEIPT_ENV) {
        for path in std::env::split_paths(&paths) {
            if path.as_os_str().is_empty() {
                return Err(format!(
                    "{} contains an empty receipt path",
                    jai_module_libraries::PROVIDER_RECEIPT_ENV
                ));
            }
            receipts.push(path);
        }
    }
    let catalog = Arc::new(
        jai_module_libraries::ProviderCatalog::development(
            &repository.join("modules"),
            &receipts,
            &scratch_parent,
        )
        .map_err(|error| format!("admit native provider receipt: {error}"))?,
    );
    let plan = prepare_providers(
        &catalog,
        compiler,
        &scratch_parent,
        targets,
        RecipeInputs::Development(aarch64_runtime.as_deref()),
        run_generation_command,
    )?;

    let mut command = Command::new(if cfg!(windows) { "python" } else { "python3" });
    command
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .arg(repository.join("tools/stage_dist.py"))
        .arg(destination)
        .arg(&repository)
        .arg(compiler)
        .arg(lld_source.unwrap_or_else(|| Path::new("")))
        .arg(env!("CARGO_STATICLIB_FILE_JAI_RUNTIME_STATICLIB"))
        .arg(runtime_output)
        .arg(plan.transport_path())
        .arg(aarch64_runtime.as_deref().unwrap_or_else(|| Path::new("")));
    if let Some(archive) = archive {
        command.arg(archive);
    }
    // An unavailable wait result cannot establish that the consumer is idle.
    let mut child = command
        .spawn()
        .map_err(|error| format!("cannot start distribution staging child: {error}"))?;
    settle_staging_child(child.wait(), child.id(), || plan.preserve_backing())?;
    Ok(destination.to_path_buf())
}

fn repository_root() -> Result<PathBuf, String> {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .map_err(|error| format!("cannot locate repository root: {error}"))
}

fn validate_provider_targets(targets: &ProviderTargetOptions) -> Result<(), String> {
    for (abi, path) in &targets.sysroots {
        let is_dir = path.is_absolute()
            && jai_base::if_present(std::fs::metadata(path))
                .map_err(|error| {
                    format!(
                        "cannot inspect provider sysroot {}: {error}",
                        path.display()
                    )
                })?
                .is_some_and(|metadata| metadata.is_dir());
        if !is_dir {
            return Err(format!(
                "provider sysroot for {} must be an existing absolute directory: {}",
                abi.canonical_name(),
                path.display()
            ));
        }
    }
    Ok(())
}

/// Development can discover its managed AArch64 SDK. Release recipes only use
/// the caller-authenticated producer SDK for each selected ABI.
enum RecipeInputs<'a> {
    Development(Option<&'a Path>),
    #[cfg(target_os = "linux")]
    Release {
        hosted_only: bool,
    },
}

#[cfg(any(target_os = "linux", all(test, unix)))]
const HOSTED_PROVIDER_ABIS: &[ProviderAbi] =
    &[ProviderAbi::LinuxX86_64Gnu, ProviderAbi::LinuxAarch64Gnu];
const V1_PROVIDER_ABIS: &[ProviderAbi] = &[
    ProviderAbi::LinuxX86_64Gnu,
    ProviderAbi::LinuxAarch64Gnu,
    ProviderAbi::Wasm64,
];

fn required_provider_abis(
    host: ProviderAbi,
    targets: &ProviderTargetOptions,
    inputs: &RecipeInputs<'_>,
    catalog_abis: &[ProviderAbi],
) -> Vec<ProviderAbi> {
    let mut required = if targets.require_catalog_targets {
        catalog_abis.to_vec()
    } else {
        Vec::new()
    };
    // The development host receipt is built into stage-dist. A companion SDK
    // is an explicit request, not permission to silently skip a missing receipt.
    let companion = match (inputs, host) {
        (RecipeInputs::Development(_), ProviderAbi::MacosX86_64) => ProviderAbi::MacosAarch64,
        (RecipeInputs::Development(_), ProviderAbi::MacosAarch64) => ProviderAbi::MacosX86_64,
        _ => return required,
    };
    if targets.sysroots.contains_key(&companion) {
        required.push(companion);
    }
    required
}

fn prepare_providers(
    catalog: &Arc<jai_module_libraries::ProviderCatalog>,
    compiler: &Path,
    scratch_parent: &Path,
    targets: &ProviderTargetOptions,
    recipe_inputs: RecipeInputs<'_>,
    run: impl FnMut(
        &mut Command,
        Duration,
        &str,
    ) -> Result<Output, jai_module_libraries::GenerationRunnerError<std::io::Error>>,
) -> Result<jai_module_libraries::ProviderInstallationPlan, String> {
    let abi = jai_module_libraries::ProviderAbi::current_process()
        .map_err(|error| format!("select installed provider ABI: {error}"))?;
    use jai_module_libraries::ModuleLibraryIdentity as Provider;
    let mut selected = Provider::ALL
        .iter()
        .map(|&provider| (provider, abi))
        .collect::<BTreeSet<_>>();
    let target_abis = match recipe_inputs {
        #[cfg(target_os = "linux")]
        RecipeInputs::Release { .. } if abi == ProviderAbi::LinuxAarch64Gnu => {
            &[ProviderAbi::LinuxAarch64Gnu, ProviderAbi::Wasm64][..]
        },
        #[cfg(target_os = "linux")]
        RecipeInputs::Release { hosted_only: true } => HOSTED_PROVIDER_ABIS,
        _ => V1_PROVIDER_ABIS,
    };
    let required_abis = required_provider_abis(abi, targets, &recipe_inputs, target_abis);
    if !required_abis.is_empty() {
        let available = catalog.available().collect::<BTreeSet<_>>();
        let required = catalog_provider_targets(&available, &required_abis)?;
        for (provider, target) in &required {
            catalog
                .select(
                    *provider,
                    jai_module_libraries::ProviderUse::TargetLink(*target),
                )
                .map_err(|error| {
                    format!(
                        "catalog provider `{}` has no usable {} target artifact: {error}",
                        provider.module_name(),
                        target.canonical_name()
                    )
                })?;
            if *target == abi {
                catalog
                    .select(*provider, jai_module_libraries::ProviderUse::HostLoad)
                    .map_err(|error| {
                        format!(
                            "catalog provider `{}` has no usable host artifact: {error}",
                            provider.module_name()
                        )
                    })?;
            }
        }
        selected.extend(required);
    }
    selected.extend(catalog.available().filter(|(_, abi)| {
        target_abis.contains(abi)
            || (target_abis == V1_PROVIDER_ABIS && *abi == ProviderAbi::Aarch64Freestanding)
    }));
    let wasm_sysroot =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../jai_native_providers/wasm64/sysroot");
    let sysroot = |abi| {
        targets
            .sysroots
            .get(&abi)
            .map(PathBuf::as_path)
            .or_else(|| (abi == ProviderAbi::Wasm64).then_some(wasm_sysroot.as_path()))
    };
    let freetype = selected.iter().filter_map(|&(provider, abi)| {
        (provider == Provider::FreeType).then_some((abi, sysroot(abi)))
    });
    let generated = match recipe_inputs {
        #[cfg(target_os = "linux")]
        RecipeInputs::Release { .. } => catalog.generate_release_bindings(
            freetype.map(|(abi, sdk)| (Provider::FreeType, abi, sdk)),
            compiler,
            scratch_parent,
            run,
        ),
        RecipeInputs::Development(runtime) => {
            let managed = runtime.map(|sdk| sdk.join("sysroot"));
            catalog.generate_development_bindings(
                freetype.map(|(abi, sdk)| {
                    let sdk = if abi == ProviderAbi::LinuxAarch64Gnu {
                        sdk.or(managed.as_deref())
                    } else {
                        sdk
                    };
                    (abi, sdk)
                }),
                compiler,
                scratch_parent,
                run,
            )
        },
    }
    .map_err(|error| format!("generate FreeType bindings: {error}"))?;
    let plan = catalog
        .prepare_installation(&selected, generated, scratch_parent)
        .map_err(|error| format!("prepare provider installation plan: {error}"))?;
    verify_provider_plan(&plan)?;
    Ok(plan)
}

fn catalog_provider_targets(
    available: &BTreeSet<(
        jai_module_libraries::ModuleLibraryIdentity,
        jai_module_libraries::ProviderAbi,
    )>,
    target_abis: &[ProviderAbi],
) -> Result<
    BTreeSet<(
        jai_module_libraries::ModuleLibraryIdentity,
        jai_module_libraries::ProviderAbi,
    )>,
    String,
> {
    use jai_module_libraries::ModuleLibraryIdentity as Provider;
    let mut result = BTreeSet::new();
    for identity in Provider::ALL {
        for &target in target_abis {
            if !available.contains(&(*identity, target)) {
                return Err(format!(
                    "catalog provider `{}` is missing the {} artifact receipt",
                    identity.module_name(),
                    target.canonical_name()
                ));
            }
            result.insert((*identity, target));
        }
    }
    Ok(result)
}

fn run_generation_command(
    command: &mut Command,
    timeout: Duration,
    label: &str,
) -> Result<Output, jai_module_libraries::GenerationRunnerError<std::io::Error>> {
    let replacement = Command::new(command.get_program());
    jai_process::run_command(
        std::mem::replace(command, replacement),
        timeout,
        Duration::from_secs(5),
        label,
    )
    .map_err(|failure| match failure {
        jai_process::CommandFailure::Settled(error) => {
            jai_module_libraries::GenerationRunnerError::Settled(error)
        },
        jai_process::CommandFailure::OutcomeUnknown(error) => {
            jai_module_libraries::GenerationRunnerError::OutcomeUnknown(error)
        },
    })
}

fn settle_staging_child(
    result: std::io::Result<std::process::ExitStatus>,
    pid: u32,
    preserve_backing: impl FnOnce() -> Vec<PathBuf>,
) -> Result<(), String> {
    let status = result.map_err(|error| {
        let retained = preserve_backing();
        format!(
            "distribution staging child {} outcome unavailable: {error}; provider backing retained at {}",
            pid,
            retained
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )
    })?;
    if !status.success() {
        return Err(format!("distribution staging failed with {status}"));
    }
    Ok(())
}

#[cfg(all(test, unix))]
#[allow(clippy::disallowed_methods, reason = "test fixture process assertions")]
mod tests {
    use std::cell::Cell;
    use std::os::unix::process::ExitStatusExt;

    use super::*;

    #[test]
    fn macos_development_requires_the_requested_companion_only() {
        use ProviderAbi::{LinuxX86_64Gnu, MacosAarch64, MacosX86_64};
        let development = RecipeInputs::Development(None);
        for (host, other) in [(MacosX86_64, MacosAarch64), (MacosAarch64, MacosX86_64)] {
            let mut options = ProviderTargetOptions::default();
            options.sysroots.insert(host, "/sdk".into());
            let required = |host, options: &ProviderTargetOptions| {
                required_provider_abis(host, options, &development, V1_PROVIDER_ABIS)
            };
            assert!(required(host, &options).is_empty());
            options.sysroots.insert(other, "/sdk".into());
            let abis = required(host, &options);
            assert_eq!(abis, [other]);
            assert!(catalog_provider_targets(&BTreeSet::new(), &abis).is_err());
            assert!(required(LinuxX86_64Gnu, &options).is_empty());
            options.require_catalog_targets = true;
            assert_eq!(required(LinuxX86_64Gnu, &options), V1_PROVIDER_ABIS);
            assert_eq!(
                required(host, &options),
                [V1_PROVIDER_ABIS, &[other]].concat()
            );
        }
    }

    #[test]
    fn catalog_provider_census_requires_all_bundled_families_for_every_abi() {
        use jai_module_libraries::{ModuleLibraryIdentity as Provider, ProviderAbi as Abi};
        let mut available = BTreeSet::new();
        for &provider in Provider::ALL {
            for abi in [
                Abi::LinuxX86_64Gnu,
                Abi::LinuxAarch64Gnu,
                Abi::Aarch64Freestanding,
                Abi::Wasm64,
            ] {
                available.insert((provider, abi));
            }
        }
        available.remove(&(Provider::StbImageResize, Abi::Wasm64));
        let error = catalog_provider_targets(&available, V1_PROVIDER_ABIS).unwrap_err();
        assert!(
            error.contains(Provider::StbImageResize.module_name()),
            "{error}"
        );
        assert!(error.contains("wasm64"), "{error}");
        available.insert((Provider::StbImageResize, Abi::Wasm64));
        let selected = catalog_provider_targets(&available, V1_PROVIDER_ABIS).unwrap();
        assert_eq!(selected.len(), Provider::ALL.len() * V1_PROVIDER_ABIS.len());
        assert!(!selected.contains(&(Provider::FreeType, Abi::Aarch64Freestanding)));
        let hosted = catalog_provider_targets(&available, HOSTED_PROVIDER_ABIS).unwrap();
        assert_eq!(
            hosted.len(),
            Provider::ALL.len() * HOSTED_PROVIDER_ABIS.len()
        );
        assert!(hosted.iter().all(|(_, abi)| abi.supports_shared_objects()));
        available.remove(&(Provider::FreeType, Abi::LinuxAarch64Gnu));
        let error = catalog_provider_targets(&available, HOSTED_PROVIDER_ABIS).unwrap_err();
        assert!(error.contains("linux-aarch64-gnu"), "{error}");
    }

    #[test]
    fn unavailable_child_outcome_preserves_input_backing_and_cause() {
        let retained = Cell::new(false);
        let error = settle_staging_child(
            Err(std::io::Error::other("injected wait evidence unavailable")),
            42,
            || {
                retained.set(true);
                vec![PathBuf::from("/frozen/provider-inputs")]
            },
        )
        .unwrap_err();
        assert!(retained.get());
        assert!(error.contains("child 42 outcome unavailable"));
        assert!(error.contains("injected wait evidence unavailable"));
        assert!(error.contains("/frozen/provider-inputs"));
    }

    #[test]
    fn terminal_child_failure_does_not_retain_unused_input_backing() {
        let error =
            settle_staging_child(Ok(std::process::ExitStatus::from_raw(7 << 8)), 42, || {
                panic!("terminal child has relinquished its inputs")
            })
            .unwrap_err();
        assert!(error.contains("distribution staging failed"));
    }

    #[test]
    fn provider_generation_deadline_terminates_and_reaps_the_child() {
        let root = jai_test_support::TestRoot::new("provider-generation-deadline");
        let pid_file = root.path().join("pid");
        let mut command = Command::new("python3");
        command.args([
            "-c",
            r#"
import os,signal,sys
r,w=os.pipe()
pid=os.fork()
if pid == 0:
    os.close(r)
    os.write(w,b'ready')
    os.close(w)
    signal.pause()
else:
    os.close(w)
    assert os.read(r,5)==b'ready'
    os.close(r)
    open(sys.argv[1],'w').write(str(os.getpid())+' '+str(pid))
    signal.pause()
"#,
        ]);
        command.arg(&pid_file);
        let error =
            run_generation_command(&mut command, Duration::from_secs(2), "test").unwrap_err();
        assert!(matches!(
            error,
            jai_module_libraries::GenerationRunnerError::OutcomeUnknown(error)
                if matches!(
                    error.get_ref().and_then(|cause| cause.downcast_ref::<jai_process::NativeChildFailure>()).map(|failure| failure.cause()),
                    Some(jai_process::NativeChildCause::TimedOut { .. })
                )
        ));
        let pids = std::fs::read_to_string(pid_file).expect("child reached its suspended state");
        assert_eq!(pids.split_whitespace().count(), 2);
        for pid in pids.split_whitespace() {
            assert!(
                !Path::new("/proc").join(pid).exists(),
                "process {pid} was not reaped"
            );
        }
    }

    #[test]
    fn unstarted_generator_failure_is_settled() {
        let root = jai_test_support::TestRoot::new("missing-provider-generator");
        let mut command = Command::new(root.path().join("missing-compiler"));
        let error =
            run_generation_command(&mut command, Duration::from_secs(10), "missing").unwrap_err();
        let jai_module_libraries::GenerationRunnerError::Settled(error) = error else {
            panic!("an unstarted command cannot retain nested tool backing");
        };
        assert_eq!(
            error
                .get_ref()
                .and_then(|cause| cause.downcast_ref::<jai_process::NativeChildFailure>())
                .and_then(|failure| failure.io_error_kind()),
            Some(std::io::ErrorKind::NotFound),
        );
    }

    #[test]
    fn failed_generator_status_does_not_certify_nested_tool_settlement() {
        let mut command = Command::new("python3");
        command.args([
            "-c",
            "import sys; sys.stderr.write('link outcome unavailable'); sys.exit(1)",
        ]);
        let error =
            run_generation_command(&mut command, Duration::from_secs(10), "failed-compiler")
                .unwrap_err();
        let jai_module_libraries::GenerationRunnerError::OutcomeUnknown(error) = error else {
            panic!("a compiler failure status was mistaken for nested-tool settlement");
        };
        assert!(error.to_string().contains("link outcome unavailable"));
    }

    #[test]
    fn provider_generation_signal_retains_unknown_nested_tool_outcomes() {
        let mut command = Command::new("python3");
        command.args([
            "-c",
            "import os,signal; os.kill(os.getpid(),signal.SIGTERM)",
        ]);
        let error =
            run_generation_command(&mut command, Duration::from_secs(10), "signal").unwrap_err();
        assert!(matches!(
            error,
            jai_module_libraries::GenerationRunnerError::OutcomeUnknown(_)
        ));
    }

    #[test]
    fn provider_generation_drains_both_saturated_output_pipes() {
        let mut command = Command::new("python3");
        command.args([
            "-c",
            "import os; os.write(1,b'a'*262144); os.write(2,b'b'*262144)",
        ]);
        let output =
            run_generation_command(&mut command, Duration::from_secs(10), "duplex").unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, vec![b'a'; 262144]);
        assert_eq!(output.stderr, vec![b'b'; 262144]);
    }

    #[test]
    fn provider_generation_reaps_descendant_retaining_output_pipes() {
        let mut command = Command::new("python3");
        command.args([
            "-c",
            r#"
import os,signal
r,w=os.pipe()
pid=os.fork()
if pid == 0:
    os.close(r)
    os.write(w,b'ready')
    os.close(w)
    signal.pause()
else:
    os.close(w)
    assert os.read(r,5)==b'ready'
    os.close(r)
    os.write(1,str(pid).encode())
"#,
        ]);
        let output =
            run_generation_command(&mut command, Duration::from_secs(10), "descendant").unwrap();
        assert!(output.status.success());
        let pid = String::from_utf8(output.stdout).unwrap();
        assert!(!pid.is_empty(), "descendant readiness was not observed");
        assert!(
            !Path::new("/proc").join(pid).exists(),
            "descendant was not reaped"
        );
    }
}

fn verify_provider_plan(
    plan: &jai_module_libraries::ProviderInstallationPlan,
) -> Result<(), String> {
    let mut buffer = [0_u8; 128 * 1024];
    for file in plan.files() {
        let source = file.source_path();
        let metadata = std::fs::symlink_metadata(source).map_err(|error| {
            format!(
                "inspect frozen provider source {}: {error}",
                source.display()
            )
        })?;
        if !metadata.file_type().is_file() {
            return Err(format!(
                "frozen provider source is not a regular file: {}",
                source.display()
            ));
        }
        let mut input = File::open(source).map_err(|error| {
            format!("open frozen provider source {}: {error}", source.display())
        })?;
        let mut hasher = blake3::Hasher::new();
        loop {
            let read = input.read(&mut buffer).map_err(|error| {
                format!("read frozen provider source {}: {error}", source.display())
            })?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        if hasher.finalize().as_bytes() != &file.installed_identity().blake3 {
            return Err(format!(
                "frozen provider source digest mismatch at {}",
                file.installed_identity().relative_path.display()
            ));
        }
    }
    Ok(())
}
