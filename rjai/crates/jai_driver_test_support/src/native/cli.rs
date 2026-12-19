//! Compile and run through the executable supplied by the test target.

use std::path::Path;
use std::process::{Command, ExitStatus};
use std::time::Duration;

use super::capture::{NativeChildFailure, run_command_builder_with_timeout};
use super::modules_root;

pub const NATIVE_CHILD_TIMEOUT: Duration = Duration::from_secs(300);

pub(super) fn status_code(status: ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;

    status
        .code()
        .or_else(|| status.signal().map(|signal| 128 + signal))
        .expect("a finished process has an exit code or a signal")
}

#[derive(Debug, PartialEq, Eq)]
pub struct NativeProgramOutput {
    pub status: i32,
    pub stdout: String,
    pub stderr: String,
}

impl NativeProgramOutput {
    pub fn into_tuple(self) -> (i32, String, String) {
        (self.status, self.stdout, self.stderr)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum JaiBuildAndRunResult {
    BuildFailed(NativeProgramOutput),
    Ran(NativeProgramOutput),
}

impl JaiBuildAndRunResult {
    pub fn expect_ran(self) -> NativeProgramOutput {
        match self {
            Self::Ran(output) => output,
            Self::BuildFailed(output) => panic!(
                "expected Jai program to run, but build failed with status {}:\nstdout:\n{}\nstderr:\n{}",
                output.status, output.stdout, output.stderr
            ),
        }
    }

    pub fn expect_build_failed(self) -> NativeProgramOutput {
        match self {
            Self::BuildFailed(output) => output,
            Self::Ran(output) => panic!(
                "expected Jai build to fail, but program ran with status {}:\nstdout:\n{}\nstderr:\n{}",
                output.status, output.stdout, output.stderr
            ),
        }
    }
}

/// Writes `source` as `main.jai` under `root`, builds it through the `jai`
/// CLI with report output quieted, and runs the executable. The result records
/// whether the build failed or the native program ran. A signal death reports
/// as `128 + signal`, the shell convention, so a crash stays distinguishable
/// from an ordinary exit status.
pub fn jai_build_and_run(jai: &Path, root: &Path, source: &str) -> JaiBuildAndRunResult {
    jai_build_and_run_with_timeout(jai, root, source, NATIVE_CHILD_TIMEOUT)
}

/// Builds and runs `source` with a caller-provided timeout for each native child.
pub fn jai_build_and_run_with_timeout(
    jai: &Path,
    root: &Path,
    source: &str,
    timeout: Duration,
) -> JaiBuildAndRunResult {
    std::fs::write(root.join("main.jai"), source).expect("write main.jai");
    let build = run_command_builder_with_timeout(
        Command::new(jai)
            .current_dir(root)
            .args(["build", "main.jai", "-quiet", "-import_dir"])
            .arg(modules_root())
            .env(
                jai_module_libraries::PROVIDER_RECEIPT_ENV,
                jai_native_providers::BUILD_RECEIPT_PATH,
            ),
        timeout,
        "jai-build",
    )
    .expect("spawn jai build");
    if !build.status.success() {
        return JaiBuildAndRunResult::BuildFailed(NativeProgramOutput {
            status: status_code(build.status),
            stdout: String::from_utf8_lossy(&build.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&build.stderr).into_owned(),
        });
    }
    let distribution = jai_base::CompilerDistribution::from_executable(jai)
        .unwrap_or_else(|error| panic!("compiler distribution for {}: {error}", jai.display()));
    let run = run_command_builder_with_timeout(
        jai_link::execution_command(&root.join("main"), &distribution)
            .expect("resolve target execution")
            .current_dir(root),
        timeout,
        "native-program",
    )
    .expect("spawn program");
    JaiBuildAndRunResult::Ran(NativeProgramOutput {
        status: status_code(run.status),
        stdout: String::from_utf8_lossy(&run.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&run.stderr).into_owned(),
    })
}

/// Runs source with the Jai CLI's `run` command, report output quieted, and a
/// child-local environment.
pub fn jai_run_with_env(
    jai: &Path,
    root: &Path,
    source: &str,
    env: &[(&str, &str)],
) -> (i32, String, String) {
    std::fs::write(root.join("main.jai"), source).expect("write main.jai");
    try_jai_run_with_env(jai, root, env, NATIVE_CHILD_TIMEOUT)
        .unwrap_or_else(|error| panic!("jai run: {error}"))
        .into_tuple()
}

/// Runs an existing `main.jai` with a child-local environment and caller bound.
pub fn try_jai_run_with_env(
    jai: &Path,
    root: &Path,
    env: &[(&str, &str)],
    timeout: Duration,
) -> Result<NativeProgramOutput, NativeChildFailure> {
    let mut command = Command::new(jai);
    command
        .current_dir(root)
        .args(["run", "main.jai", "-quiet", "-import_dir"])
        .arg(modules_root())
        .env(
            jai_module_libraries::PROVIDER_RECEIPT_ENV,
            jai_native_providers::BUILD_RECEIPT_PATH,
        )
        .envs(env.iter().copied());
    let run = run_command_builder_with_timeout(&mut command, timeout, "jai-run")?;
    Ok(NativeProgramOutput {
        status: status_code(run.status),
        stdout: String::from_utf8_lossy(&run.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&run.stderr).into_owned(),
    })
}
