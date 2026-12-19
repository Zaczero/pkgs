use jai_process as capture;
pub use jai_process::fixture_custody;
mod cli;

pub mod wasm_browser;
pub mod wasm_host;

#[cfg(target_os = "linux")]
pub mod x11;

use std::path::PathBuf;

pub use capture::{
    MAX_CAPTURED_OUTPUT_BYTES, NativeChild, NativeChildCause, NativeChildCauseFacts,
    NativeChildFailure, NativeChildFailureDetail, NativeChildFailureDetailFacts,
    NativeChildFailureFacts, NativeChildIoContext, NativeChildIoErrorKindFacts,
    NativeChildOperation, NativeChildStream, run_child_with_closed_stdout_timeout_named,
    run_child_with_stdin_timeout_named, run_child_with_timeout_named,
    run_command_builder_with_timeout, run_command_with_timeout, run_command_with_timeout_in_dir,
    run_command_with_timeout_named, spawn_native_child,
};
pub use cli::{
    JaiBuildAndRunResult, NATIVE_CHILD_TIMEOUT, NativeProgramOutput, jai_build_and_run,
    jai_build_and_run_with_timeout, jai_run_with_env, try_jai_run_with_env,
};

pub fn modules_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules")
}
