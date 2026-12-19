mod capture;
#[doc(hidden)]
#[path = "native/custody.rs"]
pub mod fixture_custody;

pub use capture::{
    MAX_CAPTURED_OUTPUT_BYTES, NativeChild, NativeChildCause, NativeChildCauseFacts,
    NativeChildFailure, NativeChildFailureDetail, NativeChildFailureDetailFacts,
    NativeChildFailureFacts, NativeChildIoContext, NativeChildIoErrorKindFacts,
    NativeChildOperation, NativeChildStream, run_child_with_closed_stdout_timeout_named,
    run_child_with_stdin_timeout_named, run_child_with_timeout_named,
    run_command_builder_with_timeout, run_command_with_timeout, run_command_with_timeout_in_dir,
    run_command_with_timeout_named, spawn_native_child,
};
