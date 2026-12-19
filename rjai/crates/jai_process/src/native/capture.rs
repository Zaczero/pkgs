//! Runs a child in its own process group under a deadline, capturing its
//! stdout and stderr up to a fixed bound. On Unix we signal the private
//! process group while its unreaped leader pins its identity; Linux adopts
//! descendants, Darwin leaves orphan reaping to launchd. On Windows the job
//! owns the process tree, independently of leader exit.

use std::error::Error;
use std::fmt;
use std::io::{self, Read, Write};
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub const MAX_CAPTURED_OUTPUT_BYTES: usize = 1024 * 1024;
const CAPTURE_EVENT_QUEUE: usize = 16;

#[cfg(all(test, target_os = "linux"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// A typed fault selected only by native-capture test support.
pub enum CaptureFault {
    /// Fail before creating the stdout reader.
    OutputReaderStdoutSpawn,
    /// Fail before creating the stderr reader.
    OutputReaderStderrSpawn,
    /// Panic inside the caught stdout-reader boundary.
    OutputReaderPanic,
    /// Report a synthetic stdout read error.
    OutputReaderError,
    /// Fail before creating the child waiter.
    ChildWaiterSpawn,
    /// Panic inside the caught child-waiter boundary.
    ChildWaiterPanic,
    /// Report a synthetic child-wait error.
    ChildWaiterError,
    /// Fail before creating the stdin writer.
    InputWriterSpawn,
    /// Panic inside the caught stdin-writer boundary.
    InputWriterPanic,
    /// Append a secondary cleanup error after the initiating failure.
    CleanupSecondary,
}

#[derive(Clone, Copy, Default)]
struct CaptureOptions {
    #[cfg(all(test, target_os = "linux"))]
    fault: Option<CaptureFault>,
}

#[cfg(all(test, target_os = "linux"))]
/// Captures a child with one explicit fault for test-support controls.
fn run_child_with_test_fault(
    child: NativeChild,
    input: Option<Vec<u8>>,
    timeout: Duration,
    label: &str,
    fault: CaptureFault,
) -> Result<Output, NativeChildFailure> {
    capture_owned_child(
        child,
        input,
        StdoutHandling::Capture,
        timeout,
        label,
        CaptureOptions { fault: Some(fault) },
    )
}

macro_rules! has_capture_fault {
    ($options:expr, $fault:ident) => {{
        #[cfg(all(test, target_os = "linux"))]
        {
            $options.fault == Some(CaptureFault::$fault)
        }
        #[cfg(not(all(test, target_os = "linux")))]
        {
            let _ = &$options;
            false
        }
    }};
}

#[derive(Debug)]
enum CaptureEvent {
    Bytes { stdout: bool, bytes: Vec<u8> },
    Done { stdout: bool },
    Error { stdout: bool, error: io::Error },
    Overflow { stdout: bool },
    Child(Result<(), NativeChildCause>),
    WorkerPanicked(String),
    InputReady,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StdoutHandling {
    Capture,
    ClosePipe,
}

pub fn run_command_with_timeout(
    bin: &Path,
    args: &[&str],
    timeout: Duration,
) -> Result<Output, NativeChildFailure> {
    run_command_with_timeout_named(bin, args, timeout, "native-command")
}

pub fn run_command_with_timeout_named(
    bin: &Path,
    args: &[&str],
    timeout: Duration,
    label: &str,
) -> Result<Output, NativeChildFailure> {
    let mut command = Command::new(bin);
    command.args(args);
    run_command_builder_with_timeout(&mut command, timeout, label)
}

pub fn run_command_with_timeout_in_dir(
    bin: &Path,
    args: &[&str],
    timeout: Duration,
    cwd: &Path,
    label: &str,
) -> Result<Output, NativeChildFailure> {
    let mut command = Command::new(bin);
    command.args(args).current_dir(cwd);
    run_command_builder_with_timeout(&mut command, timeout, label)
}

pub fn run_command_builder_with_timeout(
    command: &mut Command,
    timeout: Duration,
    label: &str,
) -> Result<Output, NativeChildFailure> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let program = Path::new(command.get_program()).to_path_buf();
    let child = spawn_native_child_with_spawn_context(command, None, label, Some(program))?;
    run_child_with_timeout_named(child, timeout, label)
}

/// Configures and starts `command`, then returns its private lifecycle owner.
///
/// The returned `NativeChild` is established before control leaves this
/// function; dropping it terminates and reaps the configured process group.
pub fn spawn_native_child(command: &mut Command) -> Result<NativeChild, NativeChildFailure> {
    spawn_native_child_with_spawn_context(command, None, "", None)
}

pub(super) fn spawn_native_child_inner(
    command: &mut Command,
    receipt: Option<super::fixture_custody::ReceiptWriter>,
) -> Result<NativeChild, NativeChildFailure> {
    spawn_native_child_with_spawn_context(command, receipt, "", None)
}

fn spawn_native_child_with_spawn_context(
    command: &mut Command,
    receipt: Option<super::fixture_custody::ReceiptWriter>,
    capture_label: &str,
    spawn_program: Option<PathBuf>,
) -> Result<NativeChild, NativeChildFailure> {
    #[cfg(not(windows))]
    configure_process_group(command).map_err(|cause| {
        NativeChildFailure::new(NativeChildOperation::Prepare, capture_label, cause)
    })?;
    let (sender, receiver) = mpsc::sync_channel(CAPTURE_EVENT_QUEUE);
    let mut guard = CaptureGuard::prepared(sender, receiver);
    guard.receipt = receipt;
    #[cfg(windows)]
    let spawned = crate::windows::Job::spawn(command).map(|(job, child)| {
        guard.job = Some(job);
        child
    });
    #[cfg(not(windows))]
    let spawned = command.spawn();
    let child = spawned.map_err(|error| {
        let context = match spawn_program {
            Some(program) => NativeChildIoContext::CommandSpawn(program),
            None => NativeChildIoContext::Unadorned,
        };
        NativeChildFailure::new(
            NativeChildOperation::Spawn,
            capture_label,
            NativeChildCause::Io {
                source: error,
                context,
            },
        )
    })?;
    guard.install_child(child);
    Ok(NativeChild { guard })
}

/// Captures both output streams and waits for a previously spawned child.
pub fn run_child_with_timeout_named(
    child: NativeChild,
    timeout: Duration,
    label: &str,
) -> Result<Output, NativeChildFailure> {
    capture_owned_child(
        child,
        None,
        StdoutHandling::Capture,
        timeout,
        label,
        CaptureOptions::default(),
    )
}

/// Closes a piped stdout while retaining bounded stderr capture and child cleanup.
pub fn run_child_with_closed_stdout_timeout_named(
    child: NativeChild,
    timeout: Duration,
    label: &str,
) -> Result<Output, NativeChildFailure> {
    capture_owned_child(
        child,
        None,
        StdoutHandling::ClosePipe,
        timeout,
        label,
        CaptureOptions::default(),
    )
}

/// Writes the requested bytes to piped stdin while capturing both output streams.
///
/// Empty input closes stdin immediately. Input writing, output reading, child
/// exit observation, and cleanup share one deadline and lifecycle owner.
pub fn run_child_with_stdin_timeout_named(
    child: NativeChild,
    input: Vec<u8>,
    timeout: Duration,
    label: &str,
) -> Result<Output, NativeChildFailure> {
    capture_owned_child(
        child,
        Some(input),
        StdoutHandling::Capture,
        timeout,
        label,
        CaptureOptions::default(),
    )
}

fn capture_owned_child(
    mut child: NativeChild,
    input: Option<Vec<u8>>,
    stdout_handling: StdoutHandling,
    timeout: Duration,
    label: &str,
    options: CaptureOptions,
) -> Result<Output, NativeChildFailure> {
    child.guard.options = options;
    let deadline = Instant::now() + timeout;
    let mut failure = None;
    let mut status_observed = false;
    let mut input_done = input.is_none();
    let mut stdout_done = false;
    let mut stderr_done = false;
    let mut stdout_bytes = Vec::new();
    let mut stderr_bytes = Vec::new();

    let Some(_pid) = child.guard.pid else {
        CaptureGuard::fail(
            &mut failure,
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ChildNotInstalled,
        );
        let _ = child.guard.cleanup(label, &mut failure);
        return Err(failure.expect("a missing child records an observation failure"));
    };

    let (stdin, stdout, stderr) = match child.guard.child.as_mut() {
        Some(process) => {
            let stdin = if input.is_some() {
                match process.stdin.take() {
                    Some(stdin) => Some(stdin),
                    None => {
                        CaptureGuard::fail(
                            &mut failure,
                            NativeChildOperation::Stdin,
                            label,
                            NativeChildCause::PipeNotPiped(NativeChildStream::Stdin),
                        );
                        None
                    },
                }
            } else {
                None
            };
            let stdout = process.stdout.take();
            let stderr = process.stderr.take();
            (stdin, stdout, stderr)
        },
        None => {
            CaptureGuard::fail(
                &mut failure,
                NativeChildOperation::Observe,
                label,
                NativeChildCause::ChildAlreadyCleanedUp,
            );
            (None, None, None)
        },
    };

    let (stdout, stderr) = match (stdout, stderr) {
        (Some(stdout), Some(stderr)) => (Some(stdout), Some(stderr)),
        (stdout, stderr) => {
            if stdout.is_none() {
                CaptureGuard::fail(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::PipeNotPiped(NativeChildStream::Stdout),
                );
            }
            if stderr.is_none() {
                CaptureGuard::fail(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::PipeNotPiped(NativeChildStream::Stderr),
                );
            }
            (stdout, stderr)
        },
    };
    let stdout = if stdout_handling == StdoutHandling::ClosePipe {
        if let Some(stdout) = stdout {
            drop(stdout);
            stdout_done = true;
        }
        None
    } else {
        stdout
    };

    if failure.is_none()
        && let (Some(stderr), Some(sender)) = (stderr, child.guard.sender.as_ref().cloned())
    {
        if stdout_handling == StdoutHandling::Capture {
            match stdout {
                Some(stdout) => match spawn_capture_reader(
                    stdout,
                    sender.clone(),
                    true,
                    label,
                    child.guard.options,
                ) {
                    Ok(reader) => child.guard.readers.push(reader),
                    Err(error) => CaptureGuard::fail_io(
                        &mut failure,
                        NativeChildOperation::Observe,
                        label,
                        NativeChildIoContext::SpawnStdoutReader,
                        error,
                    ),
                },
                None => CaptureGuard::fail(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::PipeNotPiped(NativeChildStream::Stdout),
                ),
            }
        }

        if failure.is_none() {
            match spawn_capture_reader(stderr, sender.clone(), false, label, child.guard.options) {
                Ok(reader) => child.guard.readers.push(reader),
                Err(error) => CaptureGuard::fail_io(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildIoContext::SpawnStderrReader,
                    error,
                ),
            }
        }

        if failure.is_none() {
            #[cfg(not(windows))]
            let target = _pid;
            #[cfg(windows)]
            let target = child.guard.child.as_ref().expect("installed child");
            match spawn_capture_waiter(target, sender.clone(), label, child.guard.options) {
                Ok(waiter) => child.guard.waiter = Some(waiter),
                Err(error) => CaptureGuard::fail_io(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildIoContext::SpawnChildWaiter,
                    error,
                ),
            }
        }

        if failure.is_none()
            && let Some(stdin) = stdin
        {
            let input = input.expect("stdin is taken only for requested input");
            if input.is_empty() {
                drop(stdin);
                input_done = true;
            } else {
                match spawn_input_writer(stdin, input, sender, label, child.guard.options) {
                    Ok(writer) => child.guard.input_writer = Some(writer),
                    Err(error) => CaptureGuard::fail_io(
                        &mut failure,
                        NativeChildOperation::Stdin,
                        label,
                        NativeChildIoContext::SpawnStdinWriter,
                        error,
                    ),
                }
            }
        }
    }
    child.guard.sender.take();

    while failure.is_none() {
        if child.guard.reconcile_input_completion(label, &mut failure) {
            input_done = true;
            if status_observed || failure.is_some() {
                child.guard.terminate(&mut failure, label);
            }
        }
        if failure.is_some() {
            break;
        }
        if status_observed && input_done && stdout_done && stderr_done {
            break;
        }
        let now = Instant::now();
        if now >= deadline {
            if child.guard.reconcile_input_completion(label, &mut failure) {
                input_done = true;
            }
            if failure.is_some() {
                child.guard.terminate(&mut failure, label);
                break;
            }
            if status_observed && input_done && stdout_done && stderr_done {
                break;
            }
            CaptureGuard::fail(
                &mut failure,
                NativeChildOperation::Observe,
                label,
                NativeChildCause::TimedOut { duration: timeout },
            );
            child.guard.terminate(&mut failure, label);
            break;
        }
        let remaining = deadline.saturating_duration_since(now);
        let event = child
            .guard
            .receiver
            .as_ref()
            .expect("capture receiver is owned until cleanup")
            .recv_timeout(remaining);
        if child.guard.reconcile_input_completion(label, &mut failure) {
            input_done = true;
            if status_observed || failure.is_some() {
                child.guard.terminate(&mut failure, label);
            }
        }
        match event {
            Ok(CaptureEvent::Bytes { stdout, bytes }) => {
                if stdout {
                    stdout_bytes.extend_from_slice(&bytes);
                } else {
                    stderr_bytes.extend_from_slice(&bytes);
                }
            },
            Ok(CaptureEvent::Done { stdout }) => {
                if stdout {
                    stdout_done = true;
                } else {
                    stderr_done = true;
                }
            },
            Ok(CaptureEvent::Error { stdout, error }) => {
                CaptureGuard::fail(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::Io {
                        source: error,
                        context: if stdout {
                            NativeChildIoContext::ReadStdout
                        } else {
                            NativeChildIoContext::ReadStderr
                        },
                    },
                );
                child.guard.terminate(&mut failure, label);
            },
            Ok(CaptureEvent::Overflow { stdout }) => {
                CaptureGuard::fail(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::OutputLimitExceeded {
                        stream: if stdout {
                            NativeChildStream::Stdout
                        } else {
                            NativeChildStream::Stderr
                        },
                        limit: MAX_CAPTURED_OUTPUT_BYTES,
                    },
                );
                child.guard.terminate(&mut failure, label);
            },
            Ok(CaptureEvent::Child(Ok(()))) => {
                status_observed = true;
                if input_done {
                    child.guard.terminate(&mut failure, label);
                }
            },
            Ok(CaptureEvent::Child(Err(cause))) => {
                CaptureGuard::fail(&mut failure, NativeChildOperation::Observe, label, cause);
                child.guard.terminate(&mut failure, label);
            },
            Ok(CaptureEvent::WorkerPanicked(detail)) => {
                CaptureGuard::fail(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::WorkerPanicked(detail),
                );
                child.guard.terminate(&mut failure, label);
            },
            Ok(CaptureEvent::InputReady) => {
                if child.guard.reconcile_input_completion(label, &mut failure) {
                    input_done = true;
                }
                if (status_observed && input_done) || failure.is_some() {
                    child.guard.terminate(&mut failure, label);
                }
            },
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => {
                if child.guard.reconcile_input_completion(label, &mut failure) {
                    input_done = true;
                }
                if failure.is_some() {
                    child.guard.terminate(&mut failure, label);
                    break;
                }
                if status_observed && input_done && stdout_done && stderr_done {
                    break;
                }
                CaptureGuard::fail(
                    &mut failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::CaptureEventChannelDisconnected,
                );
                child.guard.terminate(&mut failure, label);
            },
        }
    }

    let child_status = child.guard.cleanup(label, &mut failure);
    let Some(child_status) = child_status else {
        CaptureGuard::fail(
            &mut failure,
            NativeChildOperation::Observe,
            label,
            NativeChildCause::ChildStatusNotReaped,
        );
        return Err(failure.expect("missing child status records a failure"));
    };
    if let Some(failure) = failure {
        return Err(failure);
    }
    Ok(Output {
        status: child_status,
        stdout: stdout_bytes,
        stderr: stderr_bytes,
    })
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../../tests/support/native_capture_fixture.rs"]
#[allow(
    clippy::disallowed_methods,
    reason = "test fixture diagnostic fallbacks"
)]
mod native_capture_fixture;

#[cfg(all(test, target_os = "linux"))]
use super::fixture_custody as capture_custody;

#[cfg(not(windows))]
mod process_group;
#[cfg(all(test, target_os = "linux"))]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;
#[cfg(not(windows))]
use process_group::{configure_process_group, reap_process_group, terminate_process_group};
#[path = "capture/io.rs"]
mod io_support;
use io_support::*;
pub(super) mod custody;
pub(super) mod failure;

use custody::CaptureGuard;
pub use custody::NativeChild;
pub use failure::{
    NativeChildCause, NativeChildCauseFacts, NativeChildFailure, NativeChildFailureDetail,
    NativeChildFailureDetailFacts, NativeChildFailureFacts, NativeChildIoContext,
    NativeChildIoErrorKindFacts, NativeChildOperation, NativeChildStream,
};
use io_support::{InputCompletion, InputWriter};
