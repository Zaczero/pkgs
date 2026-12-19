use super::*;

impl InputWriter {
    pub(super) fn take_completion(
        completion: &std::sync::Mutex<Option<InputCompletion>>,
    ) -> Option<InputCompletion> {
        completion
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

#[expect(
    clippy::let_underscore_must_use,
    reason = "a disconnected event receiver has already abandoned capture"
)]
pub(super) fn spawn_capture_reader<R: Read + Send + 'static>(
    mut reader: R,
    sender: SyncSender<CaptureEvent>,
    stdout: bool,
    label: &str,
    options: CaptureOptions,
) -> std::io::Result<JoinHandle<()>> {
    if (stdout && has_capture_fault!(options, OutputReaderStdoutSpawn))
        || (!stdout && has_capture_fault!(options, OutputReaderStderrSpawn))
    {
        return Err(io::Error::other("synthetic output reader spawn failure"));
    }
    let label = label.to_owned();
    let injected_panic = stdout && has_capture_fault!(options, OutputReaderPanic);
    let injected_error = stdout && has_capture_fault!(options, OutputReaderError);
    thread::Builder::new()
        .name(format!(
            "{label}-{}-reader",
            if stdout { "stdout" } else { "stderr" }
        ))
        .spawn(move || {
            let result = panic::catch_unwind(AssertUnwindSafe(|| {
                if injected_panic {
                    panic!("synthetic output reader panic");
                }
                if injected_error {
                    return Err(io::Error::other("synthetic reader failure"));
                }
                let mut buffer = [0_u8; 8192];
                let mut captured = 0;
                let mut overflowed = false;
                loop {
                    match reader.read(&mut buffer) {
                        Ok(0) => {
                            let _ = sender.send(CaptureEvent::Done { stdout });
                            return Ok(());
                        },
                        Ok(size) if !overflowed => {
                            let remaining = MAX_CAPTURED_OUTPUT_BYTES.saturating_sub(captured);
                            let keep = remaining.min(size);
                            if keep != 0 {
                                if sender
                                    .send(CaptureEvent::Bytes {
                                        stdout,
                                        bytes: buffer[..keep].to_vec(),
                                    })
                                    .is_err()
                                {
                                    return Ok(());
                                }
                                captured += keep;
                            }
                            if keep != size {
                                overflowed = true;
                                if sender.send(CaptureEvent::Overflow { stdout }).is_err() {
                                    return Ok(());
                                }
                            }
                        },
                        Ok(_) => {},
                        Err(error) => return Err(error),
                    }
                }
            }));
            match result {
                Ok(Ok(())) => {},
                Ok(Err(error)) => {
                    let _ = sender.send(CaptureEvent::Error { stdout, error });
                },
                Err(payload) => {
                    let detail = if injected_panic {
                        "stdout reader failed: synthetic reader panic".to_owned()
                    } else {
                        "capture event channel disconnected".to_owned()
                    };
                    let _ = sender.send(CaptureEvent::WorkerPanicked(detail));
                    panic::resume_unwind(payload);
                },
            }
        })
}

#[expect(
    clippy::let_underscore_must_use,
    reason = "a disconnected event receiver has already abandoned capture"
)]
pub(super) fn spawn_capture_waiter(
    #[cfg(not(windows))] pid: u32,
    #[cfg(windows)] child: &Child,
    sender: SyncSender<CaptureEvent>,
    label: &str,
    options: CaptureOptions,
) -> io::Result<JoinHandle<()>> {
    if has_capture_fault!(options, ChildWaiterSpawn) {
        return Err(io::Error::other("synthetic child waiter spawn failure"));
    }
    #[cfg(windows)]
    let process = std::os::windows::io::AsHandle::as_handle(child).try_clone_to_owned()?;
    let label = label.to_owned();
    thread::Builder::new()
        .name(format!("{label}-waiter"))
        .spawn(move || {
            if has_capture_fault!(options, ChildWaiterError) {
                let _ = sender.send(CaptureEvent::Child(Err(NativeChildCause::Io {
                    source: io::Error::other("synthetic child wait failure"),
                    context: NativeChildIoContext::Unadorned,
                })));
                return;
            }
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if has_capture_fault!(options, ChildWaiterPanic) {
                    panic!("synthetic waiter panic");
                }
                #[cfg(windows)]
                {
                    use std::os::windows::io::AsHandle;
                    crate::windows::wait_for_exit(process.as_handle()).map_err(|source| {
                        NativeChildCause::Io {
                            source,
                            context: NativeChildIoContext::ObserveChildExit,
                        }
                    })
                }
                #[cfg(not(windows))]
                wait_for_child_exit(pid)
            }));
            let event = match result {
                Ok(result) => CaptureEvent::Child(result),
                Err(_) => CaptureEvent::WorkerPanicked("child waiter panicked".to_string()),
            };
            let _ = sender.send(event);
        })
}

#[expect(
    clippy::let_underscore_must_use,
    reason = "completion is retained separately when its notification receiver has gone"
)]
pub(super) fn spawn_input_writer(
    stdin: ChildStdin,
    input: Vec<u8>,
    sender: SyncSender<CaptureEvent>,
    label: &str,
    options: CaptureOptions,
) -> io::Result<InputWriter> {
    if has_capture_fault!(options, InputWriterSpawn) {
        return Err(io::Error::other("synthetic input writer spawn failure"));
    }
    let label = label.to_owned();
    let completion = std::sync::Arc::new(std::sync::Mutex::new(None));
    let worker_completion = std::sync::Arc::clone(&completion);
    let thread = thread::Builder::new()
        .name(format!("{label}-stdin-writer"))
        .spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let mut stdin = stdin;
                if has_capture_fault!(options, InputWriterPanic) {
                    panic!("synthetic stdin writer panic");
                }
                let result = write_child_stdin(&mut stdin, &input);
                drop(stdin);
                result
            }));
            let completion = match result {
                Ok(Ok(())) => InputCompletion::Written,
                Ok(Err(error)) => InputCompletion::Io(error),
                Err(_) => InputCompletion::Panicked,
            };
            *worker_completion
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(completion);
            let _ = sender.send(CaptureEvent::InputReady);
        })?;
    Ok(InputWriter { thread, completion })
}

pub(super) fn write_child_stdin(stdin: &mut impl Write, input: &[u8]) -> io::Result<()> {
    stdin.write_all(input)
}

#[cfg(not(windows))]
pub(super) fn wait_for_child_exit(pid: u32) -> Result<(), NativeChildCause> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
        waitid(
            WaitId::Pid(Pid::from_raw(pid as i32).unwrap()),
            WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
        )
        .map_err(|error| NativeChildCause::Io {
            source: io::Error::from(error),
            context: NativeChildIoContext::ObserveChildExit,
        })?
        .map(|_| ())
        .ok_or(NativeChildCause::ChildExitStatusUnavailable)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = pid;
        Err(NativeChildCause::UnsupportedPlatform)
    }
}

pub(super) enum InputCompletion {
    Written,
    Io(io::Error),
    Panicked,
}

pub(super) struct InputWriter {
    pub(super) thread: JoinHandle<()>,
    pub(super) completion: std::sync::Arc<std::sync::Mutex<Option<InputCompletion>>>,
}

impl InputWriter {}
