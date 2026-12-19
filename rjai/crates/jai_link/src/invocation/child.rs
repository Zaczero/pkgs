//! One grouped Child owner, retaining its leader through pipe settlement.

use std::io::Read;
#[cfg(unix)]
use std::os::unix::process::{CommandExt, ExitStatusExt};
#[cfg(windows)]
use std::os::windows::{io::AsHandle, process::CommandExt};
use std::process::{Child, ChildStderr, ChildStdout, Command, ExitStatus};
#[cfg(windows)]
use std::sync::Arc;

#[cfg(target_os = "linux")]
use rustix::event::{PollFd, PollFlags, poll};
#[cfg(unix)]
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
#[cfg(unix)]
use rustix::process::{Pid, WaitId, WaitIdOptions};
#[cfg(target_os = "linux")]
use rustix::process::{PidfdFlags, pidfd_open};

#[cfg(target_os = "macos")]
mod macos;
#[cfg(windows)]
mod windows;

use super::*;
use crate::control::{GroupAdmission, GroupAuthority};

pub(super) struct PreparedChild {
    pub(super) child: Child,
    #[cfg(unix)]
    pid: Pid,
    #[cfg(windows)]
    job: Arc<jai_process::windows::Job>,
    tool: PathBuf,
}

pub(super) fn spawn_prepared_tool(
    executable: &Path,
    arguments: &[OsString],
    stdin: Stdio,
) -> io::Result<PreparedChild> {
    let mut command = Command::new(executable);
    command
        .args(arguments)
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    let child = command.process_group(0).spawn()?;
    #[cfg(unix)]
    let pid = Pid::from_raw(i32::try_from(child.id()).expect("a Unix child PID fits i32"))
        .expect("a spawned child PID is positive");
    #[cfg(windows)]
    let (job, child) = jai_process::windows::Job::spawn(
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NEW_PROCESS_GROUP),
    )?;
    Ok(PreparedChild {
        child,
        #[cfg(unix)]
        pid,
        #[cfg(windows)]
        job: Arc::new(job),
        tool: executable.to_owned(),
    })
}

/// JAI_LINK_OUTPUT_BYTES bounds each tool stream independently. Keep draining
/// after the prefix fills: diagnostic volume must not alter process status.
const OUTPUT_LIMIT: jai_base::ResourceLimit = jai_base::ResourceLimit {
    variable: "JAI_LINK_OUTPUT_BYTES",
    default: 8 * 1024 * 1024,
};

struct CapturedStream {
    bytes: Vec<u8>,
    limit: usize,
    omitted: u64,
}

impl CapturedStream {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            omitted: 0,
        }
    }

    fn append(&mut self, chunk: &[u8]) {
        let keep = chunk.len().min(self.limit - self.bytes.len());
        self.bytes.extend_from_slice(&chunk[..keep]);
        self.omitted = self.omitted.saturating_add((chunk.len() - keep) as u64);
    }

    fn finish_stderr(mut self) -> Vec<u8> {
        // LLD diagnostics name symbols and paths. Never publish a partial
        // line as a complete cause, including when a UTF-8 token was split.
        if self.omitted != 0 {
            let end = self
                .bytes
                .iter()
                .rposition(|&b| b == b'\n')
                .map_or(0, |i| i + 1);
            self.omitted = self.omitted.saturating_add((self.bytes.len() - end) as u64);
            self.bytes.truncate(end);
        }
        self.finish()
    }

    fn finish(mut self) -> Vec<u8> {
        if self.omitted != 0 {
            self.bytes.extend_from_slice(
                format!(
                    "\n[{} bytes omitted; {}={}]\n",
                    self.omitted, OUTPUT_LIMIT.variable, self.limit
                )
                .as_bytes(),
            );
        }
        self.bytes
    }
}

pub(super) struct LinkerChild {
    child: Option<Child>,
    #[cfg(unix)]
    pid: Pid,
    #[cfg(target_os = "linux")]
    pidfd: Option<rustix::fd::OwnedFd>,
    #[cfg(target_os = "linux")]
    pidfd_error: Option<io::Error>,
    #[cfg(windows)]
    job: Arc<jai_process::windows::Job>,
    tool: PathBuf,
    group: GroupAuthority,
    files: FileCustody,
    forced_delivery: bool,
    pub(super) output_limit: usize,
}

impl LinkerChild {
    pub(super) fn new(child: PreparedChild, admission: GroupAdmission, files: FileCustody) -> Self {
        #[cfg(unix)]
        let group = admission.install(child.pid);
        #[cfg(windows)]
        let group = admission.install(crate::control::ProcessGroup {
            pid: child.child.id(),
            job: child.job.clone(),
        });
        #[cfg(target_os = "linux")]
        let (pidfd, pidfd_error) = match pidfd_open(child.pid, PidfdFlags::empty()) {
            Ok(pidfd) => (Some(pidfd), None),
            Err(error) => (None, Some(error.into())),
        };
        Self {
            child: Some(child.child),
            #[cfg(unix)]
            pid: child.pid,
            #[cfg(target_os = "linux")]
            pidfd,
            #[cfg(target_os = "linux")]
            pidfd_error,
            #[cfg(windows)]
            job: child.job,
            tool: child.tool,
            group,
            files,
            forced_delivery: false,
            output_limit: OUTPUT_LIMIT.configured(),
        }
    }

    pub(super) fn was_force_terminated(&self, status: ExitStatus) -> bool {
        #[cfg(unix)]
        let killed = status.signal() == Some(rustix::process::Signal::KILL.as_raw());
        #[cfg(windows)]
        let killed = self.job.termination_status(status);
        self.forced_delivery && killed
    }

    pub(super) fn collect(
        &mut self,
        executable: &Path,
        role: StdoutRole,
        mut read_chunk: impl FnMut(Stream, &mut dyn Read, &mut [u8]) -> io::Result<usize>,
    ) -> Result<Output, LinkError> {
        let result = (|| {
            let child = self.child.as_mut().expect("collection owns its child");
            drop(child.stdin.take());
            let stdout = child.stdout.take().ok_or_else(|| {
                process_operation_error(
                    executable,
                    "capture linker stdout",
                    "stdout pipe was not captured",
                )
            })?;
            let stderr = child.stderr.take().ok_or_else(|| {
                process_operation_error(
                    executable,
                    "capture linker stderr",
                    "stderr pipe was not captured",
                )
            })?;
            #[cfg(unix)]
            {
                set_nonblocking(&stdout).map_err(|error| {
                    process_operation_error(executable, "configure linker stdout", error)
                })?;
                set_nonblocking(&stderr).map_err(|error| {
                    process_operation_error(executable, "configure linker stderr", error)
                })?;
            }
            #[cfg(target_os = "linux")]
            if let Some(error) = &self.pidfd_error {
                return Err(process_operation_error(
                    executable,
                    "open linker process handle",
                    error,
                ));
            }
            // Accommodate even a full 32K Windows path transcoded to UTF-8.
            const QUERY_BYTES: usize = 128 * 1024;
            let mut stdout_bytes = CapturedStream::new(match role {
                StdoutRole::Diagnostic => self.output_limit,
                StdoutRole::Query => QUERY_BYTES,
            });
            let mut stderr_bytes = CapturedStream::new(self.output_limit);
            let mut stdout = Some(stdout);
            let mut stderr = Some(stderr);
            self.capture(
                &mut stdout,
                &mut stderr,
                &mut stdout_bytes,
                &mut stderr_bytes,
                &mut read_chunk,
            )
            .map_err(|(stream, error)| {
                process_operation_error(
                    executable,
                    match stream {
                        Some(Stream::Stdout) => "capture linker stdout",
                        Some(Stream::Stderr) => "capture linker stderr",
                        None => "poll linker process and output",
                    },
                    error,
                )
            })?;
            let status = self.settle().map_err(|error| {
                process_operation_error(executable, "wait for linker process", error)
            })?;
            if matches!(role, StdoutRole::Query) && status.success() && stdout_bytes.omitted != 0 {
                return Err(process_operation_error(
                    executable,
                    "read tool query result",
                    format!("stdout exceeds {QUERY_BYTES} bytes"),
                ));
            }
            Ok(Output {
                status,
                stdout: stdout_bytes.finish(),
                stderr: stderr_bytes.finish_stderr(),
            })
        })();
        if result.is_err() {
            self.cancel_and_settle();
        }
        result
    }

    fn capture(
        &mut self,
        stdout: &mut Option<ChildStdout>,
        stderr: &mut Option<ChildStderr>,
        stdout_bytes: &mut CapturedStream,
        stderr_bytes: &mut CapturedStream,
        read_chunk: &mut impl FnMut(Stream, &mut dyn Read, &mut [u8]) -> io::Result<usize>,
    ) -> Result<(), (Option<Stream>, io::Error)> {
        #[cfg(target_os = "linux")]
        {
            poll_capture(
                self.pidfd.as_ref().expect("capture has a pidfd"),
                stdout,
                stderr,
                stdout_bytes,
                stderr_bytes,
                &self.files,
                &self.tool,
                read_chunk,
            )
        }
        #[cfg(target_os = "macos")]
        {
            macos::capture(
                self.pid,
                stdout.as_mut(),
                stderr.as_mut(),
                stdout_bytes,
                stderr_bytes,
                &self.files,
                &self.tool,
                read_chunk,
            )
        }
        #[cfg(windows)]
        windows::capture(
            self.child.as_mut().expect("capture owns a child"),
            stdout,
            stderr,
            stdout_bytes,
            stderr_bytes,
            &self.files,
            &self.tool,
            read_chunk,
        )
    }

    #[cfg(unix)]
    fn settle(&mut self) -> io::Result<ExitStatus> {
        self.settle_with(observe_exit, Child::wait)
    }

    #[cfg(windows)]
    fn settle(&mut self) -> io::Result<ExitStatus> {
        let child = self.child.as_ref().expect("one consuming wait");
        if let Err(error) = jai_process::windows::wait_for_exit(child.as_handle()) {
            self.withdraw_unknown(CleanupOperation::ObserveExit, &error);
            return Err(error);
        }
        let status = self.consume_wait(Child::wait)?;
        // The leader finished, but a member may still have the staged inputs
        // open. Hold custody until the contained process tree has stopped.
        if let Err(error) = self.job.terminate().and_then(|()| self.job.wait_empty()) {
            self.withdraw_unknown(CleanupOperation::ObserveExit, &error);
            return Err(error);
        }
        Ok(status)
    }

    fn withdraw_unknown(&mut self, operation: CleanupOperation, error: &io::Error) {
        self.group.withdraw_unknown();
        self.files
            .mark_unknown(CleanupCause::io(operation, error).at_resource(&self.tool));
        self.child.take();
        self.group.record_delivery_failures(&self.files, &self.tool);
    }

    #[cfg(unix)]
    fn settle_with(
        &mut self,
        observe: impl FnOnce(Pid) -> io::Result<()>,
        consume: impl FnOnce(&mut Child) -> io::Result<ExitStatus>,
    ) -> io::Result<ExitStatus> {
        let result = observe(self.pid);
        if let Err(error) = result {
            self.withdraw_unknown(CleanupOperation::ObserveExit, &error);
            return Err(error);
        }
        self.consume_wait(consume)
    }

    fn consume_wait(
        &mut self,
        consume: impl FnOnce(&mut Child) -> io::Result<ExitStatus>,
    ) -> io::Result<ExitStatus> {
        let mut child = self
            .child
            .take()
            .expect("only the owner consumes its child");
        let result = self.group.consume(|| consume(&mut child));
        self.group.record_delivery_failures(&self.files, &self.tool);
        match result {
            Ok((status, forced)) => {
                self.forced_delivery = forced;
                Ok(status)
            },
            Err(error) => {
                self.files.mark_unknown(
                    CleanupCause::io(CleanupOperation::ConsumeWait, &error).at_resource(&self.tool),
                );
                Err(error)
            },
        }
    }

    #[cfg(unix)]
    #[expect(
        clippy::let_underscore_must_use,
        reason = "signal and wait failures are recorded in file custody"
    )]
    fn cancel_and_settle(&mut self) {
        if self.child.is_none() {
            return;
        }
        let _ = self.group.force_stop();
        let (mut stdout, mut stderr) = {
            let Some(child) = self.child.as_mut() else {
                return;
            };
            drop(child.stdin.take());
            (child.stdout.take(), child.stderr.take())
        };
        #[cfg(target_os = "linux")]
        let capture_ready = self.pidfd.is_some();
        #[cfg(target_os = "macos")]
        let capture_ready = true;
        if let (true, Some(stdout_pipe), Some(stderr_pipe)) =
            (capture_ready, stdout.as_ref(), stderr.as_ref())
        {
            let setup = set_nonblocking(stdout_pipe)
                .map_err(|error| (CleanupOperation::ReadStdout, error))
                .and_then(|()| {
                    set_nonblocking(stderr_pipe)
                        .map_err(|error| (CleanupOperation::ReadStderr, error))
                });
            if let Err((operation, error)) = setup {
                self.files
                    .record_cleanup(CleanupCause::io(operation, &error).at_resource(&self.tool));
                drop(stdout.take());
                drop(stderr.take());
            } else {
                let mut stdout_bytes = CapturedStream::new(0);
                let mut stderr_bytes = CapturedStream::new(0);
                if let Err((stream, error)) = self.capture(
                    &mut stdout,
                    &mut stderr,
                    &mut stdout_bytes,
                    &mut stderr_bytes,
                    &mut read_pipe_chunk,
                ) {
                    let operation = match stream {
                        Some(Stream::Stdout) => CleanupOperation::ReadStdout,
                        Some(Stream::Stderr) => CleanupOperation::ReadStderr,
                        None => CleanupOperation::ObserveExit,
                    };
                    self.files.record_cleanup(
                        CleanupCause::io(operation, &error).at_resource(&self.tool),
                    );
                    drop(stdout.take());
                    drop(stderr.take());
                }
            }
        } else {
            drop(stdout.take());
            drop(stderr.take());
        }
        let _ = self.settle();
    }

    #[cfg(windows)]
    #[expect(
        clippy::let_underscore_must_use,
        reason = "settle records failures in file custody"
    )]
    fn cancel_and_settle(&mut self) {
        if self.child.is_none() {
            return;
        }
        if let Err(error) = self.group.force_stop() {
            self.withdraw_unknown(CleanupOperation::SignalGroup, &error);
            return;
        }
        let child = self.child.as_mut().expect("cleanup owns a child");
        drop(child.stdin.take());
        drop(child.stdout.take());
        drop(child.stderr.take());
        let _ = self.settle();
    }
}

#[cfg(unix)]
fn set_nonblocking<Fd: rustix::fd::AsFd>(fd: &Fd) -> io::Result<()> {
    let flags = fcntl_getfl(fd).map_err(io::Error::from)?;
    fcntl_setfl(fd, flags | OFlags::NONBLOCK).map_err(io::Error::from)
}

#[cfg(unix)]
fn drain_pipe<R: Read>(
    stream: Stream,
    pipe: &mut Option<R>,
    output: &mut CapturedStream,
    read_chunk: &mut impl FnMut(Stream, &mut dyn Read, &mut [u8]) -> io::Result<usize>,
) -> io::Result<bool> {
    let Some(pipe) = pipe.as_mut() else {
        return Ok(true);
    };
    let mut buffer = [0u8; 16 * 1024];
    loop {
        match read_chunk(stream, pipe, &mut buffer) {
            Ok(0) => return Ok(true),
            Ok(count) => output.append(&buffer[..count]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(error) => return Err(error),
        }
    }
}

#[cfg(target_os = "linux")]
fn poll_capture(
    pidfd: &rustix::fd::OwnedFd,
    stdout: &mut Option<ChildStdout>,
    stderr: &mut Option<ChildStderr>,
    stdout_bytes: &mut CapturedStream,
    stderr_bytes: &mut CapturedStream,
    files: &FileCustody,
    tool: &Path,
    read_chunk: &mut impl FnMut(Stream, &mut dyn Read, &mut [u8]) -> io::Result<usize>,
) -> Result<(), (Option<Stream>, io::Error)> {
    loop {
        let mut fds = Vec::with_capacity(3);
        let stdout_index = stdout.as_ref().map(|pipe| {
            let index = fds.len();
            fds.push(PollFd::new(
                pipe,
                PollFlags::IN | PollFlags::HUP | PollFlags::ERR,
            ));
            index
        });
        let stderr_index = stderr.as_ref().map(|pipe| {
            let index = fds.len();
            fds.push(PollFd::new(
                pipe,
                PollFlags::IN | PollFlags::HUP | PollFlags::ERR,
            ));
            index
        });
        let pidfd_index = fds.len();
        fds.push(PollFd::new(
            pidfd,
            PollFlags::IN | PollFlags::HUP | PollFlags::ERR,
        ));
        loop {
            match poll(&mut fds, None) {
                Ok(_) => break,
                Err(error) if error == rustix::io::Errno::INTR => continue,
                Err(error) => return Err((None, error.into())),
            }
        }
        if fds.iter().any(|fd| fd.revents().contains(PollFlags::NVAL)) {
            return Err((
                None,
                io::Error::other("poll reported an invalid owned descriptor"),
            ));
        }
        let stdout_ready = stdout_index.is_some_and(|index| {
            fds[index]
                .revents()
                .intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR)
        });
        let stderr_ready = stderr_index.is_some_and(|index| {
            fds[index]
                .revents()
                .intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR)
        });
        let leader_exited = fds[pidfd_index]
            .revents()
            .intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR);
        drop(fds);

        if stdout_ready
            && drain_pipe(Stream::Stdout, stdout, stdout_bytes, read_chunk)
                .map_err(|error| (Some(Stream::Stdout), error))?
        {
            *stdout = None;
        }
        if stderr_ready
            && drain_pipe(Stream::Stderr, stderr, stderr_bytes, read_chunk)
                .map_err(|error| (Some(Stream::Stderr), error))?
        {
            *stderr = None;
        }
        if leader_exited {
            if stdout.is_some()
                && drain_pipe(Stream::Stdout, stdout, stdout_bytes, read_chunk)
                    .map_err(|error| (Some(Stream::Stdout), error))?
            {
                *stdout = None;
            }
            if stderr.is_some()
                && drain_pipe(Stream::Stderr, stderr, stderr_bytes, read_chunk)
                    .map_err(|error| (Some(Stream::Stderr), error))?
            {
                *stderr = None;
            }
            record_open_streams(stdout.is_some(), stderr.is_some(), files, tool);
            return Ok(());
        }
    }
}

fn record_open_streams(stdout: bool, stderr: bool, files: &FileCustody, tool: &Path) {
    for (open, operation) in [
        (stdout, CleanupOperation::DescendantHeldStdout),
        (stderr, CleanupOperation::DescendantHeldStderr),
    ] {
        if open {
            files.record_cleanup(
                CleanupCause::io(
                    operation,
                    &io::Error::other(
                        "leader exited while stream remained open after draining available bytes",
                    ),
                )
                .at_resource(tool),
            );
        }
    }
}

impl Drop for LinkerChild {
    fn drop(&mut self) {
        self.cancel_and_settle();
    }
}

#[cfg(unix)]
fn observe_exit(pid: Pid) -> io::Result<()> {
    loop {
        match rustix::process::waitid(
            WaitId::Pid(pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
        ) {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {
                return Err(io::Error::other(
                    "exit observation returned no child status",
                ));
            },
            Err(error) if error == rustix::io::Errno::INTR => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::cell::Cell;
    use std::os::unix::fs::PermissionsExt;

    use rustix::process::{WaitOptions, waitpid};

    use super::*;

    fn finite_child(
        root: &jai_test_support::TestRoot,
        control: &LinkControl<'_>,
    ) -> (LinkerChild, PathBuf) {
        let tool = root.join("finite-tool");
        std::fs::write(
            &tool,
            "#!/bin/sh\nprintf stdout-37\nprintf stderr-61 >&2\nexit 73\n",
        )
        .unwrap();
        std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
        let admission = control.prepare_group().unwrap();
        let child = spawn_prepared_tool(&tool, &[], Stdio::null()).unwrap();
        (
            LinkerChild::new(child, admission, control.files.clone()),
            tool,
        )
    }

    fn drain(child: &mut LinkerChild) {
        let process = child.child.as_mut().unwrap();
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        process
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut stdout)
            .unwrap();
        process
            .stderr
            .take()
            .unwrap()
            .read_to_end(&mut stderr)
            .unwrap();
        assert_eq!(stdout, b"stdout-37");
        assert_eq!(stderr, b"stderr-61");
    }

    #[test]
    fn truncation_never_reports_a_partial_symbol() {
        let prefix = b"error: undefined symbol: whole\nerror: undefined symbol: part";
        let mut stream = CapturedStream::new(prefix.len());
        stream.append(prefix);
        stream.append(b"ial\n");
        let error = LinkError::Failed {
            tool: "lld".into(),
            command: "lld".into(),
            stderr: String::from_utf8(stream.finish_stderr()).unwrap(),
        };
        assert!(matches!(
            error.linker_causes().collect::<Vec<_>>().as_slice(),
            [crate::LinkerCause::UndefinedSymbol("whole")]
        ));
    }

    #[test]
    fn truncation_preserves_the_real_exit_status_and_omitted_counts() {
        let root = jai_test_support::TestRoot::new("bounded-tool-output");
        let (mut child, tool) = finite_child(&root, &LinkControl::default());
        child.output_limit = 6;
        let output = child
            .collect(&tool, StdoutRole::Diagnostic, read_pipe_chunk)
            .unwrap();
        assert_eq!(output.status.code(), Some(73));
        assert_eq!(
            output.stdout,
            b"stdout\n[3 bytes omitted; JAI_LINK_OUTPUT_BYTES=6]\n"
        );
        assert_eq!(
            output.stderr,
            b"\n[9 bytes omitted; JAI_LINK_OUTPUT_BYTES=6]\n"
        );
    }

    #[test]
    fn normal_capture_consumes_the_actual_wait_before_withdrawing_authority() {
        let root = jai_test_support::TestRoot::new("grouped-normal-consumed-wait");
        let (canceller, mut cancellation) = crate::link_cancellation();
        let control = LinkControl {
            cancellation: Some(&mut cancellation),
            ..LinkControl::default()
        };
        let (mut child, tool) = finite_child(&root, &control);
        let pid = child.pid;
        let output = child
            .collect(&tool, StdoutRole::Diagnostic, read_pipe_chunk)
            .unwrap();
        assert_eq!(output.status.code(), Some(73));
        assert_eq!(output.stdout, b"stdout-37");
        assert_eq!(output.stderr, b"stderr-61");
        drop(child);
        assert_eq!(
            waitpid(Some(pid), WaitOptions::NOHANG).unwrap_err(),
            rustix::io::Errno::CHILD
        );
        canceller.cancel().unwrap();
        assert!(!control.files.is_unknown());
    }

    #[test]
    fn unknown_observation_withdraws_without_consuming_retry_or_resignalling() {
        for code in [
            rustix::io::Errno::CHILD.raw_os_error(),
            rustix::io::Errno::IO.raw_os_error(),
        ] {
            let root =
                jai_test_support::TestRoot::new("unknown-observation-retains-authority-withdrawal");
            let (canceller, mut cancellation) = crate::link_cancellation();
            let control = LinkControl {
                cancellation: Some(&mut cancellation),
                ..LinkControl::default()
            };
            let (mut child, tool) = finite_child(&root, &control);
            let pid = child.pid;
            drain(&mut child);
            let consumed = Cell::new(0);
            let error = child
                .settle_with(
                    |_| Err(io::Error::from_raw_os_error(code)),
                    |process| {
                        consumed.set(consumed.get() + 1);
                        process.wait()
                    },
                )
                .unwrap_err();
            assert_eq!(error.raw_os_error(), Some(code));
            assert_eq!(consumed.get(), 0);
            assert_eq!(
                control
                    .files
                    .snapshot()
                    .unknown
                    .as_ref()
                    .unwrap()
                    .resource
                    .as_ref(),
                Some(&tool)
            );
            drop(child);
            canceller.cancel().unwrap();
            canceller.forward_terminal_interrupt().unwrap();
            // Rescue is after the unknown outcome and withdrawn product owner.
            let (_, status) = waitpid(Some(pid), WaitOptions::empty()).unwrap().unwrap();
            assert_eq!(status.exit_status(), Some(73));
        }
    }

    #[test]
    fn failed_consuming_wait_has_no_destructor_retry_or_false_receipt() {
        let root = jai_test_support::TestRoot::new("unknown-consuming-wait");
        let (canceller, mut cancellation) = crate::link_cancellation();
        let control = LinkControl {
            cancellation: Some(&mut cancellation),
            ..LinkControl::default()
        };
        let (mut child, _) = finite_child(&root, &control);
        let pid = child.pid;
        drain(&mut child);
        let attempted = Cell::new(0);
        child
            .settle_with(observe_exit, |_| {
                attempted.set(attempted.get() + 1);
                Err(io::Error::from_raw_os_error(
                    rustix::io::Errno::CHILD.raw_os_error(),
                ))
            })
            .unwrap_err();
        assert_eq!(attempted.get(), 1);
        assert_eq!(
            control.files.snapshot().unknown.as_ref().unwrap().operation,
            CleanupOperation::ConsumeWait
        );
        drop(child);
        canceller.cancel().unwrap();
        assert_eq!(attempted.get(), 1);
        let (_, status) = waitpid(Some(pid), WaitOptions::empty()).unwrap().unwrap();
        assert_eq!(status.exit_status(), Some(73));
    }
}
