use std::process::{Command, Output};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;
use std::{io, thread};

/// Only a settled outcome permits a caller to release the child's backing.
#[derive(Debug)]
pub enum CommandFailure {
    Settled(io::Error),
    OutcomeUnknown(io::Error),
}

/// Capture bounded output and terminate/reap the owned process group.
///
/// The execution deadline initiates termination. A separate cleanup deadline
/// bounds the caller's wait for kernel reaping and pipe-worker completion. If
/// cleanup has not completed by then, the lifecycle worker retains the child
/// owner and the caller must preserve every input/output backing it uses.
/// Failed commands also retain backing: nested tools can own additional
/// process groups, and a compiler's failure status does not certify that those
/// tools released their inputs. Only failure before spawn permits cleanup.
#[expect(
    clippy::let_underscore_must_use,
    reason = "the caller may have timed out and dropped the result receiver"
)]
pub fn run_command(
    mut command: Command,
    timeout: Duration,
    cleanup_timeout: Duration,
    label: &str,
) -> Result<Output, CommandFailure> {
    let (sender, receiver) = mpsc::sync_channel(1);
    let worker_label = label.to_owned();
    thread::Builder::new()
        .name(format!("{label}-lifecycle"))
        .spawn(move || {
            let result = crate::run_command_builder_with_timeout(&mut command, timeout, &worker_label)
                .map_err(|failure| {
                    if matches!(failure.operation(),
                        crate::NativeChildOperation::Prepare | crate::NativeChildOperation::Spawn)
                    {
                        CommandFailure::Settled(io::Error::other(failure))
                    } else {
                        CommandFailure::OutcomeUnknown(io::Error::other(failure))
                    }
                })
                .and_then(|output| {
                    if !output.status.success() {
                        Err(CommandFailure::OutcomeUnknown(io::Error::other(format!(
                            "{worker_label}: child failed with {}; nested tool outcomes are unknown\nstdout:\n{}stderr:\n{}",
                            output.status,
                            String::from_utf8_lossy(&output.stdout),
                            String::from_utf8_lossy(&output.stderr),
                        ))))
                    } else {
                        Ok(output)
                    }
                });
            let _ = sender.send(result);
        })
        .map_err(CommandFailure::Settled)?;
    match receiver.recv_timeout(timeout.saturating_add(cleanup_timeout)) {
        Ok(result) => result,
        Err(RecvTimeoutError::Timeout) => Err(CommandFailure::OutcomeUnknown(io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "{label}: child cleanup deadline expired; lifecycle ownership remains with the capture worker"
            ),
        ))),
        Err(RecvTimeoutError::Disconnected) => {
            Err(CommandFailure::OutcomeUnknown(io::Error::other(format!(
                "{label}: child lifecycle worker exited without a settled outcome"
            ))))
        },
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;
    use std::os::unix::process::CommandExt;

    use rustix::process::{
        Pid, PidfdFlags, Signal, WaitId, WaitIdOptions, pidfd_open, pidfd_send_signal, waitid,
    };

    use super::*;

    struct DetachedChild {
        pid: Pid,
        pidfd: rustix::fd::OwnedFd,
    }

    impl Drop for DetachedChild {
        fn drop(&mut self) {
            let signal = pidfd_send_signal(&self.pidfd, Signal::KILL);
            if let Err(error) = waitid(WaitId::Pid(self.pid), WaitIdOptions::EXITED)
                && error != rustix::io::Errno::CHILD
                && !std::thread::panicking()
            {
                panic!("cannot reap detached fixture: {error}; termination result: {signal:?}");
            }
        }
    }

    #[test]
    fn cleanup_deadline_returns_unknown_while_detached_descendant_holds_pipes() {
        let (mut control, peer) = UnixStream::pair().unwrap();
        let mut command = Command::new("python3");
        // Capture installs null stdin. Give only this child the private control
        // socket after stdio setup, leaving both output pipes under capture.
        // SAFETY: dup2 is async-signal-safe and changes only the child's fd table.
        unsafe {
            command.pre_exec(move || rustix::stdio::dup2_stdin(&peer).map_err(io::Error::from));
        }
        command.args([
            "-c",
            r#"
import os
r,w=os.pipe()
pid=os.fork()
if pid == 0:
    os.close(r)
    os.setsid()
    os.write(0, os.getpid().to_bytes(4, 'little'))
    os.write(w,b'ready')
    os.close(w)
    os.read(0,1)
else:
    os.close(w)
    assert os.read(r,5)==b'ready'
    os.close(r)
"#,
        ]);
        let runner = thread::spawn(move || {
            run_command(
                command,
                Duration::from_secs(2),
                Duration::from_millis(100),
                "detached-owner",
            )
        });
        control
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut identity = [0; 4];
        control.read_exact(&mut identity).unwrap();
        let pid = Pid::from_raw(i32::from_le_bytes(identity)).unwrap();
        let child = DetachedChild {
            pid,
            pidfd: pidfd_open(pid, PidfdFlags::empty()).unwrap(),
        };
        let result = runner.join().unwrap();
        assert!(
            matches!(result, Err(CommandFailure::OutcomeUnknown(_))),
            "{result:?}"
        );
        // The descendant still owns both capture pipes at the return boundary.
        assert!(
            waitid(
                WaitId::Pid(pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT
            )
            .unwrap()
            .is_none()
        );
        control.write_all(b"!").unwrap();
        let status = waitid(WaitId::Pid(pid), WaitIdOptions::EXITED).unwrap();
        assert!(status.is_some(), "detached descendant was not reaped");
        drop(child);
    }
}
