use super::*;

pub(super) fn configure_process_group(command: &mut Command) -> Result<(), NativeChildCause> {
    #[cfg(target_os = "macos")]
    std::os::unix::process::CommandExt::process_group(command, 0);
    #[cfg(target_os = "linux")]
    {
        enable_subreaper()?;
        std::os::unix::process::CommandExt::process_group(command, 0);
        // nextest kills a test at its timeout without unwinding, so the
        // guard below never reaps the child; the kernel has to.
        // SAFETY: prctl is async-signal-safe and touches no parent state.
        unsafe {
            std::os::unix::process::CommandExt::pre_exec(command, || {
                rustix::process::set_parent_process_death_signal(Some(
                    rustix::process::Signal::KILL,
                ))
                .map_err(std::io::Error::from)
            });
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    return Err(NativeChildCause::UnsupportedPlatform);
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn enable_subreaper() -> Result<(), NativeChildCause> {
    use std::sync::OnceLock;
    static RESULT: OnceLock<Result<(), i32>> = OnceLock::new();
    match *RESULT.get_or_init(|| {
        rustix::process::set_child_subreaper(Some(
            rustix::process::Pid::from_raw(std::process::id() as i32).unwrap(),
        ))
        .map_err(|error| error.raw_os_error())
    }) {
        Ok(()) => Ok(()),
        Err(errno) => Err(NativeChildCause::Io {
            source: io::Error::from_raw_os_error(errno),
            context: NativeChildIoContext::EnableChildSubreaper,
        }),
    }
}

pub(super) fn terminate_process_group(pid: u32) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use rustix::process::{Pid, Signal, kill_process_group};
        match kill_process_group(Pid::from_raw(pid as i32).unwrap(), Signal::KILL) {
            Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
            // XNU killpg1 can return EPERM for a group containing only its
            // zombie leader. Require independent proof of absence after wait.
            #[cfg(target_os = "macos")]
            Err(rustix::io::Errno::PERM) => Ok(()),
            Err(error) => Err(io::Error::from(error)),
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "unsupported platform for native process groups",
    ))
}

pub(super) fn reap_process_group(
    pid: u32,
    receipt: Option<&super::super::fixture_custody::ReceiptWriter>,
) -> Result<(), NativeChildCause> {
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{Pid, WaitOptions, waitpgid};

        use super::super::fixture_custody::{ConsumedWait, DrainEnd, copy_wait_child};
        loop {
            if let Some(receipt) = receipt
                && let Err(error) = receipt.reserve_wait_evidence()
            {
                receipt.finish(DrainEnd::EvidenceUnavailable);
                return Err(NativeChildCause::WaitEvidenceUnavailable(error));
            }
            match waitpgid(Pid::from_raw(pid as i32).unwrap(), WaitOptions::empty()) {
                Ok(Some((child_pid, status))) => {
                    let exit = copy_wait_child(child_pid, status);
                    if let Some(receipt) = receipt {
                        match exit {
                            Ok(exit) => receipt.consumed(ConsumedWait::GroupExit(exit)),
                            Err(error) => receipt.fault(error),
                        }
                    }
                },
                Ok(None) => {
                    if let Some(receipt) = receipt {
                        receipt.finish(DrainEnd::UnexpectedNoStatus);
                    }
                    return Err(NativeChildCause::ProcessGroupWaitReturnedNoStatus);
                },
                Err(rustix::io::Errno::CHILD) => {
                    if let Some(receipt) = receipt {
                        receipt.finish(DrainEnd::Echild);
                    }
                    return Ok(());
                },
                Err(error) => {
                    if let Some(receipt) = receipt {
                        receipt.finish(DrainEnd::WaitError(error.raw_os_error()));
                    }
                    return Err(NativeChildCause::Io {
                        source: io::Error::from(error),
                        context: NativeChildIoContext::ReapProcessGroup,
                    });
                },
            }
        }
    }
    #[cfg(target_os = "macos")]
    {
        use rustix::process::{Pid, test_kill_process_group};

        use super::super::fixture_custody::DrainEnd;

        // launchd adopts and reaps orphans. ECHILD alone says nothing about
        // members that closed their pipes. Only probe after consuming the
        // leader: never deliver another signal to a potentially recycled ID.
        let group = Pid::from_raw(pid as i32).unwrap();
        let started = Instant::now();
        loop {
            match test_kill_process_group(group) {
                Err(rustix::io::Errno::SRCH) => {
                    if let Some(receipt) = receipt {
                        receipt.finish(DrainEnd::GroupGone);
                    }
                    return Ok(());
                },
                // XNU can also report EPERM while only zombies await launchd.
                // Bound that ambiguous case and preserve a persistent denial.
                Err(rustix::io::Errno::PERM) if started.elapsed() < Duration::from_secs(1) => {},
                Ok(()) => {},
                Err(error) => {
                    if let Some(receipt) = receipt {
                        receipt.finish(DrainEnd::WaitError(error.raw_os_error()));
                    }
                    return Err(NativeChildCause::Io {
                        source: error.into(),
                        context: NativeChildIoContext::ReapProcessGroup,
                    });
                },
            }
            thread::sleep(Duration::from_millis(1));
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = pid;
        Err(NativeChildCause::UnsupportedPlatform)
    }
}
