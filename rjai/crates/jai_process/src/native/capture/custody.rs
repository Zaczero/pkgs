use super::*;

/// Owns a spawned child and its process group until capture or drop completes.
///
/// The child handle, its output pipes, and its cleanup workers remain private;
/// dropping the owner terminates and reaps the owned group.
#[must_use = "a native child must be captured or dropped so it is terminated and reaped"]
pub struct NativeChild {
    pub(super) guard: CaptureGuard,
}

pub(super) struct CaptureGuard {
    #[cfg(windows)]
    pub(super) job: Option<crate::windows::Job>,
    pub(super) receipt: Option<super::super::fixture_custody::ReceiptWriter>,
    pub(super) child: Option<Child>,
    pub(super) pid: Option<u32>,
    pub(super) sender: Option<SyncSender<CaptureEvent>>,
    pub(super) receiver: Option<Receiver<CaptureEvent>>,
    pub(super) waiter: Option<JoinHandle<()>>,
    pub(super) readers: Vec<JoinHandle<()>>,
    pub(super) input_writer: Option<InputWriter>,
    pub(super) options: CaptureOptions,
    termination_requested: bool,
    cleaned: bool,
}

impl NativeChild {
    #[doc(hidden)]
    pub fn fixture_pid(&self) -> Result<u32, super::super::fixture_custody::CustodyFault> {
        self.guard
            .pid
            .ok_or(super::super::fixture_custody::CustodyFault::MissingEnrollment)
    }

    #[doc(hidden)]
    #[cfg(unix)]
    pub fn fixture_process_group(&self) -> Result<rustix::process::Pid, String> {
        let pid = self.fixture_pid().map_err(|error| error.to_string())?;
        let pid = rustix::process::Pid::from_raw(pid as i32)
            .ok_or_else(|| "fixture child has an invalid process ID".to_owned())?;
        rustix::process::getpgid(Some(pid))
            .map_err(|error| format!("read fixture child process group: {error}"))
    }

    #[doc(hidden)]
    pub fn fixture_descendant_installing(
        &mut self,
    ) -> Result<(), super::super::fixture_custody::CustodyFault> {
        self.guard
            .receipt
            .as_ref()
            .ok_or(super::super::fixture_custody::CustodyFault::MissingEnrollment)?
            .begin_descendant_installation()
    }

    #[doc(hidden)]
    pub fn fixture_register_descendant(
        &mut self,
        descendant_pid: u32,
    ) -> Result<(), super::super::fixture_custody::CustodyFault> {
        self.guard
            .receipt
            .as_ref()
            .ok_or(super::super::fixture_custody::CustodyFault::MissingEnrollment)?
            .register_descendant(descendant_pid)
    }

    #[doc(hidden)]
    pub fn fixture_descendant_not_spawned(
        &mut self,
    ) -> Result<(), super::super::fixture_custody::CustodyFault> {
        self.guard
            .receipt
            .as_ref()
            .ok_or(super::super::fixture_custody::CustodyFault::MissingEnrollment)?
            .descendant_not_spawned()
    }

    #[doc(hidden)]
    pub fn fixture_no_descendant(
        &mut self,
    ) -> Result<(), super::super::fixture_custody::CustodyFault> {
        self.guard
            .receipt
            .as_ref()
            .ok_or(super::super::fixture_custody::CustodyFault::MissingEnrollment)?
            .seal_no_descendant()
    }
}

impl CaptureGuard {
    pub(super) fn prepared(
        sender: SyncSender<CaptureEvent>,
        receiver: Receiver<CaptureEvent>,
    ) -> Self {
        Self {
            #[cfg(windows)]
            job: None,
            receipt: None,
            child: None,
            pid: None,
            sender: Some(sender),
            receiver: Some(receiver),
            waiter: None,
            readers: Vec::with_capacity(2),
            input_writer: None,
            options: CaptureOptions::default(),
            termination_requested: false,
            cleaned: false,
        }
    }

    pub(super) fn install_child(&mut self, child: Child) {
        if let Some(receipt) = &self.receipt {
            receipt.installed(child.id());
        }
        self.pid = Some(child.id());
        self.child = Some(child);
    }

    pub(super) fn fail(
        failure: &mut Option<NativeChildFailure>,
        operation: NativeChildOperation,
        label: &str,
        cause: NativeChildCause,
    ) {
        if let Some(failure) = failure {
            failure.append_cleanup(NativeChildFailureDetail::new(operation, label, cause));
        } else {
            *failure = Some(NativeChildFailure::new(operation, label, cause));
        }
    }

    pub(super) fn fail_io(
        failure: &mut Option<NativeChildFailure>,
        operation: NativeChildOperation,
        label: &str,
        context: NativeChildIoContext,
        error: io::Error,
    ) {
        Self::fail(failure, operation, label, NativeChildCause::Io {
            source: error,
            context,
        });
    }

    fn record_input_completion(
        completion: InputCompletion,
        label: &str,
        failure: &mut Option<NativeChildFailure>,
    ) {
        match completion {
            InputCompletion::Written => {},
            InputCompletion::Io(error) => Self::fail_io(
                failure,
                NativeChildOperation::Stdin,
                label,
                NativeChildIoContext::WriteStdin,
                error,
            ),
            InputCompletion::Panicked => Self::fail(
                failure,
                NativeChildOperation::Stdin,
                label,
                NativeChildCause::WorkerPanicked("stdin writer panicked".to_owned()),
            ),
        }
    }

    pub(super) fn reconcile_input_completion(
        &self,
        label: &str,
        failure: &mut Option<NativeChildFailure>,
    ) -> bool {
        let Some(completion) = self
            .input_writer
            .as_ref()
            .and_then(|writer| InputWriter::take_completion(&writer.completion))
        else {
            return false;
        };
        Self::record_input_completion(completion, label, failure);
        true
    }

    pub(super) fn terminate(&mut self, failure: &mut Option<NativeChildFailure>, label: &str) {
        if self.termination_requested {
            return;
        }
        self.termination_requested = true;
        #[cfg(not(windows))]
        let result = self.pid.map(terminate_process_group);
        #[cfg(windows)]
        let result = self.job.as_ref().map(crate::windows::Job::terminate);
        if let Some(Err(error)) = result {
            // Kick the kill-on-close fallback before waiting on pipe workers.
            // This loses job accounting, so retain the original failure.
            #[cfg(windows)]
            drop(self.job.take());
            Self::fail_io(
                failure,
                NativeChildOperation::Observe,
                label,
                NativeChildIoContext::TerminateProcessGroup,
                error,
            );
        }
    }

    pub(super) fn cleanup(
        &mut self,
        label: &str,
        failure: &mut Option<NativeChildFailure>,
    ) -> Option<ExitStatus> {
        if self.cleaned {
            return None;
        }
        self.cleaned = true;
        if let Some(receipt) = &self.receipt {
            receipt.begin();
        }
        self.reconcile_input_completion(label, failure);
        self.sender.take();
        if self.child.is_some() {
            self.terminate(failure, label);
        }
        // Termination ends pipe I/O. Drain until every worker drops its sender:
        // joining with a full queue deadlocks, while closing it loses wait errors.
        if let Some(receiver) = self.receiver.take() {
            for event in receiver {
                Self::record_waiter_event(event, label, failure);
            }
        }
        if let Some(waiter) = self.waiter.take() {
            match waiter.join() {
                Ok(()) => {},
                Err(_) => Self::fail(
                    failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::WorkerPanicked("child waiter panicked".to_owned()),
                ),
            }
        }
        let status = self.child.take().and_then(|mut child| match child.wait() {
            Ok(status) => {
                if let Some(receipt) = &self.receipt {
                    receipt.consumed(super::super::fixture_custody::ConsumedWait::DirectChild {
                        pid: child.id(),
                        status,
                    });
                }
                Some(status)
            },
            Err(error) => {
                Self::fail_io(
                    failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildIoContext::ReapChild,
                    error,
                );
                None
            },
        });
        if let Some(writer) = self.input_writer.take() {
            let InputWriter { thread, completion } = writer;
            let joined = thread.join();
            if let Some(completion) = InputWriter::take_completion(&completion) {
                Self::record_input_completion(completion, label, failure);
            }
            if joined.is_err() {
                Self::fail(
                    failure,
                    NativeChildOperation::Stdin,
                    label,
                    NativeChildCause::WorkerPanicked("stdin writer panicked".to_owned()),
                );
            }
        }
        for reader in self.readers.drain(..) {
            if reader.join().is_err() {
                Self::fail(
                    failure,
                    NativeChildOperation::Observe,
                    label,
                    NativeChildCause::WorkerPanicked("output reader panicked".to_owned()),
                );
            }
        }
        #[cfg(windows)]
        let drain = self.job.as_ref().map(|job| {
            use super::super::fixture_custody::DrainEnd;
            let result = job.wait_empty();
            if let Some(receipt) = &self.receipt {
                receipt.finish(match &result {
                    Ok(()) => DrainEnd::JobEmpty,
                    Err(error) => error
                        .raw_os_error()
                        .map_or(DrainEnd::EvidenceUnavailable, DrainEnd::WaitError),
                });
            }
            result.map_err(|source| NativeChildCause::Io {
                source,
                context: NativeChildIoContext::ReapProcessGroup,
            })
        });
        #[cfg(not(windows))]
        let drain = self
            .pid
            .map(|pid| reap_process_group(pid, self.receipt.as_ref()));
        if let Some(Err(cause)) = drain {
            Self::fail(failure, NativeChildOperation::Observe, label, cause);
        }
        if has_capture_fault!(self.options, CleanupSecondary) {
            Self::fail(
                failure,
                NativeChildOperation::Observe,
                label,
                NativeChildCause::CleanupFailure("synthetic cleanup failure".to_owned()),
            );
        }
        status
    }

    fn record_waiter_event(
        event: CaptureEvent,
        label: &str,
        failure: &mut Option<NativeChildFailure>,
    ) {
        let cause = match event {
            CaptureEvent::Child(Err(cause)) => cause,
            CaptureEvent::WorkerPanicked(detail) => NativeChildCause::WorkerPanicked(detail),
            _ => return,
        };
        Self::fail(failure, NativeChildOperation::Observe, label, cause);
    }
}

impl Drop for CaptureGuard {
    fn drop(&mut self) {
        let mut ignored = None;
        let _ = self.cleanup("native child cleanup", &mut ignored);
    }
}
