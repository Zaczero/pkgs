//! Explicit tool admission and protected private process-group authority.

use std::sync::{Arc, Condvar, Mutex};

#[cfg(unix)]
use rustix::process::{Pid, Signal};

use crate::{CleanupCause, CleanupOperation, FileCustody, LinkError, LinkerProcessEvent};

#[cfg(unix)]
pub(crate) type ProcessGroup = Pid;

#[cfg(windows)]
pub(crate) struct ProcessGroup {
    pub(crate) pid: u32,
    pub(crate) job: Arc<jai_process::windows::Job>,
}

#[cfg(unix)]
fn signal_group(group: &ProcessGroup, request: Request) -> std::io::Result<()> {
    let signal = match request {
        Request::None => return Ok(()),
        Request::TerminalInterrupt => Signal::INT,
        Request::ForcedCancel => Signal::KILL,
    };
    rustix::process::kill_process_group(*group, signal).map_err(Into::into)
}

#[cfg(windows)]
fn signal_group(group: &ProcessGroup, request: Request) -> std::io::Result<()> {
    match request {
        Request::None => Ok(()),
        Request::TerminalInterrupt => forward_console_break(group.pid),
        Request::ForcedCancel => group.job.terminate(),
    }
}

#[cfg(windows)]
#[allow(
    unsafe_code,
    reason = "Win32 console group signaling has no standard-library API"
)]
fn forward_console_break(pid: u32) -> std::io::Result<()> {
    use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};

    // SAFETY: this takes two integers, with no memory preconditions. The active
    // child owns a live process handle and was created as a new console group;
    // this function runs under the lock that serializes authority withdrawal.
    if unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Request {
    #[default]
    None,
    TerminalInterrupt,
    ForcedCancel,
}

enum Active {
    Preparing,
    Running {
        group: ProcessGroup,
        forced_delivery: bool,
    },
}

#[derive(Default)]
struct State {
    request: Request,
    active: Option<Active>,
    delivery_failures: Vec<CleanupCause>,
    prepared_delivery: Option<(Request, Result<(), CleanupCause>)>,
}

#[derive(Default)]
pub(crate) struct SharedCancellation {
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Clone)]
/// The control half of one operation; it owns no consuming wait.
pub struct LinkCanceller(Arc<SharedCancellation>);

/// Exclusive tool-admission input. Use a fresh pair for an independent operation.
pub struct LinkCancellation(Arc<SharedCancellation>);

pub fn link_cancellation() -> (LinkCanceller, LinkCancellation) {
    let shared = Arc::new(SharedCancellation::default());
    (LinkCanceller(shared.clone()), LinkCancellation(shared))
}

impl LinkCanceller {
    /// Close future admission and forcibly terminate the currently owned group.
    /// Delivery success is not a stream or consuming-wait receipt.
    pub fn cancel(&self) -> std::io::Result<()> {
        self.request(Request::ForcedCancel)
    }

    /// Close future admission and forward the platform terminal interrupt (SIGINT
    /// on Unix, Ctrl+Break on Windows) without forcing capture teardown.
    pub fn forward_terminal_interrupt(&self) -> std::io::Result<()> {
        self.request(Request::TerminalInterrupt)
    }

    fn request(&self, request: Request) -> std::io::Result<()> {
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if state.request != Request::ForcedCancel {
            state.request = request;
        }
        let preparing = matches!(state.active, Some(Active::Preparing));
        while matches!(state.active, Some(Active::Preparing)) {
            state = self
                .0
                .changed
                .wait(state)
                .unwrap_or_else(|error| error.into_inner());
        }
        if preparing {
            return match &state.prepared_delivery {
                Some((delivered, _)) if *delivered != request => Err(std::io::Error::other(
                    "terminal forwarding was superseded by explicit forced cancellation",
                )),
                Some((_, Err(cause))) => Err(match cause.os_error {
                    Some(code) => std::io::Error::from_raw_os_error(code),
                    None => std::io::Error::other(cause.message.clone()),
                }),
                Some((_, Ok(()))) | None => Ok(()),
            };
        }
        SharedCancellation::deliver(&mut state, request)
    }
}

impl LinkCancellation {
    /// Serializes admission with a cancellation request, not with publication I/O.
    pub fn admit_publication(&self) -> Result<(), LinkError> {
        let state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        admission(state.request)
    }
}

fn admission(request: Request) -> Result<(), LinkError> {
    match request {
        Request::None => Ok(()),
        Request::ForcedCancel => Err(LinkError::Cancelled),
        Request::TerminalInterrupt => Err(LinkError::Driver {
            operation: "admit tool work",
            message: "terminal interruption closed tool admission".into(),
        }),
    }
}

impl SharedCancellation {
    fn deliver(state: &mut State, request: Request) -> std::io::Result<()> {
        let Some(Active::Running {
            group,
            forced_delivery,
        }) = state.active.as_mut()
        else {
            return Ok(());
        };
        match signal_group(group, request) {
            Ok(()) => {
                if request == Request::ForcedCancel {
                    *forced_delivery = true;
                }
                Ok(())
            },
            Err(error) => {
                state
                    .delivery_failures
                    .push(CleanupCause::io(CleanupOperation::SignalGroup, &error));
                Err(error)
            },
        }
    }
}

#[derive(Default)]
pub struct LinkControl<'a> {
    pub cancellation: Option<&'a mut LinkCancellation>,
    pub observer: Option<&'a mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>>,
    pub files: FileCustody,
}

impl LinkControl<'_> {
    pub fn reborrow(&mut self) -> LinkControl<'_> {
        LinkControl {
            cancellation: self.cancellation.as_deref_mut(),
            observer: self.observer.as_mut().map(|observer| {
                &mut **observer as &mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>
            }),
            files: self.files.clone(),
        }
    }

    pub fn reborrow_without_observer(&mut self) -> LinkControl<'_> {
        LinkControl {
            cancellation: self.cancellation.as_deref_mut(),
            observer: None,
            files: self.files.clone(),
        }
    }

    pub fn check_admission(&self) -> Result<(), LinkError> {
        if let Some(cancellation) = self.cancellation.as_deref() {
            cancellation
                .admit_publication()
                .map_err(|error| error.with_cleanup(self.files.snapshot()))?;
        }
        if self.files.is_unknown() {
            return Err(LinkError::Driver {
                operation: "admit tool work",
                message: "producer custody is unknown".into(),
            }
            .with_cleanup(self.files.snapshot()));
        }
        Ok(())
    }

    pub(crate) fn prepare_group(&self) -> Result<GroupAdmission, LinkError> {
        self.check_admission()?;
        let shared = self.cancellation.as_deref().map_or_else(
            || Arc::new(SharedCancellation::default()),
            |cancellation| cancellation.0.clone(),
        );
        {
            let mut state = shared
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            admission(state.request)?;
            state.active = Some(Active::Preparing);
            state.prepared_delivery = None;
        }
        Ok(GroupAdmission {
            shared,
            installed: false,
        })
    }
}

pub(crate) struct GroupAdmission {
    shared: Arc<SharedCancellation>,
    installed: bool,
}

impl GroupAdmission {
    pub(crate) fn install(mut self, group: ProcessGroup) -> GroupAuthority {
        {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.active = Some(Active::Running {
                group,
                forced_delivery: false,
            });
            let request = state.request;
            let result = SharedCancellation::deliver(&mut state, request)
                .map_err(|error| CleanupCause::io(CleanupOperation::SignalGroup, &error));
            state.prepared_delivery = Some((request, result));
            self.shared.changed.notify_all();
        }
        self.installed = true;
        GroupAuthority {
            shared: self.shared.clone(),
        }
    }
}

impl Drop for GroupAdmission {
    fn drop(&mut self) {
        if !self.installed {
            self.shared
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .active = None;
            self.shared.changed.notify_all();
        }
    }
}

pub(crate) struct GroupAuthority {
    shared: Arc<SharedCancellation>,
}

impl GroupAuthority {
    pub(crate) fn force_stop(&self) -> std::io::Result<()> {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.request = Request::ForcedCancel;
        SharedCancellation::deliver(&mut state, Request::ForcedCancel)
    }

    pub(crate) fn consume(
        &self,
        wait: impl FnOnce() -> std::io::Result<std::process::ExitStatus>,
    ) -> std::io::Result<(std::process::ExitStatus, bool)> {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let forced = matches!(
            state.active,
            Some(Active::Running {
                forced_delivery: true,
                ..
            })
        );
        let result = wait();
        state.active = None;
        if result.is_err() {
            state.request = Request::ForcedCancel;
        }
        self.shared.changed.notify_all();
        result.map(|status| (status, forced))
    }

    pub(crate) fn withdraw_unknown(&self) {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.active = None;
        state.request = Request::ForcedCancel;
        self.shared.changed.notify_all();
    }

    pub(crate) fn record_delivery_failures(&self, files: &FileCustody, tool: &std::path::Path) {
        let failures = {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            std::mem::take(&mut state.delivery_failures)
        };
        for failure in failures {
            files.record_cleanup(failure.at_resource(tool));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forced_cancel_closes_tool_and_publication_admission_without_a_spawn() {
        let (canceller, mut cancellation) = link_cancellation();
        canceller.cancel().unwrap();
        let control = LinkControl {
            cancellation: Some(&mut cancellation),
            ..LinkControl::default()
        };
        assert!(matches!(
            control.check_admission(),
            Err(LinkError::Cancelled)
        ));
        assert!(matches!(control.prepare_group(), Err(LinkError::Cancelled)));
    }

    #[test]
    fn terminal_request_is_not_forced_cancellation_and_cannot_weaken_it() {
        let (canceller, cancellation) = link_cancellation();
        canceller.forward_terminal_interrupt().unwrap();
        let error = cancellation.admit_publication().unwrap_err();
        assert!(matches!(error, LinkError::Driver {
            operation: "admit tool work",
            ..
        }));
        canceller.cancel().unwrap();
        canceller.forward_terminal_interrupt().unwrap();
        assert!(matches!(
            cancellation.admit_publication(),
            Err(LinkError::Cancelled)
        ));
    }

    #[test]
    fn abandoned_preparing_spawn_wakes_the_requester_and_keeps_admission_closed() {
        let (canceller, mut cancellation) = link_cancellation();
        let control = LinkControl {
            cancellation: Some(&mut cancellation),
            ..LinkControl::default()
        };
        let admission = control.prepare_group().unwrap();
        let worker = std::thread::spawn(move || canceller.cancel());
        drop(admission);
        worker.join().unwrap().unwrap();
        assert!(matches!(
            control.check_admission(),
            Err(LinkError::Cancelled)
        ));
    }
}
