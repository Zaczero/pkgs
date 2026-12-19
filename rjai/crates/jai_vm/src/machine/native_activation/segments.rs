//! Compilation-wide admission to compiler-scheduled guest segments.
//!
//! A parked C/VM command retains its native owner but releases this access.
//! Explicit native-thread callbacks do not acquire a scheduled-root permit.

use std::sync::{Arc, Condvar, Mutex, PoisonError};

use super::ActivationIdentity;

#[derive(Default, Debug)]
pub(crate) struct GuestSegments {
    state: Mutex<SegmentState>,
    released: Condvar,
}

#[derive(Default, Debug)]
struct SegmentState {
    running: Option<ActivationIdentity>,
    /// A terminal native receiver is already owed access to unwind its own
    /// stack. Fresh guest work must not starve that quiescence obligation.
    terminal_waiters: usize,
}

#[derive(Debug)]
pub(super) struct GuestSegment {
    owner: ActivationIdentity,
    segments: Arc<GuestSegments>,
}

impl GuestSegments {
    pub(crate) fn available(&self) -> bool {
        let state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        state.running.is_none() && state.terminal_waiters == 0
    }

    pub(super) fn try_enter(self: &Arc<Self>, owner: ActivationIdentity) -> Option<GuestSegment> {
        let mut state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        if state.running.is_some() || state.terminal_waiters != 0 {
            return None;
        }
        state.running = Some(owner);
        Some(GuestSegment {
            owner,
            segments: Arc::clone(self),
        })
    }

    /// Admit cleanup on the original parked native thread. The coordinator
    /// remains free to serve the running root and release its segment.
    pub(super) fn enter_terminal(self: &Arc<Self>, owner: ActivationIdentity) -> GuestSegment {
        let mut state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        state.terminal_waiters += 1;
        self.released.notify_all();
        while state.running.is_some() {
            state = self
                .released
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        state.terminal_waiters -= 1;
        state.running = Some(owner);
        GuestSegment {
            owner,
            segments: Arc::clone(self),
        }
    }

    #[cfg(all(test, unix))]
    pub(crate) fn wait_for_terminal_waiter(&self) {
        let state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        let (state, _) = self
            .released
            .wait_timeout_while(state, std::time::Duration::from_secs(15), |state| {
                state.terminal_waiters == 0
            })
            .unwrap_or_else(PoisonError::into_inner);
        assert_ne!(
            state.terminal_waiters, 0,
            "the native receiver did not reach terminal admission"
        );
    }
}

impl Drop for GuestSegment {
    fn drop(&mut self) {
        crate::service_progress::preserving_native_errno(|| {
            let mut state = jai_ffi::lock_preserving_errno(&self.segments.state)
                .unwrap_or_else(PoisonError::into_inner);
            debug_assert_eq!(state.running, Some(self.owner));
            state.running = None;
            self.segments.released.notify_all();
        });
    }
}
