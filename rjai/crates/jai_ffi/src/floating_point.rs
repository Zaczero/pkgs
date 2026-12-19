//! Logical native execution state and its handoff through a C callback.

use std::cell::Cell;
use std::ptr::NonNull;

use crate::errno::LastError;

#[cfg(test)]
mod tests;

#[cfg(target_arch = "aarch64")]
pub use jai_abi::floating_point::Aarch64FpSnapshot as NativeFpSnapshot;
#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
compile_error!("native floating-point state requires an x86-64 or AArch64 compiler host");
#[cfg(target_arch = "x86_64")]
pub use jai_abi::floating_point::X86FpSnapshot as NativeFpSnapshot;

/// One execution's logical native environment. Transferable before entry, never shared.
pub struct NativeEnvironment {
    state: Cell<NativeFpSnapshot>,
    pub(crate) last_error: Cell<LastError>,
    // Only a synchronous callback suspends the entering thread's errno.
    // Never transport a TLS value with an ordinary execution.
    callback_errno: Option<i32>,
}

impl NativeEnvironment {
    /// A fresh execution starts with ordinary controls and ERROR_SUCCESS,
    /// never a stale compiler error from the first thread to enter it.
    pub fn ordinary() -> Self {
        #[cfg(target_arch = "x86_64")]
        {
            let mut captured = NativeFpSnapshot::ordinary(0);
            // SAFETY: the initialized image is aligned and FXSAVE does not change controls.
            unsafe {
                std::arch::asm!(
                    "fxsave64 [{image}]",
                    image = in(reg) &raw mut captured,
                    options(nostack, preserves_flags),
                );
            }
            Self::new(
                NativeFpSnapshot::ordinary(captured.mxcsr_mask()),
                LastError::default(),
            )
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self::new(NativeFpSnapshot::ordinary(), LastError::default())
        }
    }

    /// Seed a nested execution at native callback entry, before bookkeeping.
    pub fn from_snapshot(snapshot: NativeFpSnapshot) -> Self {
        Self::new(snapshot, LastError::capture())
    }

    fn new(snapshot: NativeFpSnapshot, last_error: LastError) -> Self {
        Self {
            state: Cell::new(snapshot),
            last_error: Cell::new(last_error),
            callback_errno: None,
        }
    }

    pub fn snapshot(&self) -> NativeFpSnapshot {
        self.state.get()
    }

    pub fn controls_are_ordinary(&self) -> bool {
        // SAFETY: this non-Sync cell is read only while its native writer is paused.
        // Read the controls in place rather than copying the whole x87/SSE image.
        unsafe { (*self.state.as_ptr()).controls_are_ordinary() }
    }

    /// Immediately before a callback segment runs on its entering thread,
    /// restore the real slot after VM-only preparation or service work.
    pub fn resume_callback_errno(&self) {
        if let Some(errno) = self.callback_errno {
            crate::set_errno(errno);
        }
    }

    /// Sample the real slot before any segment cleanup. This includes writes
    /// through a guest pointer as well as changes from nested native calls.
    pub fn suspend_callback_errno(&mut self) {
        if let Some(errno) = &mut self.callback_errno {
            *errno = crate::errno();
        }
    }

    /// Transfer the logical execution's state back to its entering callback.
    pub fn finish_callback(&self, callback: &mut CallbackEnvironment<'_>) {
        *callback.fp = self.snapshot();
        callback.last_error = self.last_error.get();
        callback.errno = self
            .callback_errno
            .expect("a callback retains its entering errno");
    }

    pub(crate) fn native_slot(&self) -> NonNull<NativeFpSnapshot> {
        NonNull::new(self.state.as_ptr()).expect("a Cell has a nonnull address")
    }
}

/// State exchanged with C across VM callback admission and cleanup. The
/// assembly image stays exactly one architectural FP snapshot. Dispatch
/// returns that image even on refusal or panic, but rolls back both error
/// codes in those cases. Only a successful handler publishes new errors.
/// Unlike Win32 last-error, errno has an address visible to guest code:
/// keep it in the entering thread's real slot while each guest segment runs.
pub struct CallbackEnvironment<'a> {
    fp: &'a mut NativeFpSnapshot,
    last_error: LastError,
    errno: i32,
}

impl CallbackEnvironment<'_> {
    /// Call at handler entry. Publish the activation's result only after the
    /// handler has released its temporary allocations and service claims.
    pub fn enter<T>(
        fp: &mut NativeFpSnapshot,
        handler: impl FnOnce(&mut CallbackEnvironment<'_>) -> T,
    ) -> T {
        let mut environment = CallbackEnvironment {
            fp,
            last_error: LastError::capture(),
            errno: crate::errno(),
        };
        let result = handler(&mut environment);
        crate::set_errno(environment.errno);
        environment.last_error.install();
        result
    }

    pub fn execution(&self) -> NativeEnvironment {
        NativeEnvironment {
            callback_errno: Some(self.errno),
            ..NativeEnvironment::new(*self.fp, self.last_error)
        }
    }
}
