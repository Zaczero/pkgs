//! Thread-local native errno and compiler bookkeeping that must preserve it.

use std::ptr::NonNull;

/// Last-error belongs to the logical native execution, not whichever host
/// thread prepared or resumed it. Unlike errno it has no guest-visible address.
#[derive(Clone, Copy, Default)]
pub(crate) struct LastError {
    #[cfg(windows)]
    code: u32,
}

impl LastError {
    pub(crate) fn capture() -> Self {
        Self {
            #[cfg(windows)]
            // SAFETY: reads only the calling thread's last-error code.
            code: unsafe { windows_sys::Win32::Foundation::GetLastError() },
        }
    }

    pub(crate) fn install(self) {
        #[cfg(windows)]
        // SAFETY: all DWORD values are valid; this changes only the calling thread.
        unsafe {
            windows_sys::Win32::Foundation::SetLastError(self.code)
        };
    }
}

/// The calling thread's C `errno`.
pub fn errno() -> i32 {
    let slot = errno_location();
    // SAFETY: the platform returns this thread's live errno slot.
    unsafe { *slot.as_ptr() }
}

/// Set the calling thread's C `errno`.
pub fn set_errno(value: i32) {
    let slot = errno_location();
    // SAFETY: the platform returns this thread's live errno slot.
    unsafe { *slot.as_ptr() = value };
}

/// Acquire compiler-owned synchronization without changing the native caller's
/// errno. The protected operation still observes and may update the real slot.
pub fn lock_preserving_errno<T>(
    mutex: &std::sync::Mutex<T>,
) -> std::sync::LockResult<std::sync::MutexGuard<'_, T>> {
    // A contended futex wait may return EAGAIN even when locking succeeds.
    preserving_native_errno(|| mutex.lock())
}

/// Run compiler bookkeeping without publishing its errno, including on unwind.
pub fn preserving_native_errno<T>(operation: impl FnOnce() -> T) -> T {
    struct Restore(NonNull<i32>, i32);
    impl Drop for Restore {
        fn drop(&mut self) {
            // SAFETY: this guard never leaves the thread that owns the slot.
            unsafe { *self.0.as_ptr() = self.1 };
        }
    }
    let slot = errno_location();
    // SAFETY: the platform returned this thread's live slot.
    let _restore = Restore(slot, unsafe { *slot.as_ptr() });
    operation()
}

/// Compiler bookkeeping: acquisition preserves errno and recovers poisoned state.
#[derive(Debug, Default)]
pub struct BookkeepingMutex<T>(std::sync::Mutex<T>);

impl<T> BookkeepingMutex<T> {
    pub const fn new(value: T) -> Self {
        Self(std::sync::Mutex::new(value))
    }

    pub fn lock(&self) -> std::sync::MutexGuard<'_, T> {
        lock_preserving_errno(&self.0).unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

pub(crate) fn errno_location() -> NonNull<i32> {
    #[cfg(windows)]
    unsafe extern "C" {
        fn _errno() -> *mut i32;
    }
    #[cfg(windows)]
    let location = _errno;
    #[cfg(target_os = "linux")]
    let location = libc::__errno_location;
    #[cfg(target_os = "macos")]
    let location = libc::__error;
    // SAFETY: each C runtime exposes its nonnull thread-local errno slot.
    unsafe { NonNull::new_unchecked(location()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bookkeeping_restores_errno_on_unwind_and_recovers_poison() {
        let lock = BookkeepingMutex::new(0);
        set_errno(42);
        let panic = std::panic::catch_unwind(|| {
            preserving_native_errno(|| {
                let mut guard = lock.lock();
                *guard = 7;
                set_errno(19);
                panic!("interrupted bookkeeping");
            })
        });
        assert!(panic.is_err());
        assert_eq!(errno(), 42);
        assert_eq!(*lock.lock(), 7);
        assert_eq!(errno(), 42);
    }
}
