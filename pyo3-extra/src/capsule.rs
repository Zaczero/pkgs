//! One-shot transfers and scoped reads of named native capsule payloads.
//!
//! The lock belongs to the Python object, not the extension library. This
//! coordinates cooperating consumers of the *same capsule*, not aliases through
//! other capsules or foreign code which does not participate in this protocol.
use std::ffi::CStr;

use pyo3::prelude::*;
use pyo3::sync::critical_section::with_critical_section;
use pyo3::types::PyCapsule;

/// # Safety
/// `name` must identify a stable, writable, initialized `T` in the capsule.
/// All accesses must coordinate on that capsule, and `f` must neither suspend
/// the section nor retain a pointer into `T`.
unsafe fn with_slot<T, R>(
    capsule: &Bound<'_, PyCapsule>,
    name: &CStr,
    f: impl FnOnce(&mut T) -> R,
) -> PyResult<R> {
    // The association is stable. Lookup need not lock the payload, and name
    // mismatch exceptions must be created outside the critical section.
    let mut ptr = capsule.pointer_checked(Some(name))?.cast::<T>();
    with_critical_section(capsule, || {
        // SAFETY: the caller establishes the type, liveness and participation
        // of all accessors. `f` cannot suspend this section or retain the borrow.
        Ok(f(unsafe { ptr.as_mut() }))
    })
}

/// Replace a live payload with its inert state, returning the sole owner.
/// `None` means it was already consumed; a name mismatch is an error.
/// Neither the old nor the replacement value is dropped inside the section.
///
/// # Safety
/// The producer must supply a writable, initialized `T` at the named pointer,
/// stable while the capsule lives. All overlapping accesses must synchronize
/// on this same capsule. `is_live` must only inspect native data, without
/// detaching, entering Python, or invoking foreign callbacks. `empty` must
/// leave the capsule valid, inert and safe for its original destructor.
pub unsafe fn take_if_live<T>(
    capsule: &Bound<'_, PyCapsule>,
    name: &CStr,
    is_live: fn(&T) -> bool,
    mut empty: T,
) -> PyResult<Option<T>> {
    // SAFETY: the caller establishes the named payload contract. The swap
    // transfers ownership without releasing either payload under the lock.
    let moved = unsafe {
        with_slot(capsule, name, |slot| {
            if is_live(slot) {
                std::mem::swap(slot, &mut empty);
                true
            } else {
                false
            }
        })
    }?;
    Ok(moved.then_some(empty))
}

/// Inspect a live named payload without consuming it. An incorrect name or
/// released slot yields `None`; only an owned result may outlive the section.
///
/// # Safety
/// The stable, writable payload and synchronization requirements of
/// [`take_if_live`] apply. Both functions must be native, callback-free
/// operations that cannot suspend the critical section (even on error).
/// Pointers into the payload or its ownership tree may not escape `inspect`.
pub unsafe fn read_if_live<T, R, F: FnOnce(&T) -> R>(
    capsule: &Bound<'_, PyCapsule>,
    name: &CStr,
    is_live: fn(&T) -> bool,
    inspect: F,
) -> Option<R> {
    // SAFETY: caller ensures the slot and closure satisfy the contract above.
    unsafe { with_slot(capsule, name, |slot| is_live(slot).then(|| inspect(slot))) }
        .ok()
        .flatten()
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn borrow_then_move_exactly_once() {
        Python::initialize();
        Python::attach(|py| {
            let name = c"owned_string";
            let capsule = PyCapsule::new_with_value(py, Some(String::from("abc")), name).unwrap();
            // SAFETY: this test is the sole publisher/accessor of the typed slot;
            // `None` is inert, and the closures only inspect native state.
            unsafe {
                assert_eq!(
                    read_if_live(&capsule, name, Option::is_some, |s: &Option<String>| s
                        .as_ref()
                        .map(String::len)),
                    Some(Some(3))
                );
                let take = || take_if_live(&capsule, name, Option::is_some, None::<String>);
                assert_eq!(take().unwrap().flatten().as_deref(), Some("abc"));
                assert_eq!(take().unwrap(), None);
                assert_eq!(
                    read_if_live(&capsule, name, Option::<String>::is_some, |_| ()),
                    None
                );
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn competing_consumers_get_one_owner() {
        Python::initialize();
        let capsule = Python::attach(|py| {
            PyCapsule::new_with_value(py, Some(String::from("abc")), c"owned_string")
                .unwrap()
                .unbind()
        });
        let start = Barrier::new(2);
        let take = || {
            start.wait();
            Python::attach(|py| {
                // SAFETY: both consumers use the same capsule and inert state;
                // the destructor cannot run while either thread borrows `capsule`.
                unsafe {
                    take_if_live(
                        capsule.bind(py),
                        c"owned_string",
                        Option::is_some,
                        None::<String>,
                    )
                }
                .unwrap()
                .flatten()
            })
        };
        let (a, b) = thread::scope(|scope| {
            let other = scope.spawn(take);
            (take(), other.join().unwrap())
        });
        assert_eq!(a.xor(b).as_deref(), Some("abc"));
    }
}
