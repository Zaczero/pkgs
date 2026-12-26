//! Reference-counting hints for long-lived shared Python objects.

use pyo3::prelude::*;

/// Request CPython's deferred reference counting for a long-lived Python object.
///
/// On free-threaded CPython 3.14+ full-API builds (`Py_GIL_DISABLED`,
/// `not(Py_LIMITED_API)`), this calls
/// `PyUnstable_Object_EnableDeferredRefcount` to reduce atomic refcount
/// contention when many threads borrow the same object (for example cached
/// dispatch tables, interned descriptors, or static response headers).
///
/// Returns `true` if CPython enabled deferred reference counting for `obj`, or
/// `false` when unsupported by the object type or when built with the GIL, the
/// limited API, or Python < 3.14.
#[inline]
#[cfg_attr(
    not(all(Py_3_14, Py_GIL_DISABLED, not(Py_LIMITED_API))),
    expect(
        clippy::missing_const_for_fn,
        reason = "free-threaded CPython 3.14+ invokes CPython's C API at runtime"
    )
)]
pub fn enable_deferred_refcount(obj: &Bound<'_, PyAny>) -> bool {
    std::cfg_select! {
        all(Py_3_14, Py_GIL_DISABLED, not(Py_LIMITED_API)) => {
            unsafe extern "C" {
                fn PyUnstable_Object_EnableDeferredRefcount(
                    obj: *mut pyo3::ffi::PyObject,
                ) -> std::ffi::c_int;
            }
            // SAFETY: `obj` is a live Python object on an attached thread.
            // CPython 3.14+ accepts any live object and returns 1 if enabled
            // or 0 if unsupported, without setting an exception.
            unsafe { PyUnstable_Object_EnableDeferredRefcount(obj.as_ptr()) != 0 }
        },
        _ => {
            let _ = obj;
            false
        },
    }
}
