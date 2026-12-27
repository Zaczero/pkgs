//! Internal layout shared by the two native modules, built separately.
//!
//! The capsule contains only function metadata. All Python references live
//! on a traversable Python owner, including the borrowed dispatch context.
//! Requests and operations are valid only during that call, on the same thread
//! attached to Python. No unwinding across this boundary in either direction.

#![no_std]

use core::ffi::{CStr, c_void};

/// Negotiate during startup; check the capsule separately before use.
pub const DISPATCH_KEY: &str = "h2corn._http.dispatch.v1";
pub const CAPSULE_NAME: &CStr = c"h2corn.http.fast.v1";
/// A pending body is not an empty body. Only this probe can return `FAST_WAIT`.
pub const BODY_PENDING: u32 = 1;

/// Failure, optionally with a Python exception. Never retry.
pub const FAST_ERROR: i32 = -1;
/// Return the result of the selected operation directly: HANDLED or ERROR.
pub const FAST_HANDLED: i32 = 1;
/// No effects: call again with the complete body. Requires `BODY_PENDING`.
pub const FAST_WAIT: i32 = 2;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FastSlice {
    pub ptr: *const u8,
    pub len: usize,
}

impl FastSlice {
    pub const fn from_bytes(bytes: &[u8]) -> Self {
        Self {
            ptr: bytes.as_ptr(),
            len: bytes.len(),
        }
    }

    /// Accept null only for an empty slice.
    ///
    /// # Safety
    /// A nonempty, non-null slice must be one allocation, valid for immutable
    /// reads of `len` initialized bytes for this borrow, with `len <= isize::MAX`.
    pub const unsafe fn as_bytes(&self) -> Option<&[u8]> {
        if self.len == 0 {
            Some(&[])
        } else if self.ptr.is_null() {
            None
        } else {
            // SAFETY: the foreign caller guarantees this contiguous, live extent.
            Some(unsafe { core::slice::from_raw_parts(self.ptr, self.len) })
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FastHeader {
    pub name: FastSlice,
    pub value: FastSlice,
}

impl FastHeader {
    pub const fn new(name: &[u8], value: &[u8]) -> Self {
        Self {
            name: FastSlice::from_bytes(name),
            value: FastSlice::from_bytes(value),
        }
    }
}

/// The host copies every byte before returning. Admission need not mean delivery.
pub type FastEmit = unsafe extern "C" fn(
    sink: *mut c_void,
    status: u16,
    headers: *const FastHeader,
    count: usize,
    body: *const u8,
    len: usize,
) -> i32;

/// `data` is a borrowed, non-null `PyObject *`. On success the host retains
/// its own reference. The task cannot start until the handler returns HANDLED.
pub type FastPrepare = unsafe extern "C" fn(sink: *mut c_void, data: *mut c_void) -> i32;

/// All slices count bytes. `headers_len` counts pairs. Attempt at most one
/// operation with this `sink`.
#[repr(C)]
pub struct FastHttpRequest {
    pub flags: u32,
    pub method: FastSlice,
    pub path: FastSlice,
    pub raw_path: FastSlice,
    pub query: FastSlice,
    pub scheme: FastSlice,
    pub root_path: FastSlice,
    pub headers_ptr: *const FastHeader,
    pub headers_len: usize,
    pub body: FastSlice,
    pub sink: *mut c_void,
    pub emit: FastEmit,
    pub prepare_task: FastPrepare,
    pub prepare_asgi_task: FastPrepare,
}

/// `context` is a non-null borrowed Python object, not native storage.
pub type FastHandle =
    unsafe extern "C" fn(context: *mut c_void, request: *const FastHttpRequest) -> i32;

/// Fixed v1 prefix. Both sizes must match exactly before the first call.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FastHttpV1 {
    pub struct_size: u32,
    pub request_size: u32,
    pub handle: Option<FastHandle>,
}

impl FastHttpV1 {
    pub const fn new(handle: FastHandle) -> Self {
        Self {
            struct_size: size_of::<Self>() as u32,
            request_size: size_of::<FastHttpRequest>() as u32,
            handle: Some(handle),
        }
    }
}

// v1 sizes on the supported 64-bit targets. Do not extend v1 in place.
#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(size_of::<FastHttpV1>() == 16);
    assert!(size_of::<FastHttpRequest>() == 168);
};
