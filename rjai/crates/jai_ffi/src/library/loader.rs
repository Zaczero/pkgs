use std::ffi::{CStr, CString};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use super::{LibraryIdentity, LibraryLease};
use crate::BookkeepingMutex;
use crate::bridge::invoke_loader;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(super) use windows::{close, open, symbol};

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error(transparent)]
    Loader(#[from] libloading::Error),
    #[cfg(windows)]
    #[error("{operation} failed")]
    Windows {
        operation: &'static str,
        #[source]
        source: std::io::Error,
    },
}

#[cfg(unix)]
fn error(make: impl FnOnce(&CStr) -> libloading::Error, unknown: libloading::Error) -> Error {
    // SAFETY: dlerror returns this thread's loader diagnostic, valid until the
    // next loader error operation. Copy it before calling another such operation.
    let message = unsafe { libc::dlerror() };
    if message.is_null() {
        unknown.into()
    } else {
        // SAFETY: a non-null dlerror result is a live NUL-terminated string.
        make(unsafe { CStr::from_ptr(message) }).into()
    }
}

#[cfg(unix)]
pub(super) fn open(
    path: &std::path::Path,
    fp: &crate::NativeEnvironment,
) -> Result<(libloading::Library, usize), Error> {
    use std::os::unix::ffi::OsStrExt;
    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| libloading::Error::InteriorZeroElements)?;
    // SAFETY: the live C string and flags match dlopen's declared ABI.
    let handle = unsafe {
        invoke_loader(
            libc::dlopen as *const (),
            [
                path.as_ptr() as u64,
                (libc::RTLD_LAZY | libc::RTLD_LOCAL) as u64,
                0,
                0,
                0,
                0,
            ],
            fp,
        )
    } as usize;
    if handle == 0 {
        return Err(error(
            |source| libloading::Error::DlOpen {
                source: source.into(),
            },
            libloading::Error::DlOpenUnknown,
        ));
    }
    // SAFETY: successful dlopen gives this owner one live handle.
    let library = unsafe { libloading::os::unix::Library::from_raw(handle as *mut _) };
    Ok((library.into(), handle))
}

#[cfg(unix)]
pub(super) fn symbol(
    lease: &LibraryLease,
    name: &CStr,
    fp: &crate::NativeEnvironment,
) -> Result<*mut std::ffi::c_void, Error> {
    // SAFETY: clear the calling thread's old loader error, as libloading does.
    unsafe { libc::dlerror() };
    // SAFETY: the retained library lease owns the handle and name is a C string.
    let address = unsafe {
        invoke_loader(
            libc::dlsym as *const (),
            [lease.owner.handle as u64, name.as_ptr() as u64, 0, 0, 0, 0],
            fp,
        )
    } as *mut std::ffi::c_void;
    if address.is_null() {
        // A null-valued symbol is valid when dlerror reports no error.
        // SAFETY: copy the thread-local diagnostic before any further loader call.
        let message = unsafe { libc::dlerror() };
        if !message.is_null() {
            // SAFETY: dlerror supplies a live NUL-terminated string.
            let source = unsafe { CStr::from_ptr(message) }.into();
            return Err(libloading::Error::DlSym { source }.into());
        }
    }
    Ok(address)
}

#[cfg(unix)]
pub(super) fn close(
    library: libloading::Library,
    fp: &crate::NativeEnvironment,
) -> Result<(), Error> {
    let library: libloading::os::unix::Library = library.into();
    let handle = library.into_raw();
    // SAFETY: into_raw transfers the unique library reference to dlclose.
    let status = unsafe {
        invoke_loader(
            libc::dlclose as *const (),
            [handle as u64, 0, 0, 0, 0, 0],
            fp,
        )
    } as i32;
    if status == 0 {
        Ok(())
    } else {
        Err(error(
            |source| libloading::Error::DlClose {
                source: source.into(),
            },
            libloading::Error::DlCloseUnknown,
        ))
    }
}

/// The entering executor's role for a compiler-owned native loader operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeLoaderAdmission {
    Ordinary,
    Callback,
}

impl NativeLoaderAdmission {
    /// A constructor or resolver may await a callback through a helper
    /// pthread. Even a worker doing no further native calls can need the OS
    /// loader on thread startup or exit. Don't spawn or reap from such a
    /// callback; the worker's owner can retry after native initialization.
    pub fn allows_worker_lifecycle(self) -> bool {
        self == Self::Ordinary || ACTIVE.lock().is_empty()
    }
}

#[derive(PartialEq, Eq)]
struct NativeImageIdentity(usize);

#[derive(PartialEq, Eq)]
enum Operation {
    Load(LibraryIdentity),
    Lookup {
        image: NativeImageIdentity,
        symbol: CString,
    },
}

struct Activity {
    operation: Operation,
    thread: std::thread::ThreadId,
    admission: NativeLoaderAdmission,
}

static ACTIVE: BookkeepingMutex<Vec<Arc<Activity>>> = BookkeepingMutex::new(Vec::new());

pub(super) struct Scope<'image> {
    activity: Arc<Activity>,
    _image: PhantomData<&'image LibraryLease>,
    _thread: PhantomData<Rc<()>>,
}

impl Scope<'static> {
    pub(super) fn load(
        identity: &LibraryIdentity,
        admission: NativeLoaderAdmission,
    ) -> Result<Self, &'static str> {
        Self::begin(Operation::Load(identity.clone()), admission)
    }
}

impl<'image> Scope<'image> {
    pub(super) fn symbol(
        image: &'image LibraryLease,
        symbol: &CStr,
        admission: NativeLoaderAdmission,
    ) -> Result<Self, &'static str> {
        Self::begin(
            Operation::Lookup {
                // The scope's loan keeps this identity alive until removal.
                image: NativeImageIdentity(Arc::as_ptr(&image.owner) as usize),
                symbol: symbol.to_owned(),
            },
            admission,
        )
    }

    fn begin(operation: Operation, admission: NativeLoaderAdmission) -> Result<Self, &'static str> {
        let thread = std::thread::current_id();
        let mut active = ACTIVE.lock();
        if active
            .iter()
            .any(|entry| entry.thread == thread && entry.operation == operation)
        {
            return Err(match operation {
                Operation::Load(_) => "library load is already in progress on this thread",
                Operation::Lookup { .. } => "symbol lookup is already in progress on this thread",
            });
        }
        // LoadLibraryExW from a DLL initialization callback is not safe, even
        // for a different module on the same thread.
        #[cfg(windows)]
        if matches!(operation, Operation::Load(_))
            && active.iter().any(|entry| {
                entry.thread == thread && matches!(entry.operation, Operation::Load(_))
            })
        {
            return Err("a DLL initialization callback cannot load another library");
        }
        let reentrant = active.iter().any(|entry| entry.thread == thread);
        if !reentrant {
            // A callback may be the worker its constructor is joining.
            // Reserve admission before native entry; a later ordinary entrant
            // must not win the loader lock ahead of an admitted callback.
            if admission == NativeLoaderAdmission::Callback && !active.is_empty() {
                return Err(
                    "a callback cannot enter the native loader while it is active on another thread",
                );
            }
            if active
                .iter()
                .any(|entry| entry.admission == NativeLoaderAdmission::Callback)
            {
                return Err("the native loader is reserved by a callback on another thread");
            }
        }
        let activity = Arc::new(Activity {
            operation,
            thread,
            admission,
        });
        active.push(Arc::clone(&activity));
        Ok(Self {
            activity,
            _image: PhantomData,
            _thread: PhantomData,
        })
    }
}

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        let mut active = ACTIVE.lock();
        let position = active
            .iter()
            .position(|entry| Arc::ptr_eq(entry, &self.activity))
            .expect("a native loader operation retains its admitted activity");
        active.remove(position);
    }
}
