//! Windows loader entries use the same host FP transfer as foreign calls. The
//! library store owns one reference per successful LoadLibraryExW, even when
//! the OS returns a module already mapped by another store.

use std::ffi::{CStr, c_void};
use std::os::windows::ffi::OsStrExt;
use std::path::Path;

use windows_sys::Win32::Foundation::FreeLibrary;
use windows_sys::Win32::System::LibraryLoader::{
    GetProcAddress, LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR, LOAD_LIBRARY_SEARCH_SYSTEM32, LoadLibraryExW,
};

use super::{Error, LibraryLease, invoke_loader};

fn last_error(operation: &'static str) -> Error {
    Error::Windows {
        operation,
        source: std::io::Error::last_os_error(),
    }
}

pub(in crate::library) fn open(
    path: &Path,
    fp: &crate::NativeEnvironment,
) -> Result<(libloading::Library, usize), Error> {
    // Bare system names never search PATH, the working directory or the
    // compiler installation. Permit sibling dependencies for explicit files.
    let mut flags = LOAD_LIBRARY_SEARCH_SYSTEM32;
    if path.is_absolute() {
        flags |= LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR;
    }
    let mut wide: Vec<_> = path.as_os_str().encode_wide().collect();
    if wide.contains(&0) {
        return Err(libloading::Error::InteriorZeroElements.into());
    }
    wide.push(0);
    // SAFETY: terminated UTF-16, reserved NULL and DWORD flags; the bridge
    // supplies the host calling convention, including home space on x64.
    let handle = unsafe {
        invoke_loader(
            LoadLibraryExW as *const (),
            [wide.as_ptr() as u64, 0, u64::from(flags), 0, 0, 0],
            fp,
        )
    } as usize;
    if handle == 0 {
        return Err(last_error("LoadLibraryExW"));
    }
    // SAFETY: LoadLibraryExW returned one owned HMODULE reference.
    let library = unsafe { libloading::os::windows::Library::from_raw(handle as isize) };
    Ok((library.into(), handle))
}

pub(in crate::library) fn symbol(
    lease: &LibraryLease,
    name: &CStr,
    fp: &crate::NativeEnvironment,
) -> Result<*mut c_void, Error> {
    // SAFETY: lease retains the module, and the export name is a live C string.
    let address = unsafe {
        invoke_loader(
            GetProcAddress as *const (),
            [lease.owner.handle as u64, name.as_ptr() as u64, 0, 0, 0, 0],
            fp,
        )
    } as *mut c_void;
    if address.is_null() {
        return Err(last_error("GetProcAddress"));
    }
    Ok(address)
}

pub(in crate::library) fn close(
    library: libloading::Library,
    fp: &crate::NativeEnvironment,
) -> Result<(), Error> {
    let library: libloading::os::windows::Library = library.into();
    let handle = library.into_raw();
    // SAFETY: the unique reference is transferred once; never retry a failed close.
    let status =
        unsafe { invoke_loader(FreeLibrary as *const (), [handle as u64, 0, 0, 0, 0, 0], fp) }
            as i32;
    if status == 0 {
        return Err(last_error("FreeLibrary"));
    }
    Ok(())
}
