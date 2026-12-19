//! Keep compiler protocol output separate from native and CRT writes.

use std::fs::File;
use std::io::{self, Write};
use std::os::windows::io::{AsHandle, AsRawHandle};

use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
use windows_sys::Win32::System::Console::{STD_OUTPUT_HANDLE, SetStdHandle};

unsafe extern "C" {
    fn _dup2(source: i32, destination: i32) -> i32;
    fn _get_errno(value: *mut i32) -> i32;
}

/// Save a non-inheritable copy of stdout for protocol writes and direct both
/// CRT descriptor 1 and Win32 stdout to stderr through process exit. Invoke at
/// startup, before running guest code or spawning threads. On error abort the
/// invocation; the CRT redirection may already have taken effect.
pub fn reserve_stdout() -> io::Result<File> {
    let mut out = io::stdout().lock();
    out.flush()?;
    let err = io::stderr().lock();
    let stderr = err.as_raw_handle();
    if stderr.is_null() || stderr == INVALID_HANDLE_VALUE {
        return Err(io::Error::other(
            "cannot redirect stdout: no standard error handle",
        ));
    }
    let stdout = out.as_raw_handle();
    if stdout.is_null() || stdout == INVALID_HANDLE_VALUE {
        return Err(io::Error::other(
            "cannot reserve stdout: no standard output handle",
        ));
    }
    let saved = File::from(out.as_handle().try_clone_to_owned()?);
    // SAFETY: These are the UCRT standard descriptor numbers, not HANDLEs.
    // The borrow of the original stdout handle has ended and saved owns its
    // own duplicate. _dup2 closes descriptor 1, but leaves descriptor 2 open.
    if unsafe { _dup2(2, 1) } != 0 {
        let mut errno = 0;
        // SAFETY: The writable local holds exactly one CRT int.
        unsafe { _get_errno(&mut errno) };
        return Err(io::Error::other(format!(
            "cannot redirect stdout: _dup2 failed (CRT errno {errno})"
        )));
    }
    // SAFETY: SetStdHandle borrows, not consumes, the process's stderr handle.
    // Keep descriptor 2 open and CRT-owned; no File is constructed from it.
    if unsafe { SetStdHandle(STD_OUTPUT_HANDLE, stderr) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(saved)
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    #[test]
    fn protocol_stdout_excludes_native_and_crt_output() {
        // Run the process-wide operation only in a dedicated subprocess.
        const CHILD: &str = "JAI_TEST_RESERVE_STDOUT";
        if std::env::var_os(CHILD).is_some() {
            unsafe extern "C" {
                fn puts(text: *const std::ffi::c_char) -> i32;
            }
            let mut protocol = reserve_stdout().unwrap();
            protocol.write_all(b"machine-record\n").unwrap();
            io::stdout().write_all(b"native-output\n").unwrap();
            // SAFETY: A static NUL-terminated string lives through the call.
            assert!(unsafe { puts(c"crt-output".as_ptr()) } >= 0);
            return;
        }
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "windows::stdout::tests::protocol_stdout_excludes_native_and_crt_output",
                "--no-capture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(child.status.success(), "{child:?}");
        let out = String::from_utf8(child.stdout).unwrap();
        let err = String::from_utf8(child.stderr).unwrap();
        assert!(out.contains("machine-record"));
        for marker in ["native-output", "crt-output"] {
            assert!(
                err.contains(marker) && !out.contains(marker),
                "{out} / {err}"
            );
        }
    }
}
