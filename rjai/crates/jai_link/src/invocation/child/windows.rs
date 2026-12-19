//! Drain only bytes available on our private pipes. Never wait for a
//! descendant to close an inherited writer after the process leader exits.

use std::os::windows::io::AsRawHandle;
use std::ptr::null_mut;

use windows_sys::Win32::Foundation::{ERROR_BROKEN_PIPE, WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT};
use windows_sys::Win32::System::Pipes::PeekNamedPipe;
use windows_sys::Win32::System::Threading::WaitForSingleObject;

use super::*;

pub(super) fn capture(
    process: &Child,
    stdout: &mut Option<ChildStdout>,
    stderr: &mut Option<ChildStderr>,
    stdout_bytes: &mut CapturedStream,
    stderr_bytes: &mut CapturedStream,
    files: &FileCustody,
    tool: &Path,
    read_chunk: &mut impl FnMut(Stream, &mut dyn Read, &mut [u8]) -> io::Result<usize>,
) -> Result<(), (Option<Stream>, io::Error)> {
    let mut exited = false;
    loop {
        let out = drain(Stream::Stdout, stdout, stdout_bytes, read_chunk)
            .map_err(|error| (Some(Stream::Stdout), error))?;
        let err = drain(Stream::Stderr, stderr, stderr_bytes, read_chunk)
            .map_err(|error| (Some(Stream::Stderr), error))?;
        if exited {
            record_open_streams(stdout.is_some(), stderr.is_some(), files, tool);
            return Ok(());
        }
        // Ready data on either pipe means the peer may be blocked writing:
        // sample both pipes again immediately. Exit wakes even the idle wait.
        exited = wait(process, u32::from(!out && !err)).map_err(|error| (None, error))?;
    }
}

#[allow(
    unsafe_code,
    reason = "non-consuming wait with timeout on the owned Windows process"
)]
fn wait(process: &Child, milliseconds: u32) -> io::Result<bool> {
    // SAFETY: process borrows a live handle for the duration of this call.
    match unsafe { WaitForSingleObject(process.as_raw_handle(), milliseconds) } {
        WAIT_OBJECT_0 => Ok(true),
        WAIT_TIMEOUT => Ok(false),
        WAIT_FAILED => Err(io::Error::last_os_error()),
        _ => Err(io::Error::other("invalid process wait result")),
    }
}

#[allow(
    unsafe_code,
    reason = "Win32 byte count probe, without waiting for pipe EOF"
)]
fn available(pipe: &impl AsRawHandle) -> io::Result<Option<usize>> {
    let mut count = 0;
    // SAFETY: only the byte-count output is requested. Its storage is live
    // and aligned, and this invocation exclusively owns the read handle.
    if unsafe {
        PeekNamedPipe(
            pipe.as_raw_handle(),
            null_mut(),
            0,
            null_mut(),
            &mut count,
            null_mut(),
        )
    } == 0
    {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) {
            return Ok(None);
        }
        return Err(error);
    }
    Ok(Some(count as usize))
}

fn drain<R: Read + AsRawHandle>(
    stream: Stream,
    pipe: &mut Option<R>,
    output: &mut CapturedStream,
    read_chunk: &mut impl FnMut(Stream, &mut dyn Read, &mut [u8]) -> io::Result<usize>,
) -> io::Result<bool> {
    let Some(reader) = pipe.as_mut() else {
        return Ok(false);
    };
    let Some(mut remaining) = available(reader)? else {
        *pipe = None;
        return Ok(false);
    };
    let mut buffer = [0; 16 * 1024];
    let ready = remaining != 0;
    while remaining > 0 {
        let size = remaining.min(buffer.len());
        match read_chunk(stream, reader, &mut buffer[..size]) {
            Ok(0) => {
                *pipe = None;
                return Ok(ready);
            },
            Ok(count) => {
                output.append(&buffer[..count]);
                remaining -= count;
            },
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    if ready && available(reader)?.is_none() {
        *pipe = None;
    }
    Ok(ready)
}
