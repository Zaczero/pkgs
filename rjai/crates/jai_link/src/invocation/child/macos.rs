//! Observe child exit and both pipes in one queue. Keep the leader waitable
//! until final drain so its process group cannot be recycled under cancellation.

use std::os::fd::AsRawFd;

use rustix::event::kqueue::{Event, EventFilter, EventFlags, ProcessEvents, kevent, kqueue};

use super::*;

#[allow(
    unsafe_code,
    reason = "kevent borrows descriptors through the queue's lifetime"
)]
pub(super) fn capture(
    pid: Pid,
    stdout: Option<&mut ChildStdout>,
    stderr: Option<&mut ChildStderr>,
    stdout_bytes: &mut CapturedStream,
    stderr_bytes: &mut CapturedStream,
    files: &FileCustody,
    tool: &Path,
    read_chunk: &mut impl FnMut(Stream, &mut dyn Read, &mut [u8]) -> io::Result<usize>,
) -> Result<(), (Option<Stream>, io::Error)> {
    let (Some(stdout), Some(stderr)) = (stdout, stderr) else {
        return Err((None, io::Error::other("missing linker capture pipes")));
    };
    let queue = kqueue().map_err(|error| (None, error.into()))?;
    let changes = [
        Event::new(
            EventFilter::Read(stdout.as_raw_fd()),
            EventFlags::ADD | EventFlags::CLEAR,
            std::ptr::null_mut(),
        ),
        Event::new(
            EventFilter::Read(stderr.as_raw_fd()),
            EventFlags::ADD | EventFlags::CLEAR,
            std::ptr::null_mut(),
        ),
        Event::new(
            EventFilter::Proc {
                pid,
                flags: ProcessEvents::EXIT,
            },
            EventFlags::ADD | EventFlags::ONESHOT,
            std::ptr::null_mut(),
        ),
    ];
    let mut events = changes;
    let mut pending = &changes[..];
    let mut exited = false;
    let mut stdout = Some(stdout);
    let mut stderr = Some(stderr);
    loop {
        // SAFETY: queue is local and drops before returning either descriptor
        // borrow. Only the two live pipes are registered; the child is not
        // reaped until after capture returns. No udata pointers are used.
        let count = match unsafe { kevent(&queue, pending, &mut events[..], None) } {
            Ok(count) => count,
            Err(rustix::io::Errno::INTR) => continue,
            Err(error) => return Err((None, error.into())),
        };
        pending = &[];
        for event in &events[..count] {
            let process = matches!(event.filter(), EventFilter::Proc { .. });
            if event.flags().contains(EventFlags::ERROR) {
                let error = io::Error::from_raw_os_error(event.data() as i32);
                // A short-lived leader may be a zombie before EV_ADD. The
                // consuming wait still belongs to the group owner below.
                if !(process
                    && error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error()))
                {
                    return Err((None, error));
                }
            }
            exited |= process;
        }
        if drain_pipe(Stream::Stdout, &mut stdout, stdout_bytes, read_chunk)
            .map_err(|error| (Some(Stream::Stdout), error))?
        {
            stdout = None;
        }
        if drain_pipe(Stream::Stderr, &mut stderr, stderr_bytes, read_chunk)
            .map_err(|error| (Some(Stream::Stderr), error))?
        {
            stderr = None;
        }
        if exited {
            record_open_streams(stdout.is_some(), stderr.is_some(), files, tool);
            return Ok(());
        }
    }
}
