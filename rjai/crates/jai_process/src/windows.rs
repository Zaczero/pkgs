//! Windows process-tree ownership for tool invocations and native capture.

mod stdout;
use std::io;
use std::os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::{CommandExt, ProcThreadAttributeList};
use std::process::{Child, Command, ExitStatus};
use std::ptr::{null, null_mut};
use std::time::Duration;

pub use stdout::reserve_stdout;
use windows_sys::Win32::Foundation::{WAIT_FAILED, WAIT_OBJECT_0};
use windows_sys::Win32::System::JobObjects::{
    CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
    JOBOBJECT_BASIC_LIMIT_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Threading::{
    INFINITE, PROC_THREAD_ATTRIBUTE_JOB_LIST, WaitForSingleObject,
};

// Customer-defined error, not a system exception or STATUS_CONTROL_C_EXIT.
const TERMINATED: u32 = 0xE04A_4149;

/// Private job, not inherited by its members. Dropping the last handle initiates
/// termination but is not a wait. Retain the job through explicit cleanup.
#[must_use = "dropping the job terminates its processes"]
#[derive(Debug)]
pub struct Job(OwnedHandle);

impl Job {
    /// Start a command already in a fresh kill-on-close job. Windows 10+ assigns
    /// it during process creation: even an immediately launched descendant is covered.
    /// Preserve `Command`'s stdio, environment, flags and native argument handling.
    /// The caller owns pipe settlement and the consuming wait on the direct child.
    pub fn spawn(command: &mut Command) -> io::Result<(Self, Child)> {
        // SAFETY: null requests default security, a non-inheritable handle and no name.
        let raw = unsafe { CreateJobObjectW(null(), null()) };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the unnamed job's new, valid handle is transferred exactly once.
        let job = Self(unsafe { OwnedHandle::from_raw_handle(raw) });
        let limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
            BasicLimitInformation: JOBOBJECT_BASIC_LIMIT_INFORMATION {
                LimitFlags: JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                ..Default::default()
            },
            ..Default::default()
        };
        // SAFETY: the owned job and the type and size matching this information
        // class remain valid for the duration of this synchronous call.
        if unsafe {
            SetInformationJobObject(
                raw,
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let jobs = [raw];
        let attributes = ProcThreadAttributeList::build()
            .attribute(PROC_THREAD_ATTRIBUTE_JOB_LIST as usize, &jobs)
            .finish()?;
        let child = command.spawn_with_attributes(&attributes)?;
        Ok((job, child))
    }

    /// Request termination of all job members, including nested jobs.
    pub fn terminate(&self) -> io::Result<()> {
        // SAFETY: the job retains this handle throughout termination delivery.
        if unsafe { TerminateJobObject(self.0.as_raw_handle(), TERMINATED) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Does this status match the code passed by `terminate`? Also require a
    /// successful forced delivery for this invocation. Windows cannot distinguish
    /// a tool independently exiting with the same 32-bit value.
    pub fn termination_status(&self, status: ExitStatus) -> bool {
        status.code() == Some(TERMINATED as i32)
    }

    /// Wait for zero active processes following termination. A direct-child
    /// wait alone misses descendants, and a job handle is not an empty event.
    pub fn wait_empty(&self) -> io::Result<()> {
        loop {
            let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            // SAFETY: the live job is queried into exclusively borrowed storage
            // matching the requested class; returned byte count is optional.
            if unsafe {
                QueryInformationJobObject(
                    self.0.as_raw_handle(),
                    JobObjectBasicAccountingInformation,
                    (&raw mut info).cast(),
                    size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    null_mut(),
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            if info.ActiveProcesses == 0 {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Observe exit on a process handle with SYNCHRONIZE access, leaving status
/// collection to the owner of the `Child`.
pub fn wait_for_exit(process: BorrowedHandle<'_>) -> io::Result<()> {
    // SAFETY: the borrow keeps the handle open for the entire wait.
    match unsafe { WaitForSingleObject(process.as_raw_handle(), INFINITE) } {
        WAIT_OBJECT_0 => Ok(()),
        WAIT_FAILED => Err(io::Error::last_os_error()),
        result => Err(io::Error::other(format!(
            "unexpected process wait result {result:#x}"
        ))),
    }
}
