#![feature(btree_cursors, maybe_uninit_array_assume_init)]

mod arena;
mod executable;
pub mod lanes;
mod platform;
mod representation;

pub use arena::{Arena, RawSpan};
pub use executable::ExecutableCode;
pub use platform::linux_x86_fsgsbase_enabled;
pub use representation::words::{ReferenceWord, WordDestination, WordStore, WordWindow};
pub use representation::{
    ArenaRepresentation, InitializationState, PreparedRepresentationEdit, ReferenceObservation,
    ReferenceOrigin, RefusedReferenceWrite, Representation, RepresentationError,
    RepresentationSnapshot, RepresentationSnapshotRun, RetiredRepresentationReferences,
    SnapshotReference, StorageRepresentation,
};

/// Compiler bookkeeping cannot recover once an edit has started. In particular,
/// capacity overflow must not unwind into a foreign callback's panic boundary.
pub fn metadata_allocation<T>(result: Result<T, std::collections::TryReserveError>) -> T {
    match result {
        Ok(value) => value,
        Err(_) => fatal_metadata_allocation(),
    }
}

#[cold]
fn fatal_metadata_allocation() -> ! {
    // Avoid formatting, allocation, and re-entering a borrowed stderr writer.
    let message = b"fatal: compiler internal memory exhausted while allocating metadata\n";
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::WriteFile;
        use windows_sys::Win32::System::Console::{GetStdHandle, STD_ERROR_HANDLE};
        let mut written = 0;
        // SAFETY: borrow the process stderr handle (which may be absent),
        // with static input and a valid synchronous output count. Reporting
        // is best effort; a failed write cannot make exhaustion recoverable.
        unsafe {
            WriteFile(
                GetStdHandle(STD_ERROR_HANDLE),
                message.as_ptr(),
                message.len() as u32,
                &mut written,
                std::ptr::null_mut(),
            );
        }
    }
    #[cfg(unix)]
    // SAFETY: this static byte string is readable for its full length.
    unsafe {
        libc::write(libc::STDERR_FILENO, message.as_ptr().cast(), message.len());
    }
    std::process::abort()
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MemoryError {
    #[error("host allocation size must be non-zero")]
    InvalidSize,
    #[error("host allocation alignment {0} is invalid")]
    InvalidAlignment(usize),
    #[error("host allocation size overflows the platform address space")]
    OutOfMemory,
    #[error("range [{offset}, {}) exceeds span length {range_size}", offset.saturating_add(*size))]
    RangeOutOfBounds {
        offset: usize,
        size: usize,
        range_size: usize,
    },
    #[error("raw transfer has {actual} bytes, expected {expected}")]
    InvalidRangeLength { expected: usize, actual: usize },
    #[error("host allocation address arithmetic overflowed")]
    AddressOverflow,
    #[error("mapping failed: {}", std::io::Error::from_raw_os_error(*.0))]
    MappingFailed(i32),
    #[error("{size} bytes at {address:#x} lie outside the arena")]
    OutsideArena { address: u64, size: usize },
}

impl MemoryError {
    fn last_mapping_error() -> Self {
        Self::MappingFailed(
            std::io::Error::last_os_error()
                .raw_os_error()
                .expect("last OS error has an OS code"),
        )
    }
}

#[cfg(test)]
mod metadata_tests {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;

    use super::*;

    #[test]
    fn metadata_exhaustion_aborts_without_unwinding() {
        const CHILD_MODE: &str = "JAI_MEMORY_FATAL_ALLOCATION_TEST";
        if let Ok(mode) = std::env::var(CHILD_MODE) {
            struct UnwindWitness;
            impl Drop for UnwindWitness {
                fn drop(&mut self) {
                    eprintln!("metadata edit unwound");
                }
            }
            #[cfg(unix)]
            // SAFETY: these limits affect only this disposable test subprocess.
            unsafe {
                let no_core = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                assert_eq!(libc::setrlimit(libc::RLIMIT_CORE, &no_core), 0);
                #[cfg(target_os = "linux")]
                if mode == "allocation" {
                    let limit = libc::rlimit {
                        rlim_cur: 256 * 1024 * 1024,
                        rlim_max: 256 * 1024 * 1024,
                    };
                    assert_eq!(libc::setrlimit(libc::RLIMIT_AS, &limit), 0);
                }
            }
            let result = std::panic::catch_unwind(|| {
                let _witness = UnwindWitness;
                let mut metadata = vec![37_u8];
                metadata[0] = 91;
                let additional = if mode == "capacity" {
                    usize::MAX
                } else if cfg!(target_os = "linux") {
                    512 * 1024 * 1024
                } else {
                    // A valid Layout beyond the host address space. Darwin
                    // lacks Linux address-space limits; Windows has no rlimit.
                    1 << 60
                };
                metadata_allocation(metadata.try_reserve_exact(additional));
            });
            panic!("metadata edit continued after exhaustion: {result:?}");
        }

        for mode in ["capacity", "allocation"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "metadata_tests::metadata_exhaustion_aborts_without_unwinding",
                    "--nocapture",
                ])
                .env(CHILD_MODE, mode)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            #[cfg(windows)]
            assert!(!output.status.success(), "{mode}: {stderr}");
            #[cfg(unix)]
            assert_eq!(
                output.status.signal(),
                Some(libc::SIGABRT),
                "{mode}: {stderr}"
            );
            assert!(
                stderr.contains(
                    "fatal: compiler internal memory exhausted while allocating metadata"
                ),
                "{mode}: {stderr}"
            );
            assert!(
                !stderr.contains("metadata edit unwound"),
                "{mode}: {stderr}"
            );
            assert!(
                !stderr.contains("metadata edit continued"),
                "{mode}: {stderr}"
            );
        }
    }
}
