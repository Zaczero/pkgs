//! Invalid default snapshot release/resize is terminal under the
//! pointer-only Allocator_Proc ABI. Returning null would acknowledge FREE.

use jai_runtime_abi::snapshot::FormatError;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Operation {
    Free,
    Resize(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    ImageStorageNotOwned,
    InteriorOrPadding,
    RetiredAllocation,
    MalformedDirectory(FormatError),
    ResizeCommitRefused,
}

// The longest diagnostic is 147 bytes: a full-width address, i64::MIN
// and the mapping error. Keep even unexpected overflow off Rust's panic
// path: bounds panics link the formatting machinery into hosted programs.
const MESSAGE_CAPACITY: usize = 160;

fn prepend(out: &mut &mut [u8], text: &[u8]) -> Option<()> {
    let start = out.len().checked_sub(text.len())?;
    out.split_off_mut(start..)?.copy_from_slice(text);
    Some(())
}

fn prepend_number<const RADIX: u64>(out: &mut &mut [u8], mut value: u64) -> Option<()> {
    const { assert!(RADIX == 10 || RADIX == 16) }
    loop {
        *out.split_off_last_mut()? = b"0123456789abcdef"[(value % RADIX) as usize];
        value /= RADIX;
        if value == 0 {
            return Some(());
        }
    }
}

fn diagnostic(
    reason: Refusal,
    operation: Operation,
    address: usize,
    buffer: &mut [u8],
) -> Option<&[u8]> {
    // Work back from the end so digits go directly into their final positions.
    let mut out = &mut *buffer;
    prepend(&mut out, b"\n")?;
    prepend(&mut out, match reason {
        Refusal::ImageStorageNotOwned => b"program data is not a heap allocation",
        Refusal::InteriorOrPadding => b"pointer is not the start of an allocation",
        Refusal::RetiredAllocation => b"allocation was already freed",
        Refusal::ResizeCommitRefused => b"could not commit the resized allocation",
        Refusal::MalformedDirectory(error) => directory_error(error).as_bytes(),
    })?;
    prepend(&mut out, b": ")?;
    let verb = match operation {
        Operation::Free => b"free 0x".as_slice(),
        Operation::Resize(size) => {
            prepend(&mut out, b" bytes")?;
            prepend_number::<10>(&mut out, size.unsigned_abs())?;
            prepend(&mut out, if size < 0 { b" to -" } else { b" to " })?;
            b"resize 0x"
        },
    };
    prepend_number::<16>(&mut out, address as u64)?;
    prepend(&mut out, verb)?;
    prepend(&mut out, b"runtime error: default allocator refused to ")?;
    let start = out.len();
    buffer.get(start..)
}

fn directory_error(error: FormatError) -> &'static str {
    match error {
        FormatError::Mapping(_) => "invalid memory mapping for stored allocations",
        FormatError::Truncated => "incomplete allocation directory",
        FormatError::Version => "unsupported allocation directory version",
        _ => "invalid allocation directory",
    }
}

pub(crate) fn fail_native_allocator(
    reason: Refusal,
    operation: Operation,
    address: usize,
    state: *mut core::ffi::c_void,
) -> ! {
    let mut buffer = [0; MESSAGE_CAPACITY];
    let message = diagnostic(reason, operation, address, &mut buffer)
        .unwrap_or(b"runtime error: default allocator refused request\n");
    // SAFETY: sigemptyset initializes the local mask before either later call
    // reads it. The write buffer is live for its recorded initialized length;
    // abort terminates without returning through foreign frames.
    unsafe {
        let mut mask = core::mem::MaybeUninit::<libc::sigset_t>::uninit();
        if libc::sigemptyset(mask.as_mut_ptr()) == 0
            && libc::sigaddset(mask.as_mut_ptr(), libc::SIGPIPE) == 0
            && libc::pthread_sigmask(libc::SIG_BLOCK, mask.as_ptr(), core::ptr::null_mut()) == 0
        {
            // libc syscall has no deferred-cancellation write wrapper. Do not
            // use the foreign writer's process-wide SIGPIPE/exit behavior.
            let _ = libc::syscall(
                libc::SYS_write,
                2 as libc::c_int,
                message.as_ptr(),
                message.len(),
            );
        }
        // Restore the source environment before abort raises SIGABRT. A
        // source-installed signal handler is native code, not runtime Rust.
        crate::floating_point::invoke(
            state,
            libc::abort as *const () as *const core::ffi::c_void,
            0,
            0,
            0,
        );
        // `abort` does not return. Keep a defined terminal fallback if a
        // foreign provider violates that contract.
        libc::abort()
    }
}

#[test]
fn allocator_diagnostic_preserves_numeric_limits_and_reasons() {
    let mut buffer = [0; MESSAGE_CAPACITY];
    let message = diagnostic(
        Refusal::MalformedDirectory(FormatError::Mapping(
            jai_runtime_abi::mapping::MappingError::NotDefinitelyWritable,
        )),
        Operation::Resize(i64::MIN),
        usize::MAX,
        &mut buffer,
    )
    .unwrap();
    assert_eq!(
        message,
        b"runtime error: default allocator refused to resize 0xffffffffffffffff to -9223372036854775808 bytes: invalid memory mapping for stored allocations\n"
    );
    let message = diagnostic(
        Refusal::ResizeCommitRefused,
        Operation::Resize(0),
        0xABCDEF,
        &mut buffer,
    )
    .unwrap();
    assert_eq!(
        message,
        b"runtime error: default allocator refused to resize 0xabcdef to 0 bytes: could not commit the resized allocation\n"
    );
    let message = diagnostic(Refusal::RetiredAllocation, Operation::Free, 0, &mut buffer).unwrap();
    assert_eq!(
        message,
        b"runtime error: default allocator refused to free 0x0: allocation was already freed\n"
    );
}
