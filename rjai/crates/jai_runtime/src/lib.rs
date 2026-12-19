#![cfg_attr(not(test), no_std)]
#[cfg(target_os = "linux")]
use core::sync::atomic::Ordering;
use core::sync::atomic::{AtomicI32, AtomicUsize};

// hosted.c consumes the native symbols, not the Rust bindings.
#[cfg(not(target_os = "linux"))]
use libmimalloc_sys as _;

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod floating_point;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod allocator_failure;
#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod snapshot;

/// The separate C archive owning bare `#foreign` support symbols, built by
/// this crate's build script. The build script supplies the exact archive path
/// for consumers that need it at runtime.
pub const FOREIGN_SUPPORT_ARCHIVE_PATH: &str = env!("JAI_RUNTIME_FOREIGN_SUPPORT_ARCHIVE");
/// The separate C archive owning the 128-bit division builtins.
pub const I128_BUILTINS_ARCHIVE_PATH: &str = env!("JAI_RUNTIME_I128_BUILTINS_ARCHIVE");

include!(concat!(env!("OUT_DIR"), "/runtime_archive_identity.rs"));

// Heap operations can stay in native code throughout, preserving the caller's
// controls and callback effects. A page-map hit suffices only because FREE and
// RESIZE already require an exact live base. Image pointers miss and need Rust.
// Before Rust runs, we save that state and install default controls.
// Providers borrow the saved frame when invoking application callbacks.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
macro_rules! native_entry {
    ($implementation:ident, $state_argument:literal, $allocator_entry:expr) => {
        core::arch::naked_asm!(
            ".cfi_startproc",
            ".if {allocator_entry}",
            "cmp rdi, {allocate_mode}",
            "jne 3f",
            "test rsi, rsi",
            "jle 2f",
            "mov rdi, rsi",
            "mov esi, 16",
            "jmp {malloc}",
            "3:",
            "test rcx, rcx",
            "jz 2f",
            "cmp rdi, {free_mode}",
            "je 4f",
            "cmp rdi, {resize_mode}",
            "jne 2f",
            "test rsi, rsi",
            "jle 2f",
            "4:",
            // All five arguments are volatile. Saving 40 bytes aligns the
            // incoming SysV stack (8 mod 16) for both provider calls.
            "sub rsp, 40",
            ".cfi_def_cfa_offset 48",
            "mov [rsp], rdi",
            "mov [rsp + 8], rsi",
            "mov [rsp + 16], rdx",
            "mov [rsp + 24], rcx",
            "mov [rsp + 32], r8",
            "mov rdi, rcx",
            "call {in_heap}",
            "mov rdi, [rsp]",
            "mov rcx, [rsp + 24]",
            "test al, al",
            "jz 5f",
            "cmp rdi, {free_mode}",
            "jne 5f",
            // mi_free returns void; Jai FREE must return null.
            "mov rdi, rcx",
            "call {free}",
            ".cfi_remember_state",
            "add rsp, 40",
            ".cfi_def_cfa_offset 8",
            "xor eax, eax",
            "ret",
            ".cfi_restore_state",
            "5:",
            "mov rsi, [rsp + 8]",
            "mov rdx, [rsp + 16]",
            "mov r8, [rsp + 32]",
            "add rsp, 40",
            ".cfi_def_cfa_offset 8",
            "test al, al",
            "jz 2f",
            "mov rdi, rcx",
            "mov edx, 16",
            "jmp {realloc}",
            ".endif",
            "2:",
            "sub rsp, 536",
            ".cfi_def_cfa_offset 544",
            "fxsave64 [rsp]",
            "fninit",
            "mov dword ptr [rsp + 512], 0x1f80",
            "ldmxcsr [rsp + 512]",
            $state_argument,
            "call {implementation}",
            "fxrstor64 [rsp]",
            "add rsp, 536",
            ".cfi_def_cfa_offset 8",
            "ret",
            ".cfi_endproc",
            implementation = sym $implementation,
            malloc = sym libmimalloc_sys::mi_malloc_aligned,
            in_heap = sym libmimalloc_sys::mi_is_in_heap_region,
            free = sym libmimalloc_sys::mi_free,
            realloc = sym libmimalloc_sys::mi_realloc_aligned,
            free_mode = const jai_runtime_abi::allocator_mode::FREE,
            resize_mode = const jai_runtime_abi::allocator_mode::RESIZE,
            allocator_entry = const $allocator_entry as u32,
            allocate_mode = const jai_runtime_abi::allocator_mode::ALLOCATE,
        )
    };
}

#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
macro_rules! native_entry {
    ($implementation:ident, $state_argument:literal, $allocator_entry:expr) => {
        core::arch::naked_asm!(
            ".cfi_startproc",
            ".if {allocator_entry}",
            "cmp x0, {allocate_mode}",
            "b.ne 3f",
            "cmp x1, 0",
            "b.le 2f",
            "mov x0, x1",
            "mov x1, 16",
            "b {malloc}",
            "3:",
            "cbz x3, 2f",
            "cmp x0, {free_mode}",
            "b.eq 4f",
            "cmp x0, {resize_mode}",
            "b.ne 2f",
            "cmp x1, 0",
            "b.le 2f",
            "4:",
            // Save all five volatile arguments and LR in a 16-aligned frame.
            "stp x4, x30, [sp, #-48]!",
            ".cfi_def_cfa_offset 48",
            ".cfi_offset x30, -40",
            "stp x0, x1, [sp, #16]",
            "stp x2, x3, [sp, #32]",
            "mov x0, x3",
            "bl {in_heap}",
            "and w9, w0, #255",
            "ldp x0, x1, [sp, #16]",
            "ldp x2, x3, [sp, #32]",
            "cbz w9, 5f",
            "cmp x0, {free_mode}",
            "b.ne 5f",
            "mov x0, x3",
            "bl {free}",
            ".cfi_remember_state",
            "ldp x4, x30, [sp], #48",
            ".cfi_def_cfa_offset 0",
            ".cfi_restore x30",
            "mov x0, xzr",
            "ret",
            ".cfi_restore_state",
            "5:",
            "ldp x4, x30, [sp], #48",
            ".cfi_def_cfa_offset 0",
            ".cfi_restore x30",
            "cbz w9, 2f",
            "mov x0, x3",
            "mov x2, 16",
            "b {realloc}",
            ".endif",
            "2:",
            "stp x29, x30, [sp, #-32]!",
            ".cfi_def_cfa_offset 32",
            ".cfi_offset x29, -32",
            ".cfi_offset x30, -24",
            "mrs x9, fpcr",
            "mrs x10, fpsr",
            "stp x9, x10, [sp, #16]",
            "msr fpcr, xzr",
            "msr fpsr, xzr",
            "isb",
            $state_argument,
            "bl {implementation}",
            "ldp x9, x10, [sp, #16]",
            "msr fpcr, x9",
            "msr fpsr, x10",
            "isb",
            "ldp x29, x30, [sp], #32",
            ".cfi_def_cfa_offset 0",
            ".cfi_restore x29",
            ".cfi_restore x30",
            "ret",
            ".cfi_endproc",
            implementation = sym $implementation,
            malloc = sym libmimalloc_sys::mi_malloc_aligned,
            in_heap = sym libmimalloc_sys::mi_is_in_heap_region,
            free = sym libmimalloc_sys::mi_free,
            realloc = sym libmimalloc_sys::mi_realloc_aligned,
            free_mode = const jai_runtime_abi::allocator_mode::FREE,
            resize_mode = const jai_runtime_abi::allocator_mode::RESIZE,
            allocator_entry = const $allocator_entry as u32,
            allocate_mode = const jai_runtime_abi::allocator_mode::ALLOCATE,
        )
    };
}

/// Linkable ABI probe. Keeping this symbol in the archive gives the linker
/// bridge a small, dependency-free proof that generated code can select the
/// runtime archive without depending on Rust symbol names.
#[unsafe(no_mangle)]
#[unsafe(naked)]
pub extern "C" fn jai_runtime_abi_version() -> u32 {
    #[cfg(target_arch = "x86_64")]
    core::arch::naked_asm!("mov eax, {version}", "ret", version = const jai_runtime_abi::RUNTIME_ABI_VERSION);
    #[cfg(target_arch = "aarch64")]
    core::arch::naked_asm!("mov w0, {version}", "ret", version = const jai_runtime_abi::RUNTIME_ABI_VERSION);
}

#[unsafe(export_name = "jai_runtime_hosted_argc_storage")]
pub static JAI_RUNTIME_HOSTED_ARGC_STORAGE: AtomicI32 = AtomicI32::new(0);

#[unsafe(export_name = "jai_runtime_hosted_argv_storage")]
pub static JAI_RUNTIME_HOSTED_ARGV_STORAGE: AtomicUsize = AtomicUsize::new(0);

#[unsafe(export_name = "jai_runtime_hosted_envp_storage")]
pub static JAI_RUNTIME_HOSTED_ENVP_STORAGE: AtomicUsize = AtomicUsize::new(0);

#[cfg(target_os = "linux")]
/// mimalloc v3's `mi_option_destroy_on_exit`; the bindings' constants stop
/// at 21.
const MI_OPTION_DESTROY_ON_EXIT: libmimalloc_sys::mi_option_t = 22;
#[cfg(target_os = "linux")]
/// In mimalloc v3's `_mi_auto_process_done`, only values above one skip
/// automatic teardown. A boolean true would *enable* heap destruction.
const MI_SKIP_AUTO_PROCESS_DONE: usize = 2;

#[cfg(target_os = "linux")]
/// Start the hosted runtime: publish the process arguments received from the
/// C runtime and configure the default heap. The argument pointers remain
/// CRT-owned and opaque to Rust; generated code reads their original addresses
/// through the exported accessors.
///
/// # Safety
///
/// Call once during single-threaded startup after the CRT constructors.
/// No other thread may use this mimalloc instance while its options change.
#[unsafe(no_mangle)]
#[unsafe(naked)]
pub unsafe extern "C" fn jai_runtime_init(_argc: i32, _argv: *mut *mut u8, _envp: *mut *mut u8) {
    #[cfg(target_arch = "x86_64")]
    native_entry!(runtime_init, "lea rcx, [rsp]", false);
    #[cfg(target_arch = "aarch64")]
    native_entry!(runtime_init, "add x3, sp, #16", false);
}

#[cfg(target_os = "linux")]
unsafe extern "C" fn runtime_init(
    argc: i32,
    argv: *mut *mut u8,
    envp: *mut *mut u8,
    state: *mut core::ffi::c_void,
) {
    JAI_RUNTIME_HOSTED_ARGC_STORAGE.store(argc, Ordering::Relaxed);
    JAI_RUNTIME_HOSTED_ARGV_STORAGE.store(argv as usize, Ordering::Relaxed);
    JAI_RUNTIME_HOSTED_ENVP_STORAGE.store(envp as usize, Ordering::Relaxed);
    // The operating system reclaims a process's memory, so the heap skips its
    // exit-time collection. That walk over a free list a double free made
    // cyclic is what left such a program spinning at exit instead of ending.
    // SAFETY: native_entry owns the live state frame. Startup has exclusive
    // access to the heap; the linked mimalloc accepts this option and value.
    unsafe {
        floating_point::invoke(
            state,
            libmimalloc_sys::mi_option_set as *const () as *const core::ffi::c_void,
            MI_OPTION_DESTROY_ON_EXIT as usize,
            MI_SKIP_AUTO_PROCESS_DONE,
            0,
        );
    }
}

#[cfg(target_os = "linux")]
#[unsafe(no_mangle)]
#[unsafe(naked)]
pub extern "C" fn jai_runtime_hosted_argc() -> i32 {
    #[cfg(target_arch = "x86_64")]
    core::arch::naked_asm!("mov rax, [rip + {storage}@GOTPCREL]", "mov eax, [rax]", "ret", storage = sym JAI_RUNTIME_HOSTED_ARGC_STORAGE);
    #[cfg(target_arch = "aarch64")]
    core::arch::naked_asm!("adrp x9, :got:{storage}", "ldr x9, [x9, :got_lo12:{storage}]", "ldr w0, [x9]", "ret", storage = sym JAI_RUNTIME_HOSTED_ARGC_STORAGE);
}

#[cfg(target_os = "linux")]
#[unsafe(no_mangle)]
#[unsafe(naked)]
pub extern "C" fn jai_runtime_hosted_argv() -> usize {
    #[cfg(target_arch = "x86_64")]
    core::arch::naked_asm!("mov rax, [rip + {storage}@GOTPCREL]", "mov rax, [rax]", "ret", storage = sym JAI_RUNTIME_HOSTED_ARGV_STORAGE);
    #[cfg(target_arch = "aarch64")]
    core::arch::naked_asm!("adrp x9, :got:{storage}", "ldr x9, [x9, :got_lo12:{storage}]", "ldr x0, [x9]", "ret", storage = sym JAI_RUNTIME_HOSTED_ARGV_STORAGE);
}

#[cfg(target_os = "linux")]
#[unsafe(no_mangle)]
#[unsafe(naked)]
pub extern "C" fn jai_runtime_hosted_envp() -> usize {
    #[cfg(target_arch = "x86_64")]
    core::arch::naked_asm!("mov rax, [rip + {storage}@GOTPCREL]", "mov rax, [rax]", "ret", storage = sym JAI_RUNTIME_HOSTED_ENVP_STORAGE);
    #[cfg(target_arch = "aarch64")]
    core::arch::naked_asm!("adrp x9, :got:{storage}", "ldr x9, [x9, :got_lo12:{storage}]", "ldr x0, [x9]", "ret", storage = sym JAI_RUNTIME_HOSTED_ENVP_STORAGE);
}

// Only Linux needs a Rust slow path for retained images. Other hosted
// targets stay in native code throughout, including callbacks under a
// non-default FP environment. See hosted.c for the C ABI implementation.
#[cfg(not(target_os = "linux"))]
unsafe extern "C" {
    /// Publish the process arguments and configure mimalloc.
    ///
    /// # Safety
    /// Call once after CRT constructors, before threads start. Startup owns
    /// the argument vectors and their contents for the lifetime of the process.
    pub fn jai_runtime_init(argc: i32, argv: *mut *mut u8, envp: *mut *mut u8);
    pub safe fn jai_runtime_hosted_argc() -> i32;
    pub safe fn jai_runtime_hosted_argv() -> usize;
    pub safe fn jai_runtime_hosted_envp() -> usize;

    /// The hosted allocator owns heap blocks and retained blocks in this image.
    /// A positive resize moves retained data to the heap using the recorded
    /// extent, not `old_size`. Release and resize retire only once.
    ///
    /// # Safety
    /// FREE and RESIZE transfer exclusive ownership of an exact live base
    /// (or null); failed positive RESIZE leaves the original allocation live.
    /// Keep the issuing image loaded throughout use and call its allocator.
    /// Queries require live backing. CAPS accepts null or a writable aligned
    /// `JaiString` and returns a read-only name with static lifetime.
    pub fn jai_runtime_default_allocator_proc(
        mode: i64,
        size: i64,
        old_size: i64,
        old_memory: *mut u8,
        proc_data: *mut u8,
    ) -> *mut u8;
}

/// Jai `string` and `[] u8`: `{ count: s64, data: *u8 }`, like every Jai
/// array view.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct JaiString {
    pub count: i64,
    pub data: *mut u8,
}

#[cfg(test)]
#[link(name = "jai_foreign_support", kind = "static")]
unsafe extern "C" {
    pub fn __jai_write_bytes(fd: i64, data: *const u8, count: i64) -> i64;
}

/// The default mimalloc heap has no bulk reset; callers release owned blocks
/// individually through the allocator procedure.
#[unsafe(no_mangle)]
#[unsafe(naked)]
pub extern "C" fn jai_runtime_default_allocator_reset() {
    core::arch::naked_asm!("ret");
}

#[cfg(target_os = "linux")]
/// The default `Allocator_Proc`, a thread-caching general heap (mimalloc).
/// Blocks are 16-byte aligned. ALLOCATE with a non-positive size returns null.
/// RESIZE with a non-positive size releases `old_memory` and returns null;
/// positive resize preserves the existing prefix. If the replacement allocation
/// fails, positive resize returns null and leaves the source live and writable.
/// FREE releases `old_memory` and ignores the size fields. This
/// default-heap policy does not define the behavior of other Allocator_Proc
/// implementations.
///
/// ```compile_fail,E0133
/// use jai_runtime::jai_runtime_default_allocator_proc;
/// use jai_runtime_abi::allocator_mode;
/// fn release(memory: *mut u8) {
///     jai_runtime_default_allocator_proc(
///         allocator_mode::FREE, 0, 0, memory, core::ptr::null_mut(),
///     );
/// }
/// ```
///
/// # Safety
/// FREE and RESIZE require a null pointer or an exact live allocation base
/// issued by this default allocator, with no overlapping access during resize.
/// Image-backed allocations must retain their loaded-image backing throughout
/// the operation. CAPS requires null or an aligned writable `JaiString` record.
/// Ownership queries require any underlying heap/image backing to remain live;
/// their result is not a live-block certificate for arbitrary heap addresses.
#[unsafe(no_mangle)]
#[unsafe(naked)]
pub unsafe extern "C" fn jai_runtime_default_allocator_proc(
    _mode: i64,
    _size: i64,
    _old_size: i64,
    _old_memory: *mut u8,
    _proc_data: *mut u8,
) -> *mut u8 {
    #[cfg(target_arch = "x86_64")]
    native_entry!(runtime_default_allocator_proc, "lea r9, [rsp]", true);
    #[cfg(target_arch = "aarch64")]
    native_entry!(runtime_default_allocator_proc, "add x5, sp, #16", true);
}

#[cfg(target_os = "linux")]
unsafe extern "C" fn runtime_default_allocator_proc(
    mode: i64,
    size: i64,
    _old_size: i64,
    old_memory: *mut u8,
    _proc_data: *mut u8,
    state: *mut core::ffi::c_void,
) -> *mut u8 {
    use jai_runtime_abi::allocator_mode;
    use libmimalloc_sys as mi;

    // SAFETY: each invocation below matches the selected mimalloc function's
    // integer/pointer C ABI; state is the live frame owned by the entry veneer.
    macro_rules! provider {
        ($function:path, $first:expr, $second:expr) => {
            provider!($function, $first, $second, 0)
        };
        ($function:path, $first:expr, $second:expr, $third:expr) => {
            // SAFETY: the selected function and arguments obey the provider ABI,
            // and the caller keeps the entry's native state frame live.
            unsafe {
                floating_point::invoke(
                    state,
                    $function as *const () as *const core::ffi::c_void,
                    $first as usize,
                    $second as usize,
                    $third as usize,
                )
            }
        };
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if !old_memory.is_null()
        && matches!(
            mode,
            allocator_mode::FREE | allocator_mode::RESIZE | allocator_mode::IS_THIS_YOURS
        )
        && {
            // SAFETY: the allocator contract keeps the backing of the queried
            // address live while mimalloc classifies its heap region.
            provider!(mi::mi_is_in_heap_region, old_memory, 0) as u8 == 0
        }
    {
        use core::ptr::NonNull;

        use allocator_failure::{Operation, Refusal, fail_native_allocator};
        use snapshot::{Action, Classification};
        let query = mode == allocator_mode::IS_THIS_YOURS;
        let release = mode == allocator_mode::FREE || (mode == allocator_mode::RESIZE && size <= 0);
        let action = if release {
            Action::Retire {
                expected_extent: None,
            }
        } else {
            Action::Inspect
        };
        let fail = |reason| -> ! {
            let operation = if mode == allocator_mode::FREE {
                Operation::Free
            } else {
                Operation::Resize(size)
            };
            fail_native_allocator(reason, operation, old_memory as usize, state)
        };
        let page_size = match snapshot::runtime_page_size() {
            Ok(page_size) => page_size,
            Err(_) if query => return core::ptr::null_mut(),
            Err(error) => fail(Refusal::MalformedDirectory(
                jai_runtime_abi::snapshot::FormatError::Mapping(error),
            )),
        };
        match snapshot::classify(old_memory, action, page_size) {
            // mimalloc v3's mi_check_owned requires the same page-map hit
            // already ruled out by mi_is_in_heap_region above.
            Classification::OutsideImages | Classification::Refused(_) if query => {
                return core::ptr::null_mut();
            },
            Classification::OutsideImages => (),
            Classification::Refused(reason) => fail(reason),
            Classification::Live { extent } => {
                if query {
                    return old_memory;
                }
                if release {
                    return core::ptr::null_mut();
                }
                let allocation = provider!(mi::mi_malloc_aligned, size, 16) as *mut u8;
                let Some(candidate) = NonNull::new(allocation) else {
                    return core::ptr::null_mut();
                };
                // SAFETY: inspection admitted a live, non-null source, the caller
                // excludes conflicting access, and mimalloc supplied a distinct
                // writable allocation of the requested size.
                unsafe {
                    core::ptr::copy_nonoverlapping(
                        old_memory,
                        candidate.as_ptr(),
                        extent.min(size as usize),
                    );
                }
                let outcome = snapshot::classify(
                    old_memory,
                    Action::Retire {
                        expected_extent: Some(extent),
                    },
                    page_size,
                );
                // Only successful retirement publishes the replacement. A refusal
                // is terminal: do not call the provider again before aborting.
                match outcome {
                    Classification::Live { .. } => return candidate.as_ptr(),
                    Classification::Refused(reason) => fail(reason),
                    Classification::OutsideImages => fail(Refusal::ResizeCommitRefused),
                }
            },
        }
    }

    match mode {
        allocator_mode::RESIZE if size > 0 => {
            // SAFETY: the allocator's caller contract requires null or an
            // exact live heap allocation and excludes overlapping accesses.
            provider!(mi::mi_realloc_aligned, old_memory, size, 16) as *mut u8
        },
        allocator_mode::RESIZE | allocator_mode::FREE => {
            // SAFETY: the caller supplies null or an exact live heap allocation
            // and transfers its ownership for release.
            provider!(mi::mi_free, old_memory, 0);
            core::ptr::null_mut()
        },
        allocator_mode::IS_THIS_YOURS
            if !old_memory.is_null() && {
                // SAFETY: the ownership-query contract keeps the underlying
                // backing live for the duration of the query.
                provider!(mi::mi_check_owned, old_memory, 0) as u8 != 0
            } =>
        {
            old_memory
        },
        allocator_mode::CAPS => {
            if !old_memory.is_null() {
                // SAFETY: CAPS requires a writable, aligned `JaiString`; the
                // static allocator name outlives the returned descriptor.
                unsafe {
                    let descriptor = old_memory.cast::<JaiString>();
                    (*descriptor).data =
                        jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.as_ptr() as *mut u8;
                    (*descriptor).count = jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.len() as i64;
                }
            }
            jai_runtime_abi::DEFAULT_ALLOCATOR_CAPS as *mut u8
        },
        _ => core::ptr::null_mut(),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    use {
        jai_codegen_llvm::NativeHostedStartup,
        std::{
            fmt::Write as _,
            fs::OpenOptions,
            io::{Read, Seek, SeekFrom},
            os::fd::{AsRawFd, FromRawFd},
            process::Command,
        },
    };

    use super::*;

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    const RUNTIME_ARCHIVE_PATH: &str = env!("CARGO_STATICLIB_FILE_JAI_RUNTIME_STATICLIB");

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn development_archives() -> jai_link::DevelopmentArchives {
        jai_link::DevelopmentArchives {
            runtime: RUNTIME_ARCHIVE_PATH.into(),
            runtime_identity: RUNTIME_IDENTITY,
            foreign_support: FOREIGN_SUPPORT_ARCHIVE_PATH.into(),
            i128_builtins: I128_BUILTINS_ARCHIVE_PATH.into(),
        }
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[test]
    fn native_output_closure_is_per_stream_and_other_errors_exit() {
        let root = jai_test_support::TestRoot::new("runtime-closed-output");
        let path = root.join("path");
        let mut reopened_stdout = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        let mut closed_stdout = [0; 2];
        // SAFETY: pipe writes two descriptors into the live two-element array.
        assert_eq!(unsafe { libc::pipe(closed_stdout.as_mut_ptr()) }, 0);
        // SAFETY: this end was returned by pipe and is closed once here.
        assert_eq!(unsafe { libc::close(closed_stdout[0]) }, 0);
        // SAFETY: fork has no pointer arguments; the child immediately uses
        // native descriptor operations and exits without running Rust destructors.
        let child = unsafe { libc::fork() };
        assert!(child >= 0);
        if child == 0 {
            // SAFETY: the child owns the inherited descriptors; the byte
            // strings are live for their supplied lengths, and _exit never returns.
            unsafe {
                libc::dup2(closed_stdout[1], 1);
                libc::close(closed_stdout[1]);
                if __jai_write_bytes(1, b"first".as_ptr(), 5) != 5 {
                    libc::_exit(2);
                }
                libc::dup2(reopened_stdout.as_raw_fd(), 1);
                if __jai_write_bytes(1, b"second".as_ptr(), 6) != 6 {
                    libc::_exit(3);
                }
                libc::_exit(0);
            }
        }
        // SAFETY: the parent closes its remaining pipe end exactly once.
        assert_eq!(unsafe { libc::close(closed_stdout[1]) }, 0);
        let mut status = 0;
        // SAFETY: child is the pid returned by fork and status is writable.
        assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);
        reopened_stdout.seek(SeekFrom::Start(0)).unwrap();
        let mut output = Vec::new();
        reopened_stdout.read_to_end(&mut output).unwrap();
        assert_eq!(output, b"second", "the reopened descriptor is a new sink");
        drop(reopened_stdout);

        let mut closed_stdout = [0; 2];
        let mut open_stderr = [0; 2];
        // SAFETY: each pipe call writes two descriptors into its live array.
        assert_eq!(unsafe { libc::pipe(closed_stdout.as_mut_ptr()) }, 0);
        // SAFETY: open_stderr is a live two-element descriptor array.
        assert_eq!(unsafe { libc::pipe(open_stderr.as_mut_ptr()) }, 0);
        // SAFETY: this descriptor was returned by pipe and is closed once.
        assert_eq!(unsafe { libc::close(closed_stdout[0]) }, 0);
        // SAFETY: fork has no pointer arguments; the child uses native
        // descriptor operations and exits without running Rust destructors.
        let child = unsafe { libc::fork() };
        assert!(child >= 0);
        if child == 0 {
            // SAFETY: the inherited descriptors belong to the child, both
            // string buffers are live, and _exit terminates the child.
            unsafe {
                libc::dup2(closed_stdout[1], 1);
                libc::dup2(open_stderr[1], 2);
                libc::close(closed_stdout[1]);
                libc::close(open_stderr[0]);
                libc::close(open_stderr[1]);
                if __jai_write_bytes(1, b"stdout".as_ptr(), 6) != 6
                    || __jai_write_bytes(2, b"stderr".as_ptr(), 6) != 6
                {
                    libc::_exit(4);
                }
                libc::_exit(0);
            }
        }
        // SAFETY: the parent closes its write ends once after forking.
        assert_eq!(unsafe { libc::close(closed_stdout[1]) }, 0);
        // SAFETY: this is the parent's remaining stderr write end.
        assert_eq!(unsafe { libc::close(open_stderr[1]) }, 0);
        let mut status = 0;
        // SAFETY: child is the pid returned by fork and status is writable.
        assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);
        // SAFETY: the parent owns this open read end and transfers it to File.
        let mut stderr_file = unsafe { std::fs::File::from_raw_fd(open_stderr[0]) };
        let mut stderr = Vec::new();
        stderr_file.read_to_end(&mut stderr).unwrap();
        assert_eq!(stderr, b"stderr");

        // SAFETY: fork has no pointer arguments; the child calls the native
        // writer and exits without running Rust destructors.
        let child = unsafe { libc::fork() };
        assert!(child >= 0);
        if child == 0 {
            // SAFETY: the static string is readable for the supplied length;
            // the invalid descriptor is intentional input to the native writer.
            unsafe {
                __jai_write_bytes(-1, b"invalid".as_ptr(), 7);
            }
            // SAFETY: _exit terminates the forked child without returning.
            unsafe {
                libc::_exit(5);
            }
        }
        let mut status = 0;
        // SAFETY: child is the pid returned by fork and status is writable.
        assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 1);
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[test]
    fn native_output_failure_exits_process_with_another_thread_blocked() {
        const CHILD_ENV: &str = "JAI_RUNTIME_OUTPUT_FAILURE_CHILD";

        if std::env::var_os(CHILD_ENV).is_some() {
            // Bound the SYS_exit mutation, which leaves the worker thread alive.
            // SAFETY: alarm takes a scalar timeout and no borrowed memory.
            unsafe { libc::alarm(5) };

            let gate = std::sync::Arc::new((
                std::sync::Mutex::new((false, false)),
                std::sync::Condvar::new(),
            ));
            let worker_gate = gate.clone();
            let _worker = std::thread::spawn(move || {
                let (lock, changed) = &*worker_gate;
                let mut state = lock.lock().unwrap();
                state.0 = true;
                changed.notify_one();
                while !state.1 {
                    state = changed.wait(state).unwrap();
                }
            });

            let (lock, changed) = &*gate;
            let mut state = lock.lock().unwrap();
            while !state.0 {
                state = changed.wait(state).unwrap();
            }

            // Keep a spuriously awakened worker blocked while output fails.
            // SAFETY: the static string is readable for the given length;
            // the descriptor is intentionally invalid and _exit does not return.
            unsafe {
                __jai_write_bytes(-1, b"invalid".as_ptr(), 7);
                libc::_exit(2);
            }
        }

        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::native_output_failure_exits_process_with_another_thread_blocked",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(1),
            "output failure should terminate the process with status 1; stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn default_allocator_proc_resize_preserves_the_prefix_and_frees_at_zero() {
        use jai_runtime_abi::allocator_mode;

        // SAFETY: each non-null pointer is a live result from this allocator,
        // and the test relinquishes it after the corresponding resize/free.
        unsafe {
            const SOURCE_SIZE: i64 = 1024 * 1024;
            let null = std::ptr::null_mut();
            let source = jai_runtime_default_allocator_proc(
                allocator_mode::ALLOCATE,
                SOURCE_SIZE,
                0,
                null,
                null,
            );
            assert!(!source.is_null());
            assert_eq!((source as usize) % 16, 0);
            std::ptr::write_bytes(source, 0x3C, 8);
            let replacement = jai_runtime_default_allocator_proc(
                allocator_mode::RESIZE,
                SOURCE_SIZE * 2,
                SOURCE_SIZE,
                source,
                null,
            );
            assert!(!replacement.is_null());
            assert_eq!((replacement as usize) % 16, 0);
            let bytes = std::slice::from_raw_parts(replacement, 8);
            assert_eq!(bytes, &[0x3C; 8]);
            assert!(
                jai_runtime_default_allocator_proc(
                    allocator_mode::RESIZE,
                    0,
                    SOURCE_SIZE * 2,
                    replacement,
                    null,
                )
                .is_null()
            );

            let from_null =
                jai_runtime_default_allocator_proc(allocator_mode::RESIZE, 24, 0, null, null);
            assert!(!from_null.is_null());
            assert!(
                jai_runtime_default_allocator_proc(allocator_mode::FREE, 0, 24, from_null, null)
                    .is_null()
            );
            assert!(
                jai_runtime_default_allocator_proc(allocator_mode::FREE, 0, 0, null, null)
                    .is_null()
            );
            assert!(
                jai_runtime_default_allocator_proc(allocator_mode::ALLOCATE, 0, 0, null, null)
                    .is_null()
            );
            assert!(
                jai_runtime_default_allocator_proc(allocator_mode::ALLOCATE, -1, 0, null, null)
                    .is_null()
            );
        }
    }

    #[test]
    fn default_allocator_proc_reports_caps_ownership_and_declines_other_modes() {
        use jai_runtime_abi::allocator_mode;

        // SAFETY: live is released once, CAPS receives a writable aligned
        // record, and the foreign query's storage stays alive for the query.
        unsafe {
            let null = std::ptr::null_mut();
            let live =
                jai_runtime_default_allocator_proc(allocator_mode::ALLOCATE, 16, 0, null, null);
            assert!(!live.is_null());
            let mut name = JaiString {
                data: null,
                count: 0,
            };
            assert_eq!(
                jai_runtime_default_allocator_proc(
                    allocator_mode::CAPS,
                    0,
                    0,
                    (&mut name as *mut JaiString).cast(),
                    null,
                ) as u64,
                jai_runtime_abi::DEFAULT_ALLOCATOR_CAPS
            );
            assert_eq!(
                std::slice::from_raw_parts(name.data, name.count as usize),
                jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.as_bytes()
            );
            assert_eq!(
                jai_runtime_default_allocator_proc(allocator_mode::CAPS, 0, 0, null, null) as u64,
                jai_runtime_abi::DEFAULT_ALLOCATOR_CAPS
            );
            // IS_THIS_YOURS answers for its own blocks and for anyone else's.
            assert_eq!(
                jai_runtime_default_allocator_proc(allocator_mode::IS_THIS_YOURS, 0, 0, live, null),
                live
            );
            let mut foreign = 0u64;
            assert!(
                jai_runtime_default_allocator_proc(
                    allocator_mode::IS_THIS_YOURS,
                    0,
                    0,
                    (&mut foreign as *mut u64).cast(),
                    null,
                )
                .is_null()
            );
            // STARTUP and SHUTDOWN do nothing to a general heap.
            for mode in [allocator_mode::STARTUP, allocator_mode::SHUTDOWN] {
                assert!(jai_runtime_default_allocator_proc(mode, 0, 0, live, null).is_null());
            }
            std::ptr::write_bytes(live, 0x11, 16);
            jai_runtime_default_allocator_reset();
            assert!(
                jai_runtime_default_allocator_proc(allocator_mode::FREE, 0, 16, live, null)
                    .is_null()
            );
        }
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn compile_c_object(root: &std::path::Path, name: &str, source: &str) -> std::path::PathBuf {
        let source_path = root.join(format!("{name}.c"));
        let object_path = root.join(format!("{name}.o"));
        std::fs::write(&source_path, source).unwrap();
        let output = Command::new(jai_test_support::require_host_tool("cc"))
            .arg("-c")
            .arg(&source_path)
            .arg("-o")
            .arg(&object_path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "C fixture compilation failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        object_path
    }

    /// Link the hand-written probe against the real hosted startup object and CRT.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn run_hosted_program(label: &str, assembly: &str, c_main: &str) -> Option<i32> {
        let root = jai_test_support::TestRoot::new("run-hosted-program");
        let object = root.join("startup.o");
        let probe = root.join("probe.o");
        let source = root.join("probe.s");
        let main_object = compile_c_object(&root, "main", c_main);
        let executable = root.join(format!("runtime-{label}"));
        let target = jai_semantic_model::FrozenTarget::default();
        std::fs::write(
            &object,
            NativeHostedStartup::for_external_main()
                .compile_object(
                    &jai_codegen_llvm::LlvmToolchain::default(),
                    &target,
                    &Default::default(),
                )
                .unwrap(),
        )
        .unwrap();
        std::fs::write(&source, assembly).unwrap();
        assert!(
            Command::new(jai_test_support::require_llvm_tool("clang"))
                .arg("-c")
                .arg(source)
                .arg("-o")
                .arg(&probe)
                .status()
                .unwrap()
                .success()
        );
        let mut plan =
            jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &executable, target);
        let mut startup = jai_link::StartupPlan::c_runtime();
        startup.objects.push(object.clone());
        plan.startup = Some(startup);
        plan.objects.push(probe);
        plan.objects.push(main_object);
        jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
            .with_development_archives(development_archives())
            .link(&plan)
            .unwrap();
        Command::new(&executable).status().unwrap().code()
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn startup_ir_compiles_links_and_executes_in_process() {
        jai_base::run_on_compiler_stack(|| {
            let ld_lld = jai_test_support::require_llvm_tool("ld.lld");
            let startup = NativeHostedStartup::for_external_main();
            let target = jai_semantic_model::FrozenTarget::default();
            let startup_ir = startup.emit_llvm_ir(&target).unwrap();
            assert!(startup_ir.contains("jai_runtime_ignore_sigpipe"));
            assert!(!startup_ir.contains("define i32 @main("));
            let root = jai_test_support::TestRoot::new(
                "startup-ir-compiles-links-and-executes-in-process",
            );
            let entry_object = root.join("runtime-main.o");
            let startup_object = root.join("runtime-startup.o");
            let executable = root.join("runtime-executable");
            let version = jai_runtime_abi::RUNTIME_ABI_VERSION_SYMBOL;
            let allocator = jai_runtime_abi::RUNTIME_DEFAULT_ALLOCATOR_PROC_SYMBOL;
            let main_ir = format!(
                "target triple = \"{}\"\ndeclare i32 @{version}()\ndeclare ptr @{allocator}(i64, i64, i64, ptr, ptr)\ndefine i32 @jai_main() {{\nentry:\n  %version = call i32 @{version}()\n  %pointer = call ptr @{allocator}(i64 0, i64 8, i64 0, ptr null, ptr null)\n  call ptr @{allocator}(i64 2, i64 0, i64 8, ptr %pointer, ptr null)\n  ret i32 %version\n}}\n",
                target.codegen_triple()
            );
            jai_codegen_llvm::LlvmToolchain::default()
                .compile_ir_to_object(
                    &jai_codegen_llvm::EmittedLlvmModule::without_snapshot_requirements(main_ir),
                    &entry_object,
                    &target,
                )
                .unwrap();
            let c_main = compile_c_object(
                &root,
                "main",
                "extern void jai_runtime_init(int, char **, char **);\n\
                 extern int jai_main(void);\n\
                 int main(int argc, char **argv, char **envp) {\n\
                     jai_runtime_init(argc, argv, envp);\n\
                     return jai_main();\n\
                 }\n",
            );
            std::fs::write(
                &startup_object,
                NativeHostedStartup::for_external_main()
                    .compile_object(
                        &jai_codegen_llvm::LlvmToolchain::default(),
                        &target,
                        &Default::default(),
                    )
                    .unwrap(),
            )
            .unwrap();
            let mut plan =
                jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &executable, target);
            let mut startup_plan = jai_link::StartupPlan::c_runtime();
            startup_plan.objects.push(startup_object.clone());
            plan.startup = Some(startup_plan);
            plan.objects = vec![entry_object, c_main];
            jai_link::LldLinker::new(ld_lld)
                .with_development_archives(development_archives())
                .link(&plan)
                .unwrap();
            assert_eq!(
                Command::new(&executable).status().unwrap().code(),
                Some(jai_runtime_abi::RUNTIME_ABI_VERSION as i32)
            );
        });
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn hosted_startup_links_and_runs_through_the_real_crt_when_available() {
        jai_base::run_on_compiler_stack(|| {
            let root = jai_test_support::TestRoot::new("runtime-hosted");
            let compiler_object = root.join("compiler.o");
            let startup_object = root.join("startup.o");
            let executable = root.join("program");
            let target = jai_semantic_model::FrozenTarget::default();
            let compiler_ir = format!(
                "target triple = \"{}\"\ndeclare i32 @jai_runtime_hosted_argc()\ndefine i32 @__jai_entry_point() {{\nentry:\n  %argc = call i32 @jai_runtime_hosted_argc()\n  ret i32 %argc\n}}\n",
                target.codegen_triple()
            );
            jai_codegen_llvm::LlvmToolchain::default()
                .compile_ir_to_object(
                    &jai_codegen_llvm::EmittedLlvmModule::without_snapshot_requirements(
                        compiler_ir,
                    ),
                    &compiler_object,
                    &target,
                )
                .unwrap();
            let startup_ir = NativeHostedStartup::for_external_main()
                .emit_llvm_ir(&target)
                .unwrap();
            assert!(!startup_ir.contains("define i32 @main("));
            std::fs::write(
                &startup_object,
                NativeHostedStartup::for_external_main()
                    .compile_object(
                        &jai_codegen_llvm::LlvmToolchain::default(),
                        &target,
                        &Default::default(),
                    )
                    .unwrap(),
            )
            .unwrap();
            let c_main = compile_c_object(
                &root,
                "main",
                "extern void jai_runtime_init(int, char **, char **);\n\
                 extern void mi_options_print(void);\n\
                 extern int __jai_entry_point(void);\n\
                 int main(int argc, char **argv, char **envp) {\n\
                     jai_runtime_init(argc, argv, envp);\n\
                     mi_options_print();\n\
                     return __jai_entry_point();\n\
                 }\n",
            );
            let mut plan =
                jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &executable, target);
            let mut startup = jai_link::StartupPlan::c_runtime();
            startup.objects.push(startup_object.clone());
            plan.startup = Some(startup);
            plan.objects.extend([compiler_object.clone(), c_main]);
            jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"))
                .with_development_archives(development_archives())
                .link(&plan)
                .unwrap();
            // Check the actual allocator linked into a fresh hosted process,
            // not the test runner's shared heap or hardcoded option numbers.
            for thp in [None, Some("0")] {
                let mut command = Command::new(&executable);
                command.args(["first", "second"]).env_clear();
                if let Some(value) = thp {
                    command.env("MIMALLOC_ALLOW_THP", value);
                }
                let output = command.output().unwrap();
                let options = String::from_utf8_lossy(&output.stderr);
                assert_eq!(output.status.code(), Some(3), "{options}");
                for (name, value) in [("destroy_on_exit", "2"), ("allow_thp", thp.unwrap_or("1"))] {
                    let expected = format!("option '{name}': {value}");
                    assert!(
                        options
                            .lines()
                            .any(|line| line.trim_end().ends_with(&expected)),
                        "{options}"
                    );
                }
            }
        });
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn context_runtime_ir_has_the_shared_depth_and_state_contract() {
        jai_base::run_on_compiler_stack(|| {
            let startup_ir = NativeHostedStartup::for_external_main()
                .emit_llvm_ir(&jai_semantic_model::FrozenTarget::default())
                .unwrap();
            assert!(startup_ir.contains("thread_local(initialexec) global [64 x ptr]"));
            assert!(
                startup_ir
                    .lines()
                    .any(|line| line.contains(" = icmp uge i64 %") && line.ends_with(", 64"))
            );
            assert!(startup_ir.contains("context_overflow:"));
            jai_test_support::require_llvm_tool("ld.lld");
            // A probe returns 0 when every push was popped; past the 64-deep
            // stack the runtime exits with 127 instead.
            let probe = |pushes: usize, pops: usize| {
                let mut body =
                    String::from(".text\n.globl context_probe\ncontext_probe:\n    push %rbx\n");
                for index in 1..=pushes {
                    writeln!(
                        &mut body,
                        "    mov ${index}, %edi\n    call jai_runtime_push_context"
                    )
                    .unwrap();
                }
                for _ in 0..pops {
                    body.push_str("    call jai_runtime_pop_context\n");
                }
                body.push_str("    call jai_runtime_current_context\n    test %rax, %rax\n    setne %al\n    movzbl %al, %eax\n    pop %rbx\n    ret\n");
                body
            };
            assert_eq!(
                run_hosted_program(
                    "context-balanced",
                    &probe(40, 40),
                    "extern int context_probe(void);\nint main(void) { return context_probe(); }\n",
                ),
                Some(0)
            );
            assert_eq!(
                run_hosted_program(
                    "context-overflow",
                    &probe(65, 0),
                    "extern int context_probe(void);\nint main(void) { return context_probe(); }\n",
                ),
                Some(127)
            );
        });
    }
}
