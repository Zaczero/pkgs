//! Static register/stack transfers consume `jai_abi` plans, without classifying types.
//!
//! Configure-free libffi would retain a second classifier, and ORC would make
//! CTFE require LLVM (whose system build loads libffi). These bridges replace
//! an assembly ABI dependency; they are not an assembly optimization path.

use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::ops::Range;
use std::ptr::NonNull;

use crate::FfiError;

#[repr(C)]
#[derive(Default)]
pub(crate) struct RegisterFrame {
    #[cfg(target_arch = "x86_64")]
    pub integer: [u64; 6],
    #[cfg(target_arch = "aarch64")]
    pub integer: [u64; 9], // X0..X7 and the independent X8 result address
    pub vector: [u64; 8],
    pub stack: *const u8,
    pub stack_size: usize,
    pub stack_align: usize,
    pub vector_count: u64,
    pub returned_integer: [u64; 2],
    #[cfg(target_arch = "x86_64")]
    pub returned_vector: [u64; 2],
    #[cfg(target_arch = "aarch64")]
    pub returned_vector: [u64; 4], // one register per homogeneous floating-point member
}

pub(crate) struct NativeBuffer {
    pointer: NonNull<u8>,
    layout: Layout,
}

impl NativeBuffer {
    pub(crate) fn new(size: usize, align: usize) -> Result<Self, FfiError> {
        let layout = Layout::from_size_align(size.max(1), align)
            .map_err(|error| FfiError::Call(format!("invalid native storage layout: {error}")))?;
        // SAFETY: layout is nonempty and valid; the allocation has one owner.
        let pointer = NonNull::new(unsafe { alloc_zeroed(layout) })
            .unwrap_or_else(|| handle_alloc_error(layout));
        Ok(Self { pointer, layout })
    }

    pub(crate) fn as_ptr(&self) -> *mut u8 {
        self.pointer.as_ptr()
    }

    /// View a prefix of the native result buffer.
    ///
    /// # Safety
    /// Every byte in the requested prefix must be initialized, and no native
    /// writer may access it for the lifetime of the returned slice.
    pub(crate) unsafe fn bytes(&self, size: usize) -> &[u8] {
        assert!(size <= self.layout.size());
        // SAFETY: the checked prefix belongs to this live allocation; the
        // caller establishes initialization and excludes conflicting writes.
        unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), size) }
    }

    pub(crate) fn clear_padding(&mut self, padding: impl Iterator<Item = Range<usize>>) {
        for range in padding {
            assert!(range.start <= range.end && range.end <= self.layout.size());
            // C may leave padding uninitialized, including when copying an
            // entire sret object. Write it before exposing a Rust byte slice.
            // SAFETY: the checked range lies in this live owned allocation;
            // the exclusive borrow excludes other access during this write.
            unsafe { std::ptr::write_bytes(self.as_ptr().add(range.start), 0, range.len()) };
        }
    }
}

impl Drop for NativeBuffer {
    fn drop(&mut self) {
        // SAFETY: this is the layout that allocated the uniquely owned block.
        unsafe { dealloc(self.pointer.as_ptr(), self.layout) };
    }
}

#[cfg(target_arch = "aarch64")]
mod arm64;
#[cfg(all(windows, target_arch = "x86_64"))]
mod win64;
#[cfg(target_arch = "aarch64")]
use arm64 as native;
#[cfg(all(unix, target_arch = "x86_64"))]
use sysv as native;
#[cfg(all(windows, target_arch = "x86_64"))]
use win64 as native;
#[cfg(all(unix, target_arch = "x86_64"))]
mod sysv {
    use std::mem::{offset_of, size_of};

    use super::RegisterFrame;
    use crate::NativeFpSnapshot;

    /// Invoke a SysV target using the supplied register and stack frame.
    ///
    /// # Safety
    /// The function must match the frame's prepared signature. Frame and
    /// floating-point state pointers must be live, aligned, writable and
    /// exclusive for the native invocation; stack backing must remain live.
    #[unsafe(naked)]
    pub(super) unsafe extern "C" fn invoke(
        _function: *const (),
        _frame: *mut RegisterFrame,
        _fp: *mut NativeFpSnapshot,
    ) {
        std::arch::naked_asm!(
            ".cfi_startproc",
            "push rbp",
            ".cfi_def_cfa_offset 16",
            ".cfi_offset rbp, -16",
            "mov rbp, rsp",
            ".cfi_def_cfa_register rbp",
            "push r12",
            ".cfi_offset r12, -24",
            "push r13",
            ".cfi_offset r13, -32",
            "push r14",
            ".cfi_offset r14, -40",
            "mov r12, rdi",
            "mov r13, rsi",
            "mov r14, rdx",
            "sub rsp, {fp_stack_size}",
            "mov rdi, rsp",
            "xor eax, eax",
            "mov rcx, {fp_words}",
            "rep stosq",
            "fxsave64 [rsp]",
            "fxrstor64 [r14]",
            "sub rsp, [r13 + {stack_size}]",
            "mov rax, [r13 + {stack_align}]",
            "neg rax",
            "and rsp, rax",
            "mov rdi, rsp",
            "mov rsi, [r13 + {stack}]",
            "mov rcx, [r13 + {stack_size}]",
            "rep movsb",
            "movq xmm0, [r13 + {vector} + 0 * {word}]",
            "movq xmm1, [r13 + {vector} + 1 * {word}]",
            "movq xmm2, [r13 + {vector} + 2 * {word}]",
            "movq xmm3, [r13 + {vector} + 3 * {word}]",
            "movq xmm4, [r13 + {vector} + 4 * {word}]",
            "movq xmm5, [r13 + {vector} + 5 * {word}]",
            "movq xmm6, [r13 + {vector} + 6 * {word}]",
            "movq xmm7, [r13 + {vector} + 7 * {word}]",
            "mov rdi, [r13 + {integer} + 0 * {word}]",
            "mov rsi, [r13 + {integer} + 1 * {word}]",
            "mov rdx, [r13 + {integer} + 2 * {word}]",
            "mov rcx, [r13 + {integer} + 3 * {word}]",
            "mov r8, [r13 + {integer} + 4 * {word}]",
            "mov r9, [r13 + {integer} + 5 * {word}]",
            "mov rax, [r13 + {vector_count}]",
            "call r12",
            "mov [r13 + {returned_integer}], rax",
            "mov [r13 + {returned_integer} + {word}], rdx",
            "movq [r13 + {returned_vector}], xmm0",
            "movq [r13 + {returned_vector} + {word}], xmm1",
            "fxsave64 [r14]",
            "fxrstor64 [rbp - {host_fp_offset}]",
            "lea rsp, [rbp - 3 * {word}]",
            "pop r14",
            ".cfi_restore r14",
            "pop r13",
            ".cfi_restore r13",
            "pop r12",
            ".cfi_restore r12",
            "pop rbp",
            ".cfi_def_cfa rsp, 8",
            ".cfi_restore rbp",
            "ret",
            ".cfi_endproc",
            word = const size_of::<u64>(),
            fp_stack_size = const (3 * size_of::<u64>() + size_of::<NativeFpSnapshot>()).next_multiple_of(16) - 3 * size_of::<u64>(),
            host_fp_offset = const (3 * size_of::<u64>() + size_of::<NativeFpSnapshot>()).next_multiple_of(16),
            fp_words = const size_of::<NativeFpSnapshot>() / size_of::<u64>(),
            integer = const offset_of!(RegisterFrame, integer),
            vector = const offset_of!(RegisterFrame, vector),
            stack = const offset_of!(RegisterFrame, stack),
            stack_size = const offset_of!(RegisterFrame, stack_size),
            stack_align = const offset_of!(RegisterFrame, stack_align),
            vector_count = const offset_of!(RegisterFrame, vector_count),
            returned_integer = const offset_of!(RegisterFrame, returned_integer),
            returned_vector = const offset_of!(RegisterFrame, returned_vector),
        )
    }

    /// Enter a published SysV callback stub.
    ///
    /// # Safety
    /// Entry requires the stub's retained callback context in r10 and a
    /// native caller obeying the prepared callback signature and stack ABI.
    #[unsafe(naked)]
    pub(super) unsafe extern "custom" fn callback_entry() {
        std::arch::naked_asm!(
            ".cfi_startproc",
            "endbr64",
            "push rbp",
            ".cfi_def_cfa_offset 16",
            ".cfi_offset rbp, -16",
            "mov rbp, rsp",
            ".cfi_def_cfa_register rbp",
            "sub rsp, {frame_size}",
            "mov [rsp + {integer} + 0 * {word}], rdi",
            "mov [rsp + {integer} + 1 * {word}], rsi",
            "mov [rsp + {integer} + 2 * {word}], rdx",
            "mov [rsp + {integer} + 3 * {word}], rcx",
            "mov [rsp + {integer} + 4 * {word}], r8",
            "mov [rsp + {integer} + 5 * {word}], r9",
            "movq [rsp + {vector} + 0 * {word}], xmm0",
            "movq [rsp + {vector} + 1 * {word}], xmm1",
            "movq [rsp + {vector} + 2 * {word}], xmm2",
            "movq [rsp + {vector} + 3 * {word}], xmm3",
            "movq [rsp + {vector} + 4 * {word}], xmm4",
            "movq [rsp + {vector} + 5 * {word}], xmm5",
            "movq [rsp + {vector} + 6 * {word}], xmm6",
            "movq [rsp + {vector} + 7 * {word}], xmm7",
            "lea rax, [rbp + 2 * {word}]",
            "mov [rsp + {stack}], rax",
            "mov qword ptr [rsp + {stack_size}], 0",
            "mov qword ptr [rsp + {stack_align}], 16",
            "mov qword ptr [rsp + {vector_count}], 0",
            "mov qword ptr [rsp + {returned_integer}], 0",
            "mov qword ptr [rsp + {returned_integer} + {word}], 0",
            "mov qword ptr [rsp + {returned_vector}], 0",
            "mov qword ptr [rsp + {returned_vector} + {word}], 0",
            "lea rdi, [rsp + {fp_offset}]",
            "xor eax, eax",
            "mov rcx, {fp_words}",
            "rep stosq",
            "fxsave64 [rsp + {fp_offset}]",
            "fninit",
            "mov dword ptr [rsp + {ordinary_mxcsr_offset}], {ordinary_mxcsr}",
            "ldmxcsr [rsp + {ordinary_mxcsr_offset}]",
            // The stub tail-jumps with its immutable context in r10.
            "mov rdi, r10",
            "mov rsi, rsp",
            "lea rdx, [rsp + {fp_offset}]",
            "call {dispatch}",
            "fxrstor64 [rsp + {fp_offset}]",
            "mov rax, [rsp + {returned_integer}]",
            "mov rdx, [rsp + {returned_integer} + {word}]",
            "movq xmm0, [rsp + {returned_vector}]",
            "movq xmm1, [rsp + {returned_vector} + {word}]",
            "leave",
            ".cfi_def_cfa rsp, 8",
            ".cfi_restore rbp",
            "ret",
            ".cfi_endproc",
            word = const size_of::<u64>(),
            frame_size = const (size_of::<RegisterFrame>().next_multiple_of(16) + size_of::<NativeFpSnapshot>() + size_of::<u32>()).next_multiple_of(16),
            fp_offset = const size_of::<RegisterFrame>().next_multiple_of(16),
            fp_words = const size_of::<NativeFpSnapshot>() / size_of::<u64>(),
            ordinary_mxcsr_offset = const size_of::<RegisterFrame>().next_multiple_of(16) + size_of::<NativeFpSnapshot>(),
            ordinary_mxcsr = const NativeFpSnapshot::ORDINARY_MXCSR,
            integer = const offset_of!(RegisterFrame, integer),
            vector = const offset_of!(RegisterFrame, vector),
            stack = const offset_of!(RegisterFrame, stack),
            stack_size = const offset_of!(RegisterFrame, stack_size),
            stack_align = const offset_of!(RegisterFrame, stack_align),
            vector_count = const offset_of!(RegisterFrame, vector_count),
            returned_integer = const offset_of!(RegisterFrame, returned_integer),
            returned_vector = const offset_of!(RegisterFrame, returned_vector),
            dispatch = sym crate::callback::dispatch,
        )
    }
}

/// # Safety
/// The target must implement the prepared signature and retain every pointer
/// it receives according to its source declaration's contract.
pub(crate) unsafe fn invoke(
    function: *const (),
    frame: &mut RegisterFrame,
    fp: &crate::NativeEnvironment,
) {
    fp.last_error.get().install();
    // SAFETY: the caller built the frame from the shared host ABI plan.
    unsafe { native::invoke(function, frame, fp.native_slot().as_ptr()) };
    fp.last_error.set(crate::errno::LastError::capture());
}

/// Invoke a native loader entry with integer arguments and capture its return.
///
/// # Safety
/// The target must accept the supplied arguments in the host ABI, return
/// normally, and retain no pointer beyond its documented lifetime.
pub(crate) unsafe fn invoke_loader(
    function: *const (),
    arguments: [u64; 6],
    fp: &crate::NativeEnvironment,
) -> u64 {
    let mut frame = RegisterFrame {
        stack_align: 16,
        ..RegisterFrame::default()
    };
    frame.integer[..arguments.len()].copy_from_slice(&arguments);
    #[cfg(all(windows, target_arch = "x86_64"))]
    let stack = [0, 0, 0, 0, arguments[4], arguments[5]];
    #[cfg(all(windows, target_arch = "x86_64"))]
    {
        frame.stack = stack.as_ptr().cast();
        frame.stack_size = std::mem::size_of_val(&stack);
    }
    // Loader operations use the current OS error state, not the suspended
    // execution's last-error. Restore only FP state before reading that error.
    // SAFETY: the caller supplies the native target's exact integer ABI.
    unsafe { native::invoke(function, &raw mut frame, fp.native_slot().as_ptr()) };
    frame.returned_integer[0]
}

/// Execute the compiler's prepared single-buffer assembly entry.
///
/// # Safety
/// `function` must remain live, take one buffer address in RDI, and return
/// normally. The caller retains the buffer's lifetime and synchronization.
#[cfg(target_arch = "x86_64")]
pub unsafe fn call_assembly(function: *const (), buffer: u64, fp: &crate::NativeEnvironment) {
    let mut frame = RegisterFrame {
        integer: [buffer, 0, 0, 0, 0, 0],
        stack_align: 16,
        ..RegisterFrame::default()
    };
    // SAFETY: the prepared assembly transfer obeys the stated single-buffer ABI.
    unsafe { invoke(function, &mut frame, fp) }
}

/// Bind the final address of a process-retained callback without disturbing
/// the caller's stack or any argument register. Only the entry stub knows
/// the private context register used by this architecture's `callback_entry`.
pub(crate) fn callback_code(context: u64) -> Result<jai_memory::ExecutableCode, FfiError> {
    let entry = native::callback_entry as *const () as u64;
    #[cfg(target_arch = "x86_64")]
    let code = {
        let mut code = [0; 26];
        code[..6].copy_from_slice(&[0xF3, 0x0F, 0x1E, 0xFA, 0x49, 0xBA]); // endbr64; mov r10, context
        code[6..14].copy_from_slice(&context.to_le_bytes());
        code[14..16].copy_from_slice(&[0x48, 0xB8]); // mov rax, entry
        code[16..24].copy_from_slice(&entry.to_le_bytes());
        code[24..].copy_from_slice(&[0xFF, 0xE0]); // jmp rax
        code
    };
    #[cfg(target_arch = "aarch64")]
    let code = native::stub(context, entry);
    jai_memory::ExecutableCode::new(&code).map_err(|error| {
        FfiError::Call(format!("cannot publish executable callback code: {error}"))
    })
}

#[cfg(all(test, windows))]
pub(crate) fn unwind_addresses() -> [u64; 2] {
    [
        native::callback_entry as *const () as u64,
        native::invoke as *const () as u64,
    ]
}

#[cfg(test)]
mod tests {
    use super::NativeBuffer;

    #[test]
    fn loader_entry_receives_all_six_native_words() {
        extern "C" fn weigh(a: u64, b: u64, c: u64, d: u64, e: u64, f: u64) -> u64 {
            a + 10 * b + 100 * c + 1000 * d + 10000 * e + 100000 * f
        }
        // SAFETY: weigh accepts six native integer arguments and returns a word.
        let answer = unsafe {
            super::invoke_loader(
                weigh as *const (),
                [1, 2, 3, 4, 5, 6],
                &crate::NativeEnvironment::ordinary(),
            )
        };
        assert_eq!(answer, 654321);
    }

    #[test]
    fn padding_outside_owned_buffer_is_rejected_before_access() {
        let mut buffer = NativeBuffer::new(8, 8).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.clear_padding(std::iter::once(7..9));
        }));
        assert!(result.is_err());
        // SAFETY: the allocation was zero-initialized and no native writer
        // has received its pointer.
        assert_eq!(unsafe { buffer.bytes(8) }, &[0; 8]);
    }
}
