//! ARM64 register and stack transfers for the compiler host.
//! Keep the native frame chain intact across both calls and callbacks. X8
//! carries an indirect result independently of the X0..X7 argument bank.
//!
//! Windows save_r19r20_x and Darwin compact unwind require opposite
//! register orders. ELF describes every partial frame; Darwin compact unwind
//! instead needs a single set of CFI offsets after the frame is established.

use std::mem::offset_of;

use super::RegisterFrame;
use crate::NativeFpSnapshot;

// Two consecutive 64-bit system register values, in the order used by LDP/STP.
const _: () = {
    assert!(NativeFpSnapshot::FPCR_OFFSET == 0);
    assert!(NativeFpSnapshot::FPSR_OFFSET == 8);
    assert!(size_of::<NativeFpSnapshot>() == 16);
};

/// # Safety
/// The target must match this host plan and return normally. The frame and FP
/// snapshot must be live, disjoint and exclusively writable; its stack image
/// must be readable for `stack_size` bytes, a multiple of 16.
#[unsafe(naked)]
pub(super) unsafe extern "C" fn invoke(
    _function: *const (),
    _frame: *mut RegisterFrame,
    _fp: *mut NativeFpSnapshot,
) {
    std::arch::naked_asm!(
        #[cfg(unix)]
        ".cfi_startproc",
        #[cfg(windows)]
        ".seh_proc {entry}",
        #[cfg(unix)]
        "stp x20, x19, [sp, #-32]!",
        #[cfg(windows)]
        "stp x19, x20, [sp, #-32]!",
        #[cfg(target_os = "linux")]
        ".cfi_def_cfa_offset 32\n\
         .cfi_offset w19, -24\n\
         .cfi_offset w20, -32",
        #[cfg(windows)]
        ".seh_save_r19r20_x 32",
        "stp x29, x30, [sp, #16]",
        #[cfg(target_os = "linux")]
        ".cfi_offset w30, -8\n\
         .cfi_offset w29, -16",
        #[cfg(windows)]
        ".seh_save_fplr 16",
        "add x29, sp, #16",
        #[cfg(unix)]
        ".cfi_def_cfa w29, 16",
        #[cfg(windows)]
        ".seh_add_fp 16\n\
         .seh_endprologue",
        #[cfg(target_os = "macos")]
        ".cfi_offset w30, -8\n\
         .cfi_offset w29, -16\n\
         .cfi_offset w19, -24\n\
         .cfi_offset w20, -32",
        "mov x16, x0",
        "mov x19, x1",
        "mov x20, x2",
        "mrs x9, fpcr",
        "mrs x10, fpsr",
        "stp x9, x10, [sp, #-16]!",
        // Copy from the end, growing the stack in aligned, contiguous steps.
        // Every page is touched, including a Windows stack guard if crossed.
        "ldr x9, [x19, #{stack_size}]",
        "cbz x9, 3f",
        "ldr x10, [x19, #{stack}]",
        "2:",
        "subs x9, x9, #16",
        "ldr q16, [x10, x9]",
        "str q16, [sp, #-16]!",
        "b.ne 2b",
        "3:",
        "ldp x9, x10, [x20]",
        "msr fpcr, x9",
        "msr fpsr, x10",
        "ldp d0, d1, [x19, #{vector}]",
        "ldp d2, d3, [x19, #{vector} + 16]",
        "ldp d4, d5, [x19, #{vector} + 32]",
        "ldp d6, d7, [x19, #{vector} + 48]",
        "ldp x0, x1, [x19, #{integer}]",
        "ldp x2, x3, [x19, #{integer} + 16]",
        "ldp x4, x5, [x19, #{integer} + 32]",
        "ldp x6, x7, [x19, #{integer} + 48]",
        "ldr x8, [x19, #{integer} + 64]",
        "blr x16",
        // A homogeneous floating aggregate returns up to four lanes, one per V.
        "stp x0, x1, [x19, #{returned_integer}]",
        "stp d0, d1, [x19, #{returned_vector}]",
        "stp d2, d3, [x19, #{returned_vector} + 16]",
        "mrs x9, fpcr",
        "mrs x10, fpsr",
        "stp x9, x10, [x20]",
        "sub sp, x29, #32",
        "ldp x9, x10, [sp], #16",
        "msr fpcr, x9",
        "msr fpsr, x10",
        #[cfg(target_os = "linux")]
        ".cfi_def_cfa sp, 32",
        #[cfg(windows)]
        ".seh_startepilogue",
        "ldp x29, x30, [sp, #16]",
        #[cfg(target_os = "linux")]
        ".cfi_restore w29\n\
         .cfi_restore w30",
        #[cfg(windows)]
        ".seh_save_fplr 16",
        #[cfg(unix)]
        "ldp x20, x19, [sp], #32",
        #[cfg(windows)]
        "ldp x19, x20, [sp], #32",
        #[cfg(target_os = "linux")]
        ".cfi_def_cfa_offset 0\n\
         .cfi_restore w19\n\
         .cfi_restore w20",
        #[cfg(windows)]
        ".seh_save_r19r20_x 32\n\
         .seh_endepilogue",
        "ret",
        #[cfg(unix)]
        ".cfi_endproc",
        #[cfg(windows)]
        ".seh_endproc",
        #[cfg(windows)]
        entry = sym invoke,
        integer = const offset_of!(RegisterFrame, integer),
        vector = const offset_of!(RegisterFrame, vector),
        stack = const offset_of!(RegisterFrame, stack),
        stack_size = const offset_of!(RegisterFrame, stack_size),
        returned_integer = const offset_of!(RegisterFrame, returned_integer),
        returned_vector = const offset_of!(RegisterFrame, returned_vector),
    )
}

/// Bind a retained context to the shared entry. PC-relative literals follow
/// the four instructions. No call veneer may intervene: X17 is live into the
/// entry, and the original LR and incoming argument registers are untouched.
pub(super) fn stub(context: u64, entry: u64) -> [u8; 32] {
    let mut code = [0; 32];
    code[0..4].copy_from_slice(&0xD503245F_u32.to_le_bytes()); // bti c
    code[4..8].copy_from_slice(&0x58000071_u32.to_le_bytes()); // ldr x17, .+12
    code[8..12].copy_from_slice(&0x58000090_u32.to_le_bytes()); // ldr x16, .+16
    code[12..16].copy_from_slice(&0xD61F0200_u32.to_le_bytes()); // br x16
    code[16..24].copy_from_slice(&context.to_le_bytes());
    code[24..32].copy_from_slice(&entry.to_le_bytes());
    code
}

const FP: usize = size_of::<RegisterFrame>().next_multiple_of(16);

/// # Safety
/// Entry is only through `stub`, with the retained context in X17 and an
/// incoming call matching its prepared C signature. All argument storage and
/// any X8 result buffer must remain valid through dispatch.
#[unsafe(naked)]
pub(super) unsafe extern "custom" fn callback_entry() {
    std::arch::naked_asm!(
        #[cfg(unix)]
        ".cfi_startproc",
        #[cfg(windows)]
        ".seh_proc {entry}",
        "hint #34", // bti c
        #[cfg(windows)]
        ".seh_nop",
        "stp x29, x30, [sp, #-16]!",
        #[cfg(target_os = "linux")]
        ".cfi_def_cfa_offset 16\n\
         .cfi_offset w30, -8\n\
         .cfi_offset w29, -16",
        #[cfg(windows)]
        ".seh_save_fplr_x 16",
        "mov x29, sp",
        #[cfg(unix)]
        ".cfi_def_cfa w29, 16",
        #[cfg(windows)]
        ".seh_set_fp\n\
         .seh_endprologue",
        #[cfg(target_os = "macos")]
        ".cfi_offset w30, -8\n\
         .cfi_offset w29, -16",
        "sub sp, sp, #{size}",
        "stp x0, x1, [sp, #{integer}]",
        "stp x2, x3, [sp, #{integer} + 16]",
        "stp x4, x5, [sp, #{integer} + 32]",
        "stp x6, x7, [sp, #{integer} + 48]",
        "str x8, [sp, #{integer} + 64]",
        "stp d0, d1, [sp, #{vector}]",
        "stp d2, d3, [sp, #{vector} + 16]",
        "stp d4, d5, [sp, #{vector} + 32]",
        "stp d6, d7, [sp, #{vector} + 48]",
        // Incoming stack arguments start at the caller's SP. Initialize
        // unused metadata and result slots before Rust borrows the frame.
        "add x9, x29, #16",
        "str x9, [sp, #{stack}]",
        "str xzr, [sp, #{stack_size}]",
        "mov x10, #16",
        "str x10, [sp, #{stack_align}]",
        "str xzr, [sp, #{vector_count}]",
        "stp xzr, xzr, [sp, #{returned_integer}]",
        "stp xzr, xzr, [sp, #{returned_vector}]",
        "stp xzr, xzr, [sp, #{returned_vector} + 16]",
        "mrs x9, fpcr",
        "mrs x10, fpsr",
        "stp x9, x10, [sp, #{fp}]",
        "msr fpcr, xzr",
        "msr fpsr, xzr",
        "mov x0, x17",
        "mov x1, sp",
        "add x2, sp, #{fp}",
        "bl {dispatch}",
        "ldp x9, x10, [sp, #{fp}]",
        "msr fpcr, x9",
        "msr fpsr, x10",
        "ldp x0, x1, [sp, #{returned_integer}]",
        "ldp d0, d1, [sp, #{returned_vector}]",
        "ldp d2, d3, [sp, #{returned_vector} + 16]",
        #[cfg(windows)]
        ".seh_startepilogue",
        "mov sp, x29",
        #[cfg(target_os = "linux")]
        ".cfi_def_cfa sp, 16",
        #[cfg(windows)]
        ".seh_set_fp",
        "ldp x29, x30, [sp], #16",
        #[cfg(target_os = "linux")]
        ".cfi_def_cfa_offset 0\n\
         .cfi_restore w29\n\
         .cfi_restore w30",
        #[cfg(windows)]
        ".seh_save_fplr_x 16\n\
         .seh_endepilogue",
        "ret",
        #[cfg(unix)]
        ".cfi_endproc",
        #[cfg(windows)]
        ".seh_endproc",
        #[cfg(windows)]
        entry = sym callback_entry,
        size = const FP + size_of::<NativeFpSnapshot>(),
        fp = const FP,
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
