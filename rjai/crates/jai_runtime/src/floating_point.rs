//! Native transitions between caller state and the runtime's Rust implementation.
//!
//! Each entry owns its caller's state on its native stack. Calls to mimalloc
//! temporarily restore that state so registered native hooks observe and may
//! change it; the transition captures their final state before Rust resumes.

use core::ffi::c_void;

/// Invoke an integer-only native provider while lending it the caller's state.
///
/// # Safety
///
/// `state` must be the live, exclusive native entry frame. `function` must use
/// the platform C ABI for its integer or pointer arguments and result; unused
/// extra integer arguments and an unconsumed void result are permitted.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[unsafe(naked)]
pub(crate) unsafe extern "C" fn invoke(
    _state: *mut c_void,
    _function: *const c_void,
    _first: usize,
    _second: usize,
    _third: usize,
) -> usize {
    core::arch::naked_asm!(
        ".cfi_startproc",
        "push r12",
        ".cfi_def_cfa_offset 16",
        ".cfi_offset r12, -16",
        "push r13",
        ".cfi_def_cfa_offset 24",
        ".cfi_offset r13, -24",
        "push r14",
        ".cfi_def_cfa_offset 32",
        ".cfi_offset r14, -32",
        "push r15",
        ".cfi_def_cfa_offset 40",
        ".cfi_offset r15, -40",
        "sub rsp, 520",
        ".cfi_def_cfa_offset 560",
        "mov r12, rdi",
        "mov r13, rsi",
        "mov r14, rdx",
        "mov r15, rcx",
        "fxsave64 [rsp]",
        "fxrstor64 [r12]",
        "mov rdi, r14",
        "mov rsi, r15",
        "mov rdx, r8",
        "call r13",
        "fxsave64 [r12]",
        "fxrstor64 [rsp]",
        "add rsp, 520",
        ".cfi_def_cfa_offset 40",
        "pop r15",
        ".cfi_def_cfa_offset 32",
        ".cfi_restore r15",
        "pop r14",
        ".cfi_def_cfa_offset 24",
        ".cfi_restore r14",
        "pop r13",
        ".cfi_def_cfa_offset 16",
        ".cfi_restore r13",
        "pop r12",
        ".cfi_def_cfa_offset 8",
        ".cfi_restore r12",
        "ret",
        ".cfi_endproc",
    );
}

/// Invoke an integer-only native provider while lending it the caller's state.
///
/// # Safety
///
/// `state` must be the live, exclusive native entry frame. `function` must use
/// the platform C ABI for its integer or pointer arguments and result; unused
/// extra integer arguments and an unconsumed void result are permitted.
#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
#[unsafe(naked)]
pub(crate) unsafe extern "C" fn invoke(
    _state: *mut c_void,
    _function: *const c_void,
    _first: usize,
    _second: usize,
    _third: usize,
) -> usize {
    core::arch::naked_asm!(
        ".cfi_startproc",
        "stp x29, x30, [sp, #-48]!",
        ".cfi_def_cfa_offset 48",
        ".cfi_offset x29, -48",
        ".cfi_offset x30, -40",
        "stp x19, x20, [sp, #16]",
        ".cfi_offset x19, -32",
        ".cfi_offset x20, -24",
        "mrs x9, fpcr",
        "mrs x10, fpsr",
        "stp x9, x10, [sp, #32]",
        "mov x19, x0",
        "mov x20, x1",
        "ldp x9, x10, [x19]",
        "msr fpcr, x9",
        "msr fpsr, x10",
        "isb",
        "mov x0, x2",
        "mov x1, x3",
        "mov x2, x4",
        "blr x20",
        "mrs x9, fpcr",
        "mrs x10, fpsr",
        "stp x9, x10, [x19]",
        "ldp x9, x10, [sp, #32]",
        "msr fpcr, x9",
        "msr fpsr, x10",
        "isb",
        "ldp x19, x20, [sp, #16]",
        ".cfi_restore x19",
        ".cfi_restore x20",
        "ldp x29, x30, [sp], #48",
        ".cfi_def_cfa_offset 0",
        ".cfi_restore x29",
        ".cfi_restore x30",
        "ret",
        ".cfi_endproc",
    );
}
