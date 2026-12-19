//! Windows x64 positional C register bank and home space. Fixed prologues
//! carry SEH unwind records; the variable outgoing area lives below RBP.

use std::mem::offset_of;

use super::RegisterFrame;
use crate::NativeFpSnapshot;

const HOME: usize = 4 * size_of::<u64>();
const FP: usize = size_of::<NativeFpSnapshot>();
// Architectural FXSAVE64 byte offset of XMM6, the first nonvolatile lane.
const XMM6: usize = 160 + 6 * 16;

unsafe extern "C" {
    // MSVC stack probe helper: size in RAX, preserves RAX and argument registers.
    fn __chkstk();
}

/// # Safety
/// The target must match this prepared frame. The outgoing stack image is
/// empty or includes home space and is padded to 16 bytes. Frame and FP
/// snapshot must be live, aligned and exclusively writable until return.
#[unsafe(naked)]
pub(super) unsafe extern "C" fn invoke(
    _function: *const (),
    _frame: *mut RegisterFrame,
    _fp: *mut NativeFpSnapshot,
) {
    std::arch::naked_asm!(
        ".seh_proc {entry}",
        "push rbp",
        ".seh_pushreg rbp",
        "push rsi",
        ".seh_pushreg rsi",
        "push rdi",
        ".seh_pushreg rdi",
        "push r12",
        ".seh_pushreg r12",
        "push r13",
        ".seh_pushreg r13",
        "sub rsp, {fp_size}",
        ".seh_stackalloc {fp_size}",
        "mov rbp, rsp",
        ".seh_setframe rbp, 0",
        "fxsave64 [rsp]",
        ".seh_savexmm xmm6, {xmm6}",
        ".seh_savexmm xmm7, {xmm6} + 16",
        ".seh_savexmm xmm8, {xmm6} + 32",
        ".seh_savexmm xmm9, {xmm6} + 48",
        ".seh_savexmm xmm10, {xmm6} + 64",
        ".seh_savexmm xmm11, {xmm6} + 80",
        ".seh_savexmm xmm12, {xmm6} + 96",
        ".seh_savexmm xmm13, {xmm6} + 112",
        ".seh_savexmm xmm14, {xmm6} + 128",
        ".seh_savexmm xmm15, {xmm6} + 144",
        ".seh_endprologue",
        "mov r12, rdx",
        "mov r13, r8",
        "mov rax, [r12 + {stack_size}]",
        "cmp rax, 4096",
        "jb 2f",
        "call {probe}",
        "2:",
        "mov r11, rcx",
        "mov ecx, {home}",
        "cmp rax, rcx",
        "cmovb rax, rcx",
        "sub rsp, rax",
        "mov rdi, rsp",
        "mov rsi, [r12 + {stack}]",
        "mov rcx, [r12 + {stack_size}]",
        "rep movsb",
        "fxrstor64 [r13]",
        "movq xmm0, [r12 + {vector}]",
        "movq xmm1, [r12 + {vector} + 8]",
        "movq xmm2, [r12 + {vector} + 16]",
        "movq xmm3, [r12 + {vector} + 24]",
        "mov rcx, [r12 + {integer}]",
        "mov rdx, [r12 + {integer} + 8]",
        "mov r8, [r12 + {integer} + 16]",
        "mov r9, [r12 + {integer} + 24]",
        // The VM's private x64 inline-assembly entry consumes its one buffer
        // in RDI. Ordinary Win64 callees ignore this non-argument register.
        "mov rdi, rcx",
        "call r11",
        "mov [r12 + {returned_integer}], rax",
        // Clang's __int128 return uses all of XMM0.
        "movdqu [r12 + {returned_vector}], xmm0",
        "fxsave64 [r13]",
        "fxrstor64 [rbp]",
        "lea rsp, [rbp + {fp_size}]",
        "pop r13",
        "pop r12",
        "pop rdi",
        "pop rsi",
        "pop rbp",
        "ret",
        ".seh_endproc",
        entry = sym invoke,
        probe = sym __chkstk,
        home = const HOME,
        fp_size = const FP,
        xmm6 = const XMM6,
        integer = const offset_of!(RegisterFrame, integer),
        vector = const offset_of!(RegisterFrame, vector),
        stack = const offset_of!(RegisterFrame, stack),
        stack_size = const offset_of!(RegisterFrame, stack_size),
        returned_integer = const offset_of!(RegisterFrame, returned_integer),
        returned_vector = const offset_of!(RegisterFrame, returned_vector),
    )
}

const FP_OFFSET: usize = HOME + size_of::<RegisterFrame>().next_multiple_of(16);
const ALLOCATION: usize = FP_OFFSET + FP + 16;

/// # Safety
/// The retained stub supplies its context in R10. The native caller must
/// satisfy the callback signature, including indirect copies and sret.
#[unsafe(naked)]
pub(super) unsafe extern "custom" fn callback_entry() {
    std::arch::naked_asm!(
        ".seh_proc {entry}",
        "endbr64",
        "push rdi",
        ".seh_pushreg rdi",
        "sub rsp, {allocation}",
        ".seh_stackalloc {allocation}",
        ".seh_endprologue",
        "mov r11, rcx",
        // Initialize unused frame fields, register slots and FXSAVE spare bytes.
        "lea rdi, [rsp + {home}]",
        "xor eax, eax",
        "mov ecx, {words}",
        "rep stosq",
        "mov [rsp + {integer}], r11",
        "mov [rsp + {integer} + 8], rdx",
        "mov [rsp + {integer} + 16], r8",
        "mov [rsp + {integer} + 24], r9",
        "movq [rsp + {vector}], xmm0",
        "movq [rsp + {vector} + 8], xmm1",
        "movq [rsp + {vector} + 16], xmm2",
        "movq [rsp + {vector} + 24], xmm3",
        // Stack offsets include the incoming home space. Skip RDI and return PC.
        "lea rax, [rsp + {allocation} + 16]",
        "mov [rsp + {stack}], rax",
        "mov qword ptr [rsp + {stack_align}], 16",
        "lea r8, [rsp + {fp_offset}]",
        "fxsave64 [r8]",
        "fninit",
        "mov dword ptr [rsp + {controls}], {ordinary}",
        "ldmxcsr [rsp + {controls}]",
        "mov rcx, r10",
        "lea rdx, [rsp + {home}]",
        "call {dispatch}",
        // Dispatch preserves nonvolatile registers, but the logical snapshot
        // may have been replaced by the handler. Keep the caller's lanes.
        "movaps [rsp + {xmm6}], xmm6",
        "movaps [rsp + {xmm6} + 16], xmm7",
        "movaps [rsp + {xmm6} + 32], xmm8",
        "movaps [rsp + {xmm6} + 48], xmm9",
        "movaps [rsp + {xmm6} + 64], xmm10",
        "movaps [rsp + {xmm6} + 80], xmm11",
        "movaps [rsp + {xmm6} + 96], xmm12",
        "movaps [rsp + {xmm6} + 112], xmm13",
        "movaps [rsp + {xmm6} + 128], xmm14",
        "movaps [rsp + {xmm6} + 144], xmm15",
        "fxrstor64 [rsp + {fp_offset}]",
        "mov rax, [rsp + {returned_integer}]",
        "movdqu xmm0, [rsp + {returned_vector}]",
        "add rsp, {allocation}",
        "pop rdi",
        "ret",
        ".seh_endproc",
        entry = sym callback_entry,
        home = const HOME,
        allocation = const ALLOCATION,
        words = const (ALLOCATION - HOME) / 8,
        integer = const HOME + offset_of!(RegisterFrame, integer),
        vector = const HOME + offset_of!(RegisterFrame, vector),
        stack = const HOME + offset_of!(RegisterFrame, stack),
        stack_align = const HOME + offset_of!(RegisterFrame, stack_align),
        returned_integer = const HOME + offset_of!(RegisterFrame, returned_integer),
        returned_vector = const HOME + offset_of!(RegisterFrame, returned_vector),
        fp_offset = const FP_OFFSET,
        xmm6 = const FP_OFFSET + XMM6,
        controls = const FP_OFFSET + FP,
        ordinary = const NativeFpSnapshot::ORDINARY_MXCSR,
        dispatch = sym crate::callback::dispatch,
    )
}
