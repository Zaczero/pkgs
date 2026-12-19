//! The native runtime ABI: what generated code and the hosted runtime archive
//! must agree on. This crate has no dependencies because the runtime archive
//! links it into every hosted program.
#![no_std]

pub mod mapping;
pub mod snapshot;

#[cfg(test)]
extern crate std;

/// Build markers shared by the compiler and its development runtime. Only
/// `source` is comparable across targets, profiles and toolchains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeIdentity {
    pub source: &'static str,
    pub archive: &'static str,
}

/// Version of the C-facing runtime ABI, answered by
/// [`RUNTIME_ABI_VERSION_SYMBOL`].
pub const RUNTIME_ABI_VERSION: u32 = 1;

/// Hosted entry adapter. The caller supplies a Context pointer. For a
/// contextful entry the adapter publishes it even if a runtime hook displaced
/// the caller's binding, then restores the binding it actually found.
pub const CONTEXT_ENTRY_WRAPPER_SYMBOL: &str = "__jai_entry_point";
/// A hosted program's entry procedure. The C runtime owns `main`, so the
/// program's own entry never takes that symbol.
pub const PROGRAM_MAIN_SYMBOL: &str = "__jai_program_main";
/// Runtime_Support procedures a failed runtime check calls with what failed
/// and where, before the program stops.
pub const ARRAY_BOUNDS_CHECK_FAIL_SYMBOL: &str = "__array_bounds_check_fail";
/// Optional extension for indices whose type does not fit in `s64`:
/// `(low: u64, high: u64, signed: u8, limit: s64, line: s64, file: *u8)`.
/// The index is two's complement if `signed == 1`, unsigned otherwise.
/// Without the extension, the original hook still receives the low word.
pub const ARRAY_BOUNDS_CHECK_FAIL_WIDE_SYMBOL: &str = "__array_bounds_check_fail_wide";
pub const CAST_BOUNDS_CHECK_FAIL_SYMBOL: &str = "__cast_bounds_check_fail";
/// Optional lossless cast report. Source bits are split low word first;
/// signed widths denote signed integers (negative) or unsigned (positive).
/// A separate float selector distinguishes IEEE source bits from integers.
pub const CAST_BOUNDS_CHECK_FAIL_DETAILED_SYMBOL: &str = "__cast_bounds_check_fail_detailed";
/// Providers opting into detailed reports accept this bit alongside the
/// 32-bit source line on every hook. TLS may still point to a suspended
/// foreign caller when the failing procedure has no context of its own.
pub const CHECK_SITE_NO_CONTEXT: u64 = 1 << 32;
pub const NEGATIVE_SHIFT_SYMBOL: &str = "__negative_shift";
pub const SLICE_BOUNDS_CHECK_FAIL_SYMBOL: &str = "__slice_bounds_check_fail";
pub const DIVISION_BY_ZERO_SYMBOL: &str = "__division_by_zero";
pub const ARITHMETIC_OVERFLOW_SYMBOL: &str = "__arithmetic_overflow";
pub const NULL_POINTER_CHECK_FAIL_SYMBOL: &str = "__null_pointer_check_fail";

/// Runtime_Support reserves index zero for a plain dereference.
pub const fn null_pointer_check_argument_index(argument: Option<core::num::NonZeroU32>) -> u32 {
    match argument {
        Some(index) => index.get(),
        None => 0,
    }
}

/// Selectors for integer payloads in `__cast_bounds_check_fail`'s pre/post flags.
pub const CAST_BOUNDS_CHECK_SIGNED_INTEGER_FLAG: u32 = 0x40;
pub const CAST_BOUNDS_CHECK_UNSIGNED_INTEGER_FLAG: u32 = 0x80;

/// Return the selector for an integer payload's signedness.
pub const fn cast_bounds_check_integer_flags(signed: bool) -> u32 {
    if signed {
        CAST_BOUNDS_CHECK_SIGNED_INTEGER_FLAG
    } else {
        CAST_BOUNDS_CHECK_UNSIGNED_INTEGER_FLAG
    }
}

/// Operator values encoded in bits 7–8 of `__arithmetic_overflow`'s
/// `type_code`. Zero also represents division and operations without a
/// dedicated operator code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum ArithmeticOverflowOperator {
    Divide = 0,
    Add = 1,
    Subtract = 2,
    Multiply = 3,
}

pub const ARITHMETIC_OVERFLOW_FATAL_BIT: u16 = 0x8000;
pub const ARITHMETIC_OVERFLOW_SIGNED_BIT: u16 = 0x4000;

/// Assemble Runtime_Support's arithmetic-overflow type code:
/// fatal at bit 15, signed at bit 14, operator at bits 7–8, and the operand
/// size in bytes in the low nibble.
pub const fn arithmetic_overflow_type_code(
    operand_bytes: u8,
    signed: bool,
    operator: ArithmeticOverflowOperator,
    fatal: bool,
) -> u16 {
    ((fatal as u16) * ARITHMETIC_OVERFLOW_FATAL_BIT)
        | ((signed as u16) * ARITHMETIC_OVERFLOW_SIGNED_BIT)
        | ((operator as u16) << 7)
        | (operand_bytes as u16 & 0x000F)
}

/// Native startup owns these TLS definitions together with the three hooks.
/// Independent objects coalesce by symbol, not by provider: changing the
/// layout requires new names. The current cell is a nullable Context pointer;
/// stack[i] holds the binding displaced by push i, including null. Depth
/// is a 64-bit count. Rebuild all objects together if stack semantics change.
pub const CURRENT_CONTEXT_TLS_SYMBOL: &str = "jai_current_context";
pub const CONTEXT_STACK_TLS_SYMBOL: &str = "jai_context_stack";
pub const CONTEXT_DEPTH_TLS_SYMBOL: &str = "jai_context_depth";
pub const CONTEXT_STACK_CAPACITY: u64 = 64;
pub const RUNTIME_CURRENT_CONTEXT_SYMBOL: &str = "jai_runtime_current_context";
pub const RUNTIME_PUSH_CONTEXT_SYMBOL: &str = "jai_runtime_push_context";
pub const RUNTIME_POP_CONTEXT_SYMBOL: &str = "jai_runtime_pop_context";
/// Context hooks provided by startup rather than the hosted archive.
pub const STARTUP_CONTEXT_SYMBOLS: [&str; 3] = [
    RUNTIME_CURRENT_CONTEXT_SYMBOL,
    RUNTIME_PUSH_CONTEXT_SYMBOL,
    RUNTIME_POP_CONTEXT_SYMBOL,
];
/// External Context definitions shared by native and Wasm startup.
/// Foreign declarations may reference them.
pub fn is_context_interface_symbol(name: &str) -> bool {
    name == CURRENT_CONTEXT_TLS_SYMBOL || STARTUP_CONTEXT_SYMBOLS.contains(&name)
}

/// Native objects also coalesce the hook stack, which is internal on Wasm.
pub fn is_native_context_symbol(name: &str) -> bool {
    is_context_interface_symbol(name)
        || matches!(name, CONTEXT_STACK_TLS_SYMBOL | CONTEXT_DEPTH_TLS_SYMBOL)
}

/// Native `int64_t (int64_t fd, const uint8_t *bytes, int64_t count)`.
/// The provider borrows the counted bytes read-only for the duration of
/// the call. They can reside in read-only memory, including folded text.
pub const WRITE_BYTES_SYMBOL: &str = "__jai_write_bytes";
/// MSVC `int (int argc, wchar_t **argv, int (*entry)(int, unsigned char **))`.
/// The provider in foreign support owns the converted argv for the process lifetime.
pub const WINDOWS_MAIN_SYMBOL: &str = "jai_runtime_windows_main";
pub const WASM_MEMCMP_SYMBOL: &str = "__jai_wasm_memcmp";
/// Internal wasm64 CGU binding, deliberately outside the normalized source
/// symbol alphabet. Immutable {i64 count, ptr rows}; mutable rows are
/// {ptr base, i64 extent}, sorted by base, with zero extent denoting retirement.
pub const WASM_IMAGE_DIRECTORY: &str = "__jai.wasm.image.blocks";
pub const WASM_HEAP_LOCK_SYMBOL: &str = "__jai_wasm_heap_lock";
pub const WASM_HEAP_UNLOCK_SYMBOL: &str = "__jai_wasm_heap_unlock";
pub const RUNTIME_ABI_VERSION_SYMBOL: &str = "jai_runtime_abi_version";
/// The `Allocator_Proc` Preload's `default_allocator_proc` wraps. Compile-time
/// execution answers it with the machine's own heap.
pub const RUNTIME_DEFAULT_ALLOCATOR_PROC_SYMBOL: &str = "jai_runtime_default_allocator_proc";
/// The hosted runtime's allocator reset hook. The default allocator keeps its
/// mimalloc heap across resets, so the hosted hook is a no-op.
pub const RUNTIME_DEFAULT_ALLOCATOR_RESET_SYMBOL: &str = "jai_runtime_default_allocator_reset";
/// The hosted runtime's process arguments, which Basic's
/// `get_command_line_arguments` reads. Compile-time execution answers them
/// with the compiler's command line.
pub const RUNTIME_HOSTED_ARGC_SYMBOL: &str = "jai_runtime_hosted_argc";
pub const RUNTIME_HOSTED_ARGV_SYMBOL: &str = "jai_runtime_hosted_argv";

/// Runtime ABI services implemented by the compile-time machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CompileTimeRuntimeService {
    DefaultAllocator,
    HostedArgc,
    HostedArgv,
    DefaultAllocatorReset,
}

impl CompileTimeRuntimeService {
    pub const ALL: [Self; 4] = [
        Self::DefaultAllocator,
        Self::HostedArgc,
        Self::HostedArgv,
        Self::DefaultAllocatorReset,
    ];

    pub const fn symbol(self) -> &'static str {
        match self {
            Self::DefaultAllocator => RUNTIME_DEFAULT_ALLOCATOR_PROC_SYMBOL,
            Self::HostedArgc => RUNTIME_HOSTED_ARGC_SYMBOL,
            Self::HostedArgv => RUNTIME_HOSTED_ARGV_SYMBOL,
            Self::DefaultAllocatorReset => RUNTIME_DEFAULT_ALLOCATOR_RESET_SYMBOL,
        }
    }
}

/// `Allocator_Mode` discriminants from Preload.
pub mod allocator_mode {
    pub const ALLOCATE: i64 = 0;
    pub const RESIZE: i64 = 1;
    pub const FREE: i64 = 2;
    pub const STARTUP: i64 = 3;
    pub const SHUTDOWN: i64 = 4;
    pub const THREAD_START: i64 = 5;
    pub const THREAD_STOP: i64 = 6;
    pub const CREATE_HEAP: i64 = 7;
    pub const DESTROY_HEAP: i64 = 8;
    pub const IS_THIS_YOURS: i64 = 9;
    pub const CAPS: i64 = 10;
}

/// `Allocator_Caps` values from Preload.
pub mod allocator_caps {
    pub const NONE: u64 = 0;
    pub const FREE: u64 = 1;
    pub const ACTUALLY_RESIZE: u64 = 2;
    pub const HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR: u64 = 4;
    pub const HINT_I_AM_A_FAST_BUMP_ALLOCATOR: u64 = 8;
    pub const MULTIPLE_THREADS: u64 = 16;
    pub const HINT_I_AM_PER_FRAME_TEMPORARY_STORAGE: u64 = 32;
    pub const IS_THIS_YOURS: u64 = 64;
}

/// What the default allocator reports for `.CAPS`.
pub const DEFAULT_ALLOCATOR_CAPS: u64 = allocator_caps::FREE
    | allocator_caps::ACTUALLY_RESIZE
    | allocator_caps::HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR
    | allocator_caps::MULTIPLE_THREADS
    | allocator_caps::IS_THIS_YOURS;
/// The name `.CAPS` stores, the reference default allocator's own.
pub const DEFAULT_ALLOCATOR_NAME: &str =
    "stripped-down rpmalloc 1.4.4 intended as Default_Allocator";

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{
        ArithmeticOverflowOperator as Op, allocator_caps, allocator_mode,
        arithmetic_overflow_type_code,
    };

    const PRELOAD: &str = include_str!("../../../modules/Preload/module.jai");

    fn enum_values<'a>(
        source: &'a str,
        declaration: &str,
        implicit: bool,
    ) -> BTreeMap<&'a str, u64> {
        let body = source
            .split_once(declaration)
            .unwrap_or_else(|| panic!("missing Preload declaration {declaration}"))
            .1
            .split_once('{')
            .expect("enum body")
            .1
            .split_once('}')
            .expect("enum end")
            .0;

        body.split(';')
            .filter(|item| !item.trim().is_empty())
            .enumerate()
            .map(|(index, item)| {
                if implicit {
                    (item.trim(), index as u64)
                } else {
                    let (name, value) = item.split_once("::").expect("explicit enum value");
                    (
                        name.trim(),
                        value.trim().parse().expect("numeric enum value"),
                    )
                }
            })
            .collect()
    }

    #[test]
    fn allocator_constants_match_preload() {
        let preload_modes = enum_values(PRELOAD, "Allocator_Mode :: enum", true);
        let rust_modes = BTreeMap::from([
            ("ALLOCATE", allocator_mode::ALLOCATE as u64),
            ("RESIZE", allocator_mode::RESIZE as u64),
            ("FREE", allocator_mode::FREE as u64),
            ("STARTUP", allocator_mode::STARTUP as u64),
            ("SHUTDOWN", allocator_mode::SHUTDOWN as u64),
            ("THREAD_START", allocator_mode::THREAD_START as u64),
            ("THREAD_STOP", allocator_mode::THREAD_STOP as u64),
            ("CREATE_HEAP", allocator_mode::CREATE_HEAP as u64),
            ("DESTROY_HEAP", allocator_mode::DESTROY_HEAP as u64),
            ("IS_THIS_YOURS", allocator_mode::IS_THIS_YOURS as u64),
            ("CAPS", allocator_mode::CAPS as u64),
        ]);
        assert_eq!(
            rust_modes, preload_modes,
            "Allocator_Mode drifted from Preload"
        );

        let preload_caps = enum_values(PRELOAD, "Allocator_Caps :: enum_flags u32", false);
        let rust_caps = BTreeMap::from([
            ("NONE", allocator_caps::NONE),
            ("FREE", allocator_caps::FREE),
            ("ACTUALLY_RESIZE", allocator_caps::ACTUALLY_RESIZE),
            (
                "HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR",
                allocator_caps::HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR,
            ),
            (
                "HINT_I_AM_A_FAST_BUMP_ALLOCATOR",
                allocator_caps::HINT_I_AM_A_FAST_BUMP_ALLOCATOR,
            ),
            ("MULTIPLE_THREADS", allocator_caps::MULTIPLE_THREADS),
            (
                "HINT_I_AM_PER_FRAME_TEMPORARY_STORAGE",
                allocator_caps::HINT_I_AM_PER_FRAME_TEMPORARY_STORAGE,
            ),
            ("IS_THIS_YOURS", allocator_caps::IS_THIS_YOURS),
        ]);
        assert_eq!(
            rust_caps, preload_caps,
            "Allocator_Caps drifted from Preload"
        );
    }

    #[test]
    fn arithmetic_overflow_codes_match_runtime_support_layout() {
        let cases = [
            (1, true, Op::Add, 0x4081),
            (1, true, Op::Subtract, 0x4101),
            (1, true, Op::Multiply, 0x4181),
            (2, false, Op::Add, 0x0082),
            (2, false, Op::Subtract, 0x0102),
            (2, false, Op::Multiply, 0x0182),
            (4, true, Op::Add, 0x4084),
            (4, true, Op::Subtract, 0x4104),
            (4, true, Op::Multiply, 0x4184),
            (8, false, Op::Add, 0x0088),
            (8, false, Op::Subtract, 0x0108),
            (8, false, Op::Multiply, 0x0188),
            (16, false, Op::Add, 0x0080),
        ];

        for (bytes, signed, operator, expected) in cases {
            let code = arithmetic_overflow_type_code(bytes, signed, operator, false);
            assert_eq!(code, expected, "{bytes} bytes, {signed}, {operator:?}");
            assert_eq!(code & 0x000F, (bytes as u16) & 0x000F);
            assert_eq!((code >> 7) & 0x3, operator as u16);
            assert_eq!(code & 0x4000 != 0, signed);
            assert_eq!(code & 0x8000, 0);
            assert_eq!(
                arithmetic_overflow_type_code(bytes, signed, operator, true),
                expected | 0x8000
            );
        }
    }
}
