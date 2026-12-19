// Runtime_Support is the user-replaceable hosted runtime boundary.
// Preload owns the public Context and allocator layouts.

// The compiler supplies omitted values for this instance's build intent.
#module_parameters(DEFINE_SYSTEM_ENTRY_POINT: bool,
    DEFINE_INITIALIZATION: bool,
    ENABLE_BACKTRACE_ON_CRASH: bool);

#scope_file;
Default_Allocator :: #import "Default_Allocator";

#scope_export;

// Use the selected heap directly, including a project remapping of
// Default_Allocator. This is the same procedure value the pools capture.
runtime_support_default_allocator_proc :: Default_Allocator.allocator_proc;

runtime_support_panic :: () #no_context {
    #if OS == .WASM {
        wasm_debug_break();
        // Failed checks trap even when the host debug hook returns.
        llvm_trap :: () #no_context #intrinsic "llvm.debugtrap";
        llvm_trap();
    } else {
        exit(1);
    }
}

// Compile-time tables need a stable key for reproducible baked data. Native
// tables share one process key; wasm also uses the stable key at runtime.
runtime_hash_seed :: () -> [2] u64 {
    if #compile_time  return COMPILE_TIME_HASH_SEED;

    #if OS == .WASM {
        return COMPILE_TIME_HASH_SEED;
    } else {
        #if OS == .WINDOWS {
            if !InitOnceExecuteOnce(*runtime_hash_seed_once_control, runtime_hash_seed_initialize, null, null) {
                error := GetLastError();
                write_string("Runtime_Support: InitOnceExecuteOnce failed: ", true);
                write_nonnegative_number(error, to_standard_error = true);
                write_string("\n", true);
                runtime_support_panic();
            }
        } else #if OS == .MACOS {
            dispatch_once_f(*runtime_hash_seed_once_control, null, runtime_hash_seed_initialize);
        } else {
            POSIX.pthread_once(*runtime_hash_seed_once_control, runtime_hash_seed_initialize);
        }
        return runtime_process_hash_seed;
    }
}

#load "c_string.jai";

#if OS == .WASM {
    wasm_write_string :: (count: s64, data: *void, to_standard_error: bool)
        #no_context #foreign;
    wasm_debug_break :: () #no_context #foreign;
}

// Keep an addressable procedure for callbacks. The nested bodyless service
// emits the same output effect on all targets. Direct #run calls are still
// handled by the compiler, even when a replacement supplies a different body.
write_string :: (s: string, to_standard_error := false) #no_context #compiler {
    write_string :: (s: string, to_standard_error := false) #no_context #compiler;
    write_string(s, to_standard_error);
}

compile_time_debug_break :: () #compiler #no_context;

debug_break :: () #no_context {
    if #compile_time {
        compile_time_debug_break();
    } else {
        #if OS == .WASM {
            wasm_debug_break();
        } else {
            llvm_trap :: () #no_context #intrinsic "llvm.debugtrap";
            llvm_trap();
        }
    }
}

write_strings :: (strings: ..string,
    to_standard_error: bool = false) #no_context {
    for strings write_string(it, to_standard_error);
}

runtime_support_assertion_failed :: (loc: Source_Code_Location, message: string) -> bool {
    if #compile_time {
        // Unlike a deliberate breakpoint, an assertion carries a guest message.
        compile_time_debug_break :: (reason: string) #compiler #no_context;
        compile_time_debug_break(message);
    } else {
        node := context.stack_trace;
        if node node = node.next;
        runtime_support_assertion_detail(loc, message, "", node);
    }
    return true;
}

runtime_support_assertion_detail :: (loc: Source_Code_Location, message: string,
    condition: string, node: *Stack_Trace_Node) #no_context {
    report_label("assertion failed", "\e[1;31m");
    if condition { write_string(": ", true); write_string(condition, true); }
    if message { write_string(": ", true); write_string(message, true); }
    report_site(loc.fully_pathed_filename, loc.line_number, loc.character_number);
    report_suspended_trace(node);
}

write_nonnegative_number :: (n: u64, base: s64 = 10,
    to_standard_error: bool = false) #no_context #no_abc {
    if n == 0 {
        write_string("0", to_standard_error);
        return;
    }

    if base < 2 base = 2;
    if base > 16 base = 16;
    base_u := cast,no_check(u64) base;
    buffer: [69] u8;
    cursor: s64 = buffer.count;
    value := n;
    while value {
        cursor -= 1;
        digit := value % base_u;
        if digit < 10 {
            buffer[cursor] = cast(u8) (digit + #char "0");
        } else {
            buffer[cursor] = cast(u8) (digit - 10 + #char "a");
        }
        value /= base_u;
    }

    text: string;
    text.data = buffer.data + cursor;
    text.count = buffer.count - cursor;
    write_string(text, to_standard_error);
}

write_number :: (n: s64, base: s64 = 10,
    to_standard_error: bool = false) #no_context #no_abc {
    if n < 0 {
        write_string("-", to_standard_error);
        maximum: u64 = 0xffff_ffff_ffff_ffff;
        magnitude := (maximum - cast,no_check(u64) n) + 1;
        write_nonnegative_number(magnitude, base, to_standard_error);
        return;
    }
    write_nonnegative_number(cast(u64) n, base, to_standard_error);
}

runtime_support_string_from_c :: (value: *u8) -> string #no_context {
    if value == null return "";
    count: s64 = 0;
    while value[count] != 0 count += 1;
    result: string;
    result.data = value;
    result.count = count;
    return result;
}

#scope_file;

// Runtime_Support cannot depend on Basic or require a 128-bit division
// builtin in every linked image. Divide four base-2^32 digits by ten, most
// significant first: each partial dividend fits in 36 bits.
write_wide_integer :: (low: u64, high: u64, signed: u8) #no_context #no_abc {
    if signed != 0 && high >> 63 != 0 {
        write_string("-", true);
        // Take the unsigned magnitude, including for the minimum s128.
        high = ~high;
        if low == 0 high += 1;
        else low = ~low + 1;
    }
    if high == 0 {
        write_nonnegative_number(low, to_standard_error = true);
        return;
    }

    mask: u64 = 0xffff_ffff;
    words: [4] u64 = .[high >> 32, high & mask, low >> 32, low & mask];
    buffer: [39] u8; // Maximum decimal digits of a u128.
    cursor := buffer.count;
    while words[0] || words[1] || words[2] || words[3] {
        remainder: u64 = 0;
        for * words {
            dividend := (remainder << 32) | it.*;
            it.* = dividend / 10;
            remainder = dividend % 10;
        }
        cursor -= 1;
        buffer[cursor] = cast(u8) (remainder + #char "0");
    }
    text: string;
    text.data = buffer.data + cursor;
    text.count = buffer.count - cursor;
    write_string(text, true);
}

Trace :: #import,file "trace.jai";

#import,file "report_labels.jai";

// Shared with providers of the detailed cast hook. Strip this bit before
// printing the source line; a foreign caller's TLS is not our trace.
CHECK_SITE_NO_CONTEXT :: cast(s64) 1 << 32;

report_site :: (file: string, line: s64, column: s64 = 0) #no_context {
    write_string("\n", true);
    if !file || !line return;
    write_string("  --> ", true);
    write_string(file, true);
    write_string(":", true);
    write_number(line & ~CHECK_SITE_NO_CONTEXT, to_standard_error = true);
    if column {
        write_string(":", true);
        write_number(column, to_standard_error = true);
    }
    write_string("\n", true);
}

runtime_report_finish :: (filename: *u8, line: s64, help := "") #no_context {
    file := runtime_support_string_from_c(filename);
    report_site(file, line);
    if help {
        report_label("   = help: ", "\e[1;32m");
        write_string(help, true);
        write_string("\n", true);
    }
    report_current_trace(line);
}

// An assertion location can be forwarded and a check can originate in an
// expansion. Only the suspended node owns its frame's file and call site.
report_suspended_trace :: (node: *Stack_Trace_Node) #no_context {
    if node && !__runtime_support_disable_stack_trace Trace.trace(node, "", node.line_number);
}

report_current_trace :: (line: s64) #no_context {
    if #compile_time || __runtime_support_disable_stack_trace return;
    if line & CHECK_SITE_NO_CONTEXT {
        write_string("   = note: stack trace unavailable in `#no_context` code\n", true);
        return;
    }
    ctx := Trace.jai_runtime_current_context();
    if ctx report_suspended_trace(ctx.stack_trace);
}

finish_array_bounds_failure :: (limit: s64, line_number: s64, filename: *u8) #no_context {
    write_string(" out of bounds (count ", true);
    write_number(limit, to_standard_error = true);
    write_string(")", true);
    file := runtime_support_string_from_c(filename);
    report_site(file, line_number);
    report_label("   = help: ", "\e[1;32m");
    if limit < 0 write_string("check where the negative count was set", true);
    else if limit == 0 write_string("the array is empty; no index is valid", true);
    else {
        write_string("valid indices are 0..", true);
        write_number(limit - 1, to_standard_error = true);
    }
    write_string("\n", true);
    report_current_trace(line_number);
    runtime_support_panic();
}

#scope_export;

#if OS == .WASM {
    #runtime_support __division_by_zero :: (line_number: s64, filename: *u8) #c_call {
        runtime_report_error();
        write_string("integer division by zero", true);
        runtime_report_finish(filename, line_number);
        runtime_support_panic();
    }
}

#runtime_support __negative_shift :: (low: u64, high: u64, line_number: s64, filename: *u8) #c_call {
    runtime_report_error();
    write_string("negative shift count ", true);
    write_wide_integer(low, high, 1);
    runtime_report_finish(filename, line_number);
    runtime_support_panic();
}

#runtime_support __slice_bounds_check_fail :: (offset: s64, count: s64, limit: s64,
    line_number: s64, filename: *u8) #c_call {
    runtime_report_error();
    write_string("slice at offset ", true);
    write_number(offset, to_standard_error = true);
    write_string(" with count ", true);
    write_number(count, to_standard_error = true);
    write_string(" out of bounds (array count ", true);
    write_number(limit, to_standard_error = true);
    write_string(")", true);
    runtime_report_finish(filename, line_number);
    runtime_support_panic();
}

// A failed runtime check calls one of these with what failed and where.
// Keep them available to generated checks and ordinary Jai callers without
// requiring every linked program to publish their addresses.
#runtime_support __array_bounds_check_fail :: (index: s64, limit: s64,
    line_number: s64, filename: *u8) #c_call {
    runtime_report_error();
    write_string("array index ", true);
    write_number(index, to_standard_error = true);
    finish_array_bounds_failure(limit, line_number, filename);
}

// Optional extension for u64, u128 and s128 indices. The two words hold
// the original bits (zero-extended for u64); only s128 sets signed to 1.
#runtime_support __array_bounds_check_fail_wide :: (low: u64, high: u64, signed: u8, limit: s64,
    line_number: s64, filename: *u8) #c_call {
    runtime_report_error();
    write_string("array index ", true);
    write_wide_integer(low, high, signed);
    finish_array_bounds_failure(limit, line_number, filename);
}

CAST_BOUNDS_CHECK_SIGNED_INTEGER_FLAG :: cast(u32) 0x40;
CAST_BOUNDS_CHECK_UNSIGNED_INTEGER_FLAG :: cast(u32) 0x80;

// pre_flags and post_flags select signed and unsigned integer payloads.
// Zero pre_flags means the source value has no represented integer
// payload.
#runtime_support __cast_bounds_check_fail :: (pre_value: s64, pre_flags: u32,
    post_value: s64, post_flags: u32, fatal: u8, line_number: s64,
    filename: *u8) #c_call {
    runtime_report_error(fatal != 0);
    write_string("cast bounds check failed", true);
    if pre_flags & CAST_BOUNDS_CHECK_SIGNED_INTEGER_FLAG {
        write_string(": value ", true);
        write_number(pre_value, to_standard_error = true);
    } else if pre_flags & CAST_BOUNDS_CHECK_UNSIGNED_INTEGER_FLAG {
        write_string(": value ", true);
        write_nonnegative_number(cast,no_check(u64) pre_value, to_standard_error = true);
    }
    runtime_report_finish(filename, line_number);
    if fatal runtime_support_panic();
}

// A negative width denotes a signed integer. The two words contain the
// original bits, including the payload for nonfinite float conversions.
#runtime_support __cast_bounds_check_fail_detailed :: (low: u64, high: u64, source: s32,
    ieee: u8, target: s32, fatal: u8, line_number: s64, filename: *u8) #c_call {
    runtime_report_error(fatal != 0);
    write_string("cast bounds check failed: value ", true);
    if ieee write_float_bits(low, source);
    else if source == -128 write_wide_integer(low, high, 1);
    else if source < 0 write_number(cast,no_check(s64) low, to_standard_error = true);
    else write_wide_integer(low, high, 0);
    write_string(" does not fit in `", true);
    if target < 0 {
        write_string("s", true);
        write_number(-target, to_standard_error = true);
    } else {
        write_string("u", true);
        write_number(target, to_standard_error = true);
    }
    write_string("`", true);
    runtime_report_finish(filename, line_number);
    if fatal runtime_support_panic();
}

#scope_file;
// A finite rejected float has magnitude >= 1. Its binary fraction thus has
// at most 52 places; long division by a power of two terminates exactly.
// Keep extreme exponents in binary rather than overflowing the formatter.
write_float_bits :: (bits: u64, width: s32) #no_context #no_aoc {
    places: u64 = 52;
    mask: u64 = 2047;
    if width == 32 { places = 23; mask = 255; }
    leading := cast(u64) 1 << places;
    fraction := bits & (leading - 1);
    exponent := (bits >> places) & mask;
    if exponent == mask && fraction { write_string("NaN", true); return; }
    if bits >> (width - 1) write_string("-", true);
    if exponent == mask { write_string("infinity", true); return; }
    significand := leading | fraction;
    origin := (mask >> 1) + places;
    if exponent >= origin {
        shift := exponent - origin;
        if shift + places < 64 {
            write_nonnegative_number(significand << shift, to_standard_error = true);
        } else {
            write_nonnegative_number(significand, to_standard_error = true);
            write_string(" * 2^", true);
            write_nonnegative_number(shift, to_standard_error = true);
        }
        return;
    }
    unit := cast(u64) 1 << (origin - exponent);
    write_nonnegative_number(significand / unit, to_standard_error = true);
    rest := significand % unit;
    if rest write_string(".", true);
    while rest {
        rest *= 10;
        write_nonnegative_number(rest / unit, to_standard_error = true);
        rest %= unit;
    }
}

#scope_export;
// The ABI reserves index 0 for a plain dereference; argument ordinals start at 1.
#runtime_support __null_pointer_check_fail :: (index: s64, line_number: s64,
    filename: *u8) #no_context {
    runtime_report_error();
    write_string("null pointer dereference", true);
    if index != 0 {
        write_string(" on argument ", true);
        write_number(index, to_standard_error = true);
    }
    runtime_report_finish(filename, line_number, "check for null before dereferencing the pointer");
    runtime_support_panic();
}

#runtime_support __arithmetic_overflow :: (left: s64, right: s64, type_code: u16,
    line_number: s64, filename: *u8) #c_call #no_aoc {
    fatal := type_code & cast(u16) Arithmetic_Check_Flags.FATAL;
    signed := type_code & cast(u16) Arithmetic_Check_Flags.SIGNED;
    operator_index := (type_code >> 7) & 0x3;
    size := cast(u64)(type_code & 0x000f) * 8;
    // 128-bit integers wrap the four-bit byte-size field to zero.
    if size == 0 size = 128;

    operator_string := " / ";
    if operator_index == 1 operator_string = " + ";
    else if operator_index == 2 operator_string = " - ";
    else if operator_index == 3 operator_string = " * ";

    runtime_report_error(fatal != 0);
    write_string("arithmetic overflow: ", true);
    // The hook carries only the low word. Signed division has exactly one
    // overflowing input pair; other wide operations lose both high words.
    incomplete := size == 128 && operator_index != 0;
    if incomplete write_string("low 64 bits of operands: ", true);
    if size == 128 && signed && operator_index == 0 {
        write_wide_integer(0, 0x8000_0000_0000_0000, 1);
    } else if signed && !incomplete write_number(left, to_standard_error = true);
    else write_nonnegative_number(cast,no_check(u64) left, to_standard_error = true);
    write_string(operator_string, true);
    if signed && !incomplete write_number(right, to_standard_error = true);
    else write_nonnegative_number(cast,no_check(u64) right, to_standard_error = true);
    write_string(" (", true);
    write_string(ifx signed then "s" else "u", true);
    write_nonnegative_number(size, to_standard_error = true);
    write_string(")", true);
    if !fatal write_string("; continuing with wrapped result", true);
    runtime_report_finish(filename, line_number);
    if fatal runtime_support_panic();
}

// Darwin and the Windows CRT have no status argument to atexit. Check
// only at known successful Jai exits, before the CRT starts teardown. Basic
// has one program-wide policy and publishes one process-lifetime callback
// on the first quarantined free, possibly from a worker thread.
#if DEFINE_SYSTEM_ENTRY_POINT && (OS == .MACOS || OS == .WINDOWS) {
    runtime_register_heap_check :: (check: #type () #c_call) #no_context {
        heap_check = check;
        compare_and_swap(*heap_check_ready, false, true);
    }

    runtime_check_heap_on_exit :: (status: s32) #no_context {
        if status != 0 return;
        ready, _ := compare_and_swap(*heap_check_ready, true, false);
        if ready heap_check();
    }
}

#scope_module;
#if DEFINE_SYSTEM_ENTRY_POINT && (OS == .MACOS || OS == .WINDOWS) {
    heap_check: #type () #c_call;
    heap_check_ready: bool;
}

// Only these two bits are independent flags. The rest of the u16 ABI word
// encodes an operator selector and a byte count.
Arithmetic_Check_Flags :: enum_flags u16 {
    FATAL :: 0x8000;
    SIGNED :: 0x4000;
}

// SipHash's 00..0f reference byte key, stored as little-endian words. This
// deterministic key is used in the VM; native tables re-key before mutation.
COMPILE_TIME_HASH_SEED :: [2] u64.[
    0x0706050403020100,
    0x0f0e0d0c0b0a0908,
];

#if OS != .WASM {
    runtime_process_hash_seed: [2] u64;
}

// first-thread initialization owns Context and temporary-storage
// definitions; their declarations remain available only when this instance
// selects initialization.
#if DEFINE_INITIALIZATION {
    first_thread_context: Context;
    first_thread_temporary_storage: Temporary_Storage;
    first_thread_temporary_storage_data:
        [TEMPORARY_STORAGE_SIZE] u8 #align 64;

    #if OS == .WASM {
        // Preserve Preload's compile-time heap adapter while providing
        // its native symbol from the selected Default_Allocator module on wasm.
        #program_export "jai_runtime_default_allocator_proc" wasm_default_allocator_bridge :: (mode: Allocator_Mode, size: s64,
            old_size: s64, old_memory: *void, allocator_data: *void) -> *void #c_call {
            push_context first_thread_context {
                return Default_Allocator.allocator_proc(
                    mode, size, old_size, old_memory, allocator_data);
            }
        }
        // Startup owns a once-guarded initializer runner and argument
        // storage; no libc or Rust runtime archive is loaded into linear memory.
        jai_runtime_wasm_init :: (argc: s32, argv: **u8) #no_context #foreign;
    } else {
        jai_runtime_init :: (argc: s32,
            argv: **u8, envp: **u8) #no_context #foreign;
    }

    #runtime_support __jai_runtime_init :: (argc: s32, argv: **u8)
        -> *#Context #c_call {
        #if OS == .WASM {
            jai_runtime_wasm_init(argc, argv);
        } else {
            jai_runtime_init(argc, argv, null);
        }
        __command_line_arguments.count = argc;
        __command_line_arguments.data = argv;
        initializer_of(Context)(*first_thread_context);
        set_initial_data(*first_thread_temporary_storage,
            first_thread_temporary_storage_data.count,
            first_thread_temporary_storage_data.data);
        first_thread_context.temporary_storage =
            *first_thread_temporary_storage;
        return *first_thread_context;
    }

    #runtime_support __jai_runtime_fini :: (_context: *void) #c_call {
    }
}

// The default hosted process entry and its caller bridge are one
// definition family; authored exports outside this block remain visible.
#if DEFINE_SYSTEM_ENTRY_POINT {
    // The generated caller-context wrapper takes this pointer, even when the
    // user's entry procedure is #no_context.
    __jai_entry_point :: (context: *#Context) -> s32 #foreign;
    #runtime_support __program_main :: () -> s32 {
        return __jai_entry_point(*context);
    }

    #program_export "main" __system_entry_point :: (argc: s32, argv: **u8)
        -> s32 #c_call {
        __jai_runtime_init(argc, argv);
        status: s32;
        push_context first_thread_context {
            #if ENABLE_BACKTRACE_ON_CRASH {
                Handler :: #import "Runtime_Support_Crash_Handler";
                Handler.init();
            }
            status = __program_main();
        }
        __jai_runtime_fini(cast(*void) *first_thread_context);
        #if OS == .MACOS || OS == .WINDOWS runtime_check_heap_on_exit(status);
        return status;
    }
}

#scope_file

#if OS != .WASM {
    exit :: (status: s32) #no_context #foreign;
}

#if OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    bcrypt :: #system_library "bcrypt";
    INIT_ONCE :: struct { Ptr: *void; }
    InitOnceExecuteOnce :: (once: *INIT_ONCE,
        initialize: #type (control: *INIT_ONCE, data: *void, output: **void) -> s32 #c_call #no_context,
        param: *void, result: **void) -> s32 #foreign kernel32;
    GetLastError :: () -> u32 #foreign kernel32;
    BCryptGenRandom :: (algorithm: *void, buffer: *u8, count: u32, flags: u32) -> s32 #foreign bcrypt;
    BCRYPT_USE_SYSTEM_PREFERRED_RNG :: 2;

    runtime_hash_seed_once_control: INIT_ONCE;
    runtime_hash_seed_initialize :: (once: *INIT_ONCE, param: *void, result: **void) -> s32 #c_call #no_context {
        status := BCryptGenRandom(null, cast(*u8) *runtime_process_hash_seed,
            size_of(type_of(runtime_process_hash_seed)), BCRYPT_USE_SYSTEM_PREFERRED_RNG);
        if status < 0 {
            write_string("Runtime_Support: BCryptGenRandom failed: NTSTATUS 0x", true);
            write_nonnegative_number(cast,no_check(u32) status, 16, true);
            write_string("\n", true);
            runtime_support_panic();
            return 0;
        }
        return 1;
    }
} else #if OS == .MACOS {
    libSystem :: #system_library "System";
    dispatch_once_t :: s64;
    dispatch_once_f :: (predicate: *dispatch_once_t, data: *void,
        initialize: #type (argument: *void) #c_call #no_context) #foreign libSystem;
    arc4random_buf :: (buffer: *void, count: u64) #foreign libSystem;

    runtime_hash_seed_once_control: dispatch_once_t;
    runtime_hash_seed_initialize :: (data: *void) #c_call #no_context {
        arc4random_buf(*runtime_process_hash_seed, size_of(type_of(runtime_process_hash_seed)));
    }
} else #if OS == .LINUX {
POSIX :: #import "POSIX";

getrandom :: (buffer: *void, count: u64, flags: u32) -> s64 #foreign POSIX.libc;
runtime_hash_seed_once_control: POSIX.pthread_once_t;

runtime_hash_seed_initialize :: () #c_call #no_context {
    runtime_process_hash_seed = runtime_hash_seed_from_system();
}

runtime_hash_seed_from_system :: () -> [2] u64 #no_context {
    bytes: [16] u8;
    if !runtime_hash_seed_fill_from_getrandom(cast(*u8) *bytes) {
        write_string(
            "Runtime_Support: unable to obtain a process hash key from getrandom\n",
            true,
        );
        runtime_support_panic();
        return .[0, 0];
    }

    return .{
        runtime_hash_seed_read_u64_le(cast(*u8) *bytes),
        runtime_hash_seed_read_u64_le(cast(*u8) *bytes + 8),
    };
}

runtime_hash_seed_fill_from_getrandom :: (bytes: *u8) -> bool #no_context {
    filled: s64 = 0;
    while filled < 16 {
        result := getrandom(
            cast(*void) (bytes + filled),
            cast(u64) (16 - filled),
            0,
        );
        if result <= 0  return false;
        filled += result;
    }
    return true;
}

runtime_hash_seed_read_u64_le :: (bytes: *u8) -> u64 #no_context #no_aoc {
    value: u64 = 0;
    for i: 0..7 {
        value |= cast(u64) bytes[i] << cast(u64) (i * 8);
    }
    return value;
}
}
