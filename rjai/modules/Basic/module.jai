// Basic builds on Preload's `Context`, `Allocator` and `Temporary_Storage`;
// formatting, allocation, temporary storage and arrays are written here in Jai.
#scope_export;

// A struct's equality owns its default table hash. Equal keys must have
// identical bytes across baking, directly or after table_hash_key.
Table_Hash_Mode :: enum { SINGLE_CHAIN; BYTES; PROJECT; }

table_hash_mode :: ($K: Type) -> Table_Hash_Mode {
    // Use the pointer only for overload selection. A derived key may
    // define different equality and must not inherit its base's mode.
    return struct_hash_mode(cast(*K)null);
}

Memory_Debugger_Interface :: struct {
    check_alloc :: inline (allocator: Allocator, memory: *void, size: s64) {};
    check_free :: inline (allocator: Allocator, memory: *void) {};
    check_realloc :: inline (
        allocator: Allocator,
        old_memory: *void,
        old_size: s64,
        new_memory: *void,
        new_size: s64,
    ) {};
    check_create_heap :: inline (allocator: Allocator) {};
    check_destroy_heap :: inline (allocator: Allocator) {};
}

// Keep ENABLE_ASSERT in its existing positional slot. These program parameters
// select one Basic policy for every import in the program.
#module_parameters()(
    ENABLE_ASSERT: bool = true,
    // Tracking remains opt-in.
    MEMORY_DEBUGGER: bool = false,
    REPLACEMENT_INTERFACE: $I/interface Memory_Debugger_Interface =
        Memory_Debugger_Interface,
    // Omitted: start recording changes only when a viewer has connected.
    VISUALIZE_MEMORY_DEBUGGER: $V = Memory_Visualization.AUTO,
    // Poison modes are independent and disabled by default.
    TEMP_ALLOCATOR_POISON_FREED_MEMORY: bool = false,
    TEMP_ALLOCATOR_OVERWRITE_MEMORY: bool = false,
) {
    Memory_Visualization :: enum { AUTO; }
}
#assert type_of(VISUALIZE_MEMORY_DEBUGGER) == bool || type_of(VISUALIZE_MEMORY_DEBUGGER) == Memory_Visualization,
    "VISUALIZE_MEMORY_DEBUGGER expects true or false.";

// Keep the program value visible when this macro is instantiated by an importer;
// this is an alias of the parameter, not a second assertion switch.
ASSERTS_ENABLED :: ENABLE_ASSERT;
MEMORY_DEBUGGER_ENABLED :: MEMORY_DEBUGGER;

#load "Integer_Parsing.jai";
#load "Decimal_Parsing.jai";
#load "Leak_Report.jai";
#load "Heap.jai";
#load "Temporary_Storage.jai";

#if MEMORY_DEBUGGER {
    // A replacement owns each event unless it delegates to these
    // hooks. Basic reports include only events admitted to this tracker.
    #if REPLACEMENT_INTERFACE == Memory_Debugger_Interface {
        Memory_Debugger :: struct {
            check_alloc :: _check_alloc;
            check_free :: _check_free;
            check_realloc :: _check_realloc;
            check_create_heap :: _check_create_heap;
            check_destroy_heap :: _check_destroy_heap;
        }
    } else {
        Memory_Debugger :: REPLACEMENT_INTERFACE;
    }
} else {
    // Keep intentional-retention annotations valid in builds without tracking.
    this_allocation_is_not_a_leak :: (memory: *void) #expand #no_debug {}
}

// Primitive numeric limits are part of Basic's public constant surface.
S8_MIN  : s8  : -128;
S8_MAX  : s8  : 127;
U8_MAX  : u8  : 255;
S16_MIN : s16 : -32768;
S16_MAX : s16 : 32767;
U16_MAX : u16 : 0xffff;
S32_MIN : s32 : -2147483648;
S32_MAX : s32 : 2147483647;
U32_MAX : u32 : 0xffff_ffff;
S64_MIN : s64 : -9223372036854775808;
S64_MAX : s64 : 9223372036854775807;
U64_MAX : u64 : 0xffff_ffff_ffff_ffff;
FLOAT32_MIN : float32 : 0h0080_0000;
FLOAT32_MAX : float32 : 0h7f7f_ffff;
FLOAT64_MIN : float64 : 0h0010_0000_0000_0000;
FLOAT64_MAX : float64 : 0h7fef_ffff_ffff_ffff;

// Basic-owned Context extension. Composition applies this once
// from the program schema onto Preload's base members.
#add_context print_style: Print_Style;

// Basic owns the formatting values returned by its formatting helpers and used
// by Print_Style.
Formatter :: struct {
    value: Any;
}

FormatInt :: struct {
    using #as formatter: Formatter;
    base: s64 = 10;
    minimum_digits: s64 = 1;
    padding: u8 = #char "0";
    digits_per_comma: u16;
    comma_string: string;
}

FormatFloat :: struct {
    using #as formatter: Formatter;
    // Width is the minimum final rendered width, including sign,
    // positive prefix and separators; padding spaces precede the sign or prefix.
    width: s64 = -1;
    // Digits after the point; negative means six with trailing zeros removed.
    trailing_width: s64 = -1;
    zero_removal := Zero_Removal.YES;
    mode := Mode.DECIMAL;
    thousand_separators := false;
    thousand_separator_character: u8 = #char ",";
    decimal_separator_character: u8 = #char ".";
    exponent_character: u8 = #char "e";
    positive_number_prefix := Positive_Number_Prefix.NONE;

    Zero_Removal :: enum s64 { YES :: 0; NO :: 1; ONE_ZERO_AFTER_DECIMAL :: 2; }
    Mode :: enum s64 { DECIMAL :: 0; SCIENTIFIC :: 1; SHORTEST :: 2; }
    Positive_Number_Prefix :: enum s64 { NONE :: 0; PLUS :: 1; SPACE :: 2; }
}

FormatStruct :: struct {
    using #as formatter: Formatter;
    draw_type_name := false;
    use_long_form_if_more_than_this_many_members: s64 = 5;
    separator_between_name_and_value := " = ";
    short_form_separator_between_fields := ", ";
    long_form_separator_between_fields := "; ";
    begin_string := "{";
    end_string := "}";
    indentation_width: s32 = 4;
    use_newlines_if_long_form := false;
}

FormatArray :: struct {
    using #as formatter: Formatter;
    separator := ", ";
    begin_string := "[";
    end_string := "]";
    printing_stopped_early_string := "...";
    draw_separator_after_last_element := false;
    stop_printing_after_this_many_elements: s64 = 100;
}

Print_Style :: struct {
    default_format_int: FormatInt;
    default_format_float: FormatFloat;
    default_format_struct: FormatStruct;
    default_format_array: FormatArray;
    default_format_absolute_pointer: FormatInt = .{
        base = 16,
        minimum_digits = 1,
        padding = #char "0",
        digits_per_comma = 4,
        comma_string = "_",
    };
    struct_printer: (builder: *String_Builder, any: Any, struct_printer_data: *void) -> bool;
    struct_printer_data: *void;
    indentation_depth: s32;
    state_flags: enum_flags u32 {
        INSIDE_DATA_STRUCTURE_PRINTING :: 1;
    };
    log_runtime_errors := true;
}

// Time values have signed 128-bit storage, but their own operators.
Apollo_Time :: #type,isa S128;

// Signed femtoseconds since 1969-07-20 20:17:39 UTC. The minimum value
// is reserved for invalid timestamps, not the zero instant or a duration.
APOLLO_TIME_INVALID :: Apollo_Time.{low = 0, high = S64_MIN};

// The Unix epoch in whole seconds and its full-width femtosecond encoding.
// Keep the split words literal so importing Basic needs no eager #run.
APOLLO_EPOCH_UNIX_SECONDS :: 14_182_941;
APOLLO_TIME_FOR_JAN_1_1970 :: Apollo_Time.{low = 0xdbd8_7f0e_db7c_8000, high = 0x300};

Time_Zone :: enum {
    UTC;
    LOCAL;
}

Calendar :: struct {
    year: s32;
    month_starting_at_0: s32;
    day_of_month_starting_at_0: s32;
    day_of_week_starting_at_0: s32;
    hour: s32;
    minute: s32;
    second: s32;
    millisecond: s32;
    time_zone: Time_Zone;
}

Calendar_Time :: Calendar;

Any :: #type Any;

// Null current_buffer selects the inline buffer without storing a self-pointer.
// Copies own independent inline bytes but share overflow allocations; relinquish
// the old builder before mutating or freeing the copy.
STRING_BUILDER_BUFFER_SIZE :: 4096 - size_of(String_Builder.Buffer);

String_Builder :: struct {
    Buffer :: struct {
        count: s64;
        allocated: s64;
        // Init/reset invalidate reservations, and
        // overflow cleanup cannot leave a heap reservation valid on the base.
        #if ENABLE_ASSERT {
            ensured_count: s64;
        }
        next: *Buffer;
    }

    initialized := false;
    failed := false; // Remains latched until the caller explicitly acknowledges it.
    subsequent_buffer_size := -1;
    allocator: Allocator; // Keep fixed until overflow buffers are released.
    current_buffer: *Buffer;
    initial_bytes: [STRING_BUILDER_BUFFER_SIZE] u8;
}

// Copy all bytes, including embedded NULs, and append a NUL terminator.
// The caller owns the copy until freed with the context.allocator used for
// this call. Returns null if the allocation fails.
to_c_string :: (value: string) -> *u8 {
    return copy_c_string(value, context.allocator);
}

// Copy all bytes, including embedded NULs, and append a NUL terminator.
// Temporary storage owns the copy. Do not free it or keep the pointer after
// a reset or rewind past the allocation. Returns null on allocation failure.
temp_c_string :: (value: string) -> *u8 {
    return copy_c_string(value, temp);
} @TemporaryStorage

// Both views borrow their input. Only the C-string form scans for a NUL.
to_string :: (s: *u8, length: int) -> string {
    return .{count = length, data = s};
}

#scope_file;
copy_c_string :: (value: string, allocator: Allocator) -> *u8 {
    if value.count < 0 || value.count == S64_MAX return null;
    result := cast(*u8) alloc(value.count + 1, allocator);
    if !result return null;
    if value.count memcpy(result, value.data, value.count);
    result[value.count] = 0;
    return result;
}

String_Runtime :: #import "Runtime_Support";
#scope_export;
#if #exists(String_Runtime.to_string) && #exists(String_Runtime.c_style_strlen) {
    using,only(to_string, c_style_strlen) String_Runtime;
} else {
    // Freestanding providers may omit the borrowed-string helpers.
    #load "../Runtime_Support/c_string.jai";
}

push_allocator :: (allocator: Allocator) #expand {
    saved := context.allocator;
    context.allocator = allocator;
    `defer context.allocator = saved;
}

push_allocator :: (proc: Allocator_Proc, data: *void) #expand {
    saved := context.allocator;
    context.allocator = .{proc, data};
    `defer context.allocator = saved;
}

// Keep the condition binder distinct from the compiler-seeded assert parameter.
// Expand at the call site so tprint sees the literal format and concrete
// arguments, then use the compiler-seeded exit only for the failing branch.
// The compiler supplies the spelling of passed on the failure edge only.
assert :: (passed: bool, message := "", args: ..Any, loc := #caller_location, condition_text := "") #expand {
    // Bind the documented name inside the expansion before selecting its body.
    ENABLE_ASSERT :: ASSERTS_ENABLED;
    #if ENABLE_ASSERT {
        if !passed && !context.handling_assertion_failure {
            context.handling_assertion_failure = true;
            defer context.handling_assertion_failure = false;
            text := message;
            // An omitted pack needs no formatter. A spread can be empty at runtime.
            #if !is_constant(args.count) || args.count != 0 {
                if args.count != 0 text = tprint(message, ..args);
            }
            callback := context.assertion_failed;
            if callback == null callback = runtime_support_assertion_failed;
            stop := true;
            #if #exists(String_Runtime.runtime_support_assertion_detail) {
                if callback == runtime_support_assertion_failed && !#compile_time {
                    String_Runtime.runtime_support_assertion_detail(loc, text, condition_text, context.stack_trace);
                } else stop = callback(loc, text);
            } else stop = callback(loc, text);
            if stop {
                #if #exists(String_Runtime.debug_break) {
                    String_Runtime.debug_break();
                } else {
                    // Freestanding providers may omit the debugger hook.
                    breakpoint :: () #no_context #intrinsic "llvm.debugtrap";
                    breakpoint();
                }
                #if OS == .WASM {
                    trap :: () #no_context #intrinsic "llvm.trap";
                    if !#compile_time trap();
                }
            }
        }
    }
}

#load "Int128.jai";

swap :: (a: *$T, b: *T) {
    temporary := a.*;
    a.* = b.*;
    b.* = temporary;
}

// Tutorial exercises spell `Swap` (capital S). Same poly body as `swap`.
Swap :: (a: *$T, b: *T) {
    temporary := a.*;
    a.* = b.*;
    b.* = temporary;
}

// Keep Basic's destination result and low-byte fill convention. Qualify the
// Preload operations so these wrappers never recursively select themselves.
#scope_file;
Byte_Ops :: #import "Preload";
#scope_export;

memcpy :: (dest: *void, source: *void, count: s64) -> *void #no_context {
    Byte_Ops.memcpy(dest, source, count);
    return dest;
}

memset :: (dest: *void, value: s64, count: s64) -> *void #no_context {
    Byte_Ops.memset(dest, cast(u8) (value & 0xFF), count);
    return dest;
}

// Keep the signed-count primitive visible alongside imported C bindings.
memcmp :: Byte_Ops.memcmp;

// Narrow unsigned counts widen losslessly to both s64 and POSIX.size_t.
// Route those calls to the Jai operation without changing the C signature.
memcmp :: (a: *void, b: *void, count: $T) -> s16 #no_context
#modify {
    info := cast(*Type_Info) T;
    return info != null && info.type == .INTEGER && info.runtime_size < size_of(s64) && !(cast(*Type_Info_Integer) T).signed;
} {
    return Byte_Ops.memcmp(a, b, count);
}

// wasm has no clock import in its runtime contract; these hosted
// clock helpers are available where the OS provides a clock.
#if OS != .WASM {
    current_time_consensus :: () -> Apollo_Time #no_context {
        #if Platform.IS_CROSS {
            if #compile_time {
                return native_current_time_consensus(true);
            } else {
                return native_current_time_consensus(false);
            }
        } else {
            return native_current_time_consensus(false);
        }
    }

    sleep_milliseconds :: (milliseconds: s64) #no_context {
        #if Platform.IS_CROSS {
            if #compile_time {
                native_sleep_milliseconds(true, milliseconds);
            } else {
                native_sleep_milliseconds(false, milliseconds);
            }
        } else {
            native_sleep_milliseconds(false, milliseconds);
        }
    }

    set_working_directory :: (path: string) -> bool {
        #if Platform.IS_CROSS {
            if #compile_time {
                return native_set_working_directory(true, path);
            } else {
                return native_set_working_directory(false, path);
            }
        } else {
            return native_set_working_directory(false, path);
        }
    }

    get_working_directory :: () -> string {
        #if Platform.IS_CROSS {
            if #compile_time {
                return native_get_working_directory(true);
            } else {
                return native_get_working_directory(false);
            }
        } else {
            return native_get_working_directory(false);
        }
    }

    current_time_monotonic :: () -> Apollo_Time #no_context {
        return apollo_from_scaled(monotonic_nanoseconds(), 1000000);
    }

    get_time :: () -> float64 #no_context {
        return cast(float64) monotonic_nanoseconds() / 1000000000.0;
    }

    // Programs have no startup hook that also runs under #run, so the first call
    // starts the clock.
    seconds_since_init :: () -> float64 #no_context {
        Atomics :: #import "Atomics";
        start := Atomics.atomic_read(*init_monotonic_nanoseconds);
        if !start {
            candidate := monotonic_nanoseconds();
            won, observed := compare_and_swap(*init_monotonic_nanoseconds, 0, candidate);
            if won return 0;
            start = observed;
        }
        return cast(float64) (monotonic_nanoseconds() - start) / 1000000000.0;
    }
}

// A failed storage guarantee cannot return a partially updated container.
// Report without allocating: even an out-of-memory path must still work.
__storage_failure :: no_inline (operation: string, reason: string) #no_context {
    if operation {
        write_string(operation, to_standard_error = true);
        write_string(": ", to_standard_error = true);
    }
    write_string(reason, to_standard_error = true);
    write_string("\n", to_standard_error = true);

    if #compile_time {
        exit(1);
    } else {
        Provider :: #import "Runtime_Support";
        #if #exists(Provider.runtime_support_panic) Provider.runtime_support_panic();
        // A freestanding provider may omit the panic hook or return from it.
        trap :: () #no_context #intrinsic "llvm.trap";
        trap();
    }
}

// Ends the process with status. Inside #run it ends the build instead.
#if OS == .WASM {
    exit :: (status: s32) #c_call {
        // The VM handles the host libc exit; the guest keeps its own import.
        if #compile_time host_exit(status);
        else wasm_exit(status);
    }
} else #if (OS == .MACOS || OS == .WINDOWS) && MEMORY_DEBUGGER
    && REPLACEMENT_INTERFACE == Memory_Debugger_Interface && #exists(String_Runtime.runtime_check_heap_on_exit) {
    #scope_file;
    crt_exit :: (status: s32) #foreign libc "exit";
    #scope_export;
    exit :: (status: s32) #c_call {
        if !#compile_time String_Runtime.runtime_check_heap_on_exit(status);
        crt_exit(status);
    }
} else {
    exit :: (status: s32) #foreign libc;
}

// Only instance fields have an offset from the object. Inspect info.members
// directly for constants, including nested types and procedures.
get_field :: (info: *Type_Info_Struct, name: string) -> *Type_Info_Struct_Member, offset_in_bytes: s64 #no_context {
    for * info.members {
        if it.flags & .CONSTANT continue;
        if it.name == name return it, it.offset_in_bytes;
    }
    return null, 0;
}

// A build runs inside the compiler, not the target's startup context. The
// target view belongs to Preload even with a replacement Runtime_Support.
jai_runtime_hosted_argc :: () -> s32 #foreign;
jai_runtime_hosted_argv :: () -> **u8 #foreign;

__process_arguments :: () -> [] *u8 #no_context {
    if #compile_time {
        return .{count = jai_runtime_hosted_argc(), data = jai_runtime_hosted_argv()};
    }
    return __command_line_arguments;
}

// Returns process argv, including argv[0] when present. Free the resizable
// array with array_free; its strings borrow the process's argument bytes.
// With jai run, arguments after -- go to the launched program. In #run,
// this returns the compiler's argv instead; use
// Compiler.compiler_get_command_line_arguments for build arguments alone.
get_command_line_arguments :: () -> [..] string {
    result: [..] string;
    args := __process_arguments();
    if args.count <= 0 || args.data == null return result;
    array_resize(*result, args.count, initialize = false);
    for args result[it_index] = to_string(it);
    return result;
}

// An allocator with no proc stands for context.allocator.
alloc :: (size: s64, allocator: Allocator = .{}) -> *void {
    if size <= 0 return null;
    owner := ifx allocator.proc then allocator else context.allocator;
    #if MEMORY_DEBUGGER return debug_alloc(size, owner, context.stack_trace);
    return owner.proc(.ALLOCATE, size, 0, null, owner.data);
}

#scope_file

#if MEMORY_DEBUGGER {
    debug_alloc :: (
        size: s64, owner: Allocator, entry_trace: *Stack_Trace_Node, typed_alignment_log2: u8 = 0,
    ) -> *void {
        operation: Allocation_Operation;
        operation_begin(
            *operation,
            .ALLOCATE,
            owner,
            null,
            size,
            entry_trace,
        );
        defer operation_finish(*operation);
        operation_classify_allocator(*operation);
        operation_set_phase(*operation, .ALLOCATOR_CALLBACK);
        result := owner.proc(.ALLOCATE, size, 0, null, owner.data);
        operation_set_phase(*operation, .SELECTED_NOTIFICATION, result, size, typed_alignment_log2);
        Memory_Debugger.check_alloc(owner, result, size);
        return result;
    }
}

#scope_export

free :: (memory: *void, allocator: Allocator = .{}) {
    if memory == null return;
    owner := ifx allocator.proc then allocator else context.allocator;
    #if MEMORY_DEBUGGER {
        operation: Allocation_Operation;
        entry_trace := context.stack_trace;
        operation_begin(
            *operation,
            .FREE,
            owner,
            memory,
            0,
            entry_trace,
        );
        defer operation_finish(*operation);
        operation_classify_allocator(*operation);
        operation_set_phase(*operation, .SELECTED_NOTIFICATION);
        Memory_Debugger.check_free(owner, memory);
        operation_set_phase(*operation, .ALLOCATOR_CALLBACK);
        if !quarantine_free(*operation) owner.proc(.FREE, 0, 0, memory, owner.data);
        return;
    }
    owner.proc(.FREE, 0, 0, memory, owner.data);
} @Free

// Keep the type until release: erasing a >16-byte-aligned pointer to *void
// loses the information that its owning allocation starts before the payload.
free :: (memory: *$T, allocator: Allocator = .{}) {
    if memory == null return;
    #if align_of(T) > 16 { free(over_aligned_base(memory), allocator); }
    else { free(cast(*void) memory, allocator); }
} @Free

free :: (s: string, allocator: Allocator = .{}) {
    free(s.data, allocator);
} @Free

copy_string :: (s: string, allocator: Allocator = .{}) -> string {
    result: string;
    if s.count <= 0 return result;
    result.data = cast(*u8) alloc(s.count, allocator);
    if result.data == null return result;
    memcpy(result.data, s.data, s.count);
    result.count = s.count;
    return result;
}

basic_allocator_resize :: (
    owner: Allocator,
    memory: *void,
    size: s64,
    old_size: s64,
    null_mode: Allocator_Mode = .ALLOCATE,
) -> *void {
    #if MEMORY_DEBUGGER {
        operation: Allocation_Operation;
        entry_trace := context.stack_trace;
        operation_begin(
            *operation,
            .RESIZE,
            owner,
            memory,
            old_size,
            entry_trace,
        );
        defer operation_finish(*operation);
        operation_classify_allocator(*operation);
        operation_set_phase(*operation, .ALLOCATOR_CALLBACK);
        result := ifx memory == null
            then owner.proc(null_mode, size, 0, null, owner.data)
            else owner.proc(.RESIZE, size, old_size, memory, owner.data);
        operation_set_phase(*operation, .SELECTED_NOTIFICATION, result, size);
        Memory_Debugger.check_realloc(owner, memory, old_size, result, size);
        return result;
    }
    if memory == null return owner.proc(null_mode, size, 0, null, owner.data);
    return owner.proc(.RESIZE, size, old_size, memory, owner.data);
}

realloc :: (memory: *void, size: s64, old_size: s64,
            allocator: Allocator = .{}) -> *void {
    if size <= 0 return null;
    owner := ifx allocator.proc then allocator else context.allocator;
    return basic_allocator_resize(owner, memory, size, old_size);
}

// The provider sets `name` to a borrowed string if it has one. An absent
// allocator or a provider without CAPS support reports NONE and an empty name.
get_capabilities :: (b: Allocator) -> (caps: Allocator_Caps, name: string) {
    name: string;
    bits := allocator_caps_bits(b, *name);
    return cast(Allocator_Caps) cast,trunc(u32) bits, name;
}

#scope_module

allocator_caps_bits :: (b: Allocator, name: *string) -> u64 {
    if b.proc == null return 0;
    return cast(u64) b.proc(.CAPS, 0, 0, name, b.data);
}

#scope_export

// Apply T's defaults to one writable object. Does not release old contents
// or bind allocators for newly empty dynamic arrays.
Initialize :: (memory: *$T) {
    array_initialize_range(memory, 0, 1);
}

New :: ($T: Type, initialized: bool = true,
        allocator: Allocator = .{}) -> *T {
    result := cast(*T) typed_alloc(max(size_of(T), 1), align_of(T), allocator);
    if result != null && initialized {
        default: T;
        result.* = default;
    }
    return result;
}

// The optional second result is the original allocation. Use free(base, owner)
// or free(array.data, owner) with the original element type, never both.
// This overload assumes ordinary allocator alignment up to 16 bytes. Pass an
// explicit alignment when the allocator provides only byte alignment.
// A nonpositive count, size overflow or failed allocation returns empty, null.
NewArray :: (count: s64, $T: Type, initialized: bool = true,
             allocator: Allocator = .{}) -> (array: []T, unaligned_base: *void) {
    result: []T;
    if count <= 0 || count > S64_MAX / max(1, size_of(T)) return result, null;
    result.data = cast(*T) typed_alloc(max(count*size_of(T), 1), align_of(T), allocator);
    if result.data == null return result, null;
    base := cast(*void) result.data;
    #if align_of(T) > 16 base = over_aligned_base(result.data);
    result.count = count;
    if initialized array_initialize_range(result.data, 0, count);
    return result, base;
}

// Over-alignment may move the view's data away from the raw allocation.
// Free `unaligned_base`, not the view, through the allocator selected here.
// Alignment is a power of two in bytes; a negative value uses T's alignment.
NewArray :: (count: s64, $T: Type, initialized: bool = true, alignment: s32,
             allocator: Allocator = .{}) -> (result: []T, unaligned_base: *void) {
    required := cast(s64) alignment;
    if required < 0 required = align_of(T);
    if required == 0 || (required & (required - 1)) != 0 {
        empty: []T;
        return empty, null;
    }
    if required < align_of(T) required = align_of(T);
    return new_array(count, T, initialized, required, allocator);
}

#scope_module

typed_alloc_padding :: (alignment: s64) -> s64 #no_context {
    return alignment - 1 + size_of(*void);
}

typed_payload_address :: (raw: *void, alignment: s64) -> **void #no_context {
    extra := typed_alloc_padding(alignment);
    return cast(**void)(((cast(*u8) raw) + extra) & ~cast(u64)(alignment - 1));
}

#scope_file

// Only for a live payload from typed_alloc with alignment > 16.
over_aligned_base :: (data: *void) -> *void #no_context {
    return (cast(**void) data - 1).*;
}

typed_alloc :: (bytes: s64, alignment: s64, owner: Allocator) -> *void {
    if alignment <= 16 return alloc(bytes, owner);
    extra := typed_alloc_padding(alignment);
    if bytes > S64_MAX - extra return null;
    raw: *void;
    #if MEMORY_DEBUGGER {
        if !owner.proc owner = context.allocator;
        log2: u8;
        remaining := alignment;
        while remaining > 1 {
            log2 += 1;
            remaining >>= 1;
        }
        raw = debug_alloc(bytes + extra, owner, context.stack_trace, log2);
    } else raw = alloc(bytes + extra, owner);
    if raw == null return null;
    data := typed_payload_address(raw, alignment);
    (data-1).* = raw;
    return data;
}

new_array :: (count: s64, $T: Type, initialized: bool, alignment: s64,
              allocator: Allocator) -> []T, *void {
    result: []T;
    if count <= 0 return result, null;
    padding := alignment - 1;
    element_size := size_of(T);
    if element_size > 0 && count > (S64_MAX - padding) / element_size return result, null;
    bytes := ifx element_size == 0 then 1 else count * element_size;
    base := alloc(bytes + padding, allocator);
    if base == null return result, null;
    data := cast(*u8) base;
    if padding != 0 data = (data + padding) & ~cast(u64) padding;
    result.data = cast(*T) data;
    result.count = count;
    if initialized array_initialize_range(result.data, 0, count);
    return result, base;
}

// A replacement runtime may report the failure and return. Do not shift or
// decrement in that case, even with implicit bounds checks disabled.
array_removal_index_valid :: (index: s64, count: s64) -> bool #no_context {
    if index >= 0 && index < count return true;
    __array_bounds_check_fail(index, count, #line, #file);
    return false;
}

array_growth_max_items :: (array: *Resizable_Array, element_size: s64,
                           operation: string) -> s64 {
    if element_size < 0 __storage_failure(operation, "element size is negative");
    if array.count < 0 || array.allocated < 0 || array.count > array.allocated {
        __storage_failure(operation, "resizable-array count or capacity is invalid");
    }
    if array.data == null && array.allocated != 0 {
        __storage_failure(operation, "capacity has no backing storage");
    }
    if element_size == 0 return S64_MAX;
    max_items := S64_MAX / element_size;
    if array.allocated > max_items {
        __storage_failure(operation, "existing capacity exceeds the allocator size range");
    }
    return max_items;
}

array_reserve_storage :: (array: *Resizable_Array, desired_items: s64,
                          element_size: s64, operation: string, allow_shrink := false, alignment: s64 = 1) {
    if desired_items < 0 __storage_failure(operation, "requested capacity is negative");
    max_items := array_growth_max_items(array, element_size, operation);
    if desired_items > max_items {
        __storage_failure(operation, "requested capacity overflows the allocator size");
    }
    if desired_items == array.allocated return;
    if !allow_shrink && desired_items < array.allocated return;
    array_reallocate_storage(array, desired_items, element_size, operation, alignment);
}

// The caller validated the descriptor and the new capacity in element units.
array_reallocate_storage :: (array: *Resizable_Array, desired_items: s64,
                             element_size: s64, operation: string, alignment: s64) {
    owner := ifx array.allocator.proc then array.allocator else context.allocator;
    if owner.proc == null __storage_failure(operation, "resolved allocator procedure is null");
    if element_size == 0 && array.data != null {
        updated := array.*;
        updated.allocated = desired_items;
        if updated.count > desired_items updated.count = desired_items;
        updated.allocator = owner;
        array.* = updated;
        return;
    }
    // Zero-sized owning arrays retain one physical byte as an anchor.
    new_size := ifx element_size == 0 then 1 else desired_items * element_size;
    old_size := ifx element_size == 0 && array.data != null
        then 1
        else array.allocated * element_size;
    data: *void;
    if alignment > 16 {
        data = typed_alloc(new_size, alignment, owner);
        if data != null && array.data != null {
            memcpy(data, array.data, min(new_size, old_size));
            old_base := over_aligned_base(array.data);
            #if MEMORY_DEBUGGER tracker_inherit_typed_exemption(old_base, over_aligned_base(data));
            free(old_base, owner);
        }
    } else data = basic_allocator_resize(owner, array.data, new_size, old_size, null_mode = .RESIZE);
    if data == null && new_size > 0 __storage_failure(operation, "allocator could not grow the array");
    // Publish the descriptor only after a successful callback.
    updated := array.*;
    updated.data = cast(*u8) data;
    updated.allocated = desired_items;
    if updated.count > desired_items updated.count = desired_items;
    updated.allocator = owner;
    array.* = updated;
}

array_prepare_append :: (array: *Resizable_Array, added_items: s64,
                         element_size: s64, operation: string, alignment: s64 = 1) -> s64 {
    if added_items < 0 __storage_failure(operation, "append count is negative");
    max_items := array_growth_max_items(array, element_size, operation);
    if added_items > S64_MAX - array.count {
        __storage_failure(operation, "append count overflows s64");
    }
    target := array.count + added_items;
    if target > max_items __storage_failure(operation, "append byte size overflows the allocator size");
    if target <= array.allocated return target;
    // Geometric batch growth avoids repeated full-prefix copying.
    grown := ifx array.allocated > max_items / 2 then max_items else array.allocated * 2;
    initial_capacity := ifx max_items < 8 then max_items else 8;
    if grown < initial_capacity grown = initial_capacity;
    desired_items := ifx grown > target then grown else target;
    array_reallocate_storage(array, desired_items, element_size, operation, alignment);
    return target;
}

array_initialize_range :: (data: *$T, begin: s64, end: s64) {
    if begin >= end return;
    // Each destination invokes its own default.
    initializer :: initializer_of(T);
    #if initializer {
        for index: begin..end-1 initializer(data + index);
    } else {
        memset(data + begin, 0, (end - begin) * size_of(T));
    }
}

#scope_export

array_add :: (array: *[..]$T, item: T) #no_abc {
    first := array.count;
    target := array_prepare_append(cast(*Resizable_Array) array, 1, size_of(T), "Basic.array_add", align_of(T));
    array.data[first] = item;
    array.count = target;
}

array_add :: (array: *[..]$T, to_append: ..T) {
    if to_append.count == 0 return;
    first := array.count;
    element_size := size_of(T);
    aliased_source_offset: s64 = -1;
    // Capture the source offset before a moving reserve invalidates the view.
    if element_size > 0 && array.count > 0 && array.count <= array.allocated
        && array.data != null && to_append.data != null {
        array_address := cast(u64) array.data;
        source_address := cast(u64) to_append.data;
        if source_address >= array_address {
            source_offset_bytes := source_address - array_address;
            if source_offset_bytes % cast(u64) element_size == 0 {
                source_offset_items := source_offset_bytes / cast(u64) element_size;
                if source_offset_items < cast(u64) array.count {
                    source_offset := cast(s64) source_offset_items;
                    if to_append.count <= array.count - source_offset {
                        aliased_source_offset = source_offset;
                    }
                }
            }
        }
    }
    target := array_prepare_append(cast(*Resizable_Array) array, to_append.count, element_size, "Basic.array_add", align_of(T));
    if element_size > 0 {
        if aliased_source_offset >= 0 {
            to_append.data = array.data + aliased_source_offset;
        }
        memcpy(array.data + first, to_append.data, to_append.count * element_size);
    }
    array.count = target;
}

// The initialized-slot result may be used or ignored; no #must.
array_add :: (array: *[..]$T) -> *T {
    first := array.count;
    target := array_prepare_append(cast(*Resizable_Array) array, 1, size_of(T), "Basic.array_add", align_of(T));
    result := array.data + first;
    array_initialize_range(array.data, first, target);
    array.count = target;
    return result;
}

array_reserve :: (array: *[..]$T, desired_items: s64) {
    array_reserve_storage(cast(*Resizable_Array) array, desired_items, size_of(T), "Basic.array_reserve", alignment = align_of(T));
}

// Raw capacity is measured in elements, element_size in bytes.
array_reserve :: (array: *Resizable_Array, desired_items: s64, element_size: s64) {
    array_reserve_storage(array, desired_items, element_size, "Basic.array_reserve");
}

maybe_grow :: inline (array: *[..]$T) {
    array_prepare_append(cast(*Resizable_Array) array, 1, size_of(T), "Basic.maybe_grow", align_of(T));
}

maybe_grow :: (array: *Resizable_Array, element_size: s64) {
    array_prepare_append(array, 1, element_size, "Basic.maybe_grow");
}

// Requires an owned slice allocated with the current allocator. For a resizable
// array, pass *[..]T directly: resizing through a borrowed *[]T leaves stale capacity.
array_resize :: (array: *[]$T, new_count: s64, $initialize := true) {
    if new_count == array.count return;
    if new_count == 0 { free(array.data); array.data = null; array.count = 0; return; }
    old_count := array.count;
    // A view has no captured allocator;
    // resizing its owned storage uses the current Context and old count extent.
    storage: Resizable_Array;
    storage.count = old_count;
    storage.allocated = old_count;
    storage.data = cast(*u8) array.data;
    storage.allocator = context.allocator;
    array_reserve_storage(*storage, new_count, size_of(T), "Basic.array_resize", allow_shrink = true, alignment = align_of(T));
    array.data = cast(*T) storage.data;
    array.count = new_count;
    #if initialize {
        if new_count > old_count array_initialize_range(array.data, old_count, new_count);
    }
}

array_resize :: (array: *[..]$T, new_count: s64, $initialize := true) {
    if new_count < 0 __storage_failure("Basic.array_resize", "requested count is negative");
    old_count := array.count;
    array_reserve_storage(cast(*Resizable_Array) array, new_count, size_of(T), "Basic.array_resize", alignment = align_of(T));
    array.count = new_count;
    #if initialize {
        if new_count > old_count array_initialize_range(array.data, old_count, new_count);
    }
}

// A new array owning copies of the elements, allocated from context.allocator.
array_copy :: (array: []$T) -> [..]T {
    result: [..]T;
    array_resize(*result, array.count, initialize = false);
    for index: 0..result.count-1 result[index] = array[index];
    return result;
}

array_copy :: (destination: *[..]$T, source: []T) {
    array_resize(destination, source.count, initialize = false);
    for index: 0..destination.count-1 destination.*[index] = source[index];
}

array_find :: (array: []$T, item: T)
    -> found: bool, index: s64 {
    for index: 0..array.count-1 {
        if array[index] == item return true, index;
    }
    return false, -1;
}

array_add_if_unique :: (array: *[..]$T, value: T)
    -> added: bool, index: s64 {
    found, index := array_find(array.*, value);
    if found return false, index;
    array_add(array, value);
    return true, array.count - 1;
}

array_view :: (array: []$T, offset: s64,
               count: s64 = -1) -> [*]$T #no_context {
    result: [*]T;
    if offset < 0 || offset > array.count return result;
    if count < 0 count = array.count - offset;
    if count > array.count - offset count = array.count - offset;
    result.data = array.data + offset;
    result.count = count;
    return result;
}

// Frees the storage; the caller's header still names it afterwards, as a
// by-value parameter cannot clear it. Use array_reset to also clear it.
array_free :: (array: [..]$T) {
    free(array.data, array.allocator);
}

// Free an owned slice with the current allocator, never a borrowed view.
// For NewArray with explicit alignment, free the returned unaligned_base instead.
array_free :: inline (array: []$T) {
    free(array.data);
}

// Free an owned slice with the current allocator and clear its header.
// For a resizable array, pass *[..]T directly so its capacity is cleared too.
array_reset :: (array: *[]$T) {
    array_free(array.*);
    array.data = null;
    array.count = 0;
}

array_reset :: (array: *[..]$T) {
    array_free(array.*);
    array.data = null;
    array.count = 0;
    array.allocated = 0;
}

array_reset_keeping_memory :: (array: *[..]$T) #no_context {
    array.count = 0;
}

// Borrow the last element of a nonempty array. Neither operation changes its count.
peek :: (array: []$T) -> T #no_context {
    return array[array.count - 1];
}

peek_pointer :: (array: []$T) -> *T {
    return array.data + array.count - 1;
}

// Remove and return the last element of a nonempty array. A *[]T borrowed
// from *[..]T shares the owner's count but must not replace its storage.
pop :: (array: *[]$T) -> T #no_context {
    result := array.*[array.count - 1];
    array.count -= 1;
    return result;
}

array_insert_at :: (array: *[..]$T, item: T, index: s64) {
    old_count := array.count;
    if index < 0 || index > old_count __storage_failure("Basic.array_insert_at", "index is outside the array");
    target := array_prepare_append(cast(*Resizable_Array) array, 1, size_of(T), "Basic.array_insert_at", align_of(T));
    array.count = target;
    i := old_count;
    while i > index {
        array.*[i] = array.*[i - 1];
        i -= 1;
    }
    array.*[index] = item;
}

// Shift the shared elements in place, shortening only the supplied header.
array_ordered_remove_by_index :: (array: *[]$T, index: s64) #no_context {
    if !array_removal_index_valid(index, array.count) return;
    last := array.count - 1;
    i := index;
    while i < last {
        array.*[i] = array.*[i + 1];
        i += 1;
    }
    array.count = last;
}

// A copied view and its backing array have independent counts.
array_unordered_remove_by_index :: (array: *[]$T, index: s64) #no_context {
    if !array_removal_index_valid(index, array.count) return;
    last := array.count - 1;
    if index != last array.*[index] = array.*[last];
    array.count = last;
}

// Removes every element equal to `item`, or only the first, and returns how
// many went.
array_unordered_remove_by_value :: (array: *[]$T, item: T, stop_after_first := false) -> s64 {
    removed := 0;
    index := 0;
    while index < array.count {
        if array.*[index] == item {
            array_unordered_remove_by_index(array, index);
            removed += 1;
            if stop_after_first return removed;
        } else {
            index += 1;
        }
    }
    return removed;
}

array_ordered_remove_by_value :: (array: *[]$T, item: T, stop_after_first := false) -> s64 {
    removed := 0;
    index := 0;
    while index < array.count {
        if array.*[index] == item {
            array_ordered_remove_by_index(array, index);
            removed += 1;
            if stop_after_first return removed;
        } else {
            index += 1;
        }
    }
    return removed;
}

resize :: (array: *[..]$T, count: s64, $initialize := true) {
    array_resize(array, count, initialize);
}

// A string of `count` bytes in temporary storage.
talloc_string :: (count: s64) -> string {
    if count <= 0 return "";
    data := cast(*u8) talloc(count);
    // A failed allocation must not become `{ null, count }`. That is not an
    // empty string, it is a positive-length string no caller can read, and it
    // segfaults at the first use rather than at the point of failure. An empty
    // string is detectable -- the caller asked for `count` and got 0.
    if data == null return "";
    result: string;
    result.data = data;
    result.count = count;
    return result;
}

enum_names :: ($T: Type) -> [] string {
    info := cast(*Type_Info_Enum) type_info(T);
    return info.names;
}

// Borrowed reflection words, in declaration order. The high bit of a u64
// is preserved, not converted to a positive s64. Wider enums lose bits.
enum_values_as_s64 :: ($T: Type) -> [] s64 {
    #assert type_info(T).type == .ENUM, "enum_values_as_s64 requires an enum type";
    #assert size_of(T) <= size_of(s64), "s64 enum helpers do not support 128-bit enums";
    info := cast(*Type_Info_Enum) type_info(T);
    return info.values;
}

#scope_file
// For u64 only, a negative reflection row carries a set high bit.
enum_values_fit_s64 :: (info: *Type_Info_Enum) -> bool {
    if !info.internal_type.signed {
        for info.values if it < 0 return false;
    }
    return true;
}
#scope_export

// Numeric extrema require nonempty, representable values, not just bit patterns.
enum_range :: ($T: Type) -> (low: s64, high: s64) {
    values := enum_values_as_s64(T);
    #if size_of(T) == size_of(s64) {
        #assert enum_values_fit_s64(cast(*Type_Info_Enum) type_info(T)), "enum has a declared value outside the s64 range";
    }
    low  := values[0];
    high := values[0];
    for values { if it < low  low = it;  if it > high high = it; }
    return low, high;
}

// Same requirements as enum_range.
enum_highest_value :: ($T: Type) -> s64 {
    _, high := enum_range(T);
    return high;
}

// get_type_table: Compiler/reflection host (workspace or global type table).
// Not implementable as pure module code.

// A string of `count` bytes from `allocator`; empty when `count` is not
// positive or the allocation fails.
alloc_string :: (count: s64, allocator := context.allocator) -> string {
    if count <= 0 return "";
    data := cast(*u8) alloc(count, allocator);
    if data == null return "";
    result: string;
    result.data = data;
    result.count = count;
    return result;
}

// Divide the unsigned 128-bit femtosecond count by 10^15 without narrowing it
// through float64.  The bit-at-a-time divider keeps its remainder below the
// divisor, so doubling it cannot overflow u64.
Apollo_Time_Seconds :: struct {
    seconds: u64;
    femtoseconds: u64;
}

apollo_time_seconds :: (time: Apollo_Time) -> Apollo_Time_Seconds {
    divisor : u64 : 1000000000000000;
    seconds: u64 = 0;
    remainder: u64 = 0;

    bit: u64;
    i: s64 = 63;
    while i >= 0 {
        bit = (cast,no_check(u64) time.high >> cast(u64) i) & 1;
        remainder = (remainder << 1) | bit;
        if remainder >= divisor {
            remainder -= divisor;
            seconds = (seconds << 1) | 1;
        } else {
            seconds <<= 1;
        }
        i -= 1;
    }
    i = 63;
    while i >= 0 {
        bit = (time.low >> cast(u64) i) & 1;
        remainder = (remainder << 1) | bit;
        if remainder >= divisor {
            remainder -= divisor;
            seconds = (seconds << 1) | 1;
        } else {
            seconds <<= 1;
        }
        i -= 1;
    }

    result: Apollo_Time_Seconds;
    result.seconds = seconds;
    result.femtoseconds = remainder;
    return result;
}

floor_div :: (value: s64, divisor: s64) -> s64 {
    result := value / divisor;
    if value < 0 && value % divisor != 0 result -= 1;
    return result;
}

// Apollo_Time counts femtoseconds. Convert via float64: high*(2^64/1e15) + low/1e15.
// This is a lossy convenience for callers who want seconds as a float; it is
// deliberately NOT what to_calendar uses. float64 carries 53 bits of mantissa and
// Apollo-epoch magnitudes are far past that, which is exactly the precision loss
// that made pre-1970 dates wrong before cccda23. Calendar arithmetic is integer.
to_float64_seconds :: (time: Apollo_Time) -> float64 {
    negative := time.high < 0;
    mag := cast,force(U128)time;
    if negative mag = U128.{} - mag;
    high := cast(float64) mag.high;
    low := cast(float64) mag.low;
    // 2^64 / 1e15 as a decimal constant in float64.
    high_seconds := high * 18446.744073709552;
    low_seconds := low * 0.000000000000001;
    return ifx negative then -(high_seconds+low_seconds) else high_seconds+low_seconds;
}

// Public convenience for callers that already hold a nanosecond count. This
// overload is intentionally integer-specific, so it cannot compete with the
// Apollo_Time form above; Apollo_Time remains the femtosecond representation.
to_float64_seconds :: (nanoseconds: s64) -> float64 {
    return cast(float64) nanoseconds / 1000000000.0;
}

operator - :: (a: Apollo_Time, b: Apollo_Time) -> Apollo_Time {
    // 128-bit subtract of (high,low). Checked u64 math rejects wrapping
    // `a.low - b.low`, so the borrow path is explicit and overflow-free.
    result: Apollo_Time;
    if a.low >= b.low {
        result.low = a.low - b.low;
        result.high = a.high - b.high;
    } else {
        gap := b.low - a.low;
        result.low = (~cast(u64) 0 - gap) + 1;
        result.high = a.high - b.high - 1;
    }
    return result;
}

operator + :: (a: Apollo_Time, b: Apollo_Time) -> Apollo_Time #no_aoc {
    result: Apollo_Time;
    result.low = a.low + b.low;
    result.high = a.high + b.high;
    if result.low < a.low result.high += 1;
    return result;
}

operator * :: (time: Apollo_Time, factor: s64) -> Apollo_Time #symmetric {
    return cast(Apollo_Time) (cast(S128) time * factor);
}

operator / :: (time: Apollo_Time, divisor: s64) -> Apollo_Time {
    return cast(Apollo_Time) (cast(S128) time / divisor);
}

// Construct an Apollo duration from a signed integer number of femtoseconds.
// The multiplier is kept in the 128-bit accumulator; the input is never
// widened through float64 or an overflowing s64 product.
apollo_from_scaled :: (value: s64, scale: u64) -> Apollo_Time #no_context #no_aoc {
    negative := value < 0;
    magnitude: u64;
    if negative {
        magnitude = (~cast,no_check(u64) value) + 1;
    } else {
        magnitude = cast(u64) value;
    }

    result_low: u64 = 0;
    result_high: u64 = 0;
    factor_low: u64 = scale;
    factor_high: u64 = 0;
    index: s64 = 0;
    while index < 64 {
        bit := (magnitude >> cast(u64) index) & 1;
        if bit != 0 {
            old_low := result_low;
            result_low = cast,no_check(u64) (result_low + factor_low);
            result_high = cast,no_check(u64) (result_high + factor_high);
            if result_low < old_low result_high += 1;
        }
        old_low := factor_low;
        factor_low = cast,no_check(u64) (factor_low << 1);
        factor_high = cast,no_check(u64) (factor_high << 1 | old_low >> 63);
        index += 1;
    }
    if negative {
        result_high = ~result_high;
        result_low = ~result_low + 1;
        if result_low == 0 result_high += 1;
    }
    result: Apollo_Time;
    result.low = result_low;
    result.high = cast,no_check(s64) result_high;
    return result;
}

seconds_to_apollo :: (seconds: s64) -> Apollo_Time {
    return apollo_from_scaled(seconds, 1000000000000000);
}

milliseconds_to_apollo :: (milliseconds: s64) -> Apollo_Time {
    return apollo_from_scaled(milliseconds, 1000000000000);
}

microseconds_to_apollo :: (microseconds: s64) -> Apollo_Time {
    return apollo_from_scaled(microseconds, 1000000000);
}

nanoseconds_to_apollo :: (nanoseconds: s64) -> Apollo_Time {
    return apollo_from_scaled(nanoseconds, 1000000);
}

operator < :: (a: Apollo_Time, b: Apollo_Time) -> bool {
    return a.high < b.high || (a.high == b.high && a.low < b.low);
}

operator > :: (a: Apollo_Time, b: Apollo_Time) -> bool {
    return b < a;
}

operator <= :: (a: Apollo_Time, b: Apollo_Time) -> bool {
    return !(b < a);
}

operator >= :: (a: Apollo_Time, b: Apollo_Time) -> bool {
    return !(a < b);
}

operator == :: (a: Apollo_Time, b: Apollo_Time) -> bool {
    return a.high == b.high && a.low == b.low;
}

// Success means the converted integer fits in s64, even if units were
// discarded. Round to nearest with ties toward positive infinity on request.
apollo_units :: (time: Apollo_Time, scale: u64, round_to_nearest := false) -> s64, bool #no_aoc {
    negative := time.high < 0;
    magnitude := cast,force(U128) time;
    if negative magnitude = U128.{} - magnitude;
    q, rem, error := unsigned_divide_with_remainder(magnitude, U128.{scale, 0});
    limit := cast(u64) S64_MAX + cast(u64) negative;
    if error || q.high != 0 || q.low > limit return 0, false;

    // Compare the distances without doubling the remainder. Check the bound
    // before incrementing so the negative endpoint can still reach S64_MIN.
    if round_to_nearest {
        gap := scale - rem.low;
        if rem.low > gap || (rem.low == gap && !negative) {
            if q.low == limit return 0, false;
            q.low += 1;
        }
    }
    value := cast,no_check(s64) q.low;
    return ifx negative then -value else value, true;
}

to_seconds :: (t: Apollo_Time, $DO_ROUNDING := false) -> (result: s64, success: bool) {
    return apollo_units(t, 1_000_000_000_000_000, DO_ROUNDING);
}
to_milliseconds :: (t: Apollo_Time, $DO_ROUNDING := false) -> (result: s64, success: bool) {
    return apollo_units(t, 1_000_000_000_000, DO_ROUNDING);
}
to_microseconds :: (t: Apollo_Time, $DO_ROUNDING := false) -> (result: s64, success: bool) {
    return apollo_units(t, 1_000_000_000, DO_ROUNDING);
}
to_nanoseconds :: (t: Apollo_Time, $DO_ROUNDING := false) -> (result: s64, success: bool) {
    return apollo_units(t, 1_000_000, DO_ROUNDING);
}

calendar_to_apollo :: (calendar: Calendar_Time) -> Apollo_Time {
    if calendar.time_zone == .LOCAL return local_calendar_to_apollo(calendar);
    year := cast(s64) calendar.year;
    month := cast(s64) calendar.month_starting_at_0 + 1;
    day := cast(s64) calendar.day_of_month_starting_at_0 + 1;
    adjusted_year := year;
    if month <= 2 adjusted_year -= 1;
    era := floor_div(adjusted_year, 400);
    year_of_era := adjusted_year - era * 400;
    month_part: s64;
    if month > 2 {
        month_part = month - 3;
    } else {
        month_part = month + 9;
    }
    day_of_year := (153 * month_part + 2) / 5 + day - 1;
    day_of_era := year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    days_since_1970 := era * 146097 + day_of_era - 719468;
    seconds := days_since_1970 * 86400 + cast(s64) calendar.hour * 3600 + cast(s64) calendar.minute * 60 + cast(s64) calendar.second + APOLLO_EPOCH_UNIX_SECONDS;
    result := seconds_to_apollo(seconds);
    return result + milliseconds_to_apollo(cast(s64) calendar.millisecond);
}

// Skip amount bytes in place by moving the view, not the bytes.
// Requires 0 <= amount <= s.count (asserted when enabled). Keep the
// original allocation pointer if you own the storage.
advance :: inline (s: *string, amount: s64 = 1) {
    assert(amount >= 0);
    assert(s.count >= amount);
    s.data += amount;
    s.count -= amount;
}

// Return a borrowed suffix after skipping amount bytes; s is unchanged.
// Requires 0 <= amount <= s.count (asserted when enabled).
advance :: inline (s: string, amount: s64 = 1) -> string #must {
    advance(*s, amount);
    return s;
}

// Format and log a message with the .ERROR flag. If context.logger is set,
// it handles the message. Otherwise a nonempty message goes to stderr,
// with a trailing newline added if needed.
log_error :: (format: string, args: ..Any, loc := #caller_location, flags := Log_Flags.NONE, user_flags: u32 = 0, section: *Log_Section = null) {
    log(format, ..args, loc = loc, flags = flags | .ERROR, user_flags = user_flags, section = section);
} @PrintLike

log :: (format: string, args: ..Any, loc := #caller_location,
        flags := Log_Flags.NONE, user_flags: u32 = 0,
        section: *Log_Section = null) {
    message := tprint(format, ..args);
    dispatch_log(message, loc, flags, user_flags, section);
} @PrintLike

#scope_module
// Borrow message for this call. Expand so logging hooks see the original
// caller stack. Streamed pieces already include their own line endings.
dispatch_log :: (message: string, loc := #caller_location, flags := Log_Flags.NONE,
                 user_flags: u32 = 0, section: *Log_Section = null, add_newline := true) #expand {
    info: Log_Info;
    info.source_identifier = context.log_source_identifier;
    info.location = loc;
    info.common_flags = flags;
    info.user_flags = user_flags;
    info.section = section;
    if context.logger != null {
        context.logger(message, context.logger_data, info);
    } else if message {
        to_standard_error := (flags & .ERROR) != 0;
        write_string(message, to_standard_error = to_standard_error);
        if add_newline && message[message.count - 1] != #char "\n" {
            write_string("\n", to_standard_error = to_standard_error);
        }
    }
}

#scope_export

min :: (a: $T, b: T) -> T {
    if a < b return a;
    return b;
}
min :: (a: $T, rest: ..T) -> T {
    if !rest return a;
    result := min(a, rest[0]);
    for i: 1..rest.count-1 if rest[i] < result result = rest[i];
    return result;
}
max :: (a: $T, b: T) -> T {
    if a > b return a;
    return b;
}
max :: (a: $T, rest: ..T) -> T {
    if !rest return a;
    result := max(a, rest[0]);
    for i: 1..rest.count-1 if rest[i] > result result = rest[i];
    return result;
}

// Month names for calendar_to_string; index is month_starting_at_0 (0..11).
// Out-of-range used to fall through to "December" — a silent wrong answer for
// month 12/13/-1 that a caller could not distinguish from a real December.
// Empty string is not a plausible month name, so the caller can tell; we do
// not abort (calendar_to_string must still produce a string for bad input).
calendar_month_name :: (month_starting_at_0: s32) -> string {
    if month_starting_at_0 == 0 return "January";
    if month_starting_at_0 == 1 return "February";
    if month_starting_at_0 == 2 return "March";
    if month_starting_at_0 == 3 return "April";
    if month_starting_at_0 == 4 return "May";
    if month_starting_at_0 == 5 return "June";
    if month_starting_at_0 == 6 return "July";
    if month_starting_at_0 == 7 return "August";
    if month_starting_at_0 == 8 return "September";
    if month_starting_at_0 == 9 return "October";
    if month_starting_at_0 == 10 return "November";
    if month_starting_at_0 == 11 return "December";
    return "";
}

// Example: "23 July 2024, 08:15:00". Integer fragments use the
// temporary formatting path so this remains usable in CTFE and native code.
calendar_to_string :: (calendar: Calendar) -> string {
    day := calendar.day_of_month_starting_at_0 + 1;
    month := calendar_month_name(calendar.month_starting_at_0);
    return tprint("% % %, %:%:%", day, month, calendar.year, formatInt(calendar.hour, minimum_digits=2), formatInt(calendar.minute, minimum_digits=2), formatInt(calendar.second, minimum_digits=2));
}

// UTC conversion is plain arithmetic. LOCAL follows the host's time zone
// database and DST rules through libc or Win32.
to_calendar :: (time: Apollo_Time, time_zone: Time_Zone = .LOCAL) -> Calendar {
    negative_time := time.high < 0;
    magnitude := time;
    if negative_time {
        high_bits := cast,no_check(u64) time.high;
        if time.low == 0 {
            magnitude.high = cast,no_check(s64) (~high_bits + 1);
            magnitude.low = 0;
        } else {
            magnitude.high = cast,no_check(s64) (~high_bits);
            magnitude.low = ~time.low + 1;
        }
    }
    // A conservative 2^57-second prefilter keeps the split inside s64;
    // the exact representability check uses the final civil year below.
    if cast,no_check(u64) magnitude.high >= 7812500000000 {
        out_of_range: Calendar;
        out_of_range.time_zone = time_zone;
        return out_of_range;
    }
    split := apollo_time_seconds(magnitude);
    seconds: s64;
    milliseconds: s64;
    if negative_time {
        seconds = -cast(s64) split.seconds - APOLLO_EPOCH_UNIX_SECONDS;
        milliseconds = 0;
        if split.femtoseconds != 0 {
            seconds -= 1;
            milliseconds = cast(s64) ((1000000000000000 - split.femtoseconds) / 1000000000000);
        }
    } else {
        seconds = cast(s64) split.seconds - APOLLO_EPOCH_UNIX_SECONDS;
        milliseconds = cast(s64) (split.femtoseconds / 1000000000000);
    }

    if time_zone == .LOCAL return local_calendar(seconds, milliseconds);
    return civil_calendar(seconds, milliseconds, false);
}

#scope_file
civil_calendar :: inline (seconds: s64, milliseconds: s64, $windows_local: bool) -> Calendar {
    day_count := floor_div(seconds, 86400);
    seconds_in_day := seconds - day_count * 86400;

    // Inverse days-from-civil, relative to 1970-01-01.  This is Howard Hinnant's
    // closed form; it has no locale, timezone, or host-clock dependency.
    z := day_count + 719468;
    era := floor_div(z, 146097);
    doe := z - era * 146097;
    yoe := (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    year := yoe + era * 400;
    day_of_year := doe - (365 * yoe + yoe / 4 - yoe / 100);
    month_part := (5 * day_of_year + 2) / 153;
    day := day_of_year - (153 * month_part + 2) / 5 + 1;
    month := month_part + 3;
    if month > 12 {
        month -= 12;
        year += 1;
    }

    result: Calendar;
    if year < S32_MIN || year > S32_MAX return result;
    result.year = cast(s32) year;
    result.month_starting_at_0 = cast(s32) month - 1;
    result.day_of_month_starting_at_0 = cast(s32) day - 1;
    result.day_of_week_starting_at_0 = cast(s32) (day_count + 4 - floor_div(day_count + 4, 7) * 7);
    result.hour = cast(s32) (seconds_in_day / 3600);
    result.minute = cast(s32) ((seconds_in_day % 3600) / 60);
    result.second = cast(s32) (seconds_in_day % 60);
    result.millisecond = cast(s32) milliseconds;
    result.time_zone = .UTC;
    #if windows_local return windows_convert_zone(result, .LOCAL);
    return result;
}
#scope_export

// Both the embedded buffer and allocated buffers store bytes immediately after
// this header.
get_buffer_data :: (buffer: *String_Builder.Buffer) -> *u8 {
    return cast(*u8) (buffer + 1);
}

init_string_builder :: (builder: *String_Builder, buffer_size := -1) {
    // Explicit reinitialization releases the previous
    // chain through its captured allocator before installing fresh state.
    if builder.initialized free_later_buffers(builder);
    if !builder.allocator.proc builder.allocator = context.allocator;
    builder.subsequent_buffer_size = ifx buffer_size > 0 then buffer_size else STRING_BUILDER_BUFFER_SIZE;
    base := get_base_buffer(builder);
    base.count = 0;
    base.allocated = builder.initial_bytes.count - size_of(String_Builder.Buffer);
    #if ENABLE_ASSERT {
        base.ensured_count = 0;
    }
    base.next = null;
    builder.current_buffer = null;
    builder.initialized = true;
}

get_base_buffer :: (builder: *String_Builder) -> *String_Builder.Buffer {
    return cast(*String_Builder.Buffer) builder.initial_bytes.data;
}

get_current_buffer :: (builder: *String_Builder) -> *String_Builder.Buffer {
    if builder.current_buffer return builder.current_buffer;
    assert(builder.allocator.proc != null);
    return get_base_buffer(builder);
}

// Make sure the current buffer can take `bytes` more without splitting them;
// only the requested bytes are reserved, even when more space is available.
ensure_contiguous_space :: (builder: *String_Builder, bytes: s64) -> pointer: *void {
    available := reserve_builder_space(builder, bytes, full_tail = false);
    if !available.count return null;
    return available.data;
}

// Return all unused bytes after ensuring the requested minimum. Callers commit
// only the prefix they wrote with advance_through_ensured_space.
ensure_contiguous_space_and_return_available_range :: (builder: *String_Builder, minimum_bytes := 1) -> []u8 {
    return reserve_builder_space(builder, minimum_bytes, full_tail = true);
}

#scope_file
reserve_builder_space :: (builder: *String_Builder, minimum_bytes: s64, full_tail: bool) -> []u8 {
    if minimum_bytes < 0 return .{};
    if !builder.initialized init_string_builder(builder);
    buffer := get_current_buffer(builder);
    if minimum_bytes > buffer.allocated return .{};
    if buffer.allocated - buffer.count < minimum_bytes {
        // A smaller configured successor cannot satisfy this
        // reservation even when the inline buffer was large enough.
        if minimum_bytes > builder_buffer_capacity(builder) return .{};
        if !expand(builder) return .{};
        buffer = get_current_buffer(builder);
    }
    #if ENABLE_ASSERT {
        buffer.ensured_count = ifx full_tail then buffer.allocated else buffer.count + minimum_bytes;
    }
    result: []u8;
    result.data = get_buffer_data(buffer) + buffer.count;
    result.count = buffer.allocated - buffer.count;
    return result;
}

#scope_export
advance_through_ensured_space :: (builder: *String_Builder, bytes_written: s64) {
    // An advance consumes a reservation, never constructs one.
    if !builder.initialized {
        assert(builder.initialized);
        return;
    }
    buffer := get_current_buffer(builder);
    available := buffer.allocated - buffer.count;
    if bytes_written < 0 || bytes_written > available {
        builder.failed = true;
        assert(bytes_written >= 0 && bytes_written <= available);
        return;
    }
    #if ENABLE_ASSERT {
        assert(buffer.count + bytes_written <= buffer.ensured_count);
    }
    buffer.count += bytes_written;
}

append :: (builder: *String_Builder, s: string) {
    append_bytes_to_builder(builder, s.data, s.count);
}

append :: (builder: *String_Builder, byte: u8) {
    append_bytes_to_builder(builder, *byte, 1);
}

append :: (builder: *String_Builder, s: *u8, length: s64) {
    append_bytes_to_builder(builder, s, length);
}

// Neither form consumes source ownership.
append :: (builder: *String_Builder, s: *String_Builder) {
    append_builder_bytes(builder, s);
}

append :: (builder: *String_Builder, s: String_Builder) {
    append_builder_bytes(builder, *s);
}

// Retained raw heap nodes must support cleanup through builder.allocator and
// remain backed until destination use and cleanup end. Compatibility is a
// caller-owned directional precondition, not descriptor equality.
// Bounded inline copy, heap splice, sticky history
// and self-steal no-op. Neither builder may be mutated by allocator reentry.
append_and_steal_buffers :: (builder: *String_Builder, steal_from: *String_Builder) {
    if builder == steal_from return;
    source_failed := steal_from.failed;
    if !steal_from.initialized {
        builder.failed = builder.failed || source_failed;
        return;
    }
    source_base := get_base_buffer(steal_from);
    prefix_count := source_base.count;
    heap_head := source_base.next;
    heap_tail := steal_from.current_buffer;
    if prefix_count == 0 && heap_head == null {
        reset(steal_from);
        builder.failed = builder.failed || source_failed;
        return;
    }

    allocator := builder.allocator;
    if !allocator.proc allocator = context.allocator;
    capacity := STRING_BUILDER_BUFFER_SIZE;
    current := get_base_buffer(builder);
    available := builder.initial_bytes.count - size_of(String_Builder.Buffer);
    if builder.initialized {
        capacity = builder_buffer_capacity(builder);
        current = get_current_buffer(builder);
        available = current.allocated - current.count;
    }
    in_current := ifx prefix_count < available then prefix_count else available;
    staged_head: *String_Builder.Buffer;
    staged_tail: *String_Builder.Buffer;
    defer free_builder_buffer_chain(staged_head, allocator);
    copied := in_current;
    while copied < prefix_count {
        node := allocate_builder_buffer(allocator, capacity);
        if !node {
            builder.failed = true;
            return;
        }
        if staged_tail staged_tail.next = node;
        else staged_head = node;
        staged_tail = node;
        chunk := ifx prefix_count - copied < capacity then prefix_count - copied else capacity;
        memcpy(get_buffer_data(node), get_buffer_data(source_base) + copied, chunk);
        node.count = chunk;
        copied += chunk;
    }

    // No callback or fallible operation remains in the ownership commit.
    if !builder.initialized init_string_builder(builder);
    if in_current > 0 {
        memcpy(get_buffer_data(current) + current.count, get_buffer_data(source_base), in_current);
        current.count += in_current;
    }
    #if ENABLE_ASSERT {
        current.ensured_count = current.count;
    }
    if staged_head {
        current.next = staged_head;
        current = staged_tail;
        builder.current_buffer = current;
        staged_head = null;
        #if ENABLE_ASSERT {
            current.ensured_count = current.count;
        }
    }
    source_base.next = null;
    if heap_head {
        current.next = heap_head;
        builder.current_buffer = heap_tail;
        // An old source reservation cannot authorize destination writes.
        #if ENABLE_ASSERT {
            heap_tail.ensured_count = heap_tail.count;
        }
    }
    reset(steal_from);
    builder.failed = builder.failed || source_failed;
}

// Start one policy-sized buffer after the current initialized buffer. Failure
// is a status, not lost-output history; an append owns the latter.
expand :: (builder: *String_Builder) -> bool {
    assert(builder.allocator.proc != null);
    buffer := allocate_builder_buffer(builder.allocator, builder_buffer_capacity(builder));
    if !buffer return false;
    current := get_current_buffer(builder);
    current.next = buffer;
    builder.current_buffer = buffer;
    return true;
}

builder_string_length :: (builder: *String_Builder) -> s64 {
    if !builder.initialized return 0;
    total := 0;
    buffer := get_base_buffer(builder);
    while buffer {
        total += buffer.count;
        buffer = buffer.next;
    }
    return total;
}

// Flatten into `allocator`, which need not own the builder's buffers.
builder_to_string :: (builder: *String_Builder, extra_bytes_to_prepend := 0,
                      do_reset := true, allocator: Allocator = .{}) -> string {
    // Invalid prefix arithmetic cannot consume builder text.
    if extra_bytes_to_prepend < 0 return "";
    if !builder.initialized init_string_builder(builder);
    count := builder_string_length(builder);
    if count > S64_MAX - extra_bytes_to_prepend return "";
    result: string;
    total := count + extra_bytes_to_prepend;
    if total == 0 return result;
    result.data = cast(*u8) alloc(total, allocator);
    if !result.data return result;
    result.count = total;
    cursor := result.data + extra_bytes_to_prepend;
    buffer := get_base_buffer(builder);
    while buffer {
        memcpy(cursor, get_buffer_data(buffer), buffer.count);
        cursor += buffer.count;
        buffer = buffer.next;
    }
    if do_reset reset(builder);
    return result;
}

// Empty the builder, keeping its first buffer.
reset :: (builder: *String_Builder) {
    if !builder.initialized return;
    free_later_buffers(builder);
    base := get_base_buffer(builder);
    base.count = 0;
    #if ENABLE_ASSERT {
        base.ensured_count = 0;
    }
    builder.current_buffer = null;
}

// Release overflow storage without discarding live inline text or acknowledging
// an earlier incomplete append. Use reset to also empty the builder.
free_buffers :: (builder: *String_Builder) {
    if !builder.initialized return;
    free_later_buffers(builder);
}

#scope_file

builder_buffer_capacity :: (builder: *String_Builder) -> s64 {
    return ifx builder.subsequent_buffer_size > 0 then builder.subsequent_buffer_size else STRING_BUILDER_BUFFER_SIZE;
}

allocate_builder_buffer :: (allocator: Allocator, capacity: s64) -> *String_Builder.Buffer {
    // Report failure without latching it on the builder.
    header_size := size_of(String_Builder.Buffer);
    if capacity <= 0 || capacity > S64_MAX - header_size return null;
    memory := alloc(header_size + capacity, allocator);
    if !memory return null;
    buffer := cast(*String_Builder.Buffer) memory;
    buffer.count = 0;
    buffer.allocated = capacity;
    #if ENABLE_ASSERT {
        buffer.ensured_count = 0;
    }
    buffer.next = null;
    return buffer;
}

free_builder_buffer_chain :: (first: *String_Builder.Buffer, allocator: Allocator) {
    buffer := first;
    while buffer {
        next := buffer.next;
        free(buffer, allocator);
        buffer = next;
    }
}

free_later_buffers :: (builder: *String_Builder) {
    base := get_base_buffer(builder);
    buffer := base.next;
    if buffer {
        // A released heap reservation cannot authorize
        // writes in the surviving inline buffer. A live inline reservation is
        // unchanged when there was no overflow to release.
        #if ENABLE_ASSERT {
            base.ensured_count = base.count;
        }
    }
    free_builder_buffer_chain(buffer, builder.allocator);
    base.next = null;
    builder.current_buffer = null;
}

append_bytes_to_builder :: (builder: *String_Builder, s: *u8, length: s64) -> bool {
    if length < 0 {
        builder.failed = true;
        return false;
    }
    if !builder.initialized init_string_builder(builder);
    remaining := length;
    source := s;
    while remaining > 0 {
        buffer := get_current_buffer(builder);
        space := buffer.allocated - buffer.count;
        if space <= 0 {
            if !expand(builder) {
                builder.failed = true;
                return false;
            }
            continue;
        }
        chunk := ifx remaining < space then remaining else space;
        memcpy(get_buffer_data(buffer) + buffer.count, source, chunk);
        buffer.count += chunk;
        source += chunk;
        remaining -= chunk;
    }
    return true;
}

append_builder_bytes :: (builder: *String_Builder, s: *String_Builder) -> bool {
    // History propagation does not decide this copy's completion.
    builder.failed = builder.failed || s.failed;
    if !s.initialized return true;
    buffer := get_base_buffer(s);
    base_count := buffer.count;
    last := ifx s.current_buffer then s.current_buffer else buffer;
    last_count := last.count;
    first := true;
    while buffer {
        count := buffer.count;
        if first count = base_count;
        if buffer == last count = last_count;
        if !append_bytes_to_builder(builder, get_buffer_data(buffer), count) return false;
        // Destination growth can mutate this tail's count/next even for a
        // by-value descriptor borrowing the same heap chain.
        if buffer == last return true;
        buffer = buffer.next;
        first = false;
    }
    return true;
}

#scope_export

write_builder :: (builder: *String_Builder, do_reset := true, to_standard_error := false) -> bytes_written: s64 {
    if !builder.initialized return 0;
    written := 0;
    buffer := get_base_buffer(builder);
    while buffer {
        text: string;
        text.data = get_buffer_data(buffer);
        text.count = buffer.count;
        write_string(text, to_standard_error);
        written += buffer.count;
        buffer = buffer.next;
    }
    if do_reset reset(builder);
    return written;
}

// Formatting: print, sprint, tprint and print_to_builder turn values into text
// by walking their Type_Info, so compile-time and native code print the same.

formatInt :: (value: Any, base := 10, minimum_digits := 1, digits_per_comma: u16 = 0,
              comma_string := "", padding: u8 = #char "0") -> FormatInt {
    result: FormatInt;
    result.value = value;
    result.base = base;
    result.minimum_digits = minimum_digits;
    result.digits_per_comma = digits_per_comma;
    result.comma_string = comma_string;
    result.padding = padding;
    return result;
}

formatFloat :: (value: Any, width := -1, trailing_width := -1,
                mode := FormatFloat.Mode.DECIMAL,
                zero_removal := FormatFloat.Zero_Removal.YES) -> FormatFloat {
    result: FormatFloat;
    result.value = value;
    result.width = width;
    result.trailing_width = trailing_width;
    result.zero_removal = zero_removal;
    result.mode = mode;
    return result;
}

formatStruct :: (value: Any, use_long_form_if_more_than_this_many_members := 5,
                 use_newlines_if_long_form := false,
                 separator_between_name_and_value := " = ",
                 short_form_separator_between_fields := ", ",
                 long_form_separator_between_fields := "; ",
                 begin_string := "{", end_string := "}", indentation_width: s32 = 4,
                 draw_type_name := false) -> FormatStruct {
    result: FormatStruct;
    result.value = value;
    result.use_long_form_if_more_than_this_many_members = use_long_form_if_more_than_this_many_members;
    result.separator_between_name_and_value = separator_between_name_and_value;
    result.short_form_separator_between_fields = short_form_separator_between_fields;
    result.long_form_separator_between_fields = long_form_separator_between_fields;
    result.begin_string = begin_string;
    result.end_string = end_string;
    result.indentation_width = indentation_width;
    result.use_newlines_if_long_form = use_newlines_if_long_form;
    result.draw_type_name = draw_type_name;
    return result;
}

#scope_file
print_plain_text :: (text: string) -> bool {
    for text if it == #char "%" return false;
    return true;
}

#scope_export
print :: (format_string: string, args: ..Any, to_standard_error := false) -> bytes_printed: s64 {
    if args.count == 0 && print_plain_text(format_string) {
        if format_string.count <= 0 return 0;
        write_string(format_string, to_standard_error);
        return format_string.count;
    }
    return print_formatted(format_string, ..args, to_standard_error = to_standard_error);
} @PrintLike

#scope_file
print_formatted :: (format_string: string, args: ..Any, to_standard_error := false) -> s64 {
    builder: String_Builder = ---;
    // Only the overflow blocks are private. A user printer may keep its own
    // temporary allocations or reenter print; do not rewind its arena.
    format_into(*builder, format_string, args, true, context.default_allocator);
    return write_builder(*builder, to_standard_error = to_standard_error);
} @PrintLike

#scope_export
print_stack_trace :: (node: *Stack_Trace_Node = context.stack_trace, to_standard_error := false) {
    while node {
        if node.info {
            print("'%' at %:%\n",
                  node.info.name,
                  node.info.location.fully_pathed_filename,
                  node.line_number,
                  to_standard_error = to_standard_error);
        }
        node = node.next;
    }
}

print :: (builder: *String_Builder, format_string: string, args: ..Any) -> bool {
    return print_to_builder(builder, format_string, ..args);
} @PrintLike

sprint :: (format_string: string, args: ..Any) -> string {
    builder: String_Builder = ---;
    defer free_buffers(*builder);
    if !format_into(*builder, format_string, args, true) return "";
    return builder_to_string(*builder);
} @PrintLike

tprint :: (format_string: string, args: ..Any) -> string {
    return format_temporary_string(format_string, args, false);
} @PrintLike @TemporaryStorage

// Format read-only, NUL-terminated text for a synchronous C call. Do not free
// it or retain it across a temporary storage reset or rewind past the result.
// Formatting or allocation failure yields an empty C string, never null.
tprint_c_string :: (format_string: string, args: ..Any) -> *u8 {
    text := format_temporary_string(format_string, args, true);
    if !text.count return "";
    return text.data;
} @PrintLike @TemporaryStorage

#scope_file
format_temporary_string :: (format_string: string, args: []Any, terminate: bool) -> string {
    builder: String_Builder = ---;
    defer free_buffers(*builder);
    if !format_into(*builder, format_string, args, true, temporary_allocator) return "";
    // Include the terminator before flattening to avoid another full copy.
    if terminate && !append_bytes_to_builder(*builder, "\0", 1) return "";
    return builder_to_string(*builder,, allocator = temporary_allocator);
}

#scope_module
// Read the digits after a percent for both Check and the formatter. Zero
// selects sequentially. An out-of-range index must stay out of range.
parse_format_index :: (text: string, cursor: int) -> int, int {
    index := 0;
    while cursor < text.count && is_digit(text[cursor]) {
        digit := cast(int) (text[cursor] - #char "0");
        if index > (S64_MAX - digit) / 10 {
            index = S64_MAX;
        } else {
            index = index * 10 + digit;
        }
        cursor += 1;
    }
    return index, cursor;
}

#scope_export
// `%` and `%0` print the next argument; `%N` selects the Nth (from 1). Letters
// after a slot remain literal text. `%%` consumes two arguments; `\%` prints a percent sign.
print_to_builder :: (builder: *String_Builder, format_string: string, args: ..Any) -> bool {
    return format_into(builder, format_string, args, false);
} @PrintLike

#scope_file
format_into :: (builder: *String_Builder, format_string: string, args: []Any,
                fresh: bool, allocator: Allocator = .{}) -> bool {
    if fresh {
        // Initialize only the header. Built-in appenders write before advancing count.
        memset(builder, 0, size_of(String_Builder) - STRING_BUILDER_BUFFER_SIZE);
        builder.subsequent_buffer_size = -1;
        builder.allocator = allocator;
    }
    next := 0;
    cursor := 0;
    while cursor < format_string.count {
        c := format_string[cursor];
        if c == #char "\\" && cursor + 1 < format_string.count && format_string[cursor + 1] == #char "%" {
            append(builder, #char "%");
            cursor += 2;
            continue;
        }
        if c != #char "%" {
            start := cursor;
            cursor += 1;
            while cursor < format_string.count && format_string[cursor] != #char "%" {
                if format_string[cursor] == #char "\\" && cursor+1 < format_string.count && format_string[cursor+1] == #char "%" break;
                cursor += 1;
            }
            span: string = .{cursor-start, format_string.data+start};
            append(builder, span);
            continue;
        }
        index, end := parse_format_index(format_string, cursor + 1);
        cursor = end;
        if index == 0 {
            index = next;
            next += 1;
        } else {
            index -= 1;
        }
        // A format that names a missing argument prints a marker in its place.
        if index >= args.count {
            if context.print_style.log_runtime_errors {
                log_error("Format string references missing argument %", index + 1);
            }
            append(builder, "%(missing)");
            continue;
        }
        item := args[index];
        // A custom printer can inspect the whole builder, including unused bytes.
        // Only skip zeroing for leaf kinds in print_value (even Type can recurse);
        // earlier allocations or diagnostics may have changed the printer or arguments.
        if fresh && item.type {
            kind := item.type.type;
            if kind != .INTEGER && kind != .FLOAT && kind != .BOOL && kind != .STRING && kind != .ENUM {
                used := 0;
                if builder.initialized used = size_of(String_Builder.Buffer) + get_base_buffer(builder).count;
                memset(builder.initial_bytes.data + used, 0, builder.initial_bytes.count - used);
                fresh = false;
            }
        }
        print_item_to_builder(builder, item);
    }
    // This reports the whole incomplete-output latch, not this call's progress.
    return !builder.failed;
}

#scope_export
// Keep byte callbacks and wider integer calls on the same ASCII rules.
is_space :: (c: u8) -> bool { return is_space(cast(int) c); }
is_space :: (c: int) -> bool { return c == 32 || (c >= 9 && c <= 13); }
is_print :: (c: u8) -> bool { return is_print(cast(int) c); }
is_print :: (c: int) -> bool { return c >= 32 && c <= 126; }
to_upper :: (c: $T) -> T { return ifx c >= 97 && c <= 122 then c-32 else c; }
to_lower :: (c: $T) -> T { return ifx c >= 65 && c <= 90 then c+32 else c; }
clamp :: (value: $T, low: T, high: T) -> T { return ifx value < low then low else ifx value > high then high else value; }
// Round up to a power-of-two alignment.
align_forward :: (value: int, alignment: int) -> int { return (value + (alignment-1)) & ~(alignment-1); }
copy_temporary_string :: (s: string) -> string { return copy_string(s, temporary_allocator); }
compare_apollo_times :: (a: Apollo_Time, b: Apollo_Time) -> s32 { return ifx a < b then -1 else ifx b < a then 1 else 0; }

remember_allocators :: (value: *$T) { bind_inline_allocators(cast(*u8)value, type_info(T), context.allocator); }
#scope_file;
bind_inline_allocators :: (address: *u8, info: *Type_Info, owner: Allocator) {
    if info == type_info(String_Builder) {
        b := cast(*String_Builder)address;
        if b.allocator.proc == null b.allocator = owner;
    } else if info.type == .ARRAY {
        a := cast(*Type_Info_Array)info;
        if a.array_type == .RESIZABLE {
            header := cast(*Resizable_Array)address;
            if header.allocator.proc == null header.allocator = owner;
        } else if a.array_type == .FIXED {
            for i: 0..a.array_count-1 bind_inline_allocators(address+i*a.element_type.runtime_size, a.element_type, owner);
        }
    } else if info.type == .STRUCT {
        record := cast(*Type_Info_Struct)info;
        if record.textual_flags & .UNION return;
        for field: record.members {
            if (field.flags & (.CONSTANT | .IMPORTED | .OVERLAY)) != 0 continue;
            bind_inline_allocators(address+field.offset_in_bytes, field.type, owner);
        }
    }
}
#scope_export;

is_digit :: (c: u8) -> bool {
    return is_digit(cast(int) c);
}

is_digit :: (c: int) -> bool {
    return c >= #char "0" && c <= #char "9";
}

is_alpha :: (c: u8) -> bool { return is_alpha(cast(int) c); }
is_alpha :: (c: int) -> bool {
    return (c >= #char "A" && c <= #char "Z") || (c >= #char "a" && c <= #char "z");
}

is_alnum :: (c: u8) -> bool { return is_alnum(cast(int) c); }

// Jai includes underscore along with ASCII letters and digits.
is_alnum :: (c: int) -> bool {
    return is_alpha(c) || is_digit(c) || c == #char "_";
}

print_item_to_builder :: (builder: *String_Builder, item: Any, inside_struct_or_array := false,
                          may_be_uninitialized := false) {
    if may_be_uninitialized { append(builder, "(uninitialized)"); return; }
    print_value(builder, item, 0, inside_struct_or_array);
}

print_value :: (builder: *String_Builder, item: Any, depth: s64, inside_struct_or_array: bool) {
    info := item.type;
    if !info {
        append(builder, "(zero-initialized Any)");
        return;
    }
    data := item.value_pointer;
    // A void marker needs no payload, even when borrowed through a null *void.
    if !data && info.type != .VOID { append(builder, "(null value)"); return; }
    if info.type == {
        case .INTEGER;
            style := *context.print_style.default_format_int;
            print_integer_value(builder, item, style.base, style.minimum_digits,
                                style.digits_per_comma, style.comma_string, style.padding);
        case .FLOAT;
            print_float_value(builder, item, *context.print_style.default_format_float);
        case .BOOL;
            append(builder, ifx (cast(*bool) data).* then "true" else "false");
        case .STRING;
            text := (cast(*string) data).*;
            if !inside_struct_or_array {
                append(builder, text);
            } else {
                append(builder, #char "\"");
                // Escape newlines but leave tabs intact.
                for 0..text.count-1 {
                    if text[it] == #char "\n" append(builder, "\\n");
                    else append(builder, text[it]);
                }
                append(builder, #char "\"");
            }
        case .POINTER;
            if try_custom_printer(builder, item) return;
            #through;
        case .PROCEDURE;
            address := (cast(*u64) data).*;
            if address == 0 {
                append(builder, "null");
            } else {
                format := *context.print_style.default_format_absolute_pointer;
                procedure := info.type == .PROCEDURE;
                if procedure append(builder, "procedure 0x");
                print_unsigned(builder, address, 0, ifx procedure then 16 else format.base,
                               format.minimum_digits, format.digits_per_comma, format.comma_string, format.padding);
            }
        case .VOID;
            append(builder, "void");
        case .ENUM;
            print_enum(builder, item);
        case .STRUCT;
            if try_custom_printer(builder, item) return;
            // A nested formatter is data, not a request to change its container's style.
            if !inside_struct_or_array {
                if info == type_info(FormatInt) {
                    format := cast(*FormatInt) data;
                    print_integer_value(builder, format.value, format.base, format.minimum_digits,
                                        format.digits_per_comma, format.comma_string, format.padding);
                    return;
                }
                if info == type_info(FormatFloat) {
                    format := cast(*FormatFloat) data;
                    print_float_value(builder, format.value, format);
                    return;
                }
                if info == type_info(FormatStruct) {
                    format := cast(*FormatStruct) data;
                    value := format.value;
                    if value.type && value.type.type == .POINTER && value.value_pointer {
                        pointee := pointed_struct(value.type);
                        if pointee {
                            value.type = pointee;
                            value.value_pointer = (cast(**void) value.value_pointer).*;
                        }
                    }
                    print_struct(builder, value, format, depth);
                    return;
                }
                if info == type_info(FormatArray) {
                    format := cast(*FormatArray) data;
                    print_array(builder, format.value, format, depth);
                    return;
                }
            }
            print_struct(builder, item, *context.print_style.default_format_struct, depth);
        case .ARRAY;
            print_array(builder, item, *context.print_style.default_format_array, depth);
        case .ANY;
            print_value(builder, (cast(*Any) data).*, depth, inside_struct_or_array);
        case .TYPE;
            print_type_to_builder(builder, (cast(**Type_Info) data).*);
        case .VARIANT;
            if try_custom_printer(builder, item) return;
            underlying: Any;
            underlying.type = (cast(*Type_Info_Variant) info).variant_of;
            underlying.value_pointer = data;
            print_value(builder, underlying, depth, inside_struct_or_array);
        case;
            append(builder, "(unprintable)");
    }
}

#scope_file
pointed_struct :: (info: *Type_Info) -> *Type_Info {
    member := (cast(*Type_Info_Pointer) info).pointer_to;
    if member && member.type == .STRUCT return member;
    return null;
}

try_custom_printer :: (builder: *String_Builder, item: Any) -> bool {
    printer := context.print_style.struct_printer;
    if !printer return false;
    if item.type.type == .POINTER && !pointed_struct(item.type) return false;
    return printer(builder, item, context.print_style.struct_printer_data);
}

// A nested value exposes its container's traversal state to printers
// and restores the caller's state after that value is rendered.
print_nested_value :: (builder: *String_Builder, item: Any, depth: s64) {
    previous_state_flags := context.print_style.state_flags;
    context.print_style.state_flags |= .INSIDE_DATA_STRUCTURE_PRINTING;
    defer context.print_style.state_flags = previous_state_flags;
    print_value(builder, item, depth, true);
}

#scope_file
// A numeric format chooses the presentation explicitly. Peel distinct and
// isa wrappers without changing the descriptor used by custom printers.
formatted_number_type :: (item: Any) -> *Type_Info {
    if !item.value_pointer return null;
    info := item.type;
    while info && info.type == .VARIANT {
        info = (cast(*Type_Info_Variant) info).variant_of;
    }
    return info;
}

// A signed or unsigned integer of any width, read through its Type_Info.
// Base 10 prints a negative value as `-` and its magnitude; any other base
// prints the current two's-complement representation.
print_integer_value :: (builder: *String_Builder, item: Any, base: s64, minimum_digits: s64,
                        digits_per_comma: u16, comma_string: string, padding: u8) {
    info_base := formatted_number_type(item);
    if !info_base { append(builder, "(not an integer)"); return; }
    data := item.value_pointer;
    low, high: u64;
    signed := false;
    size: s64 = 16;
    if info_base == type_info(S128) {
        // formatInt accepts Basic's signed 128-bit record as an
        // integer value while ordinary record printing keeps its struct form.
        value := cast(*S128) data;
        low = value.low;
        high = cast,no_check(u64) value.high;
        signed = true;
    } else if info_base == type_info(U128) {
        // formatInt accepts Basic's unsigned 128-bit record.
        value := cast(*U128) data;
        low = value.low;
        high = value.high;
    } else {
        info := cast(*Type_Info_Integer) info_base;
        if info.type == .ENUM {
            info = cast(*Type_Info_Integer) (cast(*Type_Info_Enum) info_base).internal_type;
        } else if info.type != .INTEGER {
            append(builder, "(not an integer)");
            return;
        }
        signed = info.signed;
        size = info.runtime_size;
        if size == {
            case 1; low = (cast(*u8) data).*;
            case 2; low = (cast(*u16) data).*;
            case 4; low = (cast(*u32) data).*;
            case 8; low = (cast(*u64) data).*;
            case;
                low  = (cast(*u64) data).*;
                high = (cast(*u64) data + 1).*;
        }
        if signed && size < 16 {
            bits := size * 8;
            if bits < 64 && (low >> (bits - 1)) & 1 low |= ~((cast(u64) 1 << bits) - 1);
            if low >> 63 high = ~cast(u64) 0;
        }
    }
    if signed && high >> 63 {
        if base == 10 || base < 2 || base > 36 {
            append(builder, #char "-");
            // Negate high:low; the carry out of the low half happens exactly
            // when it is zero, which is also when `~low + 1` would overflow.
            if low == 0 {
                high = ~high + 1;
            } else {
                low = ~low + 1;
                high = ~high;
            }
        } else if size < 16 {
            high = 0;
        }
    }
    print_unsigned(builder, low, high, base, minimum_digits, digits_per_comma, comma_string, padding);
}

#scope_export
print_integer :: (builder: *String_Builder, format: FormatInt) {
    print_integer_value(builder, format.value, format.base, format.minimum_digits,
                        format.digits_per_comma, format.comma_string, format.padding);
}

// The 128-bit value `high:low`, padded on the left with `padding` to at least
// `minimum_digits` digits.
// Grouping includes padding digits.
print_unsigned :: (builder: *String_Builder, low: u64, high: u64, base: s64, minimum_digits: s64,
                   digits_per_comma: u16, comma_string: string, padding: u8) {
    DIGITS :: "0123456789abcdefghijklmnopqrstuvwxyz";
    radix: u64 = xx (ifx base >= 2 && base <= 36 then base else 10);
    digits: [128] u8;
    count := 0;
    while true {
        digit: u64;
        if high {
            // Long division of high:low by the radix (at most 36), 32 bits
            // at a time so no intermediate exceeds 64 bits.
            remainder := high % radix;
            high /= radix;
            middle := (remainder << 32) | (low >> 32);
            remainder = middle % radix;
            bottom := (remainder << 32) | (low & 0xffff_ffff);
            low = ((middle / radix) << 32) | (bottom / radix);
            digit = bottom % radix;
        } else if radix == 10 {
            digit = low % 10;
            low /= 10;
        } else {
            digit = low % radix;
            low /= radix;
        }
        digits[127-count] = DIGITS[digit];
        count += 1;
        if low == 0 && high == 0 break;
    }
    total := ifx minimum_digits > count then minimum_digits else count;
    commas := digits_per_comma > 0 && comma_string.count > 0;
    if !commas {
        for 1..total-count append(builder, padding);
        span: string = .{count, digits.data + (128-count)};
        append(builder, span);
        return;
    }
    for < index: 0..total-1 {
        append(builder, ifx index < count then digits[127-index] else padding);
        if commas && index > 0 && index % digits_per_comma == 0 append(builder, comma_string);
    }
}

// Double-double scaling retains 18–19 significant digits, including for
// DECIMAL's integer part.
// DECIMAL and SCIENTIFIC count fractional places; SHORTEST uses %g-style
// significant digits and notation selection, not shortest-round-trip output.
// Negative trailing_width selects six. Zero removal preserves alignment by
// reducing left padding and, for explicit trailing_width, adding final blanks.
#scope_file
print_float_value :: (builder: *String_Builder, item: Any, format: *FormatFloat) {
    info := formatted_number_type(item);
    value: float64;
    if info == type_info(float32) {
        value = (cast(*float32) item.value_pointer).*;
    } else if info == type_info(float64) {
        value = (cast(*float64) item.value_pointer).*;
    } else {
        append(builder, "(not a float)");
        return;
    }
    precision := format.trailing_width;
    shortest := format.mode == .SHORTEST;
    remove_zeros := shortest || format.zero_removal != .NO;
    blank_zeros := !shortest && remove_zeros && precision >= 0;
    if precision < 0 {
        precision = 6;
    }

    mode := format.mode;
    if shortest && precision == 0 precision = 1;
    digit_precision := ifx shortest then precision - 1 else precision;
    digits := float_to_digits(value, digit_precision, mode != .DECIMAL);
    if shortest && !digits.special {
        while digits.count > 1 && digits.digits[digits.count - 1] == #char "0" {
            digits.count -= 1;
        }
        if digits.point <= -4 || digits.point > precision {
            mode = .SCIENTIFIC;
            precision = digits.count - 1;
        } else {
            mode = .DECIMAL;
            precision = max(0, digits.count - digits.point);
        }
    }

    // The rendering is sign, body, `zeros` more zeros past the digits the
    // body holds, then the exponent.
    body: Float_Body;
    zeros := 0;
    exponent: [5] u8;
    exponent_length := 0;
    fraction_start := -1;
    if digits.special {
        for 0..digits.special.count-1 put(*body, digits.special[it]);
    } else if mode == .SCIENTIFIC {
        put(*body, digits.digits[0]);
        if precision {
            put(*body, format.decimal_separator_character);
            fraction_start = body.count;
        }
        count := digits.count;
        if count - 1 > precision count = precision + 1;
        for 1..count-1 put(*body, digits.digits[it]);
        zeros = precision - (count - 1);
        power := digits.point - 1;
        exponent[0] = format.exponent_character;
        exponent[1] = ifx power < 0 then #char "-" else #char "+";
        if power < 0 power = -power;
        exponent_length = ifx power >= 100 then 5 else 4;
        for < index: 2..exponent_length-1 {
            exponent[index] = cast(u8) (#char "0" + power % 10);
            power /= 10;
        }
    } else {
        point := digits.point;
        count := digits.count;
        if point <= 0 {
            put(*body, #char "0");
            if precision {
                put(*body, format.decimal_separator_character);
                fraction_start = body.count;
            }
            leading := -point;
            if leading > precision leading = precision;
            for 1..leading put(*body, #char "0");
            if count + leading > precision count = precision - leading;
            for 0..count-1 put(*body, digits.digits[it]);
            zeros = precision - (leading + count);
        } else if point >= count {
            for 0..point-1 {
                put(*body, ifx it < count then digits.digits[it] else #char "0");
            }
            if precision {
                put(*body, format.decimal_separator_character);
                fraction_start = body.count;
                zeros = precision;
            }
        } else {
            for 0..point-1 put(*body, digits.digits[it]);
            if precision {
                put(*body, format.decimal_separator_character);
                fraction_start = body.count;
            }
            if count - point > precision count = precision + point;
            for point..count-1 put(*body, digits.digits[it]);
            zeros = precision - (count - point);
        }
    }

    integer_count := body.count;
    if fraction_start >= 0 integer_count = fraction_start - 1;
    grouping_count := 0;
    if format.thousand_separators && integer_count > 3 {
        grouping_count = (integer_count - 1) / 3;
    }

    // A negative sign takes precedence over PLUS/SPACE, including
    // for negative zero, and occupies the same width column as a prefix.
    positive_prefix: u8;
    if !digits.negative {
        if format.positive_number_prefix == .PLUS positive_prefix = #char "+";
        if format.positive_number_prefix == .SPACE positive_prefix = #char " ";
    }
    prefix_width := ifx digits.negative || positive_prefix then 1 else 0;

    removed := 0;
    if remove_zeros && fraction_start >= 0 {
        removed = zeros;
        zeros = 0;
        while body.count > fraction_start && body.bytes[body.count - 1] == #char "0" {
            body.count -= 1;
            removed += 1;
        }
        if body.count == fraction_start {
            if !shortest && format.zero_removal == .ONE_ZERO_AFTER_DECIMAL {
                zeros = 1;
                removed -= 1;
            } else {
                body.count -= 1;
                removed += 1;
            }
        }
    }
    padding := format.width - prefix_width
        - (body.count + grouping_count + zeros + exponent_length);
    if padding > removed padding -= removed;
    else padding = 0;
    for 1..padding append(builder, #char " ");
    if digits.negative append(builder, #char "-");
    else if positive_prefix append(builder, positive_prefix);

    rendered: string;
    rendered.data = body.bytes.data;
    rendered.count = body.count;
    if grouping_count {
        for index: 0..rendered.count-1 {
            if index > 0 && index < integer_count && (integer_count - index) % 3 == 0 {
                append(builder, format.thousand_separator_character);
            }
            append(builder, rendered[index]);
        }
    } else {
        append(builder, rendered);
    }
    for 1..zeros append(builder, #char "0");
    for 0..exponent_length-1 append(builder, exponent[it]);
    if blank_zeros for 1..removed append(builder, #char " ");
}

#scope_export
print_float :: (builder: *String_Builder, format: FormatFloat) {
    print_float_value(builder, format.value, *format);
}

#scope_file
integer_word :: (data: *void, info: *Type_Info_Integer) -> s64 {
    size := info.runtime_size;
    if info.signed {
        if size == 1 return cast(s64) (cast(*s8) data).*;
        if size == 2 return cast(s64) (cast(*s16) data).*;
        if size == 4 return cast(s64) (cast(*s32) data).*;
    } else {
        if size == 1 return cast(s64) (cast(*u8) data).*;
        if size == 2 return cast(s64) (cast(*u16) data).*;
        if size == 4 return cast(s64) (cast(*u32) data).*;
    }
    return (cast(*s64) data).*;
}

#scope_export
print_enum :: (builder: *String_Builder, item: Any) {
    info := cast(*Type_Info_Enum) item.type;
    size := info.internal_type.runtime_size;
    flags := (info.enum_type_flags & .FLAGS) != 0;
    if size == 16 {
        // Reflection stores member values in s64. Do not compare a
        // 128-bit value with a potentially truncated reflected member.
        if flags {
            bits := (cast(*u128) item.value_pointer).*;
            print_unsigned(builder, cast,trunc(u64) bits, cast(u64) (bits >> 64), 10, 1, 0, "", #char "0");
        } else {
            print_integer_value(builder, item, 10, 1, 0, "", #char "0");
        }
        return;
    }
    raw := integer_word(item.value_pointer, info.internal_type);
    for info.values {
        if it == raw && info.names[it_index] != "_" {
            append(builder, info.names[it_index]);
            return;
        }
    }
    if !flags {
        print_integer_value(builder, item, 10, 1, 0, "", #char "0");
        return;
    }
    first := true;
    remainder := raw;
    for info.values {
        if it != 0 && (remainder & it) == it && info.names[it_index] != "_" {
            if !first append(builder, " | ");
            append(builder, info.names[it_index]);
            first = false;
            remainder &= ~it;
        }
    }
    if remainder != 0 || first {
        if !first append(builder, " | ");
        bits := cast,no_check(u64) remainder;
        // Discard sign-extension bits introduced by integer_word.
        if size < 8 bits &= (cast(u64) 1 << (size * 8)) - 1;
        print_unsigned(builder, bits, 0, 10, 1, 0, "", #char "0");
    }
}

// Only the tag and the selected payload of a tagged union contain values
// of the declared member types. Inactive descriptors may overlap raw bytes.
#scope_file
active_union_member :: (info: *Type_Info_Struct, data: *void) -> s64 {
    if info.members.count == 0 return -1;
    tag := info.members[0];
    address := cast(*u8) data + tag.offset_in_bytes;
    tag_info := tag.type;
    if tag_info.type == .ENUM tag_info = (cast(*Type_Info_Enum) tag_info).internal_type;
    word: u64;
    if tag_info.type == .TYPE {
        word = cast(u64) (cast(**Type_Info) address).*;
    } else if tag_info.type == .INTEGER && tag_info.runtime_size <= 8 {
        word = cast,no_check(u64) integer_word(address, cast(*Type_Info_Integer) tag_info);
    } else return -1;
    for info.tagged_union_bindings {
        if it.constant_value == word return cast(s64) it.member_index;
    }
    return -1;
}

// Keep layout selection and rendering on the same set of values. A
// zero-byte marker contributes neither a field label nor a separator.
printable_member :: inline (member: *Type_Info_Struct_Member) -> bool {
    if member.flags & (.CONSTANT | .IMPORTED) return false;
    return member.type == null || member.type.runtime_size != 0;
}

print_struct_type :: (builder: *String_Builder, info: *Type_Info_Struct) {
    name := info.name;
    if !name name = ifx info.textual_flags & .UNION then "(anonymous union)" else "(anonymous struct)";
    append(builder, name);
    if !info.polymorph_source_struct return;

    append(builder, "(");
    for param: info.specified_parameters {
        if it_index append(builder, ", ");
        append(builder, param.name);
        append(builder, "=");
        offset := param.offset_into_constant_storage;
        if offset < 0 continue;
        value := Any.{param.type, info.constant_storage.data + offset};
        print_item_to_builder(builder, value, inside_struct_or_array = true);
    }
    append(builder, ")");
}

#scope_export
print_struct :: (builder: *String_Builder, item: Any, format: *FormatStruct, depth: s64) {
    if item.type == null || item.type.type != .STRUCT || item.value_pointer == null { append(builder, "(not a struct)"); return; }

    info := cast(*Type_Info_Struct) item.type;
    tagged_union := (info.textual_flags & .UNION_IS_TAGGED) != 0;
    if !tagged_union && (info.textual_flags & .UNION) != 0 { append(builder, "(untagged union)"); return; }
    active_index := ifx tagged_union then active_union_member(info, item.value_pointer) else -1;
    if format.draw_type_name append(builder, info.name);
    append(builder, format.begin_string);

    printed := 0;
    member_count := 0;
    for * member: info.members {
        if tagged_union && it_index != 0 && it_index != active_index continue;
        if !printable_member(member) continue;
        member_count += 1;
    }
    long_form := format.use_long_form_if_more_than_this_many_members < 0 ||
                 member_count > format.use_long_form_if_more_than_this_many_members;
    if long_form && format.use_newlines_if_long_form append(builder, #char "\n");

    context.print_style.indentation_depth += 1;
    for * member: info.members {
        if tagged_union && it_index != 0 && it_index != active_index continue;
        if !printable_member(member) continue;
        if long_form {
            if format.use_newlines_if_long_form append_indentation(builder, format);
            append(builder, member.name);
            append(builder, format.separator_between_name_and_value);
        } else if printed {
            append(builder, format.short_form_separator_between_fields);
        }
        field: Any;
        field.type = member.type;
        field.value_pointer = cast(*u8) item.value_pointer + member.offset_in_bytes;
        print_nested_value(builder, field, depth + 1);
        if long_form {
            append(builder, format.long_form_separator_between_fields);
            if format.use_newlines_if_long_form append(builder, #char "\n");
        }
        printed += 1;
    }

    context.print_style.indentation_depth -= 1;
    if long_form && format.use_newlines_if_long_form && printed {
        append_indentation(builder, format);
    }
    append(builder, format.end_string);
}

append_indentation :: (builder: *String_Builder, format: *FormatStruct) {
    for 1..context.print_style.indentation_depth * format.indentation_width {
        append(builder, #char " ");
    }
}

print_array :: (builder: *String_Builder, item: Any, format: *FormatArray, depth: s64) {
    if item.type == null || item.type.type != .ARRAY || item.value_pointer == null { append(builder, "(not an array)"); return; }
    info := cast(*Type_Info_Array) item.type;
    data: *u8;
    count: s64;
    if info.array_type == .FIXED {
        data = item.value_pointer;
        count = info.array_count;
    } else {
        view := cast(*[] u8) item.value_pointer;
        data = view.data;
        count = view.count;
    }
    append(builder, format.begin_string);
    stride := info.element_type.runtime_size;
    for index: 0..count-1 {
        if format.stop_printing_after_this_many_elements >= 0 &&
           index >= format.stop_printing_after_this_many_elements {
            append(builder, format.printing_stopped_early_string);
            break;
        }
        if index append(builder, format.separator);
        element: Any;
        element.type = info.element_type;
        element.value_pointer = data + index * stride;
        print_nested_value(builder, element, depth + 1);
    }
    if count && format.draw_separator_after_last_element append(builder, format.separator);
    append(builder, format.end_string);
}

type_to_string :: (type: Type) -> string {
    return type_to_string(cast(*Type_Info) type);
}

type_to_string :: (info: *Type_Info) -> string {
    builder: String_Builder;
    defer free_buffers(*builder);
    print_type_to_builder(*builder, info);
    if builder.failed return "";
    return builder_to_string(*builder);
}

// Type spellings follow their current Type_Info representation.
print_type_to_builder :: (builder: *String_Builder, info: *Type_Info) {
    if !info {
        append(builder, "(null)");
        return;
    }
    if info.type == {
        case .STRUCT;
            print_struct_type(builder, cast(*Type_Info_Struct) info);
        case .POINTER;
            append(builder, "*");
            print_type_to_builder(builder, (cast(*Type_Info_Pointer) info).pointer_to);
        case .ARRAY;
            info_array := cast(*Type_Info_Array) info;
            if info_array.array_type == {
                case .FIXED;
                    append(builder, "[");
                    print_unsigned(builder, xx info_array.array_count, 0, 10, 1, 0, "", #char "0");
                    append(builder, "]");
                case .VIEW;      append(builder, "[]");
                case .RESIZABLE; append(builder, "[..]");
            }
            append(builder, " ");
            print_type_to_builder(builder, info_array.element_type);
        case .TYPE;
            append(builder, "Type");
        case .ENUM;
            info_enum := cast(*Type_Info_Enum) info;
            if info_enum.name append(builder, info_enum.name);
            else append(builder, "(anonymous enum)");
        case .STRING;
            append(builder, "string");
        case .PROCEDURE;
            info_procedure := cast(*Type_Info_Procedure) info;
            append(builder, "procedure (");
            for info_procedure.argument_types {
                if it_index append(builder, ", ");
                print_type_to_builder(builder, it);
            }
            append(builder, ")");
            returns := info_procedure.return_types;
            if returns.count {
                append(builder, " -> ");
                if returns.count > 1 append(builder, "(");
                for returns {
                    if it_index append(builder, ", ");
                    print_type_to_builder(builder, it);
                }
                if returns.count > 1 append(builder, ")");
            }
            flags := info_procedure.procedure_flags;
            if flags & .IS_ELSEWHERE         append(builder, " #elsewhere");
            if flags & .IS_COMPILE_TIME_ONLY append(builder, " #compiler");
            if flags & .IS_C_CALL            append(builder, " #c_call");
            if flags & .IS_INTRINSIC         append(builder, " #intrinsic");
        case .CODE;
            append(builder, "Code");
        case .VARIANT;
            info_variant := cast(*Type_Info_Variant) info;
            if info_variant.name {
                append(builder, info_variant.name);
            } else {
                append(builder, "#type");
                if info_variant.variant_flags & .DISTINCT append(builder, ",distinct");
                if info_variant.variant_flags & .ISA      append(builder, ",isa");
                append(builder, " ");
                print_type_to_builder(builder, info_variant.variant_of);
            }
        case .POLYMORPHIC_VARIABLE;
            append(builder, "$");
        case .ANY;
            append(builder, "Any");
        case .INTEGER;
            append(builder, ifx (cast(*Type_Info_Integer) info).signed then "s" else "u");
            print_unsigned(builder, xx (info.runtime_size * 8), 0, 10, 1, 0, "", #char "0");
        case .FLOAT;
            append(builder, ifx info.runtime_size == 4 then "float32" else "float64");
        case .BOOL;
            append(builder, "bool");
        case .VOID;
            append(builder, "void");
        case;
            append(builder, "(some type)");
    }
}

#scope_module

#if OS != .WASM {
    init_monotonic_nanoseconds: s64;
}

#scope_file

libc :: #system_library "libc";

#if OS == .WASM {
    host_exit :: (status: s32) #foreign libc "exit";
    wasm_exit :: (status: s32) #foreign "exit";
}

Platform :: #import,file "../Platform/module.jai";

// Only the selected stage enters the native operation. Keep SDK records and
// errors in that operation, not in values crossing the public interface.
#if OS == .WINDOWS || Platform.HOST_OS == .WINDOWS {
    #load "windows.jai";
}

native_current_time_consensus :: inline ($host: bool) -> Apollo_Time #no_context {
    #if (host && Platform.HOST_OS == .WINDOWS) || (!host && OS == .WINDOWS) {
        return windows_current_time_consensus();
    } else {
        #if host {
            POSIX :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
        } else {
            POSIX :: #import "POSIX";
        }
        now: POSIX.timespec;
        POSIX.clock_gettime(.CLOCK_REALTIME, *now);
        return apollo_from_scaled(now.tv_sec * 1000000000 + now.tv_nsec + APOLLO_EPOCH_UNIX_SECONDS * 1000000000, 1000000);
    }
}

#if OS != .WASM {
    monotonic_nanoseconds :: inline () -> s64 #no_context {
        #if Platform.IS_CROSS {
            if #compile_time {
                return native_monotonic_nanoseconds(true);
            } else {
                return native_monotonic_nanoseconds(false);
            }
        } else {
            return native_monotonic_nanoseconds(false);
        }
    }
}

native_monotonic_nanoseconds :: inline ($host: bool) -> s64 #no_context {
    #if (host && Platform.HOST_OS == .WINDOWS) || (!host && OS == .WINDOWS) {
        return windows_monotonic_nanoseconds();
    } else {
        #if host {
            POSIX :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
        } else {
            POSIX :: #import "POSIX";
        }
        now: POSIX.timespec;
        POSIX.clock_gettime(.CLOCK_MONOTONIC, *now);
        return now.tv_sec * 1000000000 + now.tv_nsec;
    }
}

native_sleep_milliseconds :: inline ($host: bool, milliseconds: s64) #no_context {
    #if (host && Platform.HOST_OS == .WINDOWS) || (!host && OS == .WINDOWS) {
        windows_sleep_milliseconds(milliseconds);
    } else {
        #if host {
            POSIX :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
        } else {
            POSIX :: #import "POSIX";
        }
        if milliseconds <= 0 return;
        request: POSIX.timespec;
        request.tv_sec = milliseconds / 1000;
        request.tv_nsec = (milliseconds % 1000) * 1000000;
        remaining: POSIX.timespec;
        while POSIX.nanosleep(*request, *remaining) != 0 && POSIX.errno() == POSIX.EINTR {
            request = remaining;
        }
    }
}

native_set_working_directory :: inline ($host: bool, path: string) -> bool {
    #if (host && Platform.HOST_OS == .WINDOWS) || (!host && OS == .WINDOWS) {
        return windows_set_working_directory(path);
    } else {
        #if host {
            POSIX :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
        } else {
            POSIX :: #import "POSIX";
        }
        for path if it == 0 {
            POSIX.__errno_location().* = POSIX.EINVAL;
            return false;
        }
        directory := alloc_string(path.count + 1);
        if directory.data == null {
            POSIX.__errno_location().* = POSIX.ENOMEM;
            return false;
        }
        for value, index: path directory[index] = value;
        directory[path.count] = 0;
        changed := POSIX.chdir(directory.data) == 0;
        error := POSIX.errno();
        free(directory.data);
        if !changed POSIX.__errno_location().* = error;
        return changed;
    }
}

native_get_working_directory :: inline ($host: bool) -> string {
    #if (host && Platform.HOST_OS == .WINDOWS) || (!host && OS == .WINDOWS) {
        return windows_get_working_directory();
    } else {
        #if host {
            POSIX :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
        } else {
            POSIX :: #import "POSIX";
        }
        capacity := 256;
        while true {
            buffer := cast(*u8) alloc(capacity);
            if buffer == null {
                POSIX.__errno_location().* = POSIX.ENOMEM;
                return "";
            }
            if POSIX.getcwd(buffer, xx capacity) != null return to_string(buffer);
            error := POSIX.errno();
            free(buffer);
            if error != POSIX.ERANGE {
                POSIX.__errno_location().* = error;
                return "";
            }
            capacity *= 2;
        }
    }
}

local_calendar_to_apollo :: inline (calendar: Calendar) -> Apollo_Time {
    #if Platform.IS_CROSS {
        if #compile_time {
            return native_local_calendar_to_apollo(true, calendar);
        } else {
            return native_local_calendar_to_apollo(false, calendar);
        }
    } else {
        return native_local_calendar_to_apollo(false, calendar);
    }
}

native_local_calendar_to_apollo :: inline ($host: bool, calendar: Calendar) -> Apollo_Time {
    #if (host && Platform.HOST_OS == .WINDOWS) || (!host && OS == .WINDOWS) {
        utc := windows_convert_zone(calendar, .UTC);
        if !utc.year return APOLLO_TIME_INVALID;
        return calendar_to_apollo(utc);
    } else #if !host && OS == .WASM {
        no_local_timezone :: () #no_context #intrinsic "llvm.trap";
        no_local_timezone();
        return .{};
    } else {
        #if host {
            POSIX :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
        } else {
            POSIX :: #import "POSIX";
        }
        if calendar.year < S32_MIN + 1900 return .{};
        broken: POSIX.tm;
        broken.tm_year = calendar.year - 1900;
        broken.tm_mon = calendar.month_starting_at_0;
        broken.tm_mday = calendar.day_of_month_starting_at_0 + 1;
        broken.tm_hour = calendar.hour;
        broken.tm_min = calendar.minute;
        broken.tm_sec = calendar.second;
        broken.tm_isdst = -1;
        unix := POSIX.mktime(*broken);
        return seconds_to_apollo(unix+APOLLO_EPOCH_UNIX_SECONDS) + milliseconds_to_apollo(calendar.millisecond);
    }
}

local_calendar :: inline (seconds: s64, milliseconds: s64) -> Calendar {
    #if Platform.IS_CROSS {
        if #compile_time {
            return native_local_calendar(true, seconds, milliseconds);
        } else {
            return native_local_calendar(false, seconds, milliseconds);
        }
    } else {
        return native_local_calendar(false, seconds, milliseconds);
    }
}

native_local_calendar :: inline ($host: bool, seconds: s64, milliseconds: s64) -> Calendar {
    #if (host && Platform.HOST_OS == .WINDOWS) || (!host && OS == .WINDOWS) {
        return civil_calendar(seconds, milliseconds, true);
    } else #if !host && OS == .WASM {
        no_local_timezone :: () #no_context #intrinsic "llvm.trap";
        no_local_timezone();
        return .{};
    } else {
        #if host {
            POSIX :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
        } else {
            POSIX :: #import "POSIX";
        }
        local: Calendar;
        local.time_zone = .LOCAL;
        broken: POSIX.tm;
        if POSIX.localtime_r(*seconds, *broken) == null return local;
        if broken.tm_year > S32_MAX-1900 return local;
        local.year = broken.tm_year + 1900;
        local.month_starting_at_0 = broken.tm_mon;
        local.day_of_month_starting_at_0 = broken.tm_mday - 1;
        local.day_of_week_starting_at_0 = broken.tm_wday;
        local.hour = broken.tm_hour;
        local.minute = broken.tm_min;
        local.second = broken.tm_sec;
        local.millisecond = cast(s32) milliseconds;
        return local;
    }
}

// Largest finite float64 body: 309 integer digits, or 323 leading fraction
// zeros and 19 significant digits.
Float_Body :: struct {
    bytes: [512] u8;
    count: s64;
}

put :: (body: *Float_Body, byte: u8) {
    body.bytes[body.count] = byte;
    body.count += 1;
}

// Produce up to 19 significant decimal digits from a double-double product
// with a power of ten, rounded to `fraction_digits` places after the point (or
// after the first digit when `significant`), with runs of trailing zeros
// dropped. `point` counts the digits before the decimal point.
Float_Digits :: struct {
    digits: [20] u8;
    count: s64;
    point: s64;
    negative: bool;
    special: string;
}

float_to_digits :: (value: float64, fraction_digits: s64, significant: bool) -> Float_Digits {
    result: Float_Digits;
    bits := (cast(*u64) *value).*;
    biased := cast(s64) ((bits >> 52) & 2047);
    result.negative = (bits >> 63) != 0;
    magnitude := ifx result.negative then -value else value;
    if biased == 2047 {
        result.special = ifx bits & ((cast(u64) 1 << 52) - 1) then "NaN" else "Inf";
        return result;
    }
    if biased == 0 {
        if (bits & 0x7fff_ffff_ffff_ffff) == 0 {
            result.digits[0] = #char "0";
            result.count = 1;
            result.point = 1;
            return result;
        }
        // A subnormal: the exponent its leading set bit would have.
        leading: u64 = cast(u64) 1 << 51;
        while (bits & leading) == 0 {
            biased -= 1;
            leading >>= 1;
        }
    }

    // A log10 estimate that hits or undershoots by one for every exponent.
    tens := biased - 1023;
    tens = ifx tens < 0 then (tens * 617) / 2048 else (tens * 1233) / 4096 + 1;
    number := cast(u64) double_double_to_s64(raise_to_power10(magnitude, 18 - tens));
    if number >= 1_000_000_000_000_000_000 tens += 1;

    // Round in integers. A negative place count means the value is below a
    // tenth of the last place, and 24 or more lies past the 19 digits held;
    // neither rounds.
    places := ifx significant then fraction_digits + 1 else tens + fraction_digits;
    if places >= 0 && places < 24 {
        width := 1;
        limit: u64 = 10;
        while width < 19 && number >= limit {
            width += 1;
            limit *= 10;
        }
        if places < width {
            unit: u64 = 1;
            for 1..width-places unit *= 10;
            number += unit / 2;
            if number >= limit tens += 1;
            number /= unit;
        }
    }

    if number {
        short := true;
        while number > 0xffff_ffff {
            if number % 1000 {
                short = false;
                break;
            }
            number /= 1000;
        }
        if short while number % 1000 == 0 number /= 1000;
    }

    count := 0;
    remaining := number;
    while remaining {
        count += 1;
        remaining /= 10;
    }
    for < index: 0..count-1 {
        result.digits[index] = cast(u8) (#char "0" + number % 10);
        number /= 10;
    }
    result.count = count;
    result.point = tens;
    return result;
}

// A float64 carried with the rounding error of the operation that made it:
// the unevaluated sum high + low.
Double_Double :: struct {
    high: float64;
    low: float64;
}

// `value` times 10^`power`, for powers from -323 to 350: at most three
// double-double products with the tables below. stb special-cases powers 0
// to 22 as one product, which is what this computes for them anyway.
raise_to_power10 :: (value: float64, power: s64) -> Double_Double {
    magnitude := ifx power < 0 then -power else power;
    top := (magnitude * 0x2c9) >> 14;
    if top > 13 top = 13;
    bottom := magnitude - top * 23;
    product: Double_Double;
    product.high = value;
    if power < 0 {
        if bottom {
            bottom -= 1;
            product = double_double_multiply(value, POWER_NEGATIVE_BOTTOM[bottom]);
            product.low += value * POWER_NEGATIVE_BOTTOM_ERROR[bottom];
        }
        if top {
            product = double_double_renormalize(product);
            top -= 1;
            scaled := double_double_multiply(product.high, POWER_NEGATIVE_TOP[top]);
            scaled.low += product.high * POWER_NEGATIVE_TOP_ERROR[top] + product.low * POWER_NEGATIVE_TOP[top];
            product = scaled;
        }
    } else {
        if bottom {
            rest := bottom;
            if bottom > 22 bottom = 22;
            rest -= bottom;
            product = double_double_multiply(value, POWER_BOTTOM[bottom]);
            if rest {
                product = double_double_renormalize(product);
                scaled := double_double_multiply(product.high, POWER_BOTTOM[rest]);
                scaled.low += POWER_BOTTOM[rest] * product.low;
                product = scaled;
            }
        }
        if top {
            product = double_double_renormalize(product);
            top -= 1;
            scaled := double_double_multiply(product.high, POWER_TOP[top]);
            scaled.low += product.high * POWER_TOP_ERROR[top] + product.low * POWER_TOP[top];
            product = scaled;
        }
    }
    return double_double_renormalize(product);
}

// The product x * y, each factor split at bit 27 so the partial products are
// exact.
double_double_multiply :: (x: float64, y: float64) -> Double_Double {
    result: Double_Double;
    result.high = x * y;
    x_high := float_upper_bits(x);
    x_low := x - x_high;
    y_high := float_upper_bits(y);
    y_low := y - y_high;
    result.low = (((x_high * y_high - result.high) + x_high * y_low) + x_low * y_high) + x_low * y_low;
    return result;
}

float_upper_bits :: (x: float64) -> float64 {
    bits := (cast(*u64) *x).* & 0xffff_ffff_f800_0000;
    return (cast(*float64) *bits).*;
}

double_double_renormalize :: (value: Double_Double) -> Double_Double {
    result: Double_Double;
    result.high = value.high + value.low;
    result.low = value.low - (result.high - value.high);
    return result;
}

double_double_to_s64 :: (value: Double_Double) -> s64 {
    whole := cast(s64) value.high;
    whole_float := cast(float64) whole;
    above := value.high - whole_float;
    t := above - value.high;
    below := (value.high - (above - t)) - (whole_float + t);
    return whole + cast(s64) (above + below + value.low);
}

POWER_BOTTOM :: float64.[
    1.0, 10.0, 100.0, 1000.0, 10000.0, 100000.0, 1000000.0, 10000000.0, 100000000.0, 1000000000.0,
    10000000000.0, 100000000000.0, 1000000000000.0, 10000000000000.0, 100000000000000.0,
    1000000000000000.0, 1.0e16, 1.0e17, 1.0e18, 1.0e19, 1.0e20, 1.0e21, 1.0e22
];
POWER_NEGATIVE_BOTTOM :: float64.[
    0.1, 0.01, 0.001, 0.0001, 1.0e-5, 1.0e-6, 1.0e-7, 1.0e-8, 1.0e-9, 1.0e-10, 1.0e-11, 1.0e-12,
    1.0e-13, 1.0e-14, 1.0e-15, 1.0e-16, 1.0e-17, 1.0e-18, 1.0e-19, 1.0e-20, 1.0e-21, 1.0e-22
];
POWER_NEGATIVE_BOTTOM_ERROR :: float64.[
    -5.551115123125783e-18, -2.0816681711721684e-19, -2.0816681711721686e-20,
    -4.79217360238593e-21, -8.180305391403131e-22, 4.525188817411374e-23, 4.525188817411374e-24,
    -2.092256083012847e-25, -6.228159145777985e-26, -3.643219731549774e-27, 6.050303071806019e-28,
    2.0113352370744385e-29, -3.037374556340037e-30, 1.1806906454401013e-32,
    -7.770539987666108e-32, 2.0902213275965398e-33, -7.154242405462192e-34,
    -7.154242405462193e-35, 2.475407316473987e-36, 5.484672854579043e-37, 9.246254777210363e-38,
    -4.859677432657087e-39
];
POWER_TOP :: float64.[
    1.0e23, 1.0e46, 1.0e69, 1.0e92, 1.0e115, 1.0e138, 1.0e161, 1.0e184, 1.0e207, 1.0e230, 1.0e253,
    1.0e276, 1.0e299
];
POWER_NEGATIVE_TOP :: float64.[
    1.0e-23, 1.0e-46, 1.0e-69, 1.0e-92, 1.0e-115, 1.0e-138, 1.0e-161, 1.0e-184, 1.0e-207,
    1.0e-230, 1.0e-253, 1.0e-276, 1.0e-299
];
POWER_TOP_ERROR :: float64.[
    8388608.0, 6.860180964052972e28, -7.253143638152921e52, -4.337729697461917e75,
    -1.5559416129466825e98, -3.2841562489204913e121, -3.7745893248228135e144,
    -1.7356668416969134e167, -3.8893577551088374e190, -9.956644432600512e213,
    6.364129306223243e236, -5.206914080024981e259, -5.250476025520439e282
];
POWER_NEGATIVE_TOP_ERROR :: float64.[
    3.956530198510069e-40, -2.299904345391321e-63, 3.65062014379458e-86, 1.1875228833981544e-109,
    -5.0644902316928607e-132, -6.715683724786543e-155, -2.812077463003139e-178,
    -5.777891238658995e-201, 7.499710055933453e-224, -4.643966891513449e-247,
    -6.3691100762962136e-270, -9.436808465446358e-293, 8.097092e-317
];
