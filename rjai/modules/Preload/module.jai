// Preload is the compiler-owned root of the language runtime surface.
// Implicitly loaded; no #import required by user code.
// Sema auto-seeds this module into every program the same way it seeds Compiler.
//
// Layout ownership:
//   - Preload seeds Context_Base fields under the public name `Context`
//   - Basic owns formatting records and extends Context with `print_style`
//   - Programs only #add_context for further fields
#scope_export;

// The startup provider borrows the caller's argv vector and strings. On
// Windows these are the byte strings converted from the CRT wide arguments
// by the hosted entry adapter, not the narrow CRT's code-page arguments.
// Direct entries can install their own vector, or leave this view empty.
__command_line_arguments: [] *u8;

// Counts are bytes; nonpositive counts touch neither
// pointer. A copy requires disjoint regions, which may contain padding.
memcpy :: (dest: *void, source: *void, count: s64) #intrinsic;
// Read initialized unsigned bytes in order. Only the result's sign matters.
memcmp :: (a: *void, b: *void, count: s64) -> s16 #intrinsic;
memset :: (dest: *void, value: u8, count: s64) #intrinsic;

// --- Type_Info ------------------------------------------------------------------

Type_Info_Tag :: enum u32 {
    INTEGER              :: 0;
    FLOAT                :: 1;
    BOOL                 :: 2;
    STRING               :: 3;
    POINTER              :: 4;
    PROCEDURE            :: 5;
    VOID                 :: 6;
    STRUCT               :: 7;
    ARRAY                :: 8;
    OVERLOAD_SET         :: 9;
    ANY                  :: 10;
    ENUM                 :: 11;
    POLYMORPHIC_VARIABLE :: 12;
    TYPE                 :: 13;
    CODE                 :: 14;
    UNTYPED_LITERAL      :: 15;
    UNTYPED_ENUM         :: 16;
    VARIANT              :: 18;
}

// Type_Info describes reflection data shared by Preload, Basic, and Compiler.
// Layouts, member order, flag names and values target the selected ABI.

Type_Info :: struct {
    type: Type_Info_Tag;
    runtime_size: s64;
}

Type_Info_Integer :: struct {
    using #as info: Type_Info;
    signed: bool;
}

Type_Info_Float :: struct {
    using #as info: Type_Info;
}

Type_Info_String :: struct {
    using #as info: Type_Info;
}

Type_Info_Pointer :: struct {
    using #as info: Type_Info;
    pointer_to: *Type_Info;
}

Type_Info_Procedure :: struct {
    // Type_Info's embedded header is an implicit conversion, as in
    // Type_Info_Struct.
    using #as info: Type_Info;
    argument_types: [] *Type_Info;
    return_types: [] *Type_Info;

    procedure_flags: Flags;

    Flags :: enum_flags u32 {
        IS_ELSEWHERE                :: 0x1;
        IS_COMPILE_TIME_ONLY        :: 0x2;
        IS_POLYMORPHIC              :: 0x4;
        HAS_NO_CONTEXT              :: 0x8;
        IS_C_CALL                   :: 0x20;
        IS_INTRINSIC                :: 0x80;
        IS_SYMMETRIC                :: 0x100;
        IS_CPP_METHOD               :: 0x1000_0000;
        HAS_CPP_NON_POD_RETURN_TYPE :: 0x2000_0000;
    }
}

Type_Info_Struct_Member :: struct {
    name: string;
    type: *Type_Info;
    offset_in_bytes: s64;
    flags: Flags;
    notes: [] string;
    offset_into_constant_storage: s64;

    Flags :: enum_flags u32 {
        CONSTANT                              :: 0x1;
        IMPORTED                              :: 0x2;
        USING                                 :: 0x4;
        PROCEDURE_WITH_VOID_POINTER_TYPE_INFO :: 0x8;
        AS                                    :: 0x10;
        OVERLAY                               :: 0x20;
    }
}

Struct_Status_Flags :: enum_flags u32 {
    INCOMPLETE :: 0x1;
    LOCAL      :: 0x4;
}

Struct_Nontextual_Flags :: enum_flags u32 {
    NOT_INSTANTIABLE          :: 0x4;
    ALL_MEMBERS_UNINITIALIZED :: 0x40;
    POLYMORPHIC               :: 0x100;
}

Struct_Textual_Flags :: enum_flags u32 {
    FOREIGN                                :: 0x1;
    UNION                                  :: 0x2;
    NO_PADDING                             :: 0x4;
    TYPE_INFO_NONE                         :: 0x8;
    TYPE_INFO_NO_SIZE_COMPLAINT            :: 0x10;
    TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS :: 0x20;
    UNION_IS_TAGGED                        :: 0x40;
}

// A tagged union's members start with its tag; each binding names the member
// (by index into `members`) that a tag value selects.
Type_Info_Tagged_Union_Binding :: struct {
    constant_value: u64;
    member_index: s32;
}

Type_Info_Struct :: struct {
    using #as info: Type_Info;
    name: string;
    parameters: [] Type_Info_Struct_Member;
    specified_parameters: [] Type_Info_Struct_Member;
    members: [] Type_Info_Struct_Member;
    tagged_union_bindings: [] Type_Info_Tagged_Union_Binding;
    status_flags: Struct_Status_Flags;
    nontextual_flags: Struct_Nontextual_Flags;
    textual_flags: Struct_Textual_Flags;
    alignment: s32;
    polymorph_source_struct: *Type_Info_Struct;
    // #type_info_none hides members, not nonzero default construction.
    initializer: (*void) #no_context;
    constant_storage: [] u8;
    notes: [] string;
}

Type_Info_Array :: struct {
    using #as info: Type_Info;
    element_type: *Type_Info;
    array_type: Array_Type;
    array_count: s64;

    Array_Type :: enum u16 { FIXED :: 0; VIEW :: 1; RESIZABLE :: 2; }
}

Enum_Status_Flags :: enum_flags u16 {
    INCOMPLETE :: 0x1;
}

Enum_Type_Flags :: enum_flags u16 {
    FLAGS     :: 0x1;
    COMPLETE  :: 0x2;
    SPECIFIED :: 0x4;
}

Type_Info_Enum :: struct {
    // Type_Info's embedded header is an implicit conversion, as in
    // Type_Info_Struct.
    using #as info: Type_Info;
    name: string;
    internal_type: *Type_Info_Integer;
    names: [] string;
    values: [] s64;
    status_flags: Enum_Status_Flags;
    enum_type_flags: Enum_Type_Flags;
}

Type_Info_Variant_Flags :: enum_flags u32 {
    DISTINCT :: 0x1;
    ISA      :: 0x2;
}

Type_Info_Variant :: struct {
    using #as info: Type_Info;
    name: string;
    variant_of: *Type_Info;
    variant_flags: Type_Info_Variant_Flags;
}

Type_Info_Any :: struct {
    using #as info: Type_Info;
}

Any_Struct :: struct {
    type: *Type_Info;
    value_pointer: *void;
}

// --- Array storage records -----------------------------------------------------

// Runtime descriptors for [] and [..] arrays.
Array_View_64 :: struct {
    count: s64;
    data: *u8;
}

Resizable_Array :: struct {
    count: s64;
    data: *u8;
    allocated: s64;
    allocator: Allocator;
}

// --- Allocator ------------------------------------------------------------------

Allocator_Mode :: enum {
    ALLOCATE;
    RESIZE;
    FREE;
    STARTUP;
    SHUTDOWN;
    THREAD_START;
    THREAD_STOP;
    CREATE_HEAP;
    DESTROY_HEAP;
    IS_THIS_YOURS;
    CAPS;
}

Allocator_Caps :: enum_flags u32 {
    NONE :: 0;
    FREE :: 1;
    ACTUALLY_RESIZE :: 2;
    HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR :: 4;
    HINT_I_AM_A_FAST_BUMP_ALLOCATOR :: 8;
    MULTIPLE_THREADS :: 16;
    HINT_I_AM_PER_FRAME_TEMPORARY_STORAGE :: 32;
    IS_THIS_YOURS :: 64;
}

// Procedure-typed names are `#type` aliases so native emission never tries to
// lower them as body-bearing procedures.
Allocator_Proc :: #type (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void;

Allocator :: struct {
    proc: Allocator_Proc;
    data: *void;
}

// The process heap provider is the native runtime archive or Runtime_Support's
// wasm bridge. The compiler's own heap stands in for both at compile time.
default_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void {
    // A standalone COFF object has no process heap. Like an exhausted
    // allocator it grants no storage, claims no blocks and offers no caps.
    // The application can install its allocator on the Context as usual.
    #if !__has_runtime_provider {
        if !#compile_time return null;
    }
    return jai_runtime_default_allocator_proc(mode, size, old_size, old_memory, allocator_data);
}

jai_runtime_default_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void #c_call #foreign;
jai_runtime_default_allocator_reset :: () #c_call #foreign;

// --- Logging --------------------------------------------------------------------

Log_Level :: enum u8 {
    NORMAL;
    VERBOSE;
    VERY_VERBOSE;
}

Log_Flags :: enum_flags u32 {
    NONE :: 0;
    ERROR;
    WARNING;
    CONTENT;
    TO_FILE_ONLY;
    VERBOSE_ONLY;
    VERY_VERBOSE_ONLY;
    TOPIC_ONLY;
}

For_Flags :: enum_flags u8 {
    POINTER :: 0x1;   // this for-loop is done by pointer.
    REVERSE :: 0x2;   // this for-loop is a reverse for loop.
}

Log_Section :: struct {
    name: string;
}

Source_Code_Location :: struct {
    fully_pathed_filename: string;
    line_number: s64;
    character_number: s64;
}

// Logging metadata used by shipped project consumers.
Log_Info :: struct {
    source_identifier: u64;
    location: Source_Code_Location;
    common_flags: Log_Flags;
    user_flags: u32;
    section: *Log_Section;
}

Logger :: #type (message: string, data: *void, info: Log_Info);

// Use only definitions exported by the selected runtime. Keep the process
// heap independent: a hook can itself use Default_Allocator during #run.
#scope_file
Runtime_Provider :: #import "Runtime_Support";
#if #exists(Runtime_Provider.runtime_support_default_allocator_proc) {
    provider_allocator :: Allocator.{Runtime_Provider.runtime_support_default_allocator_proc, null};
} else {
    provider_allocator :: Allocator.{default_allocator_proc, null};
}
#scope_export

// --- Temporary storage + stack trace -----------------------------------------
//
// The stock record exposes the paged allocator's fields at the same offsets
// as Basic's view of runtimes with an opaque implementation_data buffer.
Temporary_Storage_Layout :: struct {
    State :: struct {
        Overflow_Page :: struct {
            next: *Overflow_Page;
            allocator: Allocator;
            size: s64;
        }

        overflow_allocator: Allocator;
        overflow_pages: *Overflow_Page;
        original_data: *u8;
        original_size: s64;
        current_page_bytes_occupied: s64;
    }

    // Runtimes with inline page fields already provide the complete view.
    // Keep the addressable .base member for users of the opaque layout.
    #if #exists(Runtime_Provider.Temporary_Storage) && #exists(Temporary_Storage.overflow_pages) {
        View :: Temporary_Storage;
    } else {
        View :: struct {
            using base: Temporary_Storage;
            #if #exists(Runtime_Provider.Temporary_Storage) {
                #place base.implementation_data;
                using derived: Temporary_Storage_Layout.State;
            }
        }
    }

    view :: inline (ts: *Temporary_Storage) -> *View #no_context {
        #if View != Temporary_Storage {
            // #place checks alignment at implementation_data's exact offset.
            // Bytes after that field may belong to the provider, not the arena.
            #assert size_of(State) <= size_of(type_of(ts.implementation_data)),
                "Temporary_Storage.implementation_data is too small for the paged allocator";
        }
        #assert size_of(View) == size_of(Temporary_Storage);
        #assert align_of(View) == align_of(Temporary_Storage);
        return cast(*View) ts;
    }
}

#if !#exists(Runtime_Provider.Temporary_Storage) {
    Temporary_Storage :: struct {
        data: *u8;
        size: s64;
        total_bytes_occupied: s64;
        high_water_mark: s64;
        last_set_mark_location: Source_Code_Location;
        implementation_data: [256] u8;
        #place implementation_data;
        using derived: Temporary_Storage_Layout.State;
    }
}

#if !#exists(Runtime_Provider.set_initial_data) {
    // Bind a fresh caller-owned arena before it enters a context. count must
    // be nonnegative. For count > 0 supply that many writable bytes disjoint
    // from the record and valid for its lifetime. Zero means no buffer: the
    // pointer is ignored. This neither resets pages nor changes the allocator.
    set_initial_data :: (ts: *Temporary_Storage, count: s64, data: *u8) #no_context {
        storage := Temporary_Storage_Layout.view(ts);
        storage.data = ifx count == 0 then null else data;
        storage.size = count;
        storage.original_data = storage.data;
        storage.original_size = count;
    }
}

Stack_Trace_Procedure_Info :: struct {
    name: string;
    location: Source_Code_Location;
    // The address is opaque because VM procedures have executable-local identities.
    procedure_address: *void;
}

Stack_Trace_Node :: struct {
    next: *Stack_Trace_Node;
    info: *Stack_Trace_Procedure_Info;
    // A rolling hash distinguishes call chains; Jai documents values, not its mix.
    hash: u64;
    call_depth: u32;
    line_number: u32;
}

// Replacement runtimes and the crash handler share this opt-out.
__runtime_support_disable_stack_trace: bool;

Assertion_Failed_Proc :: #type (loc: Source_Code_Location, message: string) -> bool;

// --- Context --------------------------------------------------------------------
//
// Basic owns `Print_Style` and contributes `Context.print_style` via `#add_context`.

#if !#exists(Runtime_Provider.Context_Base) {
    Context_Base :: struct {
        context_info: *Type_Info_Struct;
        thread_index: u32 = 0;
        allocator := default_allocator;
        logger: Logger;
        logger_data: *void;
        log_source_identifier: u64 = 0;
        log_level: Log_Level;
        temporary_storage: *Temporary_Storage;
        stack_trace: *Stack_Trace_Node;
        assertion_failed: Assertion_Failed_Proc = runtime_support_assertion_failed;
        handling_assertion_failure: bool = false;
        default_allocator :: provider_allocator;
    }
}

Context :: struct {
    using #as base: Context_Base;
    // A replacement may expose a private hook through this constant or
    // omit it altogether. Supply only the missing constant, not storage.
    #if !#exists(Context_Base.default_allocator) {
        default_allocator :: provider_allocator;
    }
}

// --- write_string family --------------------------------------------------------
//
// The lower-level write procedures are available without importing Basic.
// Sema owns these as compiler source builtins. Keeping the declarations out of
// both Preload and Basic avoids duplicate bodies between the automatic Preload
// seed and an imported Preload module.

// --- Target tags -------------------------------------------------------------
// `OS` and `CPU` name the build target as one of these. The compiler schema owns
// the members (schema/compiler.ron); its tests check this copy against it.

Operating_System_Tag :: enum u32 {
    NONE;
    KRAMPOS;
    WINDOWS;
    LINUX;
    ANDROID;
    IOS;
    MACOS;
    NN_SWITCH;
    PS4;
    PS5;
    XBOX;
    WASM;
    NN_SWITCH2;
}

CPU_Tag :: enum u32 {
    UNINITIALIZED;
    KRAMPU;
    CUSTOM;
    X64;
    ARM64;
}

// Bridge the file-private compiler bindings to Platform without adding
// unqualified HOST_OS or HOST_CPU to every source file.
__Compiler_Host :: struct {
    OS  :: __host_os;
    CPU :: __host_cpu;
}
