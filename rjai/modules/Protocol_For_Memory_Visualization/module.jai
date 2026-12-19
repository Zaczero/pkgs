#scope_export;

MEMORY_VISUALIZATION_CHANNEL_NAME :: "jai-memory-visualization";
VIS_PROTOCOL_VERSION :: 1;
CHANNEL_FRAMING_VERSION :: 1;

// Peer faults are outside the framing layer's own diagnostic range.
SNAPSHOT_FAILED :: 0x100;
ENCODING_FAILED :: 0x101;
FRAME_TOO_LARGE :: 0x102;

Vis_Protocol_Tag :: enum u32 #specified {
    ERROR :: 0;
    RESET_AND_TELL_VERSION :: 1;
    ADD_STACK_TRACE :: 2;
    ADD_PROCEDURE_INFO :: 3;
    ADD_STRING :: 4;
    UPDATE_USAGE :: 5;
}

Vis_Observation_Flags :: enum_flags u32 {
    NONE :: 0;
    HISTORY_GAP :: 1;
}

// ERROR=0 is the only recovered numeric tag.
Memory_Debugger_Version_Info :: struct {
    tag: Vis_Protocol_Tag;
    reserved: u32;
    version: s64;
    default_allocator_proc_address: *void;
    observation_flags: u32;
    reserved2: u32;
}

Single_Stack_Trace_Info :: struct {
    tag: Vis_Protocol_Tag;
    num_nodes: s32;
    hash: u64;
    address: *void;
}

Packed_Stack_Trace_Procedure_Info :: struct {
    tag: Vis_Protocol_Tag;
    name: s32;
    filename: s32;
    line: s32;
    character: s32;
    reserved: u32;
    remote_address: *void;
}

String_Info :: struct {
    tag: Vis_Protocol_Tag;
    index: s32;
    count: s32;
}

Summary_Info :: struct {
    tag: Vis_Protocol_Tag;
    num_live: s32;
    num_allocs_this_frame: s32;
    num_frees_this_frame: s32;
    observation_flags: u32;
    reserved: u32;
    cutoff: u64;
}

Summary_Common :: struct {
    count: s64;
    bytes: s64;
    alloc_site_trace: *void;
    allocator_proc: *void;
}

Packed_Summary :: struct {
    using common: Summary_Common;
    allocations_since_last_visualizer_update: s64;
    bytes_allocated_since_last_visualizer_update: s64;
}

Allocs_This_Frame :: struct {
    using common: Summary_Common;
}

Frees_This_Frame :: struct {
    using common: Summary_Common;
    free_site_trace: *void;
}

Alloc_And_Free_Traces :: struct {
    alloc_site_trace: *void;
    free_site_trace: *void;
}

Stack_Trace_Node :: struct {
    next: *void;
    info: *void;
    hash: u64;
    call_depth: u32;
    line_number: u32;
}

// Reader-owned form, not a wire header. All remote pointers are opaque IDs.
Packed_Packed_Stack_Trace :: struct {
    info: Single_Stack_Trace_Info;
    nodes: [..] Stack_Trace_Node;
}

#assert size_of(Memory_Debugger_Version_Info) == 32;
#assert size_of(Single_Stack_Trace_Info) == 24;
#assert size_of(Packed_Stack_Trace_Procedure_Info) == 32;
#assert size_of(String_Info) == 12;
#assert size_of(Summary_Info) == 32;
#assert size_of(Summary_Common) == 32;
#assert size_of(Packed_Summary) == 48;
#assert size_of(Allocs_This_Frame) == 32;
#assert size_of(Frees_This_Frame) == 40;
#assert size_of(Alloc_And_Free_Traces) == 16;
#assert size_of(Stack_Trace_Node) == 32;
