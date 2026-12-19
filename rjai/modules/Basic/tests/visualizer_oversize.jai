// Fixed IPC endpoint: run alone in a private guest with --isolated.
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = true);
C :: #import "Shared_Memory_Channel";
W :: #import "Protocol_For_Memory_Visualization";
GAP :: cast(u32) W.Vis_Observation_Flags.HISTORY_GAP;
Compiler :: #import "Compiler";
TRACING :: #run Compiler.get_build_options().stack_trace;

// Each allocator owns a single slot.
slot_proc :: (mode: Allocator_Mode, size: s64, before: s64, old: *void, data: *void) -> *void {
    if mode == .CAPS return cast(*void) Allocator_Caps.FREE;
    if mode == .ALLOCATE && size > 0 && size <= 56 return data;
    return null;
}

take :: (input: *string, value: *$T) -> bool {
    if input.count < size_of(T) return false;
    memcpy(value, input.data, size_of(T));
    input.data += size_of(T);
    input.count -= size_of(T);
    return true;
}

// No allocations by the consumer after attach. Distinct allocator data makes
// each slot a real site; its byte size identifies it independently on the wire.
slots: [54][7]u64;
allocated: s64;
add_sites :: (first: s64, last: s64) -> bool {
    for i: first..last {
        a := Allocator.{slot_proc, *slots[i]};
        if !alloc(i, a) return false;
        allocated = i;
    }
    return true;
}

Seen :: struct {
    reset: bool;
    traces: [64]*void;
    count: s64;
}

metadata :: (seen: *Seen, payload: string, gap: u32) -> bool {
    input := payload;
    tag: W.Vis_Protocol_Tag;
    if !take(*input, *tag) return false;
    if !seen.reset {
        info: W.Memory_Debugger_Version_Info;
        input = payload;
        if tag != .RESET_AND_TELL_VERSION || !take(*input, *info) || input.count != 0
            || info.version != W.VIS_PROTOCOL_VERSION || info.observation_flags != gap return false;
        seen.reset = true;
        return true;
    }
    if tag != .ADD_STACK_TRACE return tag == .ADD_STRING || tag == .ADD_PROCEDURE_INFO;
    trace: W.Single_Stack_Trace_Info;
    input = payload;
    if !take(*input, *trace) || !trace.address || trace.num_nodes < 0 || (trace.num_nodes > 0) != TRACING
        || input.count != cast(s64) trace.num_nodes * size_of(W.Stack_Trace_Node)
        || seen.count == seen.traces.count return false;
    for i: 0..seen.count-1 if seen.traces[i] == trace.address return false;
    seen.traces[seen.count] = trace.address;
    seen.count += 1;
    return true;
}

usage :: (seen: *Seen, payload: string, cutoff: u64, live: s64, added: s64, gap: u32) -> bool {
    input := payload;
    h: W.Summary_Info;
    if !seen.reset || !take(*input, *h) || h.cutoff != cutoff || h.observation_flags != gap
        || h.num_live != live return false;
    if cutoff == 1 return true; // Drain command-line allocation and free.
    if h.num_allocs_this_frame != added || h.num_frees_this_frame != 0 return false;
    sites: [54]*void;
    for i: 1..live {
        row: W.Packed_Summary;
        if !take(*input, *row) || row.common.count != 1 return false;
        n := row.common.bytes;
        key := row.common.alloc_site_trace;
        if n < 1 || n > live || sites[n] || !key return false;
        defined := false;
        for j: 0..seen.count-1 if seen.traces[j] == key defined = true;
        if !defined return false;
        for previous: sites if previous == key return false;
        sites[n] = key;
        delta: s64 = 0;
        if n > live - added delta = 1;
        if row.allocations_since_last_visualizer_update != delta
            || row.bytes_allocated_since_last_visualizer_update != delta * n return false;
    }
    for i: 1..added {
        entry: W.Allocs_This_Frame;
        if !take(*input, *entry) || entry.common.count != 1 return false;
        n := entry.common.bytes;
        if n <= live - added || n > live || !sites[n] || sites[n] != entry.common.alloc_site_trace return false;
        sites[n] = null;
    }
    return input.count == 0;
}

// A clean disconnect is not a capacity error. Require the terminal fault
// after all new site definitions, before letting a fresh reader attach.
receive :: (r: *C.Read_Channel, seen: *Seen, cutoff: u64, live: s64, added: s64, gap: u32, expect_fault := false) -> bool {
    prior := seen.count;
    for 0..255 {
        memory_visualizer_per_frame_update();
        while true {
            got, fatal, m := C.reader_poll_for_message(r);
            if fatal return !got && expect_fault && seen.count - prior >= added
                && C.reader_terminal_fault(r) == W.FRAME_TOO_LARGE;
            if !got break;
            defer C.reader_done_with_message(*m);
            payload: string = .{m.user_read_bytes, m.user_read_pointer};
            input := payload;
            tag: W.Vis_Protocol_Tag;
            if !take(*input, *tag) return false;
            if tag == .UPDATE_USAGE return !expect_fault && usage(seen, payload, cutoff, live, added, gap);
            if !metadata(seen, payload, gap) return false;
        }
        if seen.reset && !C.reader_is_connected(r) return false;
    }
    return false;
}

exercise :: () -> s32 {
    {
        ok, r := C.reader_create_channel(W.MEMORY_VISUALIZATION_CHANNEL_NAME, 4096);
        if !ok return 2;
        defer C.reader_release_channel(*r);
        seen: Seen;
        if !receive(*r, *seen, 1, 0, 0, 0) return 3;
        if !add_sites(1, 1) || !receive(*r, *seen, 2, 1, 1, 0) return 4;
        // 32 + 52 live rows * 48 + 51 allocation rows * 32 = 4,160
        // payload bytes. Metadata can drain, but usage can never fit.
        if !add_sites(2, 52) || !receive(*r, *seen, 3, 52, 51, 0, true) return 5;
    }
    // Eager tracking must merge a new event with the uncommitted deltas,
    // without replaying the already committed allocation of site 1.
    if !add_sites(53, 53) return 6;
    {
        ok, r := C.reader_create_channel(W.MEMORY_VISUALIZATION_CHANNEL_NAME, 8192);
        if !ok return 7;
        defer C.reader_release_channel(*r);
        seen: Seen;
        if !receive(*r, *seen, 3, 53, 52, GAP) return 8;
        if !receive(*r, *seen, 4, 53, 0, 0) return 9;
    }
    return 0;
}

main :: () -> s32 {
    {
        args := get_command_line_arguments();
        defer array_free(args);
        if args.count != 2 || args[1] != "--isolated" return 1;
    }
    defer {
        for i: 1..allocated {
            owner := Allocator.{slot_proc, *slots[i]};
            free(owner.data, owner);
        }
    }
    return exercise();
}
