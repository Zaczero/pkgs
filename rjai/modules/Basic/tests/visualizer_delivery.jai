// Build normally; run with --isolated only in a private guest or namespace.
// Basic publishes to a fixed endpoint. Keep this reader allocation-free once
// attached: its own allocations would become events in the next frame.
#import "Basic"()(MEMORY_DEBUGGER = true);
C :: #import "Shared_Memory_Channel";
W :: #import "Protocol_For_Memory_Visualization";
GAP :: cast(u32) W.Vis_Observation_Flags.HISTORY_GAP;
Compiler :: #import "Compiler";
TRACING :: #run Compiler.get_build_options().stack_trace;

// Each allocator owns a single slot reused immediately after free.
slot_proc :: (mode: Allocator_Mode, size: s64, before: s64, old: *void, data: *void) -> *void {
    if mode == .CAPS return cast(*void) Allocator_Caps.FREE;
    if mode == .ALLOCATE && size == 32 return data;
    return null;
}

take :: (input: *string, value: *$T) -> bool {
    if input.count < size_of(T) return false;
    memcpy(value, input.data, size_of(T));
    input.data += size_of(T);
    input.count -= size_of(T);
    return true;
}

Session :: struct {
    reset: bool;
    baseline: u64;
    sites: [2] u64;
}

usage :: (session: *Session, payload: string, cutoff: s64) -> bool {
    input := payload;
    h: W.Summary_Info;
    if !take(*input, *h) || h.cutoff != cast(u64) cutoff return false;
    if cutoff == 1 {
        live: W.Packed_Summary;
        if h.observation_flags != GAP || h.num_live != 1 || h.num_allocs_this_frame != 0
            || h.num_frees_this_frame != 0 || !take(*input, *live) return false;
        session.baseline = cast(u64) live.common.alloc_site_trace;
        return session.baseline != 0 && live.common.count == 1 && live.common.bytes == 17
            && live.allocations_since_last_visualizer_update == 0
            && live.bytes_allocated_since_last_visualizer_update == 0 && input.count == 0;
    }
    if h.observation_flags != 0 || h.num_live != 0 || h.num_frees_this_frame != 1 return false;
    added: W.Allocs_This_Frame;
    freed: W.Frees_This_Frame;
    if cutoff == 2 {
        return h.num_allocs_this_frame == 0 && take(*input, *freed) && input.count == 0
            && freed.common.count == 1 && freed.common.bytes == 17
            && cast(u64) freed.common.alloc_site_trace == session.baseline;
    }
    if h.num_allocs_this_frame != 1 || !take(*input, *added) || !take(*input, *freed)
        || input.count != 0 || added.common.count != 1 || added.common.bytes != 32
        || freed.common.count != 1 || freed.common.bytes != 32
        || freed.common.alloc_site_trace != added.common.alloc_site_trace return false;
    key := cast(u64) added.common.alloc_site_trace;
    owner := (cutoff - 3) & 1;
    if !key || key == session.baseline || key == session.sites[1 - owner] return false;
    if cutoff <= 4 session.sites[owner] = key;
    return session.sites[owner] == key;
}

frame :: (reader: *C.Read_Channel, session: *Session, cutoff: s64) -> bool {
    first_trace: u64;
    for 0..255 {
        memory_visualizer_per_frame_update();
        while true {
            got, fatal, message := C.reader_poll_for_message(reader);
            if !got {
                if fatal return false;
                break;
            }
            defer C.reader_done_with_message(*message);
            payload: string = .{message.user_read_bytes, message.user_read_pointer};
            input := payload;
            tag: W.Vis_Protocol_Tag;
            if fatal || !take(*input, *tag) return false;
            if !session.reset {
                info: W.Memory_Debugger_Version_Info;
                input = payload;
                if tag != .RESET_AND_TELL_VERSION || !take(*input, *info) || input.count != 0
                    || info.version != W.VIS_PROTOCOL_VERSION || info.observation_flags != GAP return false;
                session.reset = true;
                continue;
            }
            if tag == .UPDATE_USAGE {
                if !usage(session, payload, cutoff) return false;
                return cutoff != 1 || first_trace == session.baseline;
            }
            if cutoff == 1 && tag == .ADD_STACK_TRACE {
                trace: W.Single_Stack_Trace_Info;
                input = payload;
                if !take(*input, *trace) || trace.num_nodes < 0 || (trace.num_nodes > 0) != TRACING
                    || input.count != cast(s64) trace.num_nodes * size_of(W.Stack_Trace_Node) return false;
                first_trace = cast(u64) trace.address;
            }
            // No second RESET. Repeating known sites needs no new dictionary entries.
            if cutoff > 4 || (tag != .ADD_STRING && tag != .ADD_PROCEDURE_INFO
                && tag != .ADD_STACK_TRACE) return false;
        }
    }
    return false;
}

main :: () -> s32 {
    {
        args := get_command_line_arguments();
        defer array_free(args);
        if args.count != 2 || args[1] != "--isolated" return 1;
    }
    p := alloc(17);
    if !p return 2;
    memory_visualizer_per_frame_update();
    ok, reader := C.reader_create_channel(W.MEMORY_VISUALIZATION_CHANNEL_NAME, 1024 * 1024);
    if !ok return 3;
    defer C.reader_release_channel(*reader);
    session: Session;
    if !frame(*reader, *session, 1) return 4;
    free(p);
    if !frame(*reader, *session, 2) return 5;
    slots: [2][4]u64;
    for i: 0..3 {
        owner := Allocator.{slot_proc, *slots[i & 1]};
        block := alloc(32, owner);
        if !block return 6;
        free(block, owner);
        if !frame(*reader, *session, 3 + i) return cast(s32) (7 + i);
    }
    return 0;
}
