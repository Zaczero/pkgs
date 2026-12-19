// A session owns only dictionaries. Usage rows never outlive the message loan.
#import "Basic";
#import "Hash_Table";
Wire :: #import "Protocol_For_Memory_Visualization";

Session :: struct {
    ready: bool;
    cutoff: u64;
    strings: Table(s32, string);
    procedures: Table(u64, Wire.Packed_Stack_Trace_Procedure_Info);
    traces: Table(u64, Wire.Packed_Packed_Stack_Trace);
}

clear_session :: (s: *Session) {
    for s.strings free(it);
    for s.traces array_free(it.nodes);
    deinit(*s.strings);
    deinit(*s.procedures);
    deinit(*s.traces);
    s.* = .{};
}

// Payloads are packed byte sequences, not necessarily aligned for T.
take :: (input: *string, value: *$T) -> bool {
    if input.count < size_of(T) || input.data == null return false;
    memcpy(value, input.data, size_of(T));
    input.data += size_of(T);
    input.count -= size_of(T);
    return true;
}

show_trace :: (s: *Session, token: *void) {
    if token == null {
        print(" <not captured>");
        return;
    }
    trace := table_find_pointer(*s.traces, cast(u64) token);
    if trace.nodes.count == 0 print(" <empty trace>");
    for node, index: trace.nodes {
        procedure := table_find_pointer(*s.procedures, cast(u64) node.info);
        name := table_find_pointer(*s.strings, procedure.name);
        file := table_find_pointer(*s.strings, procedure.filename);
        print(" % (%:%)", name.*, file.*, node.line_number);
        if index + 1 < trace.nodes.count print(" <-");
    }
}

Live_Total :: struct {
    count: s64;
    bytes: s64;
}

// Walk twice: no totals or sites are printed until even the last free is valid.
usage_rows :: (s: *Session, header: Wire.Summary_Info, payload: string, render: bool) -> bool, Live_Total {
    total: Live_Total;
    input := payload;
    live := cast(s64) header.num_live;
    added := cast(s64) header.num_allocs_this_frame;
    freed := cast(s64) header.num_frees_this_frame;
    for index: 0..live + added + freed - 1 {
        row: Wire.Summary_Common;
        if !take(*input, *row) || row.count <= 0 || row.bytes < 0
            || !table_contains(*s.traces, cast(u64) row.alloc_site_trace)
            || !table_contains(*s.procedures, cast(u64) row.allocator_proc) return false, .{};
        label := "allocated";
        release_trace: *void;
        if index < live {
            label = "live";
            new_count, new_bytes: s64;
            if !take(*input, *new_count) || !take(*input, *new_bytes)
                || new_count < 0 || new_bytes < 0 return false, .{};
            if total.count > 0x7fff_ffff_ffff_ffff - row.count
                || total.bytes > 0x7fff_ffff_ffff_ffff - row.bytes return false, .{};
            total.count += row.count;
            total.bytes += row.bytes;
        } else if index >= live + added {
            label = "freed";
            if !take(*input, *release_trace) return false, .{};
            if release_trace != null && !table_contains(*s.traces, cast(u64) release_trace) return false, .{};
        }
        if render {
            print("  %: % blocks, % bytes at", label, row.count, row.bytes);
            show_trace(s, row.alloc_site_trace);
            if index >= live + added {
                print("; freed at");
                show_trace(s, release_trace);
            }
            print("\n");
        }
    }
    return input.count == 0, total;
}

Decode_Result :: enum { INVALID; PRODUCER_ERROR; UNSUPPORTED_VERSION; METADATA; FRAME; }

// Discard the session on any error. Keys in each namespace are immutable until RESET.
consume_message :: (s: *Session, payload: string) -> Decode_Result {
    input := payload;
    tag: Wire.Vis_Protocol_Tag;
    if !take(*input, *tag) return .INVALID;
    if tag == .ERROR return .PRODUCER_ERROR;
    input = payload;
    GAP :: cast(u32) Wire.Vis_Observation_Flags.HISTORY_GAP;
    if tag == .RESET_AND_TELL_VERSION {
        reset: Wire.Memory_Debugger_Version_Info;
        if !take(*input, *reset) || input.count != 0 return .INVALID;
        if reset.version != Wire.VIS_PROTOCOL_VERSION return .UNSUPPORTED_VERSION;
        if reset.reserved != 0 || reset.reserved2 != 0 || reset.observation_flags > GAP
            || reset.default_allocator_proc_address == null return .INVALID;
        clear_session(s);
        s.ready = true;
        print("Memory session v%\n", reset.version);
        if reset.observation_flags == GAP print("HISTORY_GAP: earlier events unavailable\n");
        return .METADATA;
    }
    if !s.ready return .INVALID;
    if tag == .ADD_STRING {
        text: Wire.String_Info;
        if !take(*input, *text) || text.index < 0 || input.count != text.count
            || table_contains(*s.strings, text.index) return .INVALID;
        owned := copy_string(input);
        if owned.count != input.count return .INVALID;
        table_add(*s.strings, text.index, owned);
        return .METADATA;
    }
    if tag == .ADD_PROCEDURE_INFO {
        info: Wire.Packed_Stack_Trace_Procedure_Info;
        if !take(*input, *info) || input.count != 0 || info.reserved != 0
            || info.remote_address == null || table_contains(*s.procedures, cast(u64) info.remote_address)
            || !table_contains(*s.strings, info.name) || !table_contains(*s.strings, info.filename) return .INVALID;
        table_add(*s.procedures, cast(u64) info.remote_address, info);
        return .METADATA;
    }
    if tag == .ADD_STACK_TRACE {
        trace: Wire.Packed_Packed_Stack_Trace;
        if !take(*input, *trace.info) || trace.info.address == null
            || table_contains(*s.traces, cast(u64) trace.info.address)
            || input.count != cast(s64) trace.info.num_nodes * size_of(Wire.Stack_Trace_Node) return .INVALID;
        array_resize(*trace.nodes, cast(s64) trace.info.num_nodes, initialize = false);
        for * node: trace.nodes {
            if !take(*input, node) || !table_contains(*s.procedures, cast(u64) node.info) {
                array_free(trace.nodes);
                return .INVALID;
            }
        }
        table_add(*s.traces, cast(u64) trace.info.address, trace);
        return .METADATA;
    }
    if tag != .UPDATE_USAGE return .INVALID;
    header: Wire.Summary_Info;
    if !take(*input, *header) || header.reserved != 0 || header.observation_flags > GAP
        || header.cutoff <= s.cutoff || header.num_live < 0 || header.num_allocs_this_frame < 0
        || header.num_frees_this_frame < 0 return .INVALID;
    valid, total := usage_rows(s, header, input, false);
    if !valid return .INVALID;
    if header.observation_flags == GAP print("HISTORY_GAP: delta history incomplete\n");
    print("Update %: % live blocks, % bytes\n", header.cutoff, total.count, total.bytes);
    usage_rows(s, header, input, true);
    s.cutoff = header.cutoff;
    return .FRAME;
}
