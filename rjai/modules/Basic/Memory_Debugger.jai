// Memory debugging is ordinary Jai layered over Basic's allocation boundary.
#scope_file;

basic_visualization_release_resource :: (
    owner: u64,
    resource: u64,
) #no_context #compiler;

basic_visualization_resource_owner :: (
) -> identity: u64, active: bool #no_context #compiler;

basic_visualization_acquire_publisher_gate :: (
) -> resource: u64, acquired: bool #no_context #compiler;

Atomics :: #import "Atomics";
#if OS == .LINUX || OS == .MACOS { POSIX :: #import "POSIX"; }
Platform :: #import,file "../Platform/module.jai";
#if OS == .WINDOWS || Platform.HOST_OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    GetCurrentThreadId :: () -> u32 #foreign kernel32;
}
#if type_of(VISUALIZE_MEMORY_DEBUGGER) == bool {
    #assert !VISUALIZE_MEMORY_DEBUGGER || OS != .WASM,
        "Memory visualization uses a native desktop channel. Omit VISUALIZE_MEMORY_DEBUGGER for reports on Wasm.";
    VISUALIZER_ENABLED :: VISUALIZE_MEMORY_DEBUGGER;
    VISUALIZER_EAGER :: VISUALIZE_MEMORY_DEBUGGER;
} else {
    VISUALIZER_ENABLED :: OS != .WASM;
    VISUALIZER_EAGER :: false;
}

decimal_string :: (value: s64, storage: *[32]u8) -> string #no_context #no_aoc {
    if value <= 0 {
        storage.data[0] = #char "0";
        return .{data = storage.data, count = 1};
    }
    count: s64;
    remaining := cast(u64) value;
    while remaining > 0 {
        storage.data[count] = cast(u8) (#char "0" + remaining % 10);
        count += 1;
        remaining /= 10;
    }
    for index: 0..(count / 2)-1 {
        right := count - 1 - index;
        byte := storage.data[index];
        storage.data[index] = storage.data[right];
        storage.data[right] = byte;
    }
    return .{data = storage.data, count = count};
}

#if VISUALIZER_ENABLED {
Protocol :: #import "Protocol_For_Memory_Visualization";
Shared_Channel :: #import "Shared_Memory_Channel";

// One connection, one dictionary, one ordered batch. Definitions can enter
// the dictionary as soon as they are queued: a blocked batch always resumes
// at the same cursor and abandoning it always ends the connection.
Publisher_State :: struct {
    owner: u64;
    channel: Shared_Channel.Write_Channel;
    connected: bool;
    history_gap: bool;
    default_allocator: Allocator;
    next_token: u64;
    next_string: s64;
    entries: *Publisher_Entry;
    capacity, count: s64;

    snapshot: Tracker_Snapshot;
    sites: *Site_Usage;
    site_count, site_capacity: s64;
    frees: *Protocol.Frees_This_Frame;
    free_count, free_capacity: s64;
    batch: *u8;
    cursor, batch_count, batch_capacity: s64;
}

// Trace keys pin immutable interned storage. A site key names one allocator
// on that trace. Readers can use the site token alone as their table key.
Publisher_Entry :: struct {
    trace: *Trace_Record;
    is_site: bool;
    allocator: Allocator;
    token: u64;
    first_procedure: u64;
    site_claimed: bool;
    allocator_token: u64;
    cutoff: u64;
    index: s64;
}

Site_Usage :: struct {
    identity, allocator: *void;
    live_count, live_bytes: s64;
    allocation_count, allocation_bytes: s64;
}

publisher: Publisher_State;
publisher_busy: bool;
DEFAULT_ALLOCATOR_TOKEN :: cast(u64) 1;

// Never charge scratch storage to the observed allocator. Keep its capacity
// between updates but not across connections.
publisher_reserve :: (data: **$T, capacity: *s64, needed: s64) -> bool #no_context #no_aoc {
    if needed <= capacity.* return true;
    maximum := S64_MAX / size_of(T);
    if needed > maximum return false;
    next := ifx capacity.* > 0 then capacity.* else 16;
    while next < needed {
        if next > maximum / 2 {
            next = needed;
            break;
        }
        next *= 2;
    }
    storage := jai_runtime_default_allocator_proc(.RESIZE, next * size_of(T),
        capacity.* * size_of(T), data.*, null);
    if !storage return false;
    data.* = cast(*T) storage;
    capacity.* = next;
    return true;
}

// Prefix each scratch record with its exact wire length. Only the scratch
// cursor rounds up: a string can end between two aligned message headers.
publisher_message_pointer :: (state: *Publisher_State, size: s64) -> *u8 #no_context #no_aoc {
    if size <= 0 || size > S64_MAX - state.batch_count - 15 return null;
    offset := state.batch_count + size_of(s64);
    next := (offset + size + 7) & ~cast(s64) 7;
    if !publisher_reserve(*state.batch, *state.batch_capacity, next) return null;
    (cast(*s64) (state.batch + state.batch_count)).* = size;
    state.batch_count = next;
    result := state.batch + offset;
    raw_zero(result, size);
    return result;
}

publisher_add_string :: (
    state: *Publisher_State,
    index: s32,
    value: string,
) -> bool #no_context #no_aoc {
    if index < 0 || value.count < 0 || value.count > S32_MAX
        || value.count > S64_MAX - size_of(Protocol.String_Info)
    {
        return false;
    }
    size := size_of(Protocol.String_Info) + value.count;
    bytes := publisher_message_pointer(state, size);
    if bytes == null return false;
    info := cast(*Protocol.String_Info) bytes;
    info.* = .{tag = .ADD_STRING, index = index, count = cast(s32) value.count};
    raw_copy(bytes + size_of(Protocol.String_Info), value.data, value.count);
    return true;
}

publisher_add_procedure :: (
    state: *Publisher_State,
    token: u64,
    name: s32,
    filename: s32,
    line: s64,
    character: s64,
) -> bool #no_context #no_aoc {
    if token == 0 || name < 0 || filename < 0
        || line < S32_MIN || line > S32_MAX
        || character < S32_MIN || character > S32_MAX
    {
        return false;
    }
    bytes := publisher_message_pointer(state, size_of(Protocol.Packed_Stack_Trace_Procedure_Info));
    if bytes == null return false;
    info := cast(*Protocol.Packed_Stack_Trace_Procedure_Info) bytes;
    info.* = .{
        tag = .ADD_PROCEDURE_INFO,
        name = name,
        filename = filename,
        line = cast(s32) line,
        character = cast(s32) character,
        remote_address = cast(*void) token,
    };
    return true;
}

publisher_add_trace :: (
    state: *Publisher_State,
    trace: *Trace_Record,
    token: u64,
    first_procedure: u64,
) -> bool #no_context #no_aoc {
    node_count := ifx trace then trace.frames.count else 0;
    if node_count < 0 || node_count > S32_MAX
        || node_count > (S64_MAX - size_of(Protocol.Single_Stack_Trace_Info))
            / size_of(Protocol.Stack_Trace_Node)
    {
        return false;
    }
    nodes_bytes := node_count * size_of(Protocol.Stack_Trace_Node);
    total_bytes := size_of(Protocol.Single_Stack_Trace_Info) + nodes_bytes;
    bytes := publisher_message_pointer(state, total_bytes);
    if bytes == null return false;
    info := cast(*Protocol.Single_Stack_Trace_Info) bytes;
    info.* = .{
        tag = .ADD_STACK_TRACE,
        num_nodes = cast(s32) node_count,
        hash = ifx trace then trace.hash else 0,
        address = cast(*void) token,
    };
    nodes := cast(*Protocol.Stack_Trace_Node) (
        bytes + size_of(Protocol.Single_Stack_Trace_Info)
    );
    if trace != null {
        for index: 0..node_count-1 {
            frame := trace.frames[index];
            nodes[index] = .{
                next = null,
                info = cast(*void) (first_procedure + cast(u64) index),
                hash = trace.hash,
                call_depth = frame.call_depth,
                line_number = frame.callsite_line_number,
            };
        }
    }
    return true;
}

publisher_probe :: (
    entries: *Publisher_Entry, capacity: s64, trace: *Trace_Record, is_site: bool, allocator: Allocator,
) -> *Publisher_Entry #no_context #no_aoc {
    hash := hash_address(trace);
    if is_site {
        hash ^= hash_address(allocator.data) + 0x9e3779b97f4a7c15;
        hash ^= hash_address((cast(**void)*allocator.proc).*);
    }
    mask := cast(u64) (capacity - 1);
    while true {
        entry := entries + cast(s64) (hash & mask);
        if !entry.token || (entry.trace == trace && entry.is_site == is_site
            && entry.allocator.proc == allocator.proc && entry.allocator.data == allocator.data) return entry;
        hash += 1;
    }
    return null;
}

// Returned pointers are invalidated by the next insertion.
publisher_entry :: (
    state: *Publisher_State, trace: *Trace_Record, is_site: bool = false, allocator: Allocator = .{},
) -> *Publisher_Entry #no_context #no_aoc {
    capacity := state.capacity;
    if state.count >= capacity - capacity / 4 {
        if capacity > (S64_MAX / size_of(Publisher_Entry)) / 2 return null;
        next := ifx capacity then capacity * 2 else 16;
        bytes := next * size_of(Publisher_Entry);
        entries := cast(*Publisher_Entry) metadata_allocate(bytes);
        if !entries return null;
        raw_zero(entries, bytes);
        for i: 0..capacity-1 {
            old := state.entries + i;
            if !old.token continue;
            slot := publisher_probe(entries, next, old.trace, old.is_site, old.allocator);
            slot.* = old.*;
        }
        metadata_release(state.entries, capacity * size_of(Publisher_Entry));
        state.entries = entries;
        state.capacity = next;
    }
    return publisher_probe(state.entries, state.capacity, trace, is_site, allocator);
}

publisher_trace :: (state: *Publisher_State, trace: *Trace_Record) -> *Publisher_Entry #no_context #no_aoc {
    entry := publisher_entry(state, trace);
    if !entry || entry.token return entry;
    count := ifx trace then trace.frames.count else 0;
    if count < 0 || count > (cast(s64) S32_MAX + 1 - state.next_string) / 2
        || state.next_token > U64_MAX_VALUE - cast(u64) count - 1 return null;
    first := state.next_token;
    for i: 0..count-1 {
        frame := trace.frames[i];
        name := cast(s32) state.next_string;
        if !publisher_add_string(state, name, frame.procedure_name)
            || !publisher_add_string(state, name + 1, frame.source_file)
            || !publisher_add_procedure(state, state.next_token, name, name + 1,
                frame.procedure_line_number, frame.procedure_character_number) return null;
        state.next_token += 1;
        state.next_string += 2;
    }
    if !publisher_add_trace(state, trace, state.next_token, first) || !trace_retain_owned(trace) return null;
    entry.* = .{trace = trace, token = state.next_token, first_procedure = first};
    state.next_token += 1;
    state.count += 1;
    return entry;
}

publisher_allocator :: (
    state: *Publisher_State, allocator: Allocator, entry: *Publisher_Entry,
) -> u64 #no_context #no_aoc {
    if allocator.proc == state.default_allocator.proc && allocator.data == state.default_allocator.data {
        return DEFAULT_ALLOCATOR_TOKEN;
    }
    if entry.trace {
        address := (cast(**void)*allocator.proc).*;
        for frame, i: entry.trace.frames {
            if frame.procedure_address == address return entry.first_procedure + cast(u64) i;
        }
    }
    if state.next_token == U64_MAX_VALUE return 0;
    token := state.next_token;
    if !publisher_add_procedure(state, token, 0, 1, 0, 0) return 0;
    state.next_token += 1;
    return token;
}

publisher_site :: (
    state: *Publisher_State, trace: *Trace_Record, allocator: Allocator,
) -> *Site_Usage #no_context #no_aoc {
    entry := publisher_entry(state, trace, true, allocator);
    if !entry return null;
    if !entry.token {
        canonical := publisher_trace(state, trace);
        if !canonical return null;
        allocator_token := publisher_allocator(state, allocator, canonical);
        if !allocator_token return null;
        token := canonical.token;
        if canonical.site_claimed {
            if state.next_token == U64_MAX_VALUE return null;
            token = state.next_token;
            state.next_token += 1;
            if !publisher_add_trace(state, trace, token, canonical.first_procedure) return null;
        } else canonical.site_claimed = true;

        // The trace insertion may have resized the table or used the same slot.
        entry = publisher_entry(state, trace, true, allocator);
        if !entry return null;
        entry.* = .{trace = trace, is_site = true, allocator = allocator, token = token,
                    allocator_token = allocator_token};
        state.count += 1;
    }
    if entry.cutoff != state.snapshot.cutoff {
        if !publisher_reserve(*state.sites, *state.site_capacity, state.site_count + 1) return null;
        entry.cutoff = state.snapshot.cutoff;
        entry.index = state.site_count;
        state.sites[entry.index] = .{identity = cast(*void) entry.token, allocator = cast(*void) entry.allocator_token};
        state.site_count += 1;
    }
    return state.sites + entry.index;
}

publisher_summarize :: (state: *Publisher_State) -> bool #no_context #no_aoc {
    frame := state.snapshot;
    state.site_count = 0;
    state.free_count = 0;
    for i: 0..frame.record_count-1 {
        record := frame.records + i;
        site := publisher_site(state, record.trace, record.allocator);
        if !site || site.live_count == S64_MAX || site.live_bytes > S64_MAX - record.size return false;
        site.live_count += 1;
        site.live_bytes += record.size;
    }
    for i: 0..frame.delta_count-1 {
        delta := frame.deltas + i;
        site := publisher_site(state, delta.allocation_trace, delta.allocator);
        if !site return false;
        if delta.kind == .ALLOCATION {
            // Exactly one allocation delta per (trace, allocator).
            site.allocation_count = delta.count;
            site.allocation_bytes = delta.bytes;
        } else {
            release: *void;
            if delta.release_trace {
                entry := publisher_trace(state, delta.release_trace);
                if !entry return false;
                release = cast(*void) entry.token;
            }
            if !publisher_reserve(*state.frees, *state.free_capacity, state.free_count + 1) return false;
            state.frees[state.free_count] = .{
                common = .{delta.count, delta.bytes, site.identity, site.allocator},
                free_site_trace = release,
            };
            state.free_count += 1;
        }
    }
    return true;
}

publisher_build_frame :: (state: *Publisher_State) -> bool #no_context #no_aoc {
    frame := state.snapshot;
    flags := ifx state.history_gap then cast(u32) Protocol.Vis_Observation_Flags.HISTORY_GAP else 0;
    if !state.next_token {
        reset := cast(*Protocol.Memory_Debugger_Version_Info) publisher_message_pointer(
            state, size_of(Protocol.Memory_Debugger_Version_Info));
        if !reset return false;
        reset.* = .{
            tag = .RESET_AND_TELL_VERSION,
            version = Protocol.VIS_PROTOCOL_VERSION,
            default_allocator_proc_address = cast(*void) DEFAULT_ALLOCATOR_TOKEN,
            observation_flags = flags,
        };
        if !publisher_add_string(state, 0, "allocator") || !publisher_add_string(state, 1, "")
            || !publisher_add_procedure(state, DEFAULT_ALLOCATOR_TOKEN, 0, 1, 0, 0) return false;
        state.next_token = DEFAULT_ALLOCATOR_TOKEN + 1;
        state.next_string = 2;
    }
    if !publisher_summarize(state) return false;
    live_count, allocation_count: s64;
    free_count := state.free_count;
    for i: 0..state.site_count-1 {
        if state.sites[i].live_count live_count += 1;
        if state.sites[i].allocation_count allocation_count += 1;
    }
    if live_count > S32_MAX || allocation_count > S32_MAX || free_count > S32_MAX return false;
    usage_size := size_of(Protocol.Summary_Info) + live_count * size_of(Protocol.Packed_Summary)
        + allocation_count * size_of(Protocol.Allocs_This_Frame) + free_count * size_of(Protocol.Frees_This_Frame);
    usage_bytes := publisher_message_pointer(state, usage_size);
    if !usage_bytes return false;
    usage := cast(*Protocol.Summary_Info) usage_bytes;
    usage.* = .{
        tag = .UPDATE_USAGE,
        num_live = cast(s32) live_count,
        num_allocs_this_frame = cast(s32) allocation_count,
        num_frees_this_frame = cast(s32) free_count,
        observation_flags = flags,
        cutoff = frame.cutoff,
    };
    cursor := usage_bytes + size_of(Protocol.Summary_Info);

    for i: 0..state.site_count-1 {
        site := state.sites + i;
        if !site.live_count continue;
        summary := cast(*Protocol.Packed_Summary) cursor;
        summary.* = .{
            common = .{site.live_count, site.live_bytes, site.identity, site.allocator},
            allocations_since_last_visualizer_update = site.allocation_count,
            bytes_allocated_since_last_visualizer_update = site.allocation_bytes,
        };
        cursor += size_of(Protocol.Packed_Summary);
    }
    for i: 0..state.site_count-1 {
        site := state.sites + i;
        if !site.allocation_count continue;
        summary := cast(*Protocol.Allocs_This_Frame) cursor;
        summary.common = .{site.allocation_count, site.allocation_bytes, site.identity, site.allocator};
        cursor += size_of(Protocol.Allocs_This_Frame);
    }
    if free_count memcpy(cursor, state.frees, free_count * size_of(Protocol.Frees_This_Frame));
    return true;
}

basic_visualization_connect_writer :: (name: string) -> owner: u64, resource: u64 #no_context #compiler;

publisher_open :: () -> bool, Shared_Channel.Write_Channel {
    name := Protocol.MEMORY_VISUALIZATION_CHANNEL_NAME;
    if #compile_time {
        // Unlike a direct user channel, the writer cannot outlive this
        // invocation even if the host retains a callback it registered.
        channel: Shared_Channel.Write_Channel;
        channel.transport.owner, channel.transport.resource = basic_visualization_connect_writer(name);
        channel.state = .CONNECTING;
        return channel.transport.resource != 0, channel;
    }
    return Shared_Channel.writer_connect(name);
}

publisher_disconnect :: (state: *Publisher_State, retired := false) #no_context #no_aoc {
    // A previous VM invocation has already unmapped the writer. Never inspect
    // its header, even to signal DISCONNECTED. The transport delivers EOF.
    if state.connected && !retired Shared_Channel.writer_release_channel(*state.channel);
    if state.snapshot.cutoff snapshot_release(state.snapshot);
    for i: 0..state.capacity-1 {
        entry := state.entries + i;
        if entry.token && !entry.is_site trace_release_owned(entry.trace);
    }
    metadata_release(state.entries, state.capacity * size_of(Publisher_Entry));
    metadata_release(state.batch, state.batch_capacity);
    metadata_release(state.sites, state.site_capacity * size_of(Site_Usage));
    metadata_release(state.frees, state.free_capacity * size_of(Protocol.Frees_This_Frame));
    gap := state.history_gap || state.next_token != 0;
    state.* = .{history_gap = gap};
    #if !VISUALIZER_EAGER {
        tracker_enter();
        if tracker_recording tracker_stop_requested = true;
        finish_delta_operation_locked();
    }
}

publisher_send :: (state: *Publisher_State) #no_context #no_aoc {
    while state.cursor < state.batch_count {
        size := (cast(*s64) (state.batch + state.cursor)).*;
        result, message := Shared_Channel.writer_reserve_message(*state.channel, size);
        if result == .BUSY return;
        if result == .TOO_LARGE {
            // A session that sent only definitions is not a clean EOF.
            Shared_Channel.writer_set_terminal_fault(*state.channel, Protocol.FRAME_TOO_LARGE);
            write_string("Memory visualization needs ", true);
            write_number(size, to_standard_error = true);
            write_string(" payload bytes plus framing; viewer channel capacity is ", true);
            write_number(state.channel.data_size, to_standard_error = true);
            write_string(" bytes. Restart the viewer with a larger --channel-mib value.\n", true);
        }
        if result != .READY {
            publisher_disconnect(state);
            return;
        }
        payload := state.cursor + size_of(s64);
        memcpy(message.user_write_pointer, state.batch + payload, size);
        next := (payload + size + 7) & ~cast(s64) 7;
        // UPDATE_USAGE is always last. Publication, not building a frame or
        // sending an earlier definition, consumes the frozen deltas.
        committed: bool;
        if next == state.batch_count committed = commit_visualizer_usage(state.snapshot, *message);
        else committed = Shared_Channel.writer_commit_message(*message);
        if !committed {
            Shared_Channel.writer_abort_message(*message);
            publisher_disconnect(state);
            return;
        }
        state.cursor = next;
    }
    snapshot_release(state.snapshot);
    state.snapshot = .{};
    state.cursor = 0;
    state.batch_count = 0;
    state.history_gap = false;
}

#scope_export;
// Call once per frame. Never wait for a reader or publish a partial operation.
memory_visualizer_per_frame_update :: () #no_debug {
    owner, gate: u64;
    if #compile_time {
        acquired: bool;
        gate, acquired = basic_visualization_acquire_publisher_gate();
        if !acquired return;
        active: bool;
        owner, active = basic_visualization_resource_owner();
        if !active return;
    } else {
        tracker_enter();
        if publisher_busy {
            tracker_leave();
            return;
        }
        publisher_busy = true;
        tracker_leave();
    }
    defer {
        if #compile_time basic_visualization_release_resource(owner, gate);
        else {
            tracker_enter();
            publisher_busy = false;
            tracker_leave();
        }
    }
    state := *publisher;
    if state.owner != owner publisher_disconnect(state, retired = true);
    state.owner = owner;
    if !state.connected {
        ok, channel := publisher_open();
        if !ok return;
        state.channel = channel;
        state.connected = true;
    }
    status := Shared_Channel.writer_advance_connection(*state.channel);
    if status != .READY {
        if status != .BUSY || state.channel.state == .BUSY publisher_disconnect(state);
        return;
    }
    if !state.snapshot.cutoff {
        result, snapshot := tracker_snapshot(true);
        if result == .BUSY {
            if !Shared_Channel.writer_check_peer(*state.channel) publisher_disconnect(state);
            return;
        }
        if result == .METADATA_FAILURE {
            Shared_Channel.writer_set_terminal_fault(*state.channel, Protocol.SNAPSHOT_FAILED);
            publisher_disconnect(state);
            write_string("Memory visualization could not capture a complete snapshot.\n", true);
            return;
        }
        state.snapshot = snapshot;
        if !state.next_token {
            state.default_allocator = context.default_allocator;
            if !state.default_allocator.proc state.default_allocator = context.allocator;
            #if !VISUALIZER_EAGER state.history_gap = true;
        }
        if !publisher_build_frame(state) {
            Shared_Channel.writer_set_terminal_fault(*state.channel, Protocol.ENCODING_FAILED);
            publisher_disconnect(state);
            write_string("Memory visualization could not prepare a complete frame.\n", true);
            return;
        }
        // The serialized batch and dictionary now own everything needed to
        // resume. Keep only the frozen deltas until UPDATE_USAGE commits.
        snapshot_release_records(*state.snapshot);
    }
    publisher_send(state);
}
}

#scope_file;

raw_copy :: (destination: *u8, source: *u8, count: s64) #no_context {
    if count > 0 memcpy(destination, source, count);
}

raw_zero :: (destination: *void, count: s64) #no_context {
    if count > 0 memset(destination, 0, count);
}

Tracker_Slot_State :: enum u8 {
    EMPTY :: 0;
    LIVE :: 1;
    REMOVED :: 2;
    TYPED_PAYLOAD :: 3;
}

Trace_Frame :: struct {
    procedure_name: string;
    source_file: string;
    procedure_address: *void;
    procedure_line_number: s64;
    procedure_character_number: s64;
    callsite_line_number: u32;
    call_depth: u32;
}

Trace_Record :: struct {
    references: s64;
    allocation_size: s64;
    hash: u64;
    frames: [] Trace_Frame;
    release_next: *Trace_Record;
}

Allocation_Record :: struct {
    lifetime_id: u64;
    // TYPED_PAYLOAD slots hold only a payload key (memory) and the raw
    // address of its LIVE record. They own no lifetime, trace or bytes.
    #overlay(lifetime_id) payload_base: *void;
    memory: *void;
    size: s64;
    allocator: Allocator;
    trace: *Trace_Record;
    exempt: bool;
    // Zero for raw allocations. Power-of-two alignment fits in existing padding.
    typed_alignment_log2: u8;
    // A nonzero tag is meaningful only to the matching active operation.
    // IDs never repeat, so unlinking the operation expires its tags in place.
    provisional_parent_id: u64;
}

Prior_Observation :: enum u8 {
    LIVE;
    RETIRED;
    TRANSFERRED;
}

Allocation_Event_Provenance :: enum u8 {
    DELEGATED_CALL;
    BACKING_OWNER;
}

Allocation_Transition :: enum u8 {
    ACQUIRED;
    RELEASED;
    RESIZED;
}

Allocation_Event :: struct {
    provenance: Allocation_Event_Provenance;
    transition: Allocation_Transition;
    lifetime_id: u64;
    memory: *void;
    allocator: Allocator;
    allocation_trace: *Trace_Record;
    release_trace: *Trace_Record;
    old_extent: s64;
    new_extent: s64;
}

Provisional_Event :: struct {
    next: *Provisional_Event;
    event: Allocation_Event;
    suppressed: bool;
}

Tracker_Slot :: struct {
    state: Tracker_Slot_State;
    record: Allocation_Record;
}

Trace_Intern_Slot :: struct {
    state: Tracker_Slot_State;
    trace: *Trace_Record;
}

Delta_Kind :: enum u8 {
    ALLOCATION;
    RELEASE;
}

Delta_Slot :: struct {
    state: Tracker_Slot_State;
    kind: Delta_Kind;
    allocator: Allocator;
    allocation_trace: *Trace_Record;
    release_trace: *Trace_Record;
    count: s64;
    bytes: s64;
}

Delta_Key :: struct {
    kind: Delta_Kind;
    allocator: Allocator;
    allocation_trace: *Trace_Record;
    release_trace: *Trace_Record;
}

// Only live rows are copied, not hash-table holes. References in both
// arrays are independently retained until this snapshot is released.
Tracker_Snapshot :: struct {
    records: *Allocation_Record;
    record_count, record_bytes: s64;
    deltas: *Delta_Slot;
    delta_count, delta_bytes: s64;
    cutoff: u64;
    complete: bool;
}

Tracker_Probe_Kind :: enum u8 {
    FOUND;
    VACANT;
    EXHAUSTED;
}

Tracker_Probe :: struct {
    kind: Tracker_Probe_Kind;
    index: s64;
}

#scope_export;
Allocation_Operation_Kind :: enum u8 {
    ALLOCATE;
    FREE;
    RESIZE;
    BACKING_ACQUIRE;
    BACKING_RELEASE;
    CAPS_QUERY;
}

Allocation_Operation_Phase :: enum u8 {
    PREPARING;
    ALLOCATOR_CALLBACK;
    SELECTED_NOTIFICATION;
    COMPLETING;
}

Allocation_Operation :: struct {
    #scope_file;
    next: *Allocation_Operation;
    thread_identity: u64;
    operation_identity: u64;
    kind: Allocation_Operation_Kind;
    phase: Allocation_Operation_Phase;
    typed_alignment_log2: u8;
    allocator: Allocator;
    input_memory: *void;
    input_size: s64;
    result_memory: *void;
    result_size: s64;
    entry_trace: *Stack_Trace_Node;
    prior: Allocation_Record;
    has_prior: bool;
    prior_borrowed: bool;
    prior_owner_identity: u64;
    prior_observation: Prior_Observation;
    prior_unobserved_mutation: bool;
    pending_free_event: bool;
    pending_release_trace: *Trace_Record;
    provisional_events: *Provisional_Event;
    provisional_events_tail: *Provisional_Event;
    tracks_individual: bool;
    delegated: bool;
}
#scope_file;

tracker_lock: s32;
tracker_slots: *Tracker_Slot;
tracker_capacity: s64;
tracker_count: s64;
tracker_payload_count: s64;
// Keys needed to restore LIVE priors held outside the table, including typed payloads.
tracker_restore_keys: s64;
tracker_removed: s64;
tracker_revision: u64;
tracker_next_lifetime_id: u64 = 1;
tracker_next_operation_identity: u64 = 1;
trace_intern_slots: *Trace_Intern_Slot;
trace_intern_capacity: s64;
trace_intern_count: s64;
trace_intern_removed: s64;
tracker_delta_slots: *Delta_Slot;
tracker_delta_capacity: s64;
tracker_delta_count: s64;
tracker_delta_removed: s64;
tracker_incomplete: bool;
tracker_pending: s64;
tracker_visualizer_cutoff: u64;
active_allocation_operations: *Allocation_Operation;

tracker_enter :: () #no_context {
    // The critical sections are bounded table operations. No allocator,
    // formatter, logger, or caller callback runs while this lock is held.
    while Atomics.atomic_swap(*tracker_lock, 1) != 0 {
        while Atomics.atomic_read(*tracker_lock) != 0 {}
    }
}

U64_MAX_VALUE :: ~cast(u64) 0;

tracker_leave :: () #no_context {
    Atomics.atomic_write(*tracker_lock, 0);
}

hash_address :: (memory: *void) -> u64 #no_context #no_aoc {
    value := cast(u64) memory;
    value ^= value >> 30;
    value *= 0xbf58476d1ce4e5b9;
    value ^= value >> 27;
    value *= 0x94d049bb133111eb;
    value ^= value >> 31;
    return value;
}

hash_byte :: (hash: *u64, value: u8) #no_context #no_aoc {
    hash.* ^= cast(u64) value;
    hash.* *= 0x100000001b3;
}

hash_word :: (hash: *u64, value: u64) #no_context #no_aoc {
    for index: 0..7 {
        hash_byte(hash, cast(u8) ((value >> (index * 8)) & 0xff));
    }
}

hash_string :: (hash: *u64, value: string) #no_context #no_aoc {
    if value.count <= 0 return;
    for index: 0..value.count-1 hash_byte(hash, value[index]);
    hash_byte(hash, 0xff);
}

strings_equal :: (left: string, right: string) -> bool #no_context {
    if left.count != right.count return false;
    if left.count <= 0 return true;
    for index: 0..left.count-1 {
        if left[index] != right[index] return false;
    }
    return true;
}

copy_string_to_memory :: (destination: *u8, source: string) #no_context {
    raw_copy(destination, source.data, source.count);
}

allocator_is_bulk_lifetime :: (owner: *Allocation_Operation) -> bool {
    allocator := owner.allocator;
    if allocator.proc == null return false;

    thread_identity := owner.thread_identity;
    tracker_enter();
    frame := active_allocation_operations;
    while frame != null {
        if frame.thread_identity == thread_identity
            && frame.kind == .CAPS_QUERY
            && frame.allocator.proc == allocator.proc
            && frame.allocator.data == allocator.data
        {
            // CAPS is a caller callback. If it re-enters Basic on this thread,
            // do not query it recursively or hold the tracker lock across it.
            tracker_incomplete = true;
            tracker_leave();
            return false;
        }
        frame = frame.next;
    }
    query: Allocation_Operation;
    query.kind = .CAPS_QUERY;
    query.phase = .ALLOCATOR_CALLBACK;
    query.allocator = allocator;
    query.thread_identity = thread_identity;
    query.prior_owner_identity = owner.operation_identity;
    query.next = active_allocation_operations;
    active_allocation_operations = *query;
    tracker_leave();

    caps := allocator_caps_bits(allocator, null);

    tracker_enter();
    operation_unlink_locked(*query);
    tracker_leave();

    // HINT_* flags do not decide ownership. Only the allocator's explicit FREE
    // capability says that one Basic.free releases an individual allocation.
    return (caps & cast(u64) cast(u32) Allocator_Caps.FREE) == 0;
}

trace_cycle :: (head: *Stack_Trace_Node) -> bool #no_context {
    slow := head;
    fast := head;
    while fast != null && fast.next != null {
        slow = slow.next;
        fast = fast.next.next;
        if slow == fast return true;
    }
    return false;
}

capture_trace :: (head: *Stack_Trace_Node) -> *Trace_Record #no_context {
    if trace_cycle(head) return null;

    frame_count: s64;
    text_bytes: s64;
    node := head;
    while node != null {
        if frame_count == S64_MAX return null;
        frame_count += 1;
        if node.info != null {
            name_count := node.info.name.count;
            path_count := node.info.location.fully_pathed_filename.count;
            if name_count < 0 || path_count < 0 || path_count > S64_MAX - 2
                || text_bytes > S64_MAX - name_count
                || text_bytes + name_count > S64_MAX - path_count - 2
            {
                return null;
            }
            text_bytes += name_count + path_count + 2;
        }
        node = node.next;
    }

    if frame_count > S64_MAX / size_of(Trace_Frame) return null;
    frame_bytes := frame_count * size_of(Trace_Frame);
    header_bytes := size_of(Trace_Record);
    if frame_count > 0 && frame_bytes / size_of(Trace_Frame) != frame_count return null;
    if header_bytes > S64_MAX - frame_bytes
        || header_bytes + frame_bytes > S64_MAX - text_bytes
    {
        return null;
    }
    total_bytes := header_bytes + frame_bytes + text_bytes;
    allocation := cast(*u8) metadata_allocate(total_bytes);
    if allocation == null return null;

    record := cast(*Trace_Record) allocation;
    raw_zero(record, size_of(Trace_Record));
    record.references = 1;
    record.allocation_size = total_bytes;
    record.hash = 0xcbf29ce484222325;
    record.frames.count = frame_count;
    record.frames.data = cast(*Trace_Frame) (allocation + header_bytes);
    text := allocation + header_bytes + frame_bytes;
    node = head;
    if frame_count > 0 {
        for index: 0..frame_count-1 {
            frame := record.frames.data + index;
            info := ifx node.info then node.info else null;
            frame.procedure_name = .{data = text, count = ifx info then info.name.count else 0};
            if info {
                copy_string_to_memory(text, info.name);
                text += info.name.count;
                hash_string(*record.hash, info.name);
                frame.source_file = .{data = text, count = info.location.fully_pathed_filename.count};
                copy_string_to_memory(text, info.location.fully_pathed_filename);
                text += info.location.fully_pathed_filename.count;
                hash_string(*record.hash, info.location.fully_pathed_filename);
                frame.procedure_address = info.procedure_address;
                hash_word(*record.hash, cast(u64) info.location.line_number);
                hash_word(*record.hash, cast(u64) info.location.character_number);
            } else {
                frame.source_file = .{};
                frame.procedure_address = null;
                hash_byte(*record.hash, 0);
            }
            frame.procedure_line_number = ifx info
                then info.location.line_number
                else 0;
            frame.procedure_character_number = ifx info
                then info.location.character_number
                else 0;
            frame.callsite_line_number = node.line_number;
            frame.call_depth = node.call_depth;
            hash_word(*record.hash, cast(u64) node.line_number);
            hash_word(*record.hash, cast(u64) node.call_depth);
            node = node.next;
        }
    }
    return trace_intern(record);
}

trace_intern_probe :: (
    slots: *Trace_Intern_Slot,
    capacity: s64,
    candidate: *Trace_Record,
) -> probe: Tracker_Probe, first_removed: s64 #no_context {
    if slots == null || capacity <= 0 return .{kind = .EXHAUSTED}, -1;
    start := candidate.hash & cast(u64) (capacity - 1);
    first_removed: s64 = -1;
    offset: s64;
    while offset < capacity {
        index := cast(s64) ((start + cast(u64) offset) & cast(u64) (capacity - 1));
        slot := slots + index;
        if slot.state == .EMPTY {
            return .{
                kind = .VACANT,
                index = ifx first_removed >= 0 then first_removed else index,
            }, first_removed;
        }
        if slot.state == .REMOVED {
            if first_removed < 0 first_removed = index;
        } else if slot.trace.hash == candidate.hash
            && trace_frames_equal(slot.trace, candidate)
        {
            return .{kind = .FOUND, index = index}, first_removed;
        }
        offset += 1;
    }
    if first_removed >= 0 return .{kind = .VACANT, index = first_removed}, first_removed;
    return .{kind = .EXHAUSTED}, -1;
}

trace_intern_insert_raw :: (
    slots: *Trace_Intern_Slot,
    capacity: s64,
    trace: *Trace_Record,
) -> bool #no_context #no_aoc {
    if slots == null || capacity <= 0 return false;
    start := trace.hash & cast(u64) (capacity - 1);
    offset: s64;
    while offset < capacity {
        index := cast(s64) ((start + cast(u64) offset) & cast(u64) (capacity - 1));
        slot := slots + index;
        if slot.state == .EMPTY {
            slot.trace = trace;
            slot.state = .LIVE;
            return true;
        }
        offset += 1;
    }
    return false;
}

trace_intern :: (candidate: *Trace_Record) -> *Trace_Record #no_context #no_aoc {
    while true {
        tracker_enter();
        replacement_probe, _ := trace_intern_probe(
            trace_intern_slots,
            trace_intern_capacity,
            candidate,
        );
        if replacement_probe.kind == .FOUND {
            existing := trace_intern_slots[replacement_probe.index].trace;
            if existing.references == S64_MAX {
                tracker_incomplete = true;
                tracker_leave();
                metadata_release(candidate, candidate.allocation_size);
                return null;
            }
            existing.references += 1;
            tracker_leave();
            metadata_release(candidate, candidate.allocation_size);
            return existing;
        }
        limit := trace_intern_capacity - trace_intern_capacity / 4;
        if replacement_probe.kind == .VACANT && trace_intern_capacity > 0
            && trace_intern_count + trace_intern_removed < limit
        {
            slot := trace_intern_slots + replacement_probe.index;
            if slot.state == .REMOVED trace_intern_removed -= 1;
            slot.trace = candidate;
            slot.state = .LIVE;
            trace_intern_count += 1;
            tracker_revision += 1;
            tracker_leave();
            return candidate;
        }

        old_capacity := trace_intern_capacity;
        new_capacity: s64 = 16;
        if old_capacity > 0 {
            if trace_intern_count < old_capacity / 2 {
                new_capacity = old_capacity;
            } else if old_capacity > (S64_MAX / size_of(Trace_Intern_Slot)) / 2 {
                tracker_incomplete = true;
                tracker_leave();
                metadata_release(candidate, candidate.allocation_size);
                return null;
            } else {
                new_capacity = old_capacity * 2;
            }
        }
        tracker_leave();

        if new_capacity <= 0 || new_capacity > S64_MAX / size_of(Trace_Intern_Slot) {
            tracker_mark_incomplete();
            metadata_release(candidate, candidate.allocation_size);
            return null;
        }
        candidate_bytes := new_capacity * size_of(Trace_Intern_Slot);
        replacement := cast(*Trace_Intern_Slot) metadata_allocate(candidate_bytes);
        if replacement == null {
            tracker_mark_incomplete();
            metadata_release(candidate, candidate.allocation_size);
            return null;
        }
        raw_zero(replacement, candidate_bytes);

        tracker_enter();
        if trace_intern_capacity != old_capacity {
            tracker_leave();
            metadata_release(replacement, candidate_bytes);
            continue;
        }
        probe, _ := trace_intern_probe(
            trace_intern_slots,
            trace_intern_capacity,
            candidate,
        );
        if probe.kind == .FOUND {
            existing := trace_intern_slots[probe.index].trace;
            if existing.references == S64_MAX {
                tracker_incomplete = true;
                tracker_leave();
                metadata_release(replacement, candidate_bytes);
                metadata_release(candidate, candidate.allocation_size);
                return null;
            }
            existing.references += 1;
            tracker_leave();
            metadata_release(replacement, candidate_bytes);
            metadata_release(candidate, candidate.allocation_size);
            return existing;
        }
        if trace_intern_count + 1 >= new_capacity - new_capacity / 4 {
            tracker_leave();
            metadata_release(replacement, candidate_bytes);
            continue;
        }
        valid := true;
        index: s64;
        while index < trace_intern_capacity {
            old_slot := trace_intern_slots + index;
            if old_slot.state == .LIVE
                && !trace_intern_insert_raw(
                    replacement,
                    new_capacity,
                    old_slot.trace,
                )
            {
                valid = false;
                break;
            }
            index += 1;
        }
        if !valid
            || !trace_intern_insert_raw(replacement, new_capacity, candidate)
        {
            tracker_incomplete = true;
            tracker_leave();
            metadata_release(replacement, candidate_bytes);
            metadata_release(candidate, candidate.allocation_size);
            return null;
        }
        old_slots := trace_intern_slots;
        old_bytes := trace_intern_capacity * size_of(Trace_Intern_Slot);
        trace_intern_slots = replacement;
        trace_intern_capacity = new_capacity;
        trace_intern_count += 1;
        trace_intern_removed = 0;
        tracker_revision += 1;
        tracker_leave();
        if old_slots != null metadata_release(old_slots, old_bytes);
        return candidate;
    }
}

trace_release_locked :: (trace: *Trace_Record) -> *Trace_Record #no_context #no_aoc {
    if trace == null return null;
    if trace.references <= 0 {
        tracker_incomplete = true;
        return null;
    }
    trace.references -= 1;
    if trace.references == 0 {
        probe, _ := trace_intern_probe(
            trace_intern_slots,
            trace_intern_capacity,
            trace,
        );
        if probe.kind == .FOUND {
            slot := trace_intern_slots + probe.index;
            slot.trace = null;
            slot.state = .REMOVED;
            trace_intern_count -= 1;
            trace_intern_removed += 1;
        } else {
            tracker_incomplete = true;
        }
        return trace;
    }
    return null;
}

trace_release_owned :: (trace: *Trace_Record) #no_context {
    tracker_enter();
    released := trace_release_locked(trace);
    tracker_leave();
    if released != null metadata_release(released, released.allocation_size);
}

trace_retain_owned :: (trace: *Trace_Record) -> bool #no_context #no_aoc {
    if trace == null return true;
    tracker_enter();
    if trace.references == S64_MAX {
        tracker_incomplete = true;
        tracker_leave();
        return false;
    }
    trace.references += 1;
    tracker_leave();
    return true;
}

tracker_record_keys :: (record: *Allocation_Record) -> s64 #no_context {
    return ifx record.typed_alignment_log2 then 2 else 1;
}

tracker_committed_keys :: () -> s64 #no_context {
    return tracker_count + tracker_payload_count + tracker_restore_keys;
}

tracker_capacity_has_room :: (capacity: s64, removed: s64, needed: s64) -> bool #no_context {
    // Rehashing can erase every tombstone while callbacks still own priors.
    used := tracker_committed_keys() + removed;
    return used + needed <= capacity - capacity / 4;
}

tracker_probe :: (
    slots: *Tracker_Slot,
    capacity: s64,
    memory: *void,
    key_kind: Tracker_Slot_State = .LIVE,
) -> Tracker_Probe #no_context {
    if slots == null || capacity <= 0 return .{kind = .EXHAUSTED};
    mask := cast(u64) (capacity - 1);
    start := hash_address(memory) & mask;
    first_removed: s64 = -1;
    probe: s64 = 0;
    while probe < capacity {
        index := cast(s64) ((start + cast(u64) probe) & mask);
        slot := slots + index;
        if slot.state == .EMPTY {
            return .{
                kind = .VACANT,
                index = ifx first_removed >= 0 then first_removed else index,
            };
        }
        if slot.state == .REMOVED {
            if first_removed < 0 first_removed = index;
        } else if slot.record.memory == memory && slot.state == key_kind {
            return .{kind = .FOUND, index = index};
        }
        probe += 1;
    }
    if first_removed >= 0 return .{kind = .VACANT, index = first_removed};
    return .{kind = .EXHAUSTED};
}

tracker_payload :: (record: *Allocation_Record) -> *void #no_context {
    if !record.typed_alignment_log2 return null;
    return typed_payload_address(record.memory, cast(s64) 1 << record.typed_alignment_log2);
}

tracker_insert_locked :: (record: *Allocation_Record) -> bool #no_context {
    probe := tracker_probe(tracker_slots, tracker_capacity, record.memory);
    if probe.kind != .VACANT return false;
    slot := tracker_slots + probe.index;
    if record.lifetime_id == 0
        && (tracker_next_lifetime_id == 0
            || tracker_next_lifetime_id == U64_MAX_VALUE)
    {
        return false;
    }
    if slot.state == .REMOVED tracker_removed -= 1;
    if record.lifetime_id == 0 {
        record.lifetime_id = tracker_next_lifetime_id;
        tracker_next_lifetime_id += 1;
    }
    slot.record = record.*;
    slot.state = .LIVE;
    tracker_count += 1;
    if record.typed_alignment_log2 {
        payload := tracker_payload(record);
        alias := tracker_probe(tracker_slots, tracker_capacity, payload, .TYPED_PAYLOAD);
        if alias.kind == .VACANT {
            key := tracker_slots + alias.index;
            if key.state == .REMOVED tracker_removed -= 1;
            key.state = .TYPED_PAYLOAD;
            key.record.memory = payload;
            key.record.payload_base = record.memory;
            tracker_payload_count += 1;
        } else {
            slot.record.typed_alignment_log2 = 0;
            tracker_incomplete = true;
        }
    }
    return true;
}

tracker_retire_slot_locked :: (slot: *Tracker_Slot) #no_context {
    if slot.record.typed_alignment_log2 {
        payload := tracker_payload(*slot.record);
        alias := tracker_probe(tracker_slots, tracker_capacity, payload, .TYPED_PAYLOAD);
        if alias.kind == .FOUND {
            key := tracker_slots + alias.index;
            key.record = .{};
            key.state = .REMOVED;
            tracker_payload_count -= 1;
            tracker_removed += 1;
        } else tracker_incomplete = true;
    }
    slot.record = .{};
    slot.state = .REMOVED;
    tracker_count -= 1;
    tracker_removed += 1;
}

tracker_mark_incomplete :: () #no_context {
    tracker_enter();
    tracker_incomplete = true;
    tracker_leave();
}

caps_query_thread_identity :: () -> u64 #no_context {
    #if Platform.IS_CROSS {
        if #compile_time {
            #if Platform.HOST_OS == .WINDOWS return GetCurrentThreadId();
            else {
                Host :: #import "POSIX"(Platform.HOST_OS, Platform.HOST_CPU);
                return cast(u64) Host.pthread_self();
            }
        }
    }
    #if OS == .LINUX || OS == .MACOS { return cast(u64) POSIX.pthread_self(); }
    else #if OS == .WINDOWS { return GetCurrentThreadId(); }
    else { return 0; }
}

// Only a completed move or retirement makes the old address reusable.
// A positive failure leaves the input alive, as does an in-place resize.
resize_surrendered_input :: (frame: *Allocation_Operation) -> bool #no_context {
    return frame.kind == .RESIZE
        && (frame.phase == .SELECTED_NOTIFICATION || frame.phase == .COMPLETING)
        && frame.result_memory != frame.input_memory
        && (frame.result_memory != null || frame.result_size <= 0);
}

operation_claim_prior_locked :: (frame: *Allocation_Operation) #no_context #no_aoc {
    probe := tracker_probe(tracker_slots, tracker_capacity, frame.input_memory);
    if probe.kind == .FOUND {
        slot := tracker_slots + probe.index;
        // A post-resize observer cannot assume the old address still
        // belongs to this provider. Another allocator may already own it.
        if frame.phase == .COMPLETING && resize_surrendered_input(frame)
            && (slot.record.allocator.proc != frame.allocator.proc
                || slot.record.allocator.data != frame.allocator.data) return;
        frame.prior = slot.record;
        frame.has_prior = true;
        tracker_retire_slot_locked(slot);
        tracker_restore_keys += tracker_record_keys(*frame.prior);
        return;
    }

    ancestor := active_allocation_operations;
    while ancestor != null {
        if ancestor.thread_identity == frame.thread_identity
            && ancestor.kind != .CAPS_QUERY
            && ancestor.has_prior
            && !ancestor.prior_borrowed
            && ancestor.prior_observation == .LIVE
            && ancestor.prior.memory == frame.input_memory
            && ancestor.prior.allocator.proc == frame.allocator.proc
            && ancestor.prior.allocator.data == frame.allocator.data
            && (frame.kind != .RESIZE || frame.input_size <= ancestor.prior.size)
        {
            frame.prior = ancestor.prior;
            frame.has_prior = true;
            frame.prior_borrowed = true;
            frame.prior_owner_identity = ancestor.operation_identity;
            return;
        }
        ancestor = ancestor.next;
    }
}

Operation_Mismatch :: enum_flags u8 {
    NONE :: 0;
    ALLOCATOR_PROC;
    ALLOCATOR_DATA;
    EXCESS_SIZE;
}

Report :: #import,file "../Runtime_Support/report_labels.jai";

write_operation_site :: (depth: s64, name: string, file: string, line: u32) #no_context {
    write_string("  ", true);
    write_number(depth, to_standard_error = true);
    write_string(": ", true);
    write_string(name, true);
    write_string(" (", true);
    write_string(file, true);
    if depth && line {
        write_string(":", true);
        write_number(line, to_standard_error = true);
    }
    write_string(")\n", true);
}

write_saved_trace :: (label: string, trace: *Trace_Record) #no_context {
    write_string(label, true);
    if !trace || !trace.frames.count {
        write_string("  stack trace unavailable\n", true);
        return;
    }
    for site, depth: trace.frames {
        write_operation_site(depth, site.procedure_name, site.source_file, site.callsite_line_number);
    }
}

write_operation_trace :: (frame: *Allocation_Operation) #no_context {
    // The caller still owns this stack. Don't allocate to report a bad free.
    write_string("attempted at:\n", true);
    node := frame.entry_trace;
    depth: s64;
    while node && node.info && depth < 64 {
        write_operation_site(depth, node.info.name, node.info.location.fully_pathed_filename, node.line_number);
        depth += 1;
        node = node.next;
    }
    if !depth write_string("  stack trace unavailable\n", true);
}

write_operation_help :: (message: string) #no_context {
    Report.report_label("   = help: ", "\e[1;32m");
    write_string(message, true);
    write_string("\n", true);
}

// Only the process heap can outlive an arbitrary caller. Custom allocators
// (including child heaps) and replacement hooks retain synchronous dispatch.
#if OS != .WASM && REPLACEMENT_INTERFACE == Memory_Debugger_Interface {
    Runtime :: #import "Runtime_Support";
    Exit_Libc :: #system_library "libc";
    QUARANTINE_BYTES :: 16 * 1024 * 1024;
    FREED_BYTE :: 0xdd;
    Freed_Block :: struct {
        memory: *u8;
        size: s64;
        payload_offset: s64;
        allocation: *Trace_Record;
        release: *Trace_Record;
    }

    // Owned by tracker_lock. Only a miss in the live table needs a scan.
    quarantine: [4096] Freed_Block;
    quarantine_head, quarantine_count, quarantine_bytes: s64;
    quarantine_started: bool;

    heap_check_abort :: (status: s32) #foreign Exit_Libc "_exit";
    #if OS == .LINUX {
        on_exit :: (callback: #type (status: s32, data: *void) #c_call, data: *void) -> s32 #foreign Exit_Libc;
    }

    report_freed_block :: (block: Freed_Block, reason: string, attempt: *Allocation_Operation, offset: s64 = 0) #no_context {
        Report.runtime_report_error();
        write_string(reason, true);
        write_string(" 0x", true);
        write_nonnegative_number(cast(u64) block.memory, 16, true);
        write_string(" (", true);
        write_number(block.size, to_standard_error = true);
        write_string(" bytes)", true);
        if attempt {
            write_string("\n", true);
            write_operation_trace(attempt);
        } else {
            write_string(": poison changed at offset +", true);
            write_number(offset, to_standard_error = true);
            write_string("\n", true);
        }
        write_saved_trace("first freed at:\n", block.release);
        write_saved_trace("originally allocated at:\n", block.allocation);
        // May already be running an exit handler.
        heap_check_abort(1);
    }

    reject_quarantined_input :: (frame: *Allocation_Operation) #no_context {
        // The entire extent is unavailable for reuse, including aligned
        // payloads whose static type (and hence back-pointer lookup) was lost.
        address := cast(u64) frame.input_memory;
        tracker_enter();
        for i: 0..quarantine_count-1 {
            block := *quarantine[(quarantine_head + i) % quarantine.count];
            base := cast(u64) block.memory;
            if address >= base && address - base < cast(u64) block.size {
                // Take both traces out of circulation before unlocking.
                found := block.*;
                block.release = null;
                block.allocation = null;
                tracker_leave();
                reason := ifx frame.kind == .FREE then "double free of" else "realloc of freed memory at";
                report_freed_block(found, reason, frame);
                return;
            }
        }
        tracker_leave();
    }

    // Enter and return with the tracker locked, but never scan payloads,
    // release memory or report errors under the tracker lock.
    quarantine_evict_locked :: () #no_context {
        block := quarantine[quarantine_head];
        quarantine_head = (quarantine_head + 1) % quarantine.count;
        quarantine_bytes -= block.size;
        quarantine_count -= 1;
        tracker_leave();
        for i: block.payload_offset..block.size-1 {
            if block.memory[i] != FREED_BYTE {
                report_freed_block(block, "write to freed memory at", null, i);
            }
        }
        jai_runtime_default_allocator_proc(.FREE, 0, 0, block.memory, null);
        trace_release_owned(block.release);
        trace_release_owned(block.allocation);
        tracker_enter();
    }

    #if OS == .LINUX {
        quarantine_on_exit :: (status: s32, data: *void) #c_call {
            if status == 0 quarantine_drain();
        }
    }

    quarantine_drain :: () #c_call {
        tracker_enter();
        while quarantine_count quarantine_evict_locked();
        tracker_leave();
    }

    #scope_module;
    quarantine_free :: (frame: *Allocation_Operation) -> bool #no_context {
        if #compile_time || frame.allocator.proc != default_allocator_proc || frame.allocator.data
            || !frame.has_prior || frame.prior_borrowed || frame.prior.allocator.proc != default_allocator_proc
            || frame.prior.allocator.data || frame.prior.size <= 0 || frame.prior.size > QUARANTINE_BYTES return false;

        block: Freed_Block;
        block.memory = xx frame.input_memory;
        block.size = frame.prior.size;
        if trace_retain_owned(frame.prior.trace) block.allocation = frame.prior.trace;
        if recording_deltas() {
            if trace_retain_owned(frame.pending_release_trace) block.release = frame.pending_release_trace;
        } else block.release = capture_trace(frame.entry_trace);
        // Preserve the back-pointer used by typed free for over-aligned T.
        // A second free must recover the same base, not 0xdddddddddddddddd.
        payload := cast(*u8) tracker_payload(*frame.prior);
        if payload block.payload_offset = payload - block.memory;
        memset(block.memory + block.payload_offset, FREED_BYTE, block.size - block.payload_offset);

        tracker_enter();
        // A shared library can unload before process exit. Only register a
        // callback in an image that owns the system entry point.
        #if #exists(Runtime.DEFINE_SYSTEM_ENTRY_POINT) && Runtime.DEFINE_SYSTEM_ENTRY_POINT {
            if !quarantine_started {
                quarantine_started = true;
                #if OS == .LINUX {
                    tracker_leave();
                    if on_exit(quarantine_on_exit, null) != 0 {
                        Report.runtime_report_error();
                        write_string("cannot register the freed-memory check at exit\n", true);
                        heap_check_abort(1);
                    }
                    tracker_enter();
                } else #if #exists(Runtime.runtime_register_heap_check) {
                    Runtime.runtime_register_heap_check(quarantine_drain);
                }
            }
        }
        while quarantine_count == quarantine.count || quarantine_bytes + block.size > QUARANTINE_BYTES {
            quarantine_evict_locked();
        }
        quarantine[(quarantine_head + quarantine_count) % quarantine.count] = block;
        quarantine_count += 1;
        quarantine_bytes += block.size;
        tracker_leave();
        return true;
    }
    #scope_file;
} else {
    #scope_module;
    quarantine_free :: (frame: *Allocation_Operation) -> bool #no_context { return false; }
    #scope_file;
}

// A tracker miss alone is inconclusive: raw allocations can even reuse a
// previously tracked address. Only Basic's child heap has an exact live list;
// general IS_THIS_YOURS queries need not establish liveness or accept stale input.
validate_untracked_free :: (frame: *Allocation_Operation) {
    owner := frame.allocator;
    reason: string;
    if owner.proc == heap_allocator_proc {
        if !owner.proc(.IS_THIS_YOURS, 0, 0, frame.input_memory, owner.data) {
            reason = "not a live block of this heap (possible double free)";
        }
    } else #if OS != .WASM {
        if !#compile_time && owner.proc == default_allocator_proc && (cast(u64) frame.input_memory & 15) != 0 {
            reason = "the default allocator returns 16-byte aligned blocks";
        }
    }
    if !reason return;
    Report.runtime_report_error();
    write_string("invalid free of untracked address 0x", true);
    write_nonnegative_number(cast(u64) frame.input_memory, 16, true);
    write_string(": ", true);
    write_string(reason, true);
    write_string("\n", true);
    write_operation_help("free the original allocation pointer exactly once");
    write_operation_trace(frame);
    exit(1);
}

// The current call still owns the prior record and both traces here. Use
// runtime output directly: Basic logging and formatting can allocate.
report_operation_mismatch :: (
    frame: *Allocation_Operation,
    mismatch: Operation_Mismatch,
) #no_context {
    Report.runtime_report_error(false);
    write_string(ifx frame.kind == .FREE then "free" else "realloc", true);
    write_string(" on tracked address 0x", true);
    write_nonnegative_number(cast(u64) frame.input_memory, 16, true);
    if mismatch & .ALLOCATOR_PROC write_string(": allocator.proc mismatch", true);
    if mismatch & .ALLOCATOR_DATA write_string(": allocator.data mismatch", true);
    if mismatch & .EXCESS_SIZE {
        write_string(": old_size ", true);
        write_number(frame.input_size, to_standard_error = true);
        write_string(" exceeds tracked size ", true);
        write_number(frame.prior.size, to_standard_error = true);
    }
    write_string("\n", true);
    if mismatch & (.ALLOCATOR_PROC | .ALLOCATOR_DATA) {
        write_operation_help("use the original allocator, including its data pointer");
    }
    if mismatch & .EXCESS_SIZE {
        write_operation_help("pass the old allocation size in bytes, not the requested new size");
    }
    write_operation_trace(frame);
    write_saved_trace("originally allocated at:\n", frame.prior.trace);
}

#scope_module;

operation_begin :: (
    frame: *Allocation_Operation,
    kind: Allocation_Operation_Kind,
    allocator: Allocator,
    input_memory: *void,
    input_size: s64,
    entry_trace: *Stack_Trace_Node,
    phase: Allocation_Operation_Phase = .PREPARING,
    result_memory: *void = null,
    result_size: s64 = 0,
) #no_context #no_aoc {
    frame.* = .{
        kind = kind,
        phase = phase,
        delegated = phase == .COMPLETING,
        result_memory = result_memory,
        result_size = result_size,
        allocator = allocator,
        input_memory = input_memory,
        input_size = input_size,
        entry_trace = entry_trace,
        prior_observation = .LIVE,
        thread_identity = caps_query_thread_identity(),
        tracks_individual = true,
    };

    tracker_enter();
    // Never wrap or recycle an ID: surviving records may still carry it.
    if tracker_next_operation_identity == 0
        || tracker_next_operation_identity == U64_MAX_VALUE
    {
        tracker_incomplete = true;
    } else {
        frame.operation_identity = tracker_next_operation_identity;
        tracker_next_operation_identity += 1;
    }
    // A direct RESIZE notification comes *after* the raw callback. Take
    // custody now: CAPS can reuse the old address. If this is a bulk alias
    // we restore the backing record rather than consuming it as a resize.
    if input_memory != null && (kind == .BACKING_RELEASE || resize_surrendered_input(frame)) {
        operation_claim_prior_locked(frame);
    }
    tracker_pending += 1;
    frame.next = active_allocation_operations;
    active_allocation_operations = frame;
    tracker_revision += 1;
    tracker_leave();
}

operation_classify_allocator :: (frame: *Allocation_Operation) #no_aoc {
    if frame == null return;
    bulk_lifetime := allocator_is_bulk_lifetime(frame);
    mismatch: Operation_Mismatch;
    tracker_enter();
    frame.tracks_individual = !bulk_lifetime;
    if bulk_lifetime {
        // A bulk allocator's first payload can alias its backing block.
        if frame.has_prior operation_resolve_prior_locked(frame, .LIVE);
        tracker_pending -= 1;
    } else if frame.input_memory != null {
        if !resize_surrendered_input(frame) operation_claim_prior_locked(frame);
        if frame.has_prior && !frame.prior_borrowed {
            if frame.prior.allocator.proc != frame.allocator.proc mismatch |= .ALLOCATOR_PROC;
            if frame.prior.allocator.data != frame.allocator.data mismatch |= .ALLOCATOR_DATA;
            if mismatch tracker_incomplete = true;
            // A shortened []T passes only the prefix to preserve, not the
            // original allocation size. Only an excess is noteworthy.
            if frame.kind == .RESIZE && frame.input_size > frame.prior.size mismatch |= .EXCESS_SIZE;
            if mismatch {
                // Nested calls can be forwarding an outer allocator request.
                parent := frame.next;
                while parent != null && parent.thread_identity != frame.thread_identity {
                    parent = parent.next;
                }
                if parent != null mismatch = .NONE;
            }
        }
    }
    tracker_revision += 1;
    tracker_leave();
    #if REPLACEMENT_INTERFACE == Memory_Debugger_Interface {
        if mismatch report_operation_mismatch(frame, mismatch);
        if frame.phase == .PREPARING && frame.tracks_individual && !frame.has_prior && frame.input_memory {
            #if OS != .WASM {
                // Child heaps own their own liveness checks. Their backing
                // storage may itself be quarantined by the process heap.
                if !#compile_time && frame.allocator.proc == default_allocator_proc
                    && (frame.kind == .FREE || frame.kind == .RESIZE) reject_quarantined_input(frame);
            }
            if frame.kind == .FREE validate_untracked_free(frame);
        }
    }
}

operation_set_phase :: (
    frame: *Allocation_Operation,
    phase: Allocation_Operation_Phase,
    result_memory: *void = null,
    result_size: s64 = 0,
    typed_alignment_log2: u8 = 0,
) #no_context #no_aoc {
    tracker_enter();
    frame.typed_alignment_log2 = typed_alignment_log2;
    frame.phase = phase;
    frame.result_memory = result_memory;
    frame.result_size = result_size;
    tracker_revision += 1;
    tracker_leave();
}

// Moving over-aligned storage is a logical resize but two allocator events.
// Both bases are still live here. Transfer only the exemption, and only if
// the default tracker admitted both typed allocations.
tracker_inherit_typed_exemption :: (old_base: *void, new_base: *void) #no_context #no_aoc {
    tracker_enter();
    defer tracker_leave();
    old := tracker_probe(tracker_slots, tracker_capacity, old_base);
    if old.kind != .FOUND return;
    source := tracker_slots + old.index;
    if !source.record.typed_alignment_log2 || !source.record.exempt return;
    next := tracker_probe(tracker_slots, tracker_capacity, new_base);
    if next.kind != .FOUND return;
    destination := tracker_slots + next.index;
    if !destination.record.typed_alignment_log2 return;
    destination.record.exempt = true;
    tracker_revision += 1;
}

#scope_file;

operation_unlink_locked :: (frame: *Allocation_Operation) #no_context #no_aoc {
    if active_allocation_operations == frame {
        active_allocation_operations = frame.next;
        return;
    }
    previous := active_allocation_operations;
    while previous != null && previous.next != frame previous = previous.next;
    if previous != null previous.next = frame.next;
    else tracker_incomplete = true;
}

operation_matches_identity :: (
    frame: *Allocation_Operation,
    identity: u64,
) -> bool #no_context {
    // Neither CAPS queries nor operations after exhaustion have an ID.
    return identity != 0 && frame.operation_identity == identity;
}

operation_find_owner_locked :: (identity: u64) -> *Allocation_Operation #no_context {
    owner := active_allocation_operations;
    while owner != null && !operation_matches_identity(owner, identity) owner = owner.next;
    return owner;
}

operation_nearest_callback_locked :: (
    current: *Allocation_Operation,
) -> *Allocation_Operation #no_context #no_aoc {
    thread := ifx current then current.thread_identity else caps_query_thread_identity();
    operation := active_allocation_operations;
    while operation != null {
        if operation != current
            && operation.thread_identity == thread
        {
            if operation.kind == .CAPS_QUERY
                && operation.prior_owner_identity != 0
            {
                return operation_find_owner_locked(operation.prior_owner_identity);
            }
            if operation.phase == .ALLOCATOR_CALLBACK
                && operation.kind != .CAPS_QUERY
            {
                return operation;
            }
        }
        operation = operation.next;
    }
    return null;
}

operation_provisional_owner :: (current: *Allocation_Operation) -> *Allocation_Operation #no_context #no_aoc {
    tracker_enter();
    owner := operation_nearest_callback_locked(current);
    tracker_leave();
    return owner;
}

operation_record_provisional_event :: (
    current: *Allocation_Operation,
    transition: Allocation_Transition,
    record: Allocation_Record,
    release_trace: *Trace_Record = null,
    owner: *Allocation_Operation = null,
) #no_context #no_aoc {
    if transition == .RELEASED {
        if !recording_deltas() return;
        owner = operation_provisional_owner(current);
    }
    if owner == null return;
    event := cast(*Provisional_Event) metadata_allocate(size_of(Provisional_Event));
    if event == null {
        tracker_mark_incomplete();
        return;
    }
    semantic_event: Allocation_Event = .{
        provenance = ifx current
            && (current.kind == .BACKING_ACQUIRE || current.kind == .BACKING_RELEASE)
            then .BACKING_OWNER
            else .DELEGATED_CALL,
        transition = transition,
        lifetime_id = record.lifetime_id,
        memory = record.memory,
        allocator = record.allocator,
        allocation_trace = record.trace,
        release_trace = release_trace,
        old_extent = ifx transition == .RELEASED then record.size else 0,
        new_extent = ifx transition == .ACQUIRED then record.size else 0,
    };
    event.* = .{
        event = semantic_event,
    };
    // operation_provisional_owner selected an active owner on this thread.
    // A CAPS callback can stage a result while that owner is still preparing
    // the request, or allocate scratch during its selected notification.
    tracker_enter();
    if owner.provisional_events_tail != null {
        owner.provisional_events_tail.next = event;
    } else {
        owner.provisional_events = event;
    }
    owner.provisional_events_tail = event;
    tracker_leave();
}

// A failed borrower leaves its owner's claim intact. A mutation, even by
// a borrower, ends the right to restore the prior. Only the owner holds a
// trace reference; it is released after unlocking unless republished.
operation_resolve_prior_locked :: (
    frame: *Allocation_Operation,
    outcome: Prior_Observation,
) #no_context #no_aoc {
    owner := frame;
    if frame.prior_borrowed {
        if outcome == .LIVE {
            frame.has_prior = false;
            return;
        }
        owner = operation_find_owner_locked(frame.prior_owner_identity);
        if owner == null {
            tracker_incomplete = true;
            return;
        }
    }
    if owner.prior_observation == .LIVE {
        tracker_restore_keys -= tracker_record_keys(*owner.prior);
    }
    if frame.prior_borrowed {
        owner.prior_observation = outcome;
        if !frame.delegated owner.prior_unobserved_mutation = true;
    } else if frame.prior_observation != .LIVE {
        // A borrower already consumed the prior. Validate that observation
        // against the outer operation before relinquishing its record.
        if outcome == .LIVE || (!frame.delegated && frame.prior_unobserved_mutation) {
            tracker_incomplete = true;
        } else if !frame.delegated && outcome == .TRANSFERRED {
            probe := tracker_probe(tracker_slots, tracker_capacity, frame.result_memory);
            if probe.kind != .FOUND {
                tracker_incomplete = true;
            } else {
                record := tracker_slots[probe.index].record;
                if !operation_matches_identity(frame, record.provisional_parent_id)
                    || record.size != frame.result_size
                {
                    tracker_incomplete = true;
                }
            }
        }
    } else if outcome == .LIVE || !frame.delegated {
        if outcome != .LIVE tracker_incomplete = true;
        if tracker_insert_locked(*frame.prior) frame.prior.trace = null;
        else tracker_incomplete = true;
    }
    frame.has_prior = false;
}

delta_subtract_locked :: (
    key: Delta_Key,
    count: s64,
    bytes: s64,
    removed: *Delta_Slot,
) -> bool #no_context #no_aoc {
    probe := delta_probe(tracker_delta_slots, tracker_delta_capacity, key);
    if probe.kind != .FOUND return false;
    slot := tracker_delta_slots + probe.index;
    if count <= 0 || bytes < 0 || slot.count < count || slot.bytes < bytes
        || (slot.count == count && slot.bytes != bytes)
    {
        return false;
    }
    slot.count -= count;
    slot.bytes -= bytes;
    if slot.count == 0 {
        removed.* = slot.*;
        slot.* = .{};
        slot.state = .REMOVED;
        tracker_delta_count -= 1;
        tracker_delta_removed += 1;
    }
    tracker_revision += 1;
    return true;
}

tracker_suppress_provisional_release :: (
    frame: *Allocation_Operation,
    lifetime_id: u64,
) -> bool #no_context #no_aoc {
    if !recording_deltas() return false;
    if frame == null || lifetime_id == 0 return false;
    event := frame.provisional_events;
    while event != null {
        if !event.suppressed
            && event.event.provenance == .DELEGATED_CALL
            && event.event.transition == .RELEASED
            && event.event.lifetime_id == lifetime_id
        {
            removed: Delta_Slot = .{};
            tracker_enter();
            #if VISUALIZER_ENABLED {
                key: Delta_Key = .{
                    kind = .RELEASE,
                    allocator = event.event.allocator,
                    allocation_trace = event.event.allocation_trace,
                    release_trace = event.event.release_trace,
                };
                if !delta_subtract_locked(
                    key,
                    1,
                    event.event.old_extent,
                    *removed,
                ) {
                    tracker_incomplete = true;
                    tracker_leave();
                    return false;
                }
            }
            event.suppressed = true;
            tracker_leave();
            if removed.state == .LIVE {
                trace_release_owned(removed.allocation_trace);
                trace_release_owned(removed.release_trace);
            }
            return true;
        }
        event = event.next;
    }
    return false;
}

// Only a live child consumed by this operation can confer an exemption.
// A provisional event alone may refer to a freed use of the same address.
tracker_adopt_child :: (
    frame: *Allocation_Operation,
    memory: *void,
    size: s64,
) -> exempt: bool #no_context #no_aoc {
    if frame.operation_identity == 0 || frame.provisional_events == null return false;
    removed_delta: Delta_Slot = .{};
    delta_removed := false;
    tracker_enter();
    record_probe := tracker_probe(tracker_slots, tracker_capacity, memory);
    if record_probe.kind != .FOUND {
        tracker_leave();
        return false;
    }
    record_slot := tracker_slots + record_probe.index;
    record := record_slot.record;
    if !operation_matches_identity(frame, record.provisional_parent_id) {
        tracker_leave();
        return false;
    }
    // A forwarding allocator may round up. Remove the entire child event
    // and publish the extent actually requested from the outer allocator.
    if record.size < size {
        tracker_incomplete = true;
        tracker_leave();
        return false;
    }
    child_event: *Provisional_Event;
    event := frame.provisional_events;
    while event != null {
        if !event.suppressed
            && event.event.provenance == .DELEGATED_CALL
            && event.event.transition == .ACQUIRED
            && event.event.lifetime_id == record.lifetime_id
            && event.event.memory == memory
            && event.event.new_extent == record.size
        {
            child_event = event;
            break;
        }
        event = event.next;
    }
    if child_event == null {
        tracker_incomplete = true;
        tracker_leave();
        return false;
    }
    if recording_deltas() {
        key: Delta_Key = .{
            kind = .ALLOCATION,
            allocator = record.allocator,
            allocation_trace = record.trace,
        };
        if !delta_subtract_locked(key, 1, record.size, *removed_delta) {
            tracker_incomplete = true;
            tracker_leave();
            return false;
        }
        delta_removed = removed_delta.state == .LIVE;
    }
    tracker_retire_slot_locked(record_slot);
    child_event.suppressed = true;
    tracker_revision += 1;
    tracker_leave();
    if record.trace != null trace_release_owned(record.trace);
    if delta_removed {
        trace_release_owned(removed_delta.allocation_trace);
        trace_release_owned(removed_delta.release_trace);
    }
    return record.exempt;
}

#scope_module;

operation_retired :: (frame: *Allocation_Operation) -> bool #no_context {
    if frame.kind == .RESIZE {
        return (frame.phase == .SELECTED_NOTIFICATION || frame.phase == .COMPLETING)
            && frame.result_memory == null && frame.result_size <= 0;
    }
    return (frame.kind == .FREE || frame.kind == .BACKING_RELEASE)
        && frame.phase != .SELECTED_NOTIFICATION;
}

operation_finish :: (frame: *Allocation_Operation) #no_context #no_aoc {
    // A FREE notifies before dispatch, a RESIZE only after it. A null
    // nonpositive resize retired the prior; a positive failure did not.
    retired := operation_retired(frame);
    pending_release_trace := frame.pending_release_trace;
    if frame.pending_free_event && retired
        && frame.delegated && frame.has_prior
    {
        tracker_suppress_provisional_release(
            frame,
            frame.prior.lifetime_id,
        );
        if recording_deltas() {
            allocation_event_commit(.{
                provenance = .DELEGATED_CALL,
                transition = .RELEASED,
                lifetime_id = frame.prior.lifetime_id,
                allocator = frame.prior.allocator,
                allocation_trace = frame.prior.trace,
                release_trace = pending_release_trace,
                old_extent = frame.prior.size,
            });
        }
        operation_record_provisional_event(
            frame,
            .RELEASED,
            frame.prior,
            pending_release_trace,
        );
    }
    frame.pending_free_event = false;
    frame.pending_release_trace = null;
    tracker_enter();
    if frame.has_prior {
        outcome := Prior_Observation.LIVE;
        if retired outcome = .RETIRED;
        else if frame.kind == .RESIZE && frame.result_memory != null outcome = .TRANSFERRED;
        operation_resolve_prior_locked(frame, outcome);
    }

    if frame.tracks_individual tracker_pending -= 1;
    frame.phase = .COMPLETING;
    cleanup_events := frame.provisional_events;
    parent := ifx cleanup_events then operation_nearest_callback_locked(frame) else null;
    if parent != null {
        if parent.operation_identity == 0 {
            tracker_incomplete = true;
        } else {
            event := cleanup_events;
            while event != null {
                if !event.suppressed && event.event.transition == .ACQUIRED {
                    probe := tracker_probe(
                        tracker_slots,
                        tracker_capacity,
                        event.event.memory,
                    );
                    if probe.kind == .FOUND {
                        record := tracker_slots[probe.index].record;
                        if record.lifetime_id == event.event.lifetime_id
                            && operation_matches_identity(frame, record.provisional_parent_id)
                        {
                            tracker_slots[probe.index].record.provisional_parent_id =
                                parent.operation_identity;
                        }
                    }
                }
                event = event.next;
            }
            if parent.provisional_events_tail != null {
                parent.provisional_events_tail.next = cleanup_events;
            } else {
                parent.provisional_events = cleanup_events;
            }
            parent.provisional_events_tail = frame.provisional_events_tail;
            cleanup_events = null;
            frame.provisional_events = null;
            frame.provisional_events_tail = null;
        }
    }
    operation_unlink_locked(frame);
    tracker_revision += 1;
    finish_delta_operation_locked();

    if pending_release_trace != null trace_release_owned(pending_release_trace);
    if !frame.prior_borrowed && frame.prior.trace != null {
        trace_release_owned(frame.prior.trace);
        frame.prior.trace = null;
    }
    while cleanup_events != null {
        event := cleanup_events;
        cleanup_events = event.next;
        metadata_release(event, size_of(Provisional_Event));
    }
}

#scope_file;

// Transfers the trace reference on success or releases it on failure.
// Return the assigned lifetime in the caller's record, never by looking up
// the address again after unlocking.
tracker_insert :: (record: *Allocation_Record) -> bool #no_context #no_aoc {
    needed := tracker_record_keys(record);
    while true {
        tracker_enter();
        if tracker_capacity_has_room(tracker_capacity, tracker_removed, needed) {
            inserted := tracker_insert_locked(record);
            if !inserted tracker_incomplete = true;
            tracker_revision += 1;
            tracker_leave();
            if !inserted trace_release_owned(record.trace);
            return inserted;
        }

        old_capacity := tracker_capacity;
        new_capacity: s64 = 16;
        if old_capacity > 0 {
            if tracker_committed_keys() < old_capacity / 2 {
                // Rebuild away tombstones when occupancy is low; freed slots
                // alone must not grow the tracker without bound.
                new_capacity = old_capacity;
            } else if old_capacity > (S64_MAX / size_of(Tracker_Slot)) / 2 {
                tracker_incomplete = true;
                tracker_leave();
                trace_release_owned(record.trace);
                return false;
            } else {
                new_capacity = old_capacity * 2;
            }
        }
        tracker_leave();

        if new_capacity > S64_MAX / size_of(Tracker_Slot) {
            tracker_mark_incomplete();
            trace_release_owned(record.trace);
            return false;
        }
        slot_bytes := new_capacity * size_of(Tracker_Slot);
        if new_capacity <= 0 {
            tracker_mark_incomplete();
            trace_release_owned(record.trace);
            return false;
        }
        candidate := cast(*Tracker_Slot) metadata_allocate(slot_bytes);
        if candidate == null {
            tracker_mark_incomplete();
            trace_release_owned(record.trace);
            return false;
        }
        raw_zero(candidate, slot_bytes);

        tracker_enter();
        if tracker_capacity != old_capacity || !tracker_capacity_has_room(new_capacity, 0, needed) {
            tracker_leave();
            metadata_release(candidate, slot_bytes);
            continue;
        }
        old_slots := tracker_slots;
        old_bytes := tracker_capacity * size_of(Tracker_Slot);
        old_index: s64 = 0;
        rehash_valid := true;
        while old_index < tracker_capacity {
            old_slot := old_slots + old_index;
            if old_slot.state == .LIVE || old_slot.state == .TYPED_PAYLOAD {
                destination_probe := tracker_probe(
                    candidate,
                    new_capacity,
                    old_slot.record.memory,
                    old_slot.state,
                );
                if destination_probe.kind != .VACANT {
                    rehash_valid = false;
                    break;
                }
                target := candidate + destination_probe.index;
                target.* = old_slot.*;
            }
            old_index += 1;
        }
        if !rehash_valid {
            tracker_incomplete = true;
            tracker_leave();
            metadata_release(candidate, slot_bytes);
            trace_release_owned(record.trace);
            return false;
        }
        tracker_slots = candidate;
        tracker_capacity = new_capacity;
        tracker_removed = 0;
        inserted := tracker_insert_locked(record);
        if !inserted tracker_incomplete = true;
        tracker_revision += 1;
        tracker_leave();
        if old_slots != null metadata_release(old_slots, old_bytes);
        if !inserted trace_release_owned(record.trace);
        return inserted;
    }
}

delta_key_equal :: (slot: *Delta_Slot, key: Delta_Key) -> bool #no_context #no_aoc {
    return slot.kind == key.kind
        && slot.allocator.proc == key.allocator.proc
        && slot.allocator.data == key.allocator.data
        && slot.allocation_trace == key.allocation_trace
        && slot.release_trace == key.release_trace;
}

delta_hash :: (key: Delta_Key) -> u64 #no_context #no_aoc {
    // Each delta pins its interned traces. Neither address can be reused
    // while the key is in the table or in a frozen frame.
    hash := cast(u64) key.allocation_trace ^ cast(u64) key.kind;
    hash ^= cast(u64) key.release_trace
        + 0x9e3779b97f4a7c15 + (hash << 6) + (hash >> 2);
    hash ^= cast(u64) key.allocator.data
        + 0x9e3779b97f4a7c15 + (hash << 6) + (hash >> 2);
    hash ^= hash >> 30;
    hash *= 0xbf58476d1ce4e5b9;
    hash ^= hash >> 27;
    hash *= 0x94d049bb133111eb;
    hash ^= hash >> 31;
    return hash;
}

delta_probe :: (
    slots: *Delta_Slot,
    capacity: s64,
    key: Delta_Key,
) -> Tracker_Probe #no_context #no_aoc {
    if slots == null || capacity <= 0 return .{kind = .EXHAUSTED};
    mask := cast(u64) (capacity - 1);
    start := delta_hash(key) & mask;
    first_removed: s64 = -1;
    offset: s64;
    while offset < capacity {
        index := cast(s64) ((start + cast(u64) offset) & mask);
        slot := slots + index;
        if slot.state == .EMPTY {
            return .{
                kind = .VACANT,
                index = ifx first_removed >= 0 then first_removed else index,
            };
        }
        if slot.state == .REMOVED {
            if first_removed < 0 first_removed = index;
        } else if delta_key_equal(slot, key) {
            return .{kind = .FOUND, index = index};
        }
        offset += 1;
    }
    if first_removed >= 0 return .{kind = .VACANT, index = first_removed};
    return .{kind = .EXHAUSTED};
}

delta_key :: (source: *Delta_Slot) -> Delta_Key #no_context {
    return .{source.kind, source.allocator, source.allocation_trace, source.release_trace};
}

delta_insert_raw :: (
    slots: *Delta_Slot,
    capacity: s64,
    source: *Delta_Slot,
) -> bool #no_context #no_aoc {
    key := delta_key(source);
    probe := delta_probe(slots, capacity, key);
    if probe.kind != .VACANT return false;
    target := slots + probe.index;
    target.* = source.*;
    target.state = .LIVE;
    return true;
}

delta_retain_traces_locked :: (key: Delta_Key) -> bool #no_context #no_aoc {
    if key.allocation_trace != null && key.allocation_trace == key.release_trace
        && key.allocation_trace.references > S64_MAX - 2
    {
        tracker_incomplete = true;
        return false;
    }
    if (key.allocation_trace != null
            && key.allocation_trace != key.release_trace
            && key.allocation_trace.references == S64_MAX)
        || (key.release_trace != null
            && key.release_trace != key.allocation_trace
            && key.release_trace.references == S64_MAX)
    {
        tracker_incomplete = true;
        return false;
    }
    if key.allocation_trace key.allocation_trace.references += 1;
    if key.release_trace key.release_trace.references += 1;
    return true;
}

delta_add :: (
    key: Delta_Key,
    size: s64,
) -> bool #no_context #no_aoc {
    if size < 0 {
        tracker_mark_incomplete();
        return false;
    }
    while true {
        tracker_enter();
        probe := delta_probe(tracker_delta_slots, tracker_delta_capacity, key);
        if probe.kind == .FOUND {
            slot := tracker_delta_slots + probe.index;
            if slot.count == S64_MAX || slot.bytes > S64_MAX - size {
                tracker_incomplete = true;
                tracker_leave();
                return false;
            }
            slot.count += 1;
            slot.bytes += size;
            tracker_revision += 1;
            tracker_leave();
            return true;
        }
        limit := tracker_delta_capacity - tracker_delta_capacity / 4;
        if probe.kind == .VACANT && tracker_delta_capacity > 0
            && tracker_delta_count + tracker_delta_removed < limit
        {
            if !delta_retain_traces_locked(key) {
                tracker_leave();
                return false;
            }
            slot := tracker_delta_slots + probe.index;
            if slot.state == .REMOVED tracker_delta_removed -= 1;
            slot.state = .LIVE;
            slot.kind = key.kind;
            slot.allocator = key.allocator;
            slot.allocation_trace = key.allocation_trace;
            slot.release_trace = key.release_trace;
            slot.count = 1;
            slot.bytes = size;
            tracker_delta_count += 1;
            tracker_revision += 1;
            tracker_leave();
            return true;
        }

        old_capacity := tracker_delta_capacity;
        new_capacity: s64 = 16;
        if old_capacity > 0 {
            if tracker_delta_count < old_capacity / 2 {
                new_capacity = old_capacity;
            } else if old_capacity > (S64_MAX / size_of(Delta_Slot)) / 2 {
                tracker_incomplete = true;
                tracker_leave();
                return false;
            } else {
                new_capacity = old_capacity * 2;
            }
        }
        tracker_leave();

        if new_capacity <= 0 || new_capacity > S64_MAX / size_of(Delta_Slot) {
            tracker_mark_incomplete();
            return false;
        }
        candidate_bytes := new_capacity * size_of(Delta_Slot);
        candidate := cast(*Delta_Slot) metadata_allocate(candidate_bytes);
        if candidate == null {
            tracker_mark_incomplete();
            return false;
        }
        raw_zero(candidate, candidate_bytes);

        tracker_enter();
        if tracker_delta_capacity != old_capacity {
            tracker_leave();
            metadata_release(candidate, candidate_bytes);
            continue;
        }
        probe = delta_probe(tracker_delta_slots, tracker_delta_capacity, key);
        if probe.kind == .FOUND {
            slot := tracker_delta_slots + probe.index;
            if slot.count == S64_MAX || slot.bytes > S64_MAX - size {
                tracker_incomplete = true;
                tracker_leave();
                metadata_release(candidate, candidate_bytes);
                return false;
            }
            slot.count += 1;
            slot.bytes += size;
            tracker_revision += 1;
            tracker_leave();
            metadata_release(candidate, candidate_bytes);
            return true;
        }
        if tracker_delta_count + 1 >= new_capacity - new_capacity / 4 {
            tracker_leave();
            metadata_release(candidate, candidate_bytes);
            continue;
        }
        valid := true;
        index: s64;
        while index < tracker_delta_capacity {
            old_slot := tracker_delta_slots + index;
            if old_slot.state == .LIVE
                && !delta_insert_raw(candidate, new_capacity, old_slot)
            {
                valid = false;
                break;
            }
            index += 1;
        }
        if !valid || !delta_retain_traces_locked(key) {
            tracker_incomplete = true;
            tracker_leave();
            metadata_release(candidate, candidate_bytes);
            return false;
        }
        new_slot: Delta_Slot = .{
            state = .LIVE,
            kind = key.kind,
            allocator = key.allocator,
            allocation_trace = key.allocation_trace,
            release_trace = key.release_trace,
            count = 1,
            bytes = size,
        };
        if !delta_insert_raw(candidate, new_capacity, *new_slot) {
            tracker_incomplete = true;
            tracker_leave();
            if key.allocation_trace trace_release_owned(key.allocation_trace);
            if key.release_trace trace_release_owned(key.release_trace);
            metadata_release(candidate, candidate_bytes);
            return false;
        }
        old_slots := tracker_delta_slots;
        old_bytes := tracker_delta_capacity * size_of(Delta_Slot);
        tracker_delta_slots = candidate;
        tracker_delta_capacity = new_capacity;
        tracker_delta_count += 1;
        tracker_delta_removed = 0;
        tracker_revision += 1;
        tracker_leave();
        if old_slots != null metadata_release(old_slots, old_bytes);
        return true;
    }
}

// The live record and its compact viewer observation are admitted by the same
// Basic owner; a resize is represented as release plus acquisition.
allocation_event_commit :: (event: Allocation_Event) -> bool #no_context #no_aoc {
    #if VISUALIZER_ENABLED {
        if event.lifetime_id == 0
            || event.old_extent < 0 || event.new_extent < 0
        {
            tracker_mark_incomplete();
            return false;
        }
        if event.transition == .ACQUIRED {
            return delta_add(.{
                kind = .ALLOCATION,
                allocator = event.allocator,
                allocation_trace = event.allocation_trace,
            }, event.new_extent);
        }
        if event.transition == .RELEASED {
            return delta_add(.{
                kind = .RELEASE,
                allocator = event.allocator,
                allocation_trace = event.allocation_trace,
                release_trace = event.release_trace,
            }, event.old_extent);
        }
        released := delta_add(.{
            kind = .RELEASE,
            allocator = event.allocator,
            allocation_trace = event.allocation_trace,
            release_trace = event.release_trace,
        }, event.old_extent);
        acquired := delta_add(.{
            kind = .ALLOCATION,
            allocator = event.allocator,
            allocation_trace = event.allocation_trace,
        }, event.new_extent);
        return released && acquired;
    }
    return true;
}

// A tracker operation pins the history policy from entry through final
// adoption. A heap retirement without an operation pins it via tracker_pending.
// This also keeps release traces in pending delegated events alive.
tracker_recording: bool;
tracker_stop_requested: bool;

recording_deltas :: inline () -> bool #no_context {
    #if !VISUALIZER_ENABLED return false;
    else #if VISUALIZER_EAGER return true;
    else return tracker_recording;
}

tracker_quiescent :: () -> bool #no_context {
    // CAPS queries are always nested inside another active operation.
    return tracker_pending == 0 && active_allocation_operations == null;
}

// Release the lock before releasing any metadata. A disconnect may itself
// have been observed from inside the allocator's callback.
finish_delta_operation_locked :: inline () #no_context #no_aoc {
    #if VISUALIZER_ENABLED && !VISUALIZER_EAGER {
        if tracker_stop_requested && tracker_quiescent() {
            tracker_recording = false;
            tracker_stop_requested = false;
            old := tracker_delta_slots;
            capacity := tracker_delta_capacity;
            tracker_delta_slots = null;
            tracker_delta_capacity = 0;
            tracker_delta_count = 0;
            tracker_delta_removed = 0;
            tracker_revision += 1;
            tracker_leave();
            for i: 0..capacity-1 {
                slot := old + i;
                if slot.state != .LIVE continue;
                trace_release_owned(slot.allocation_trace);
                trace_release_owned(slot.release_trace);
            }
            metadata_release(old, capacity * size_of(Delta_Slot));
            return;
        }
    }
    tracker_leave();
}

Snapshot_Status :: enum u8 { READY; BUSY; METADATA_FAILURE; }

snapshot_release_records :: (snapshot: *Tracker_Snapshot) #no_context {
    for i: 0..snapshot.record_count-1 trace_release_owned(snapshot.records[i].trace);
    metadata_release(snapshot.records, snapshot.record_bytes);
    snapshot.records = null;
    snapshot.record_count = 0;
    snapshot.record_bytes = 0;
}

snapshot_release :: (snapshot: Tracker_Snapshot) #no_context {
    if snapshot.records snapshot_release_records(*snapshot);
    for i: 0..snapshot.delta_count-1 {
        delta := snapshot.deltas + i;
        trace_release_owned(delta.allocation_trace);
        trace_release_owned(delta.release_trace);
        // Commit transferred both references from the last matching slot.
        if delta.state == .REMOVED {
            trace_release_owned(delta.allocation_trace);
            trace_release_owned(delta.release_trace);
        }
    }
    metadata_release(snapshot.deltas, snapshot.delta_bytes);
}

// Reports need live allocations and their outstanding acquisition counts.
// A viewer also needs releases (including sites with no surviving blocks),
// and cannot publish an intermediate state of a delegated operation.
tracker_snapshot :: ($viewer: bool) -> Snapshot_Status, Tracker_Snapshot #no_context #no_aoc {
    while true {
        tracker_enter();
        #if viewer {
            if tracker_incomplete || tracker_visualizer_cutoff == U64_MAX_VALUE {
                tracker_leave();
                return .METADATA_FAILURE, .{};
            }
            if !tracker_quiescent() {
                tracker_leave();
                return .BUSY, .{};
            }
        } else {
            if !tracker_count {
                complete := !tracker_incomplete && !tracker_pending;
                tracker_leave();
                return .READY, .{complete = complete};
            }
        }
        wanted := tracker_count;
        wanted_deltas := tracker_delta_count;
        tracker_leave();
        if wanted < 0 || wanted > S64_MAX / size_of(Allocation_Record)
            || wanted_deltas < 0 || wanted_deltas > S64_MAX / size_of(Delta_Slot) return .METADATA_FAILURE, .{};
        snapshot: Tracker_Snapshot;
        snapshot.record_bytes = wanted * size_of(Allocation_Record);
        snapshot.delta_bytes = wanted_deltas * size_of(Delta_Slot);
        snapshot.records = cast(*Allocation_Record) metadata_allocate(snapshot.record_bytes);
        snapshot.deltas = cast(*Delta_Slot) metadata_allocate(snapshot.delta_bytes);
        if (wanted && !snapshot.records) || (wanted_deltas && !snapshot.deltas) {
            snapshot_release(snapshot);
            return .METADATA_FAILURE, .{};
        }

        // Only capacity was sampled above; the entire snapshot belongs to
        // this critical section, even if the contents changed meanwhile.
        tracker_enter();
        if tracker_count > wanted || tracker_delta_count > wanted_deltas {
            tracker_leave();
            snapshot_release(snapshot);
            continue;
        }
        #if viewer {
            if !tracker_quiescent() {
                tracker_leave();
                snapshot_release(snapshot);
                return .BUSY, .{};
            }
            if tracker_incomplete {
                tracker_leave();
                snapshot_release(snapshot);
                return .METADATA_FAILURE, .{};
            }
        }
        valid := true;
        for i: 0..tracker_capacity-1 {
            slot := tracker_slots + i;
            if slot.state != .LIVE continue;
            trace := slot.record.trace;
            if trace {
                if trace.references == S64_MAX {
                    valid = false;
                    break;
                }
                trace.references += 1;
            }
            snapshot.records[snapshot.record_count] = slot.record;
            snapshot.record_count += 1;
        }
        if valid && tracker_delta_count {
            for i: 0..tracker_delta_capacity-1 {
                slot := tracker_delta_slots + i;
                if slot.state != .LIVE continue;
                #if !viewer {
                    if slot.kind != .ALLOCATION continue;
                }
                if !delta_retain_traces_locked(delta_key(slot)) {
                    valid = false;
                    break;
                }
                snapshot.deltas[snapshot.delta_count] = slot.*;
                snapshot.delta_count += 1;
            }
        }
        if !valid {
            tracker_leave();
            snapshot_release(snapshot);
            return .METADATA_FAILURE, .{};
        }
        snapshot.complete = !tracker_incomplete && !tracker_pending;
        #if viewer {
            snapshot.cutoff = tracker_visualizer_cutoff + 1;
            #if !VISUALIZER_EAGER tracker_recording = true;
        }
        tracker_leave();
        return .READY, snapshot;
    }
}

#if VISUALIZER_ENABLED {
    // Publish the usage message and advance the tracker under the same lock.
    // Only the queue's bounded finalization happens here (no transport work,
    // allocation or callbacks). Reports never need to borrow a live mapping.
    commit_visualizer_usage :: (
        snapshot: Tracker_Snapshot,
        message: *Shared_Channel.Write_Message,
    ) -> bool #no_context #no_aoc {
        tracker_enter();
        if !Shared_Channel.writer_commit_message(message) {
            tracker_leave();
            return false;
        }
        for i: 0..snapshot.delta_count-1 {
            row := snapshot.deltas + i;
            removed: Delta_Slot;
            if !delta_subtract_locked(delta_key(row), row.count, row.bytes, *removed) {
                tracker_incomplete = true;
            } else if removed.state == .LIVE {
                row.state = .REMOVED;
            }
        }
        tracker_visualizer_cutoff = snapshot.cutoff;
        tracker_leave();
        return true;
    }
}

#scope_export;

_check_alloc :: (allocator: Allocator, memory: *void, size: s64) {
    if memory == null || size <= 0 return;
    operation_notify(.ALLOCATE, allocator, null, size, memory, size, context.stack_trace);
}

_check_free :: (allocator: Allocator, memory: *void) #no_aoc {
    if memory == null return;
    operation_notify(.FREE, allocator, memory, 0, null, 0, context.stack_trace);
}

_check_realloc :: (
    allocator: Allocator,
    old_memory: *void,
    old_size: s64,
    new_memory: *void,
    new_size: s64,
) #no_aoc {
    operation_notify(.RESIZE, allocator, old_memory, old_size, new_memory, new_size, context.stack_trace);
}

#scope_file;

operation_notify :: (
    kind: Allocation_Operation_Kind,
    allocator: Allocator,
    input_memory: *void,
    input_size: s64,
    result_memory: *void,
    result_size: s64,
    entry_trace: *Stack_Trace_Node,
) #no_aoc {
    thread_identity := caps_query_thread_identity();
    tracker_enter();
    frame := active_allocation_operations;
    while frame != null {
        if frame.thread_identity == thread_identity && frame.kind != .CAPS_QUERY {
            if frame.kind == kind
                && frame.phase == .SELECTED_NOTIFICATION
                && frame.allocator.proc == allocator.proc
                && frame.allocator.data == allocator.data
                && frame.input_memory == input_memory
                && frame.input_size == input_size
                && frame.result_memory == result_memory
                && frame.result_size == result_size
            {
                first := !frame.delegated;
                frame.delegated = true;
                tracker_leave();
                if first operation_apply_notification(frame);
                return;
            }
            break;
        }
        frame = frame.next;
    }
    tracker_leave();
    operation_notify_direct(kind, allocator, input_memory, input_size, result_memory, result_size, entry_trace);
}

operation_notify_direct :: (
    kind: Allocation_Operation_Kind,
    allocator: Allocator,
    input_memory: *void,
    input_size: s64,
    result_memory: *void,
    result_size: s64,
    entry_trace: *Stack_Trace_Node,
) #no_aoc {
    // Direct hooks have no enclosing Basic operation. The allocator may
    // already have resized the block: stay pending even while querying CAPS.
    standalone: Allocation_Operation;
    operation_begin(*standalone, kind, allocator, input_memory, input_size, entry_trace,
                    .COMPLETING, result_memory, result_size);
    defer operation_finish(*standalone);
    operation_classify_allocator(*standalone);
    operation_apply_notification(*standalone);
}

// Both direct and delegated notifications use the operation's classification.
// A resize without a tracked prior is a fresh acquisition, not another hook.
operation_apply_notification :: (frame: *Allocation_Operation) #no_context #no_aoc {
    if !frame.tracks_individual return;
    release := frame.kind == .FREE || operation_retired(frame);
    if !release && frame.result_memory == null return;
    if !release && frame.has_prior && frame.prior_borrowed
        && !trace_retain_owned(frame.prior.trace)
    {
        tracker_mark_incomplete();
        return;
    }
    free_trace: *Trace_Record;
    if recording_deltas() {
        if frame.has_prior && frame.entry_trace != null {
            free_trace = capture_trace(frame.entry_trace);
            if free_trace == null tracker_mark_incomplete();
        }
    }
    if release {
        if !frame.has_prior return;
        tracker_enter();
        frame.pending_free_event = true;
        frame.pending_release_trace = free_trace;
        tracker_revision += 1;
        tracker_leave();
        return;
    }
    transfer := frame.has_prior;
    if transfer tracker_suppress_provisional_release(frame, frame.prior.lifetime_id);
    child_exempt := tracker_adopt_child(frame, frame.result_memory, frame.result_size);

    record: Allocation_Record;
    if transfer {
        record = frame.prior;
        if recording_deltas() {
            allocation_event_commit(.{
                provenance = .DELEGATED_CALL,
                transition = .RESIZED,
                lifetime_id = record.lifetime_id,
                allocator = frame.allocator,
                allocation_trace = record.trace,
                release_trace = free_trace,
                old_extent = record.size,
                new_extent = frame.result_size,
            });
        }
        operation_record_provisional_event(frame, .RELEASED, record, free_trace);
        if free_trace != null trace_release_owned(free_trace);
        tracker_enter();
        operation_resolve_prior_locked(frame, .TRANSFERRED);
        if !frame.prior_borrowed frame.prior.trace = null;
        tracker_leave();
    } else {
        if frame.result_size <= 0 return;
        record.allocator = frame.allocator;
        if frame.kind != .BACKING_ACQUIRE || frame.entry_trace != null {
            record.trace = capture_trace(frame.entry_trace);
            if record.trace == null {
                tracker_mark_incomplete();
                return;
            }
        }
    }
    record.exempt = record.exempt || child_exempt;
    record.memory = frame.result_memory;
    record.size = frame.result_size;
    record.typed_alignment_log2 = frame.typed_alignment_log2;
    parent := operation_provisional_owner(frame);
    record.provisional_parent_id = ifx parent then parent.operation_identity else 0;
    if !tracker_insert(*record) return;
    if recording_deltas() {
        if !transfer {
            allocation_event_commit(.{
                provenance = ifx frame.kind == .BACKING_ACQUIRE then .BACKING_OWNER else .DELEGATED_CALL,
                transition = .ACQUIRED,
                lifetime_id = record.lifetime_id,
                allocator = record.allocator,
                allocation_trace = record.trace,
                new_extent = record.size,
            });
        }
    }
    operation_record_provisional_event(frame, .ACQUIRED, record, owner = parent);
}

#scope_export;

operation_entry_trace :: () -> *Stack_Trace_Node #no_context #no_aoc {
    thread_identity := caps_query_thread_identity();
    tracker_enter();
    frame := active_allocation_operations;
    while frame != null {
        if frame.thread_identity == thread_identity
            && frame.kind != .CAPS_QUERY
        {
            result := frame.entry_trace;
            tracker_leave();
            return result;
        }
        frame = frame.next;
    }
    tracker_leave();
    return null;
}

// Pool/Flat_Pool backing ownership. These raw facts share the
// allocation owner but never invoke a contextful replacement hook.
_begin_allocator_backing_alloc :: (
    frame: *Allocation_Operation,
    allocator: Allocator,
    size: s64,
) #no_context #no_aoc {
    operation_begin(
        frame,
        .BACKING_ACQUIRE,
        allocator,
        null,
        size,
        operation_entry_trace(),
    );
    operation_set_phase(frame, .ALLOCATOR_CALLBACK);
}

_finish_allocator_backing_alloc :: (
    frame: *Allocation_Operation,
    memory: *void,
    size: s64,
) #no_context #no_aoc {
    operation_set_phase(frame, .COMPLETING, memory, size);
    operation_apply_notification(frame);
    operation_finish(frame);
}

_begin_allocator_backing_free :: (
    frame: *Allocation_Operation,
    allocator: Allocator,
    memory: *void,
) #no_context #no_aoc {
    if memory == null return;
    head := operation_entry_trace();
    operation_begin(
        frame,
        .BACKING_RELEASE,
        allocator,
        memory,
        0,
        head,
    );
    tracker_enter();
    if frame.has_prior {
        if frame.prior.allocator.proc != allocator.proc
            || frame.prior.allocator.data != allocator.data
        {
            tracker_incomplete = true;
        }
    } else {
        tracker_incomplete = true;
    }
    frame.phase = .ALLOCATOR_CALLBACK;
    tracker_revision += 1;
    tracker_leave();
}

_finish_allocator_backing_free :: (frame: *Allocation_Operation) #no_context #no_aoc {
    tracker_enter();
    frame.delegated = true;
    tracker_leave();
    if frame.has_prior {
        free_trace: *Trace_Record;
        if recording_deltas() {
            if frame.entry_trace != null {
                free_trace = capture_trace(frame.entry_trace);
                if free_trace == null tracker_mark_incomplete();
            }
        }
        if recording_deltas() {
            allocation_event_commit(.{
                provenance = .BACKING_OWNER,
                transition = .RELEASED,
                lifetime_id = frame.prior.lifetime_id,
                allocator = frame.prior.allocator,
                allocation_trace = frame.prior.trace,
                release_trace = free_trace,
                old_extent = frame.prior.size,
            });
        }
        operation_record_provisional_event(
            frame,
            .RELEASED,
            frame.prior,
            free_trace,
        );
        if free_trace != null trace_release_owned(free_trace);
    }
    operation_finish(frame);
}

_check_create_heap :: (allocator: Allocator) {}

_check_destroy_heap :: (allocator: Allocator) #no_aoc {
    if allocator.proc == null return;
    while true {
        tracker_enter();
        wanted := tracker_count;
        revision := tracker_revision;
        tracker_leave();
        if wanted <= 0 return;
        if wanted > S64_MAX / size_of(Allocation_Record) {
            tracker_mark_incomplete();
            return;
        }
        bytes := wanted * size_of(Allocation_Record);
        records := cast(*Allocation_Record) metadata_allocate(bytes);
        if records == null {
            tracker_mark_incomplete();
            removed: *Trace_Record;
            removed_count: s64;
            tracker_enter();
            index: s64;
            while index < tracker_capacity {
                slot := tracker_slots + index;
                if slot.state == .LIVE
                    && slot.record.allocator.proc == allocator.proc
                    && slot.record.allocator.data == allocator.data
                {
                    trace := slot.record.trace;
                    tracker_retire_slot_locked(slot);
                    tracker_pending += 1;
                    removed_count += 1;
                    tracker_revision += 1;
                    if trace != null {
                        // Interned duplicates are linked only when their final
                        // reference is removed, so each trace enters once.
                        released := trace_release_locked(trace);
                        if released != null {
                            released.release_next = removed;
                            removed = released;
                        }
                    }
                }
                index += 1;
            }
            tracker_leave();
            while removed != null {
                trace := removed;
                removed = trace.release_next;
                trace.release_next = null;
                metadata_release(trace, trace.allocation_size);
            }
            tracker_enter();
            tracker_pending -= removed_count;
            tracker_revision += 1;
            finish_delta_operation_locked();
            return;
        }

        tracker_enter();
        if tracker_revision != revision {
            tracker_leave();
            metadata_release(records, bytes);
            continue;
        }
        actual: s64;
        index: s64;
        while index < tracker_capacity {
            slot := tracker_slots + index;
            if slot.state == .LIVE && slot.record.allocator.proc == allocator.proc
                && slot.record.allocator.data == allocator.data
            {
                records[actual] = slot.record;
                tracker_retire_slot_locked(slot);
                actual += 1;
            }
            index += 1;
        }
        tracker_pending += actual;
        tracker_revision += 1;
        tracker_leave();

        if actual > 0 && recording_deltas() {
            free_trace := capture_trace(context.stack_trace);
            if free_trace == null tracker_mark_incomplete();
            for index: 0..actual-1 {
                record := records[index];
                allocation_event_commit(.{
                    provenance = .DELEGATED_CALL,
                    transition = .RELEASED,
                    lifetime_id = record.lifetime_id,
                    allocator = allocator,
                    allocation_trace = record.trace,
                    release_trace = free_trace,
                    old_extent = record.size,
                });
                operation_record_provisional_event(
                    null,
                    .RELEASED,
                    record,
                    free_trace,
                );
            }
            if free_trace != null trace_release_owned(free_trace);
        }
        for index: 0..actual-1 trace_release_owned(records[index].trace);
        metadata_release(records, bytes);
        tracker_enter();
        tracker_pending -= actual;
        tracker_revision += 1;
        finish_delta_operation_locked();
        return;
    }
}

#scope_file;

_this_allocation_is_not_a_leak :: (memory: *void) #no_aoc {
    if memory == null return;
    tracker_enter();
    probe := tracker_probe(tracker_slots, tracker_capacity, memory);
    if probe.kind != .FOUND && tracker_payload_count > 0 {
        alias := tracker_probe(tracker_slots, tracker_capacity, memory, .TYPED_PAYLOAD);
        if alias.kind == .FOUND {
            base := tracker_slots[alias.index].record.payload_base;
            probe = tracker_probe(tracker_slots, tracker_capacity, base);
            if probe.kind != .FOUND tracker_incomplete = true;
        }
    }
    if probe.kind == .FOUND {
        slot := tracker_slots + probe.index;
        slot.record.exempt = true;
        tracker_revision += 1;
    } else {
        thread_identity := caps_query_thread_identity();
        frame := active_allocation_operations;
        while frame != null {
            if frame.thread_identity == thread_identity && frame.kind == .RESIZE
                && (frame.input_memory == memory || (frame.has_prior && tracker_payload(*frame.prior) == memory))
            {
                // The innermost matching notification owns this decision.
                // Never fall through a move to an older copy of the claim.
                if resize_surrendered_input(frame) || !frame.has_prior break;
                owner := ifx frame.prior_borrowed then operation_find_owner_locked(frame.prior_owner_identity) else frame;
                if owner == null {
                    tracker_incomplete = true;
                    break;
                }
                if owner.prior_observation != .LIVE break;
                owner.prior.exempt = true;
                frame.prior.exempt = true;
                tracker_revision += 1;
                break;
            }
            frame = frame.next;
        }
    }
    tracker_leave();
}

report_copy_string :: (report: *Leak_Report, source: string) -> string {
    result: string;
    if source.count <= 0 return result;
    data := cast(*u8) report_allocate(report, source.count, 1);
    if data == null return result;
    memcpy(data, source.data, source.count);
    result.data = data;
    result.count = source.count;
    return result;
}

report_copy_trace :: (
    report: *Leak_Report,
    source: *Trace_Record,
) -> *Packed_Stack_Trace {
    if report == null return null;
    packed := cast(*Packed_Stack_Trace) report_allocate(
        report,
        size_of(Packed_Stack_Trace),
        align_of(Packed_Stack_Trace),
    );
    if packed == null return null;
    memset(packed, 0, size_of(Packed_Stack_Trace));
    if source == null return packed;
    packed.hash = source.hash;
    packed.nodes.count = source.frames.count;
    if source.frames.count <= 0 return packed;

    nodes_size := source.frames.count * size_of(Stack_Trace_Node);
    infos_size := source.frames.count * size_of(Stack_Trace_Procedure_Info);
    if nodes_size / size_of(Stack_Trace_Node) != source.frames.count
        || infos_size / size_of(Stack_Trace_Procedure_Info) != source.frames.count
    {
        report.is_complete = false;
        return null;
    }
    nodes := cast(*Stack_Trace_Node) report_allocate(
        report,
        nodes_size,
        align_of(Stack_Trace_Node),
    );
    infos := cast(*Stack_Trace_Procedure_Info) report_allocate(
        report,
        infos_size,
        align_of(Stack_Trace_Procedure_Info),
    );
    if nodes == null || infos == null return null;
    packed.nodes.data = nodes;
    for index: 0..source.frames.count-1 {
        frame := source.frames[index];
        info := infos + index;
        node := nodes + index;
        info.name = report_copy_string(report, frame.procedure_name);
        info.location.fully_pathed_filename = report_copy_string(report, frame.source_file);
        info.location.line_number = frame.procedure_line_number;
        info.location.character_number = frame.procedure_character_number;
        // The address is an opaque executable-local identity, not a dereferenceable
        // pointer. Names and source locations above are the owned report data.
        info.procedure_address = frame.procedure_address;
        node.info = info;
        node.next = ifx index + 1 < source.frames.count then nodes + index + 1 else null;
        node.hash = source.hash;
        node.call_depth = frame.call_depth;
        node.line_number = frame.callsite_line_number;
    }
    if !report.is_complete return null;
    return packed;
}

trace_frames_equal :: (
    left: *Trace_Record,
    right: *Trace_Record,
) -> bool #no_context {
    if left == null || right == null return left == right;
    if left.hash != right.hash || left.frames.count != right.frames.count return false;
    if left.frames.count > 0 {
        for index: 0..left.frames.count-1 {
            a := left.frames[index];
            b := right.frames[index];
            if !strings_equal(a.procedure_name, b.procedure_name)
                || !strings_equal(a.source_file, b.source_file)
                || a.procedure_address != b.procedure_address
                || a.procedure_line_number != b.procedure_line_number
                || a.procedure_character_number != b.procedure_character_number
                || a.callsite_line_number != b.callsite_line_number
                || a.call_depth != b.call_depth
            {
                return false;
            }
        }
    }
    return true;
}

report_trace_matches_record :: (
    trace: *Packed_Stack_Trace,
    record: *Trace_Record,
) -> bool #no_context {
    if trace == null return false;
    // A missing trace packs as zero. A captured empty stack keeps its FNV seed.
    if record == null return trace.hash == 0 && trace.nodes.count == 0;
    if trace.hash != record.hash || trace.nodes.count != record.frames.count return false;
    if trace.nodes.count > 0 {
        for index: 0..trace.nodes.count-1 {
            node := trace.nodes[index];
            frame := record.frames[index];
            if node.info == null
                || !strings_equal(node.info.name, frame.procedure_name)
                || !strings_equal(
                    node.info.location.fully_pathed_filename,
                    frame.source_file,
                )
                || node.info.procedure_address != frame.procedure_address
                || node.info.location.line_number != frame.procedure_line_number
                || node.info.location.character_number
                    != frame.procedure_character_number
                || node.line_number != frame.callsite_line_number
                || node.call_depth != frame.call_depth
            {
                return false;
            }
        }
    }
    return true;
}

selector_matches_frame :: (
    selector: Procedure_To_Elide,
    frame: *Stack_Trace_Node,
) -> bool {
    if frame == null || frame.info == null return false;
    if !strings_equal(selector.procedure_name, frame.info.name) return false;
    if selector.module_name.count == 0 return true;
    return report_string_contains(
        frame.info.location.fully_pathed_filename,
        selector.module_name,
    );
}

trace_matches_selector :: (
    trace: *Packed_Stack_Trace,
    selector: Procedure_To_Elide,
) -> bool {
    if trace == null return false;
    for node: trace.nodes {
        if selector_matches_frame(selector, *node) return true;
    }
    return false;
}

trace_common_ends :: (
    summaries: []*Leak_Summary,
) -> root_count: s64, leaf_count: s64 {
    if summaries.count == 0 return 0, 0;
    first := summaries[0].alloc_site_trace;
    if first == null || first.nodes.count == 0 return 0, 0;
    leaf_count := first.nodes.count;
    root_count := first.nodes.count;
    for summary: summaries {
        trace := summary.alloc_site_trace;
        if trace == null {
            root_count = 0;
            leaf_count = 0;
            return root_count, leaf_count;
        }
        if trace.nodes.count < leaf_count leaf_count = trace.nodes.count;
        if trace.nodes.count < root_count root_count = trace.nodes.count;
    }
    index: s64 = 0;
    while index < leaf_count {
        reference := first.nodes[index];
        matched := true;
        for summary: summaries {
            trace := summary.alloc_site_trace;
            candidate := trace.nodes[index];
            if candidate.info == null || reference.info == null
                || !strings_equal(candidate.info.name, reference.info.name)
                || !strings_equal(
                    candidate.info.location.fully_pathed_filename,
                    reference.info.location.fully_pathed_filename,
                )
            {
                matched = false;
                break;
            }
        }
        if !matched break;
        index += 1;
    }
    leaf_count = index;
    index = 0;
    while index < root_count {
        reference := first.nodes[first.nodes.count - 1 - index];
        matched := true;
        for summary: summaries {
            trace := summary.alloc_site_trace;
            candidate := trace.nodes[trace.nodes.count - 1 - index];
            if candidate.info == null || reference.info == null
                || !strings_equal(candidate.info.name, reference.info.name)
                || !strings_equal(
                    candidate.info.location.fully_pathed_filename,
                    reference.info.location.fully_pathed_filename,
                )
            {
                matched = false;
                break;
            }
        }
        if !matched break;
        index += 1;
    }
    root_count = index;
    return root_count, leaf_count;
}

report_sum :: (report: *Leak_Report, left: s64, right: s64) -> s64 #no_aoc {
    if left < 0 || right < 0 || left > S64_MAX - right {
        report.is_complete = false;
        return S64_MAX;
    }
    return left + right;
}

report_add_allocation :: (
    report: *Leak_Report,
    summary: *Leak_Summary,
    allocation: Allocation_Record,
) {
    summary.count = report_sum(report, summary.count, 1);
    summary.bytes = report_sum(report, summary.bytes, allocation.size);
    if summary.allocator_proc != allocation.allocator.proc {
        summary.allocator_proc = null;
    }
}

report_string_contains :: (value: string, part: string) -> bool #no_context {
    if part.count == 0 return true;
    if value.count < part.count return false;
    last := value.count - part.count;
    for start: 0..last {
        matched := true;
        for offset: 0..part.count-1 {
            if value[start + offset] != part[offset] {
                matched = false;
                break;
            }
        }
        if matched return true;
    }
    return false;
}

trace_order :: (left: *Packed_Stack_Trace, right: *Packed_Stack_Trace) -> s32 #no_context {
    left_count := ifx left then left.nodes.count else 0;
    right_count := ifx right then right.nodes.count else 0;
    shared := ifx left_count < right_count then left_count else right_count;
    if shared > 0 {
        for index: 0..shared-1 {
            a := left.nodes[index];
            b := right.nodes[index];
            if a.info != null && b.info != null {
                if !strings_equal(a.info.name, b.info.name) {
                    return ifx string_order(a.info.name, b.info.name) < 0 then -1 else 1;
                }
                if !strings_equal(
                    a.info.location.fully_pathed_filename,
                    b.info.location.fully_pathed_filename,
                ) {
                    return ifx string_order(
                        a.info.location.fully_pathed_filename,
                        b.info.location.fully_pathed_filename,
                    ) < 0 then -1 else 1;
                }
                if a.info.location.line_number != b.info.location.line_number {
                    return ifx a.info.location.line_number < b.info.location.line_number
                        then -1
                        else 1;
                }
                if a.info.location.character_number != b.info.location.character_number {
                    return ifx a.info.location.character_number
                        < b.info.location.character_number
                        then -1
                        else 1;
                }
            } else if a.info != b.info {
                return ifx a.info == null then -1 else 1;
            }
            if a.line_number != b.line_number {
                return ifx a.line_number < b.line_number then -1 else 1;
            }
            if a.call_depth != b.call_depth {
                return ifx a.call_depth < b.call_depth then -1 else 1;
            }
        }
    }
    if left_count == right_count return 0;
    return ifx left_count < right_count then -1 else 1;
}

string_order :: (left: string, right: string) -> s32 #no_context {
    shared := ifx left.count < right.count then left.count else right.count;
    if shared > 0 {
        for index: 0..shared-1 {
            if left[index] != right[index] {
                return ifx left[index] < right[index] then -1 else 1;
            }
        }
    }
    if left.count == right.count return 0;
    return ifx left.count < right.count then -1 else 1;
}

summary_total_bytes :: (report: *Leak_Report, summary: *Leak_Summary) -> s64 {
    return report_sum(report, summary.bytes, summary.child_bytes);
}

summary_precedes :: (
    report: *Leak_Report,
    left: *Leak_Summary,
    right: *Leak_Summary,
) -> bool {
    left_total := summary_total_bytes(report, left);
    right_total := summary_total_bytes(report, right);
    if left_total != right_total return left_total > right_total;
    order := trace_order(left.alloc_site_trace, right.alloc_site_trace);
    if order != 0 return order < 0;
    if left.group_info != null && right.group_info != null {
        return string_order(
            left.group_info.procedure.procedure_name,
            right.group_info.procedure.procedure_name,
        ) < 0;
    }
    if left.group_info != right.group_info return left.group_info == null;
    return false;
}

#scope_file;

report_heap_sift_down :: (
    report: *Leak_Report,
    items: **Leak_Summary,
    root_arg: s64,
    end_arg: s64,
) {
    root := root_arg;
    while root < end_arg / 2 {
        child := root * 2 + 1;
        selected := root;
        if summary_precedes(report, items[selected], items[child]) {
            selected = child;
        }
        if child + 1 < end_arg
            && summary_precedes(report, items[selected], items[child + 1])
        {
            selected = child + 1;
        }
        if selected == root return;
        swap(items + root, items + selected);
        root = selected;
    }
}

sort_report_summaries :: (report: *Leak_Report) {
    items := report.sorted_summaries.data;
    count := report.sorted_summaries.count;
    if items == null || count < 2 return;

    // Heap-sort the owned pointer view in place so sorting cannot turn a
    // report-allocation failure into an unsorted "successful" report.
    start := count / 2;
    while start > 0 {
        start -= 1;
        report_heap_sift_down(report, items, start, count);
    }
    end := count;
    while end > 1 {
        end -= 1;
        swap(items, items + end);
        report_heap_sift_down(report, items, 0, end);
    }
}

// Only needed while building the direct summaries. If scratch space is
// unavailable, both passes can still search the rows the report owns.
report_summary_index :: (count: s64) -> []*Leak_Summary {
    capacity: s64 = 8;
    while capacity / 2 < count {
        if capacity > S64_MAX / size_of(*Leak_Summary) / 2 return .{};
        capacity *= 2;
    }
    bytes := capacity * size_of(*Leak_Summary);
    slots := cast(**Leak_Summary) metadata_allocate(bytes);
    if slots == null return .{};
    memset(slots, 0, bytes);
    return .{data = slots, count = capacity};
}

report_summary_probe :: (
    rows: []*Leak_Summary,
    slots: []*Leak_Summary,
    trace: *Trace_Record,
) -> summary: *Leak_Summary, vacant: **Leak_Summary {
    if slots.count == 0 {
        for row: rows {
            if report_trace_matches_record(row.alloc_site_trace, trace) return row, null;
        }
        return null, null;
    }

    // At most one entry per live record, so at least half the slots are empty.
    mask := cast(u64) (slots.count - 1);
    hash := ifx trace then trace.hash else 0;
    index := cast(s64) (hash & mask);
    while slots[index] != null {
        row := slots[index];
        if report_trace_matches_record(row.alloc_site_trace, trace) return row, null;
        index = cast(s64) (cast(u64) (index + 1) & mask);
    }
    return null, slots.data + index;
}

report_snapshot_summaries :: (
    report: *Leak_Report,
    records: *Allocation_Record,
    count: s64,
    deltas: *Delta_Slot,
    delta_count: s64,
) -> s64 {
    if count <= 0 return 0;
    if count > S64_MAX / size_of(*Leak_Summary) {
        report.is_complete = false;
        return 0;
    }
    summary_bytes := count * size_of(*Leak_Summary);
    summaries := cast(**Leak_Summary) report_allocate(
        report,
        summary_bytes,
        align_of(*Leak_Summary),
    );
    if summaries == null return 0;
    report.sorted_summaries.data = summaries;
    report.sorted_summaries.count = 0;

    slots := report_summary_index(count);
    defer metadata_release(slots.data, slots.count * size_of(*Leak_Summary));
    for index: 0..count-1 {
        allocation := records[index];
        if allocation.exempt {
            report.marked_as_non_leak_allocations = report_sum(
                report,
                report.marked_as_non_leak_allocations,
                1,
            );
            report.marked_as_non_leak_bytes = report_sum(
                report,
                report.marked_as_non_leak_bytes,
                allocation.size,
            );
            continue;
        }

        summary, vacant := report_summary_probe(report.sorted_summaries, slots, allocation.trace);
        if summary != null {
            report_add_allocation(report, summary, allocation);
            continue;
        }

        summary = cast(*Leak_Summary) report_allocate(
            report,
            size_of(Leak_Summary),
            align_of(Leak_Summary),
        );
        if summary == null break;
        trace := report_copy_trace(report, allocation.trace);
        if trace == null break;
        summary.* = .{
            count = 1,
            bytes = allocation.size,
            alloc_site_trace = trace,
            allocator_proc = allocation.allocator.proc,
        };
        if vacant != null vacant.* = summary;
        summaries[report.sorted_summaries.count] = summary;
        report.sorted_summaries.count += 1;
    }

    // Apply deltas even to a partial report. Multiple allocator sites may
    // contribute to the same trace; a site with no live row creates none.
    if report.sorted_summaries.count == 0 return 0;
    for index: 0..delta_count-1 {
        delta := deltas + index;
        summary := report_summary_probe(report.sorted_summaries, slots, delta.allocation_trace);
        if summary == null continue;
        summary.allocations_since_last_visualizer_update = report_sum(
            report,
            summary.allocations_since_last_visualizer_update,
            delta.count,
        );
        summary.bytes_allocated_since_last_visualizer_update = report_sum(
            report,
            summary.bytes_allocated_since_last_visualizer_update,
            delta.bytes,
        );
    }
    return report.sorted_summaries.count;
}

group_report_summaries :: (
    report: *Leak_Report,
    options: Leak_Report_Options,
) {
    direct := report.sorted_summaries;
    if direct.count == 0 || options.group_by_these_calls.count == 0 return;
    if direct.count > S64_MAX / size_of(s64)
        || options.group_by_these_calls.count > S64_MAX / size_of(s64)
    {
        report.is_complete = false;
        return;
    }

    assignment_bytes := direct.count * size_of(s64);
    assignments := cast(*s64) report_allocate(report, assignment_bytes, align_of(s64));
    group_counts_bytes := options.group_by_these_calls.count * size_of(s64);
    group_counts := cast(*s64) report_allocate(
        report,
        group_counts_bytes,
        align_of(s64),
    );
    if assignments == null || group_counts == null return;
    memset(group_counts, 0, group_counts_bytes);

    grouped_count: s64;
    // When selectors overlap, the first matching selector owns that
    // summary. This keeps each allocation in exactly one top-level total.
    for summary_index: 0..direct.count-1 {
        assignments[summary_index] = -1;
        summary := direct[summary_index];
        for selector_index: 0..options.group_by_these_calls.count-1 {
            selector := options.group_by_these_calls[selector_index];
            if trace_matches_selector(summary.alloc_site_trace, selector) {
                assignments[summary_index] = selector_index;
                group_counts[selector_index] += 1;
                grouped_count += 1;
                break;
            }
        }
    }
    if grouped_count == 0 return;
    group_count: s64;
    for index: 0..options.group_by_these_calls.count-1 {
        if group_counts[index] > 0 group_count += 1;
    }
    if direct.count - grouped_count > S64_MAX - group_count {
        report.is_complete = false;
        return;
    }
    top_count := direct.count - grouped_count + group_count;
    top_bytes := top_count * size_of(*Leak_Summary);
    if top_count > 0 && top_bytes / size_of(*Leak_Summary) != top_count {
        report.is_complete = false;
        return;
    }
    top := cast(**Leak_Summary) report_allocate(
        report,
        top_bytes,
        align_of(*Leak_Summary),
    );
    if top == null return;

    top_index: s64;
    for summary_index: 0..direct.count-1 {
        if assignments[summary_index] < 0 {
            top[top_index] = direct[summary_index];
            top_index += 1;
        }
    }
    for selector_index: 0..options.group_by_these_calls.count-1 {
        member_count := group_counts[selector_index];
        if member_count == 0 continue;
        members_bytes := member_count * size_of(*Leak_Summary);
        members := cast(**Leak_Summary) report_allocate(
            report,
            members_bytes,
            align_of(*Leak_Summary),
        );
        group_info := cast(*Group_Info) report_allocate(
            report,
            size_of(Group_Info),
            align_of(Group_Info),
        );
        group_summary := cast(*Leak_Summary) report_allocate(
            report,
            size_of(Leak_Summary),
            align_of(Leak_Summary),
        );
        if members == null || group_info == null || group_summary == null return;
        memset(group_info, 0, size_of(Group_Info));
        memset(group_summary, 0, size_of(Leak_Summary));
        group_info.procedure.procedure_name = report_copy_string(
            report,
            options.group_by_these_calls[selector_index].procedure_name,
        );
        group_info.procedure.module_name = report_copy_string(
            report,
            options.group_by_these_calls[selector_index].module_name,
        );
        group_info.sub_summaries.data = members;
        group_info.sub_summaries.count = member_count;
        group_summary.group_info = group_info;

        member_index: s64;
        for summary_index: 0..direct.count-1 {
            if assignments[summary_index] != selector_index continue;
            member := direct[summary_index];
            members[member_index] = member;
            member_index += 1;
            if member_index == 1 {
                group_summary.alloc_site_trace = member.alloc_site_trace;
                group_summary.allocator_proc = member.allocator_proc;
            } else if group_summary.allocator_proc != member.allocator_proc {
                group_summary.allocator_proc = null;
            }
            group_summary.child_count = report_sum(
                report,
                group_summary.child_count,
                member.count + member.child_count,
            );
            group_summary.child_bytes = report_sum(
                report,
                group_summary.child_bytes,
                report_sum(report, member.bytes, member.child_bytes),
            );
            group_summary.allocations_since_last_visualizer_update = report_sum(
                report,
                group_summary.allocations_since_last_visualizer_update,
                member.allocations_since_last_visualizer_update,
            );
            group_summary.bytes_allocated_since_last_visualizer_update = report_sum(
                report,
                group_summary.bytes_allocated_since_last_visualizer_update,
                member.bytes_allocated_since_last_visualizer_update,
            );
        }
        common_root, common_leaf := trace_common_ends(group_info.sub_summaries);
        group_info.root_nodes_in_common = common_root;
        group_info.leaf_nodes_in_common = common_leaf;
        top[top_index] = group_summary;
        top_index += 1;
    }
    report.sorted_summaries.data = top;
    report.sorted_summaries.count = top_index;
}

validate_report_totals :: (report: *Leak_Report) {
    bytes: s64;
    count: s64;
    for summary: report.sorted_summaries {
        total_bytes := report_sum(report, summary.bytes, summary.child_bytes);
        total_count := report_sum(report, summary.count, summary.child_count);
        bytes = report_sum(report, bytes, total_bytes);
        count = report_sum(report, count, total_count);
    }
}

#scope_export;

make_leak_report :: (options: Leak_Report_Options = .{}) -> Leak_Report {
    report: Leak_Report;
    report.is_complete = false;
    status, snapshot := tracker_snapshot(false);
    if status != .READY return report;
    defer snapshot_release(snapshot);
    report.is_complete = snapshot.complete;
    if snapshot.record_count == 0 return report;

    summary_count := report_snapshot_summaries(
        *report,
        snapshot.records,
        snapshot.record_count,
        snapshot.deltas,
        snapshot.delta_count,
    );
    group_report_summaries(*report, options);
    // A failed grouping allocation leaves the original direct summaries in
    // place. A successful grouping replaces that view with disjoint groups.
    if report.sorted_summaries.count == 0 && summary_count > 0 {
        report.is_complete = false;
    }
    validate_report_totals(*report);
    sort_report_summaries(*report);
    return report;
}

report_trim_range :: (
    trace: *Packed_Stack_Trace,
    options: Leak_Report_Options,
) -> first: s64, last: s64 {
    if trace == null return 0, 0;
    first: s64 = 0;
    last := trace.nodes.count;
    while first < last {
        matched := false;
        for selector: options.known_allocation_leaves {
            if selector_matches_frame(selector, trace.nodes.data + first) {
                matched = true;
                break;
            }
        }
        if !matched break;
        first += 1;
    }
    while last > first {
        matched := false;
        for selector: options.roots_to_skip {
            if selector_matches_frame(selector, trace.nodes.data + last - 1) {
                matched = true;
                break;
            }
        }
        if !matched break;
        last -= 1;
    }
    return first, last;
}

#scope_file;

// The report itself must not consume temporary storage, reenter the tracked
// allocator, or hide a leak when either allocator fails. Borrow one line for
// the logger call; an unusually long source path can be streamed in pieces.
log_leak_line :: (parts: ..string, loc := #caller_location) {
    line: [4096]u8 = ---;
    used: s64;
    for part: parts {
        if part.count > line.count - used {
            for piece: parts {
                if piece dispatch_log(piece, loc, add_newline = false);
            }
            return;
        }
        if part memcpy(line.data + used, part.data, part.count);
        used += part.count;
    }
    dispatch_log(.{count = used, data = line.data}, loc);
}

log_leak_counts :: (
    prefix: string, bytes: s64, count: s64, suffix := ".\n", loc := #caller_location,
) {
    byte_buffer, count_buffer: [32]u8;
    log_leak_line(
        prefix,
        decimal_string(bytes, *byte_buffer), ifx bytes == 1 then " byte in " else " bytes in ",
        decimal_string(count, *count_buffer), ifx count == 1 then " allocation" else " allocations",
        suffix,
        loc = loc,
    );
}

log_site_trace :: (trace: *Packed_Stack_Trace, options: Leak_Report_Options) {
    if trace == null || trace.nodes.count == 0 {
        log_leak_line("(stack trace unavailable)\n");
        return;
    }
    first, last := report_trim_range(trace, options);
    if first >= last {
        log_leak_line("(all stack frames filtered)\n");
        return;
    }
    for index: first..last-1 {
        node := trace.nodes[index];
        buffer: [32]u8;
        line := decimal_string(node.line_number, *buffer);
        if node.info == null {
            log_leak_line("unknown:", line, "\n");
        } else {
            log_leak_line(
                node.info.name, "  ", node.info.location.fully_pathed_filename, ":", line, "\n",
            );
        }
    }
}

#scope_export;

log_summary_trace :: (
    summary: *Leak_Summary,
    options: Leak_Report_Options,
) {
    group := summary.group_info;
    if group == null {
        log_site_trace(summary.alloc_site_trace, options);
        return;
    }
    // The top-level trace of a group belongs to just one member, not the
    // entire group. Attribute each site's bytes to its own filtered stack.
    buffer: [32]u8;
    log_leak_line(
        "Grouped ", decimal_string(group.sub_summaries.count, *buffer),
        " allocation traces by \"", group.procedure.procedure_name,
        "\" in \"", group.procedure.module_name, "\".\n",
    );
    for site: group.sub_summaries {
        log_leak_counts("  Site: ", site.bytes, site.count);
        log_site_trace(site.alloc_site_trace, options);
    }
}

log_leak_report :: (
    report: Leak_Report,
    options: Leak_Report_Options = .{},
) {
    bytes_total: s64;
    allocations_total: s64;
    for summary: report.sorted_summaries {
        total_bytes := report_sum(*report, summary.bytes, summary.child_bytes);
        total_allocations := report_sum(
            *report,
            summary.count,
            summary.child_count,
        );
        log_leak_counts("\n----- ", total_bytes, total_allocations, " -----\n");
        log_summary_trace(summary, options);
        bytes_total = report_sum(*report, bytes_total, total_bytes);
        allocations_total = report_sum(*report, allocations_total, total_allocations);
    }
    if !report.is_complete {
        dispatch_log(
            "\nMemory report is incomplete: tracking or report data is missing or inconsistent.\n",
            flags = .ERROR,
        );
    }
    log_leak_counts(
        ifx report.is_complete then "\nTotal: " else "\nPartial total (incomplete report): ",
        bytes_total,
        allocations_total,
    );
    log_leak_counts(
        ifx report.is_complete then "\nMarked as non-leaks: " else "\nMarked as non-leaks (partial): ",
        report.marked_as_non_leak_bytes,
        report.marked_as_non_leak_allocations,
    );
}

report_memory_leaks :: (options: Leak_Report_Options = .{}) {
    report := make_leak_report(options);
    defer deinit(*report);
    log_leak_report(report, options);
}

this_allocation_is_not_a_leak :: (memory: *void) #no_debug {
    if memory == null return;
    _this_allocation_is_not_a_leak(memory);
}

#if !VISUALIZER_ENABLED {
    memory_visualizer_per_frame_update :: () #no_debug {}
}
