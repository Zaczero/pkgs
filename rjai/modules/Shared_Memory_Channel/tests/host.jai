// Compile serially with a different native target. The same handshake must
// use host services in #run and the target runtime when main executes.
#import "Compiler";
C :: #import "Shared_Memory_Channel";
Atomic_Queue :: #import "Atomics";

handshake :: (reader: *C.Read_Channel, writer: *C.Write_Channel) -> bool {
    for 0..255 {
        got, fatal, unexpected := C.reader_poll_for_message(reader);
        if got C.reader_done_with_message(*unexpected);
        if got || fatal return false;
        status := C.writer_advance_connection(writer);
        if status == .READY break;
        if status != .BUSY return false;
    }
    return C.writer_is_ready(writer);
}

headers_are_initialized :: () -> bool {
    // Use dirty aligned storage: an OS-provided zeroed mapping would mask
    // omitted stores, especially in the reserved fields.
    words: [10]u64;
    for * words it.* = C.U64_MAX_VALUE;
    bytes := cast(*u8) words.data;
    reader: C.Read_Channel;
    reader.data_size = 4096;
    reader.mapping_size = C.CHANNEL_DATA_OFFSET + reader.data_size;
    C.initialize_mapping(*reader, bytes);
    // Literal v1 header bytes, not computed from the initializer or layout.
    // Channel header (48): magic, version, status pair, offsets, sizes.
    // Queue header (32): two sequences, terminal fault, reserved bytes.
    expected: [80]u8 = .{
        0x4a, 0x53, 0x4d, 0x43, 1, 0, 0, 0,
        2, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 48, 0, 0, 0,
        80, 0, 0, 0, 0, 0, 0, 0,
        80, 16, 0, 0, 0, 0, 0, 0,
        0, 16, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0,
    };
    for expected if bytes[it_index] != it return false;
    return true;
}

exchange :: ($check_workspace: bool) -> bool {
    if !headers_are_initialized() return false;
    name := "jai-channel-host-exchange";
    created, reader := C.reader_create_channel(name, 4096);
    if !created return false;
    defer C.reader_release_channel(*reader);
    connected, writer := C.writer_connect(name);
    if !connected return false;
    defer C.writer_release_channel(*writer);
    if !handshake(*reader, *writer) return false;
    next_name := "jai-channel-host-next";
    reserved, outgoing := C.writer_reserve_message(*writer, next_name.count);
    if reserved != .READY return false;
    for i: 0..next_name.count-1 outgoing.user_write_pointer[i] = next_name.data[i];
    // This is the first record at ring offset zero. Dirty only its padding
    // through the mapping, not through the smaller user payload loan.
    payload_end := C.MESSAGE_HEADER_BYTES + next_name.count;
    record_end := cast(s64) outgoing.total_span;
    if record_end <= payload_end return false;
    for i: payload_end..record_end-1 writer.data[i] = 0xff;
    if !C.writer_commit_message(*outgoing) return false;
    // A terminal fault is first-writer-wins and must not discard a record
    // committed before EOF. Observe the CAS through the reader's other view.
    C.writer_set_terminal_fault(*writer, 73);
    C.writer_set_terminal_fault(*writer, 19);
    if Atomic_Queue.atomic_read(*reader.queue.terminal_fault) != 73 return false;
    C.writer_release_channel(*writer);
    got, fatal, incoming := C.reader_poll_for_message(*reader);
    if !got || fatal return false;
    defer C.reader_done_with_message(*incoming);
    // Use the live loan both for guest comparison and for a host-side copy.
    borrowed := string.{incoming.user_read_bytes, incoming.user_read_pointer};
    if borrowed != next_name return false;
    for i: payload_end..record_end-1 if reader.data[i] != 0 return false;
    #if check_workspace {
        // Waiting for a child must not invalidate the outstanding reader loan.
        write_string(borrowed);
        child := compiler_create_workspace(borrowed);
        defer compiler_destroy_workspace(child);
        options := get_build_options(child);
        options.output_type = .NO_OUTPUT;
        set_build_options(options, child);
        compiler_begin_intercept(child);
        defer compiler_end_intercept(child);
        add_build_string("valid :: 42;", child);
        while true {
            event := compiler_wait_for_message();
            if !event return false;
            if event.workspace == child && event.kind == .COMPLETE {
                if (cast(*Message_Complete) event).error_code != .NONE return false;
                break;
            }
        }
        if borrowed != next_name || borrowed[0] != next_name[0] return false;
    }
    listening, listener := C.reader_create_channel(next_name, 4096);
    if !listening return false;
    defer C.reader_release_channel(*listener);
    opened, sender := C.writer_connect(borrowed);
    if !opened return false;
    defer C.writer_release_channel(*sender);
    if !handshake(*listener, *sender) return false;
    C.writer_release_channel(*sender);
    for 0..255 {
        got_more, failed, extra := C.reader_poll_for_message(*listener);
        if got_more C.reader_done_with_message(*extra);
        if got_more || failed return false;
        if !C.reader_is_connected(*listener) break;
    }
    // No spare poll between observing EOF and the next writer's open.
    if C.reader_is_connected(*listener) return false;
    reopened, new_sender := C.writer_connect(borrowed);
    if !reopened return false;
    defer C.writer_release_channel(*new_sender);
    return handshake(*listener, *new_sender) && C.reader_connection_generation(*listener) == 2;
}

#assert #run exchange(true);
main :: () -> s32 {
    if exchange(false) return 0;
    return 1;
}
