// Run separately with wrap, occupied, alias and interrupted, each with a fresh endpoint name.
#import "Basic";
C :: #import "Shared_Memory_Channel";
Atomic_Queue :: #import "Atomics";

empty_poll :: (reader: *C.Read_Channel) -> bool {
    got, fatal, message := C.reader_poll_for_message(reader);
    if got C.reader_done_with_message(*message);
    return !got && !fatal;
}

handshake :: (reader: *C.Read_Channel, writer: *C.Write_Channel) -> bool {
    for 0..255 {
        if !empty_poll(reader) return false;
        status := C.writer_advance_connection(writer);
        if status == .READY return true;
        if status != .BUSY return false;
    }
    return false;
}

round_trip :: (reader: *C.Read_Channel, writer: *C.Write_Channel, bytes: s64) -> bool {
    status, outgoing := C.writer_reserve_message(writer, bytes);
    if status != .READY return false;
    for i: 0..bytes-1 outgoing.user_write_pointer[i] = cast(u8) (i & 255);
    if !C.writer_commit_message(*outgoing) return false;
    got, fatal, incoming := C.reader_poll_for_message(reader);
    if !got return false;
    defer C.reader_done_with_message(*incoming);
    if fatal || incoming.user_read_bytes != bytes return false;
    for i: 0..bytes-1 {
        if incoming.user_read_pointer[i] != cast(u8) (i & 255) return false;
    }
    return true;
}

main :: () -> s32 {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count != 3 return 1;
    name := args[2];
    created, reader := C.reader_create_channel(name, 4096);
    if !created return 2;
    defer C.reader_release_channel(*reader);
    connected, writer := C.writer_connect(name);
    if !connected return 3;
    defer C.writer_release_channel(*writer);
    if !handshake(*reader, *writer) return 4;
    generation := C.reader_connection_generation(*reader);

    if args[1] == "occupied" {
        joined, other := C.writer_connect(name);
        #if OS == .WINDOWS {
            // A single named-pipe instance rejects a contender at open.
            if joined return 10;
        } else {
            if !joined return 10;
            defer C.writer_release_channel(*other);
            for 0..255 {
                if !empty_poll(*reader) return 11;
                if C.writer_advance_connection(*other) != .BUSY return 12;
                // Pending connection also returns BUSY. Require an actual rejection.
                if other.state == .BUSY break;
            }
            if other.state != .BUSY || other.mapping != null return 13;
        }
        if C.reader_connection_generation(*reader) != generation return 14;
        if !round_trip(*reader, *writer, 4080) return 15;
        return 0;
    }

    // Empty at offset 1024. The 3520-byte span would alias its own WRAP.
    if !round_trip(*reader, *writer, 1008) return 20;
    if args[1] == "alias" {
        // Fill exactly one lap while borrowing the first record. The proposed
        // WRAP header aliases that record and must not overwrite it.
        first_status, first := C.writer_reserve_message(*writer, 3056);
        if first_status != .READY return 40;
        for i: 0..3055 first.user_write_pointer[i] = 42;
        if !C.writer_commit_message(*first) return 41;
        got, fatal, borrowed := C.reader_poll_for_message(*reader);
        if !got || fatal return 42;
        defer C.reader_done_with_message(*borrowed);
        second_status, second := C.writer_reserve_message(*writer, 1008);
        if second_status != .READY return 43;
        for i: 0..1007 second.user_write_pointer[i] = 43;
        if !C.writer_commit_message(*second) return 44;
        full, conflict := C.writer_reserve_message(*writer, 3504);
        if full != .BUSY || conflict.channel != null return 45;
        if Atomic_Queue.atomic_read(*reader.queue.write_sequence) != 5120 return 46;
        if C.load_u64_le(borrowed.user_read_pointer - C.MESSAGE_HEADER_BYTES + 8) != 3056 return 47;
        return 0;
    }
    status, pending := C.writer_reserve_message(*writer, 3504);
    if status != .BUSY || pending.channel != null return 21;
    if args[1] == "interrupted" {
        C.writer_release_channel(*writer);
        for 0..255 {
            if !empty_poll(*reader) return 30;
            if !C.reader_is_connected(*reader) break;
        }
        rejoined, next_writer := C.writer_connect(name);
        if !rejoined return 31;
        defer C.writer_release_channel(*next_writer);
        if !handshake(*reader, *next_writer) return 32;
        if C.reader_connection_generation(*reader) != generation + 1 return 33;
        if !round_trip(*reader, *next_writer, 4080) return 34;
        return 0;
    }
    if args[1] != "wrap" return 1;
    again, blocked := C.writer_reserve_message(*writer, 3504);
    if again != .BUSY || blocked.channel != null return 22;
    if !empty_poll(*reader) return 23;
    if !round_trip(*reader, *writer, 3504) return 24;
    // Ordinary wrap still succeeds in one call; oversize stays distinct.
    too_big, rejected := C.writer_reserve_message(*writer, 4081);
    if too_big != .TOO_LARGE || rejected.channel != null return 25;
    if !round_trip(*reader, *writer, 1008) return 26;
    return 0;
}
