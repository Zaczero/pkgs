#scope_file;
Byte_Ops :: #import "Preload";
#scope_export;

// Single-reader/single-writer ring. Channel handles and message loans are
// exclusive, not copyable owners. During #run they belong to the current
// execution and must not escape it. Copy payloads to a Jai buffer before
// passing to #foreign code in #run: VM views are not native addresses.
// A reader drains committed records before reporting EOF or a peer fault.
Atomics :: #import "Atomics";

CHANNEL_MAGIC :: 0x434d534a; // Bytes "JSMC" on the supported little-endian targets.
CHANNEL_VERSION :: 1;
CHANNEL_HEADER_BYTES :: 48;
QUEUE_HEADER_BYTES :: 32;
MESSAGE_HEADER_BYTES :: 16;
CHANNEL_DATA_OFFSET :: CHANNEL_HEADER_BYTES + QUEUE_HEADER_BYTES;
U64_MAX_VALUE :: ~cast(u64) 0;

#scope_file
CHANNEL_S64_MAX :: cast(s64) (U64_MAX_VALUE >> 1);
#scope_export

Channel_Status :: enum s32 #specified {
    DISCONNECTED :: 0;
    PAUSED :: 1;
    ACTIVE :: 2;
}

Channel_Header :: struct {
    magic: u32;
    version: u32;
    reader_status: s32;
    writer_status: s32;
    offset_to_os_specific_header: u32;
    offset_to_message_queue_header: u32;
    offset_to_message_data: u32;
    reserved: u32;
    full_memory_region_size: s64;
    data_size: s64;
}

Queue_Header :: struct {
    write_sequence: u64;
    read_sequence: u64;
    terminal_fault: u32;
    reserved: [12]u8;
}

Read_Channel :: struct {
    transport: Channel_Transport;
    mapping: *u8;
    mapping_size: s64;
    data_size: s64;
    header: *Channel_Header;
    queue: *Queue_Header;
    data: *u8;
    peer_eof: bool;
    message_outstanding: bool;
    message_read_sequence: u64;
    message_span: u64;
    connection_generation: u64;
}

Write_Channel_State :: enum u8 {
    CONNECTING;
    READY;
    BUSY;
    FAILED;
}

Write_Channel :: struct {
    transport: Channel_Transport;
    mapping: *u8;
    mapping_size: s64;
    data_size: s64;
    header: *Channel_Header;
    queue: *Queue_Header;
    data: *u8;
    state: Write_Channel_State;
    message_outstanding: bool;
    outstanding_start: u64;
    outstanding_end: u64;
    outstanding_span: u64;
    outstanding_payload: *u8;
    outstanding_bytes: s64;
}

Write_Result :: enum u8 {
    READY;
    BUSY;
    TOO_LARGE;
    FATAL;
}

Write_Message :: struct {
    channel: *Write_Channel;
    user_write_pointer: *u8;
    user_write_bytes: s64;
    start_sequence: u64;
    end_sequence: u64;
    total_span: u64;
}

store_u64_le :: (destination: *u8, value: u64) #no_context #no_aoc {
    for index: 0..7 destination[index] = cast(u8) ((value >> (index * 8)) & 0xff);
}

load_u64_le :: (source: *u8) -> u64 #no_context #no_aoc {
    value: u64;
    for index: 0..7 value |= cast(u64) source[index] << (index * 8);
    return value;
}

clear_bytes :: (destination: *u8, count: s64) #no_context #no_aoc {
    if destination == null || count <= 0 return;
    Byte_Ops.memset(destination, 0, count);
}

#scope_file
// Compiler operations only provide lease-scoped access to the same SDK
// transport used by native programs. Ring policy and validation live here.
channel_open :: (name: string, extent: s64) -> owner: u64, resource: u64 #no_context #compiler;
channel_step :: (owner: u64, resource: u64) -> status: s32, address: *u8, extent: s64 #no_context #compiler;
channel_alive :: (owner: u64, resource: u64) -> s32 #no_context #compiler;
channel_release :: (owner: u64, resource: u64, reset: bool) #no_context #compiler;

jai_runtime_channel_listen :: (name: *u8, count: s64, extent: s64) -> *void #foreign;
jai_runtime_channel_connect :: (name: *u8, count: s64) -> *void #foreign;
jai_runtime_channel_step :: (handle: *void, address: **u8, extent: *s64) -> s32 #foreign;
jai_runtime_channel_alive :: (handle: *void) -> s32 #foreign;
jai_runtime_channel_reset :: (handle: *void) #foreign;
jai_runtime_channel_close :: (handle: *void) #foreign;

CHANNEL_WAIT :: 0;
CHANNEL_READY :: 1;
CHANNEL_INIT :: 2;
CHANNEL_BUSY :: 3;

Channel_Transport :: struct {
    handle: *void;
    owner: u64;
    resource: u64;
}

open_transport :: (t: *Channel_Transport, name: string, extent: s64) -> bool #no_context #no_aoc {
    if name.count <= 0 || name.count > 80 || name.data == null return false;
    if #compile_time {
        t.owner, t.resource = channel_open(name, extent);
        return t.resource != 0;
    }
    if extent > 0 t.handle = jai_runtime_channel_listen(name.data, name.count, extent);
    else t.handle = jai_runtime_channel_connect(name.data, name.count);
    return t.handle != null;
}

transport_step :: (t: *Channel_Transport) -> status: s32, address: *u8, extent: s64 #no_context #no_aoc {
    if #compile_time return channel_step(t.owner, t.resource);
    if t.handle == null return -1, null, 0;
    status = jai_runtime_channel_step(t.handle, *address, *extent);
    return status, address, extent;
}

transport_alive :: (t: *Channel_Transport) -> s32 #no_context #no_aoc {
    if #compile_time return channel_alive(t.owner, t.resource);
    return jai_runtime_channel_alive(t.handle);
}

release_transport :: (t: *Channel_Transport, reset: bool) #no_context #no_aoc {
    if #compile_time {
        if t.resource != 0 channel_release(t.owner, t.resource, reset);
    } else if t.handle != null {
        if reset jai_runtime_channel_reset(t.handle);
        else jai_runtime_channel_close(t.handle);
    }
    if !reset t.* = .{};
}

#scope_export
choose_capacity :: (requested: s64) -> s64 {
    if requested <= 0 return 0;
    capacity: s64 = 4096;
    while capacity < requested {
        if capacity > CHANNEL_S64_MAX / 2 return 0;
        capacity *= 2;
    }
    return capacity;
}

initialize_mapping :: (channel: *Read_Channel, mapping: *u8) #no_context #no_aoc {
    channel.mapping = mapping;
    // The following two assignments cover both headers, including reserved
    // fields. The next transport step advertises the initialized mapping.
    channel.header = cast(*Channel_Header) mapping;
    channel.queue = cast(*Queue_Header) (mapping + CHANNEL_HEADER_BYTES);
    channel.data = mapping + CHANNEL_DATA_OFFSET;
    channel.header.* = .{
        magic = CHANNEL_MAGIC,
        version = CHANNEL_VERSION,
        reader_status = cast(s32) Channel_Status.ACTIVE,
        writer_status = cast(s32) Channel_Status.DISCONNECTED,
        offset_to_os_specific_header = 0,
        offset_to_message_queue_header = CHANNEL_HEADER_BYTES,
        offset_to_message_data = CHANNEL_DATA_OFFSET,
        full_memory_region_size = channel.mapping_size,
        data_size = channel.data_size,
    };
    channel.queue.* = .{};
}

reader_create_channel :: (name: string, data_bytes: s64) -> (success: bool, channel: Read_Channel) {
    capacity := choose_capacity(data_bytes);
    if capacity <= MESSAGE_HEADER_BYTES return false, .{};
    if capacity > CHANNEL_S64_MAX - CHANNEL_DATA_OFFSET return false, .{};
    if !open_transport(*channel.transport, name, CHANNEL_DATA_OFFSET + capacity) return false, .{};
    channel.data_size = capacity;
    channel.mapping_size = CHANNEL_DATA_OFFSET + capacity;
    return true, channel;
}

reader_close_peer :: (channel: *Read_Channel, reset := true) #no_context #no_aoc {
    if channel.header != null {
        Atomics.atomic_write(*channel.header.reader_status, cast(s32) Channel_Status.DISCONNECTED);
    }
    release_transport(*channel.transport, reset);
    channel.mapping = null;
    channel.header = null;
    channel.queue = null;
    channel.data = null;
    channel.peer_eof = false;
    channel.message_outstanding = false;
}

reader_release_channel :: (channel: *Read_Channel) #no_context #no_aoc {
    if channel == null return;
    if channel.message_outstanding {
        channel_fault(channel.queue, 13);
        return;
    }
    reader_close_peer(channel, false);
}

writer_forget_retired :: (channel: *Write_Channel) #no_context #no_aoc {
    channel.* = .{};
    channel.state = .FAILED;
}

writer_clear :: (channel: *Write_Channel) #no_context #no_aoc {
    release_transport(*channel.transport, false);
    writer_forget_retired(channel);
}

writer_validate_mapping :: (channel: *Write_Channel, mapping_size: s64) -> bool #no_context #no_aoc {
    if mapping_size < CHANNEL_DATA_OFFSET || channel.mapping == null return false;
    channel.mapping_size = mapping_size;
    channel.header = cast(*Channel_Header) channel.mapping;
    channel.queue = cast(*Queue_Header) (channel.mapping + CHANNEL_HEADER_BYTES);
    channel.data = channel.mapping + CHANNEL_DATA_OFFSET;
    channel.data_size = channel.header.data_size;
    if channel.header.magic != CHANNEL_MAGIC
        || channel.header.version != CHANNEL_VERSION
        || channel.header.offset_to_os_specific_header != 0
        || channel.header.offset_to_message_queue_header != CHANNEL_HEADER_BYTES
        || channel.header.offset_to_message_data != CHANNEL_DATA_OFFSET
        || channel.header.full_memory_region_size != mapping_size
        || channel.data_size != mapping_size - CHANNEL_DATA_OFFSET
        || channel.data_size < MESSAGE_HEADER_BYTES
        || (channel.data_size & (channel.data_size - 1)) != 0
        || Atomics.atomic_read(*channel.header.reader_status)
            != cast(s32) Channel_Status.ACTIVE
    {
        return false;
    }
    Atomics.atomic_write(*channel.header.writer_status, cast(s32) Channel_Status.ACTIVE);
    return true;
}

writer_advance_connection :: (channel: *Write_Channel) -> Write_Result #no_context #no_aoc {
    if channel.state == .READY return .READY;
    if channel.state == .FAILED return .FATAL;
    if channel.state == .BUSY return .BUSY;
    status, address, extent := transport_step(*channel.transport);
    if status == CHANNEL_WAIT return .BUSY;
    if status == CHANNEL_BUSY {
        writer_clear(channel);
        channel.state = .BUSY;
        return .BUSY;
    }
    channel.mapping = address;
    if status != CHANNEL_READY || !writer_validate_mapping(channel, extent) {
        writer_clear(channel);
        return .FATAL;
    }
    channel.state = .READY;
    return .READY;
}

writer_connect :: (name: string) -> (success: bool, channel: Write_Channel) {
    if !open_transport(*channel.transport, name, 0) return false, .{};
    channel.state = .CONNECTING;
    return true, channel;
}

writer_release_channel :: (channel: *Write_Channel) #no_context #no_aoc {
    if channel == null return;
    if channel.header != null {
        Atomics.atomic_write(
            *channel.header.writer_status,
            cast(s32) Channel_Status.DISCONNECTED,
        );
    }
    writer_clear(channel);
}

channel_fault :: (queue: *Queue_Header, code: u32) #no_context #no_aoc {
    if queue == null || code == 0 return;
    compare_and_swap(*queue.terminal_fault, 0, code);
}

reader_poll_for_message :: (
    channel: *Read_Channel,
) -> (message_success: bool, fatal_error: bool, message: Read_Message) #no_context #no_aoc {
    if channel == null return false, true, .{};
    if channel.transport.handle == null && channel.transport.resource == 0 return false, true, .{};
    status, address, extent := transport_step(*channel.transport);
    if status == CHANNEL_WAIT return false, false, .{};
    if status == CHANNEL_INIT {
        if channel.connection_generation == U64_MAX_VALUE || address == null || extent != channel.mapping_size {
            reader_close_peer(channel);
            return false, true, .{};
        }
        channel.connection_generation += 1;
        initialize_mapping(channel, address);
        return false, false, .{};
    }
    if channel.message_outstanding return false, true, .{};
    if status != CHANNEL_READY {
        reader_close_peer(channel);
        return false, false, .{};
    }
    if !channel.peer_eof {
        alive := transport_alive(*channel.transport);
        if alive < 0 channel_fault(channel.queue, 1);
        if alive <= 0 channel.peer_eof = true;
    }
    while true {
        read_sequence := Atomics.atomic_read(*channel.queue.read_sequence);
        write_sequence := Atomics.atomic_read(*channel.queue.write_sequence);
        occupied := write_sequence - read_sequence;
        if occupied > cast(u64) channel.data_size {
            channel_fault(channel.queue, 2);
            return false, true, .{};
        }
        if occupied == 0 {
            if Atomics.atomic_read(*channel.queue.terminal_fault) != 0 {
                return false, true, .{};
            }
            if channel.peer_eof reader_close_peer(channel);
            return false, false, .{};
        }
        offset := read_sequence & cast(u64) (channel.data_size - 1);
        tail := cast(u64) channel.data_size - offset;
        if occupied < MESSAGE_HEADER_BYTES || tail < MESSAGE_HEADER_BYTES {
            channel_fault(channel.queue, 3);
            return false, true, .{};
        }
        header := channel.data + cast(s64) offset;
        span := load_u64_le(header);
        payload_bytes := load_u64_le(header + 8);
        if span < MESSAGE_HEADER_BYTES || (span & 15) != 0
            || span > tail || span > occupied
            || payload_bytes > span - MESSAGE_HEADER_BYTES
        {
            channel_fault(channel.queue, 4);
            return false, true, .{};
        }
        if payload_bytes == 0 {
            if span != tail {
                channel_fault(channel.queue, 5);
                return false, true, .{};
            }
            Atomics.atomic_write(*channel.queue.read_sequence, read_sequence + span);
            continue;
        }
        if payload_bytes > cast(u64) CHANNEL_S64_MAX {
            channel_fault(channel.queue, 6);
            return false, true, .{};
        }
        channel.message_outstanding = true;
        channel.message_read_sequence = read_sequence;
        channel.message_span = span;
        return true, false, .{
            channel = channel,
            user_read_pointer = header + MESSAGE_HEADER_BYTES,
            user_read_bytes = cast(s64) payload_bytes,
            read_sequence = read_sequence,
            total_span = span,
        };
    }
}

reader_is_connected :: (channel: *Read_Channel) -> bool #no_context #no_aoc {
    return channel != null
        && channel.header != null && !channel.peer_eof;
}

// A nonzero value is terminal for this connection. The first fault wins;
// query it before resetting the peer or releasing the reader.
reader_terminal_fault :: (channel: *Read_Channel) -> u32 #no_context #no_aoc {
    if !channel || !channel.queue return 0;
    return Atomics.atomic_read(*channel.queue.terminal_fault);
}

reader_connection_generation :: (channel: *Read_Channel) -> u64 #no_context #no_aoc {
    return ifx channel then channel.connection_generation else 0;
}

writer_is_ready :: (channel: *Write_Channel) -> bool #no_context #no_aoc {
    return channel != null && channel.state == .READY;
}

writer_set_terminal_fault :: (channel: *Write_Channel, code: u32) #no_context #no_aoc {
    if channel != null && channel.state == .READY channel_fault(channel.queue, code);
}

reader_done_with_message :: (message: *Read_Message) #no_context #no_aoc {
    if message == null || message.channel == null return;
    channel := message.channel;
    if !channel.message_outstanding return;
    if message.read_sequence != channel.message_read_sequence
        || message.total_span != channel.message_span
    {
        channel_fault(channel.queue, 7);
        return;
    }
    Atomics.atomic_write(
        *channel.queue.read_sequence,
        channel.message_read_sequence + channel.message_span,
    );
    channel.message_outstanding = false;
    channel.message_read_sequence = 0;
    channel.message_span = 0;
    message.* = .{};
}

writer_check_peer :: (channel: *Write_Channel) -> bool #no_context #no_aoc {
    if channel.header == null || transport_alive(*channel.transport) != 1
        || Atomics.atomic_read(*channel.header.reader_status)
            != cast(s32) Channel_Status.ACTIVE
    {
        return false;
    }
    return true;
}

writer_reserve_message :: (
    channel: *Write_Channel,
    payload_bytes: s64,
) -> (result: Write_Result, message: Write_Message) #no_context #no_aoc {
    connection := writer_advance_connection(channel);
    if connection == .BUSY return .BUSY, .{};
    if connection != .READY || !writer_check_peer(channel) return .FATAL, .{};
    if payload_bytes == 0 return .FATAL, .{};
    if payload_bytes < 0 || payload_bytes > CHANNEL_S64_MAX - MESSAGE_HEADER_BYTES - 15 {
        return .TOO_LARGE, .{};
    }
    unaligned_span := cast(u64) (payload_bytes + MESSAGE_HEADER_BYTES);
    span := (unaligned_span + 15) & ~cast(u64) 15;
    capacity := cast(u64) channel.data_size;
    if span > capacity return .TOO_LARGE, .{};
    if channel.message_outstanding return .BUSY, .{};

    write_sequence := Atomics.atomic_read(*channel.queue.write_sequence);
    read_sequence := Atomics.atomic_read(*channel.queue.read_sequence);
    occupied := write_sequence - read_sequence;
    if occupied > capacity {
        channel_fault(channel.queue, 8);
        return .FATAL, .{};
    }
    offset := write_sequence & (capacity - 1);
    tail := capacity - offset;
    required := span;
    if tail < span required += tail;
    // If even an empty ring cannot hold both WRAP and the record, publish
    // WRAP alone and let the reader reclaim it. BUSY never lends a payload.
    wrap_only := required > capacity;
    needed := ifx wrap_only then tail else required;
    if needed > capacity - occupied return .BUSY, .{};
    if write_sequence > U64_MAX_VALUE - required {
        channel_fault(channel.queue, 9);
        return .FATAL, .{};
    }

    if tail < span {
        padding := channel.data + cast(s64) offset;
        store_u64_le(padding, tail);
        store_u64_le(padding + 8, 0);
        write_sequence += tail;
        Atomics.atomic_write(*channel.queue.write_sequence, write_sequence);
        if wrap_only return .BUSY, .{};
        offset = 0;
    }
    record := channel.data + cast(s64) offset;
    store_u64_le(record, span);
    store_u64_le(record + 8, cast(u64) payload_bytes);
    channel.message_outstanding = true;
    channel.outstanding_start = write_sequence;
    channel.outstanding_end = write_sequence + span;
    channel.outstanding_span = span;
    channel.outstanding_payload = record + MESSAGE_HEADER_BYTES;
    channel.outstanding_bytes = payload_bytes;
    return .READY, .{
        channel = channel,
        user_write_pointer = channel.outstanding_payload,
        user_write_bytes = payload_bytes,
        start_sequence = channel.outstanding_start,
        end_sequence = channel.outstanding_end,
        total_span = span,
    };
}

writer_abort_message :: (message: *Write_Message) #no_context #no_aoc {
    if message == null || message.channel == null return;
    channel := message.channel;
    if channel.message_outstanding
        && channel.outstanding_start == message.start_sequence
    {
        channel.message_outstanding = false;
        channel.outstanding_start = 0;
        channel.outstanding_end = 0;
        channel.outstanding_span = 0;
        channel.outstanding_payload = null;
        channel.outstanding_bytes = 0;
    }
    message.* = .{};
}

writer_commit_message :: (message: *Write_Message) -> bool #no_context #no_aoc {
    if message == null || message.channel == null return false;
    channel := message.channel;
    if channel.state != .READY || !channel.message_outstanding
        || channel.outstanding_start != message.start_sequence
        || channel.outstanding_end != message.end_sequence
        || channel.outstanding_span != message.total_span
        || channel.outstanding_bytes != message.user_write_bytes
    {
        return false;
    }
    write_sequence := Atomics.atomic_read(*channel.queue.write_sequence);
    if write_sequence != message.start_sequence
        || Atomics.atomic_read(*channel.queue.terminal_fault) != 0
    {
        return false;
    }
    padding := cast(s64) message.total_span - MESSAGE_HEADER_BYTES - message.user_write_bytes;
    if padding > 0 {
        clear_bytes(
            message.user_write_pointer + message.user_write_bytes,
            padding,
        );
    }
    Atomics.atomic_write(*channel.queue.write_sequence, message.end_sequence);
    channel.message_outstanding = false;
    channel.outstanding_start = 0;
    channel.outstanding_end = 0;
    channel.outstanding_span = 0;
    channel.outstanding_payload = null;
    channel.outstanding_bytes = 0;
    message.* = .{};
    return true;
}

#assert size_of(Channel_Header) == CHANNEL_HEADER_BYTES;
#assert size_of(Queue_Header) == QUEUE_HEADER_BYTES;
#assert size_of(*void) == 8;
Read_Message :: struct {
    channel: *Read_Channel;
    user_read_pointer: *u8;
    user_read_bytes: s64;
    read_sequence: u64;
    total_span: u64;
}
