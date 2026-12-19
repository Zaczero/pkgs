// Build this file as an application. In the producer, import Basic with
// MEMORY_DEBUGGER = true and call memory_visualizer_per_frame_update()
// once per frame. Start the viewer at any time.
#load "viewer_decode.jai";
#import "Shared_Memory_Channel";

positive_integer :: (text: string) -> s64 {
    if !text.count || text[0] < #char "0" || text[0] > #char "9" return -1;
    value, ok, rest := string_to_int(text);
    if !ok || rest.count || value <= 0 return -1;
    return value;
}

options :: () -> s64, s64 {
    args := get_command_line_arguments();
    defer array_free(args);
    mib := 64;
    index := 1;
    if args.count > 2 && args[1] == "--channel-mib" {
        mib = positive_integer(args[2]);
        if mib < 1 || mib > 0x7fff_ffff_ffff_ffff / (1024 * 1024) return -1, 0;
        index += 2;
    }
    remaining: s64;
    if index < args.count {
        if index + 1 != args.count return -1, 0;
        remaining = positive_integer(args[index]);
    }
    return remaining, choose_capacity(mib * 1024 * 1024);
}

main :: () -> s32 {
    remaining, bytes := options();
    if remaining < 0 || !bytes {
        write_string("Usage: viewer [--channel-mib N] [positive frame count]\n", true);
        return 1;
    }
    ok, channel := reader_create_channel(Wire.MEMORY_VISUALIZATION_CHANNEL_NAME, bytes);
    if !ok {
        write_string("Cannot open memory channel. Is another viewer running?\n", true);
        return 2;
    }
    defer reader_release_channel(*channel);
    session: Session;
    defer clear_session(*session);
    generation: u64;
    print("Waiting for a memory debugger publisher...\n");
    while true {
        reset_temporary_storage();
        got, fatal, message := reader_poll_for_message(*channel);
        if fatal {
            fault := reader_terminal_fault(*channel);
            if fault == Wire.FRAME_TOO_LARGE {
                print("Frame exceeds the % MiB channel. Restart with a larger --channel-mib value.\n",
                    bytes / (1024 * 1024), to_standard_error = true);
            } else if fault == Wire.SNAPSHOT_FAILED || fault == Wire.ENCODING_FAILED {
                write_string("Publisher could not build a complete frame. See the producer diagnostics.\n", true);
            } else print("Memory channel failure (code %)\n", fault, to_standard_error = true);
            return 3;
        }
        current := reader_connection_generation(*channel);
        // Drain already committed messages even if the writer has exited.
        if current != generation || (!got && !reader_is_connected(*channel)) {
            if session.ready {
                print("Publisher disconnected; waiting for a new session...\n");
                clear_session(*session);
            }
            generation = current;
        }
        if !got {
            sleep_milliseconds(5);
            continue;
        }
        payload: string = .{message.user_read_bytes, message.user_read_pointer};
        result := consume_message(*session, payload);
        reader_done_with_message(*message);
        if result == .METADATA continue;
        if result != .FRAME {
            print("Memory protocol failure: %\n", result, to_standard_error = true);
            return 4;
        }
        if remaining > 0 {
            remaining -= 1;
            if remaining == 0 return 0;
        }
    }
    return 0;
}
