// Independent little-endian v1 fixtures. Every message reuses the same
// deliberately unaligned storage, including the strings and nodes.
#load "../viewer_decode.jai";

main :: () -> s32 {
    session: Session;
    defer clear_session(*session);
    storage: [17]u64;
    bytes := cast(*u8) *storage + 1;
    payload: string = .{32, bytes};
    bytes[0] = 5;
    bytes[24] = 1;
    if consume_message(*session, payload) != .INVALID return 1;
    bytes[0] = 1;
    bytes[8] = 2;
    bytes[16] = 9;
    if consume_message(*session, payload) != .UNSUPPORTED_VERSION return 2;
    bytes[8] = 1;
    if consume_message(*session, payload) != .METADATA return 3;

    bytes[0] = 4;
    bytes[12] = #char "f";
    payload.count = 13;
    if consume_message(*session, payload) != .METADATA return 4;
    payload.count = 32;
    bytes[0] = 3;
    bytes[8] = 0;
    bytes[12] = 0;
    bytes[16] = 0;
    bytes[24] = 9;
    if consume_message(*session, payload) != .METADATA return 5;
    bytes[0] = 2;
    bytes[4] = 1;
    bytes[16] = 7;
    bytes[24] = 0;
    bytes[32] = 9;
    bytes[52] = 42;
    payload.count = 56;
    if consume_message(*session, payload) != .METADATA return 6;

    bytes[0] = 5;
    bytes[12] = 1;
    bytes[16] = 0;
    bytes[24] = 2;
    bytes[32] = 3;
    bytes[40] = 51;
    bytes[48] = 7;
    bytes[52] = 0;
    bytes[56] = 9;
    bytes[80] = 1;
    bytes[88] = 17;
    bytes[96] = 7;
    bytes[104] = 9;
    bytes[112] = 7;
    payload.count = 120;
    if consume_message(*session, payload) != .FRAME || session.cutoff != 2 return 7;
    bytes[24] = 3;
    payload.count = 119;
    if consume_message(*session, payload) != .INVALID || session.cutoff != 2 return 8;
    payload.count = 120;
    bytes[112] = 8;
    if consume_message(*session, payload) != .INVALID || session.cutoff != 2 return 9;

    // RESET must invalidate even a complete dictionary from the same peer.
    payload.count = 32;
    bytes[0] = 1;
    bytes[4] = 0;
    bytes[8] = 1;
    bytes[12] = 0;
    bytes[16] = 9;
    bytes[24] = 0;
    if consume_message(*session, payload) != .METADATA return 10;
    bytes[0] = 5;
    bytes[4] = 1;
    bytes[8] = 0;
    bytes[16] = 0;
    bytes[24] = 1;
    payload.count = 80;
    if consume_message(*session, payload) != .INVALID return 11;
    bytes[4] = 0;
    payload.count = 32;
    if consume_message(*session, payload) != .FRAME return 12;
    clear_session(*session);
    bytes[24] = 2;
    if consume_message(*session, payload) != .INVALID return 13;
    payload.count = 3;
    if consume_message(*session, payload) != .INVALID return 14;
    return 0;
}
