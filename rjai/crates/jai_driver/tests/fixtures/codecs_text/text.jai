#import "Unicode";
T :: #import "Text_File_Handler"; S :: #import "String"; W :: #import "Wav_File"; B :: #import "Basic";

// 8 kHz, stereo PCM: 12 bits in a two-byte container per channel.
wave :: () -> s32 {
    pcm: [48]u8 = .[82,73,70,70,40,0,0,0,87,65,86,69,102,109,116,32,16,0,0,0,1,0,2,0,64,31,0,0,0,125,0,0,4,0,12,0,100,97,116,97,4,0,0,0,0,0,0,0];
    info := W.load_wav_file(.{48, pcm.data}); if !info.success || info.samples.count != 4 return 1;
    pcm[32] = 3; if W.load_wav_file(.{48,pcm.data}).success return 2;
    ima: [62]u8 = .[82,73,70,70,54,0,0,0,87,65,86,69,102,109,116,32,20,0,0,0,17,0,1,0,64,31,0,0,64,31,0,0,1,0,4,0,2,0,2,0,102,97,99,116,4,0,0,0,1,0,0,0,100,97,116,97,1,0,0,0,0,0];
    if W.load_wav_file(.{62,ima.data}).success return 3;
    return 0;
}

unicode :: () -> s32 {
    encoded := character_utf32_to_utf8(0x20ac); if encoded != "€" return 4; B.free(encoded);
    if character_utf32_to_utf8(0xd800) != "" return 5;
    if trailingBytesForUTF8[0xe2] != 2 || trailingBytesForUTF8[0xf4] != 3 return 6;
    // Overlong, surrogate, above Unicode max, and truncated valid prefix.
    raw: [11]u8 = .[0xc0,0x80,0xed,0xa0,0x80,0xf4,0x90,0x80,0x80,0xe2,0x82];
    starts :: int.[0,2,5,9]; sizes :: int.[2,3,4,2];
    for off,i: starts {
        cursor: string = .{sizes[i],raw.data+off}; _, status := utf8_next_character(*cursor);
        if cursor.count != sizes[i] || cursor.data != raw.data+off return 7;
        if i < 3 && status != .SOURCE_ILLEGAL || i == 3 && status != .SOURCE_EXHAUSTED return 8;
    }
    str := "a€😃"; count := 0; valid := true; offsets :: int.[0,1,4]; codes :: u32.[97,0x20ac,0x1f603];
    for :utf8_iter str {
        if it != codes[count] || it_index != offsets[count] valid = false;
        count += 1;
    }
    if !valid || count != 3 return 10;
    for < :utf8_iter str {
        count -= 1;
        if it != codes[count] || it_index != offsets[count] valid = false;
    }
    if !valid || count != 0 return 12;
    return 0;
}

lines :: () -> s32 {
    h := T.Text_File_Handler.{do_version_number=false, comment_character=59};
    T.start_from_memory(*h,"test","test.conf","[7]\r\n; skip\nalpha;tail");
    line, found := T.consume_next_line(*h); if !found || line != "[7]" || h.line_number != 1 return 13;
    line, found = T.consume_next_line(*h); if !found || line != "alpha" || h.line_number != 3 return 14;
    h.do_version_number = true;
    for str: string.["alpha", "[7] extra", "[7x]", "[7 junk]", "[ 7]", "[- 7]", "[9223372036854775808]"] {
        T.start_from_memory(*h,"test","test.conf",str);
        line, found = T.consume_next_line(*h); if !found || line != str || h.line_number != 1 || h.version != 0 return 15;
    }
    T.start_from_memory(*h,"test","test.conf",";comment\n\n");
    line, found = T.consume_next_line(*h); if found || h.line_number != 2 return 16;
    line, found = T.consume_next_line(*h); if found || h.line_number != 2 return 17;
    T.start_from_memory(*h,"test","test.conf",";skip\n[-9223372036854775808]\nx");
    if h.version != -9223372036854775808 || h.line_number != 2 return 18;
    return 0;
}

strings :: () -> s32 {
    s := "AB.c.D";
    if !S.contains(s,#char ".") || S.find_index_from_right(s,#char ".",3) != 2 return 19;
    if !S.begins_with_nocase(s,"ab.") || !S.ends_with_nocase(s,"C.d") || S.ends_with_nocase(s,"zAB.c.D") return 20;
    if !S.contains_any_character(s,";.") || S.find_index_of_any_from_left(s,";.") != 2 || S.find_index_of_any_from_right(s,";.") != 4 return 21;
    cursor := " \tversion 12"; word, ok := S.parse_token(*cursor);
    if !ok || word != "version" || S.eat_spaces(cursor) != "12" return 22;

    cursor = "\r\nset(x=7);";
    for expected: string.["set", "(", "x", "=", "7", ")", ";"] {
        word, ok = S.parse_token(*cursor);
        if !ok || word != expected return 25;
    }
    if cursor.count return 26;

    // Empty delimiters preserve punctuation, not whitespace.
    cursor = "  tty(1)\t/dev/tty 4";
    start := cursor.data;
    word, ok = S.parse_token(*cursor, delimiters = "");
    if !ok || word != "tty(1)" || word.data != start + 2 || cursor != "\t/dev/tty 4" return 27;
    word, ok = S.parse_token(*cursor, delimiters = "");
    if !ok || word != "/dev/tty" || cursor != " 4" return 28;

    cursor = "|a b,c";
    word, ok = S.parse_token(line = *cursor, delimiters = ",|", spaces = "|");
    if !ok || word != "a b" || cursor != ",c" return 29;
    word, ok = S.parse_token(*cursor, ",");
    if !ok || word != "," || cursor != "c" return 30;

    cursor = " \t\r\n";
    original := cursor;
    word, ok = S.parse_token(*cursor);
    if ok || word.count || word.data != null || cursor != original || cursor.data != original.data return 31;
    word, ok = S.parse_token(null);
    if ok || word.count return 32;

    raw := u8.[0xff, 0, 0xff, 0, 0xfe];
    first: string = .{2, raw.data};
    middle: string = .{3, raw.data};
    tail: string = .{3, raw.data + 2};
    whole: string = .{5, raw.data};
    if !S.equal(first, .{2, raw.data + 2}) || S.equal(middle, tail) return 33;
    if !S.starts_with(whole, middle) || !S.ends_with(whole, tail) || S.ends_with(whole, middle) return 34;
    if S.begins_with(first, middle) || S.ends_with(first, middle) return 35;
    if !S.equal(.{-1, raw.data}, .{1, null}) || !S.ends_with(whole, .{1, null}) || S.starts_with(.{1, null}, first) return 36;

    // A write through an overlapping view changes all three identities.
    overlapping_bytes: [257] u8;
    if !overlapping_identity(overlapping_bytes.data, 256) return 37;
    return 0;
}

overlapping_identity :: no_inline (bytes: *u8, length: int) -> bool {
    left: string = .{length, bytes};
    right: string = .{length, bytes + 1};
    both: string = .{length + 1, bytes};
    if !S.equal(left, right) || !S.begins_with(both, right) || !S.ends_with(both, left) return false;
    bytes[length] = 0xff;
    return !S.equal(left, right) && !S.begins_with(both, right) && !S.ends_with(both, left);
}

probe :: () -> s32 {
    w := wave(); if w != 0 return w; u := unicode(); if u != 0 return u;
    l := lines(); if l != 0 return l; return strings();
}
seen: int;
observe_log :: (msg: string, data: *void, info: Log_Info) {
    if (info.common_flags & .ERROR) != 0 && msg == "cfg:3: bad 42" seen |= 1;
    if (info.common_flags & .WARNING) != 0 && msg == "cfg:3: retry 7" seen |= 2;
}
CHECK :: #run probe(); #assert CHECK == 0;
main :: () -> s32 {
    h := T.Text_File_Handler.{full_path="cfg",line_number=3}; c := context; c.logger = observe_log;
    push_context c {
        T.warn(*h,"retry %",7); if h.failed return 23;
        if T.error(*h,"bad %",42) || !h.failed || seen != 3 return 24;
    }
    return probe();
}
