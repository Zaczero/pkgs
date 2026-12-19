Basic :: #import "Basic";
#scope_export;

Unicode_Result :: enum { CONVERSION_OK; SOURCE_EXHAUSTED; SOURCE_ILLEGAL; OUTPUT_EXHAUSTED; }

// out.count is the input capacity and becomes the encoded byte count on success.
// Failures return zero without changing the descriptor or destination bytes.
character_utf32_to_utf8 :: (codepoint: u32, out: *string) -> int, Unicode_Result {
    byte_count: int;
    if codepoint <= 0x7f byte_count = 1;
    else if codepoint <= 0x7ff byte_count = 2;
    else if codepoint >= 0xd800 && codepoint <= 0xdfff return 0, .SOURCE_ILLEGAL;
    else if codepoint <= 0xffff byte_count = 3;
    else if codepoint <= 0x10ffff byte_count = 4;
    else return 0, .SOURCE_ILLEGAL;

    if out == null || out.data == null || out.count < byte_count return 0, .OUTPUT_EXHAUSTED;

    if byte_count == 1 {
        out.data[0] = cast(u8) codepoint;
    } else if byte_count == 2 {
        out.data[0] = cast(u8) (0xc0 | (codepoint >> 6));
        out.data[1] = cast(u8) (0x80 | (codepoint & 0x3f));
    } else if byte_count == 3 {
        out.data[0] = cast(u8) (0xe0 | (codepoint >> 12));
        out.data[1] = cast(u8) (0x80 | ((codepoint >> 6) & 0x3f));
        out.data[2] = cast(u8) (0x80 | (codepoint & 0x3f));
    } else {
        out.data[0] = cast(u8) (0xf0 | (codepoint >> 18));
        out.data[1] = cast(u8) (0x80 | ((codepoint >> 12) & 0x3f));
        out.data[2] = cast(u8) (0x80 | ((codepoint >> 6) & 0x3f));
        out.data[3] = cast(u8) (0x80 | (codepoint & 0x3f));
    }
    out.count = byte_count;
    return byte_count, .CONVERSION_OK;
}

character_utf8_to_utf32 :: (data: *u8, count: int) -> u32, int, Unicode_Result {
    if count <= 0 return 0, 0, .SOURCE_EXHAUSTED;
    if data == null return 0, 0, .SOURCE_ILLEGAL;
    b0 := cast(u32) data[0];
    if b0 < 0x80 return b0, 1, .CONVERSION_OK;
    if b0 >= 0xc2 && b0 <= 0xdf {
        if count < 2 return 0, 0, .SOURCE_EXHAUSTED;
        b1 := cast(u32) data[1];
        if b1 < 0x80 || b1 > 0xbf return 0, 0, .SOURCE_ILLEGAL;
        code := ((b0 & 0x1f) << 6) | (b1 & 0x3f);
        return code, 2, .CONVERSION_OK;
    }
    if b0 >= 0xe0 && b0 <= 0xef {
        if count < 3 return 0, 0, .SOURCE_EXHAUSTED;
        b1 := cast(u32) data[1];
        b2 := cast(u32) data[2];
        if b1 < 0x80 || b1 > 0xbf || b2 < 0x80 || b2 > 0xbf return 0, 0, .SOURCE_ILLEGAL;
        code := ((b0 & 0xf) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f);
        if code < 0x800 || (code >= 0xd800 && code <= 0xdfff) return 0, 0, .SOURCE_ILLEGAL;
        return code, 3, .CONVERSION_OK;
    }
    if b0 >= 0xf0 && b0 <= 0xf4 {
        if count < 4 return 0, 0, .SOURCE_EXHAUSTED;
        b1 := cast(u32) data[1];
        b2 := cast(u32) data[2];
        b3 := cast(u32) data[3];
        if b1 < 0x80 || b1 > 0xbf || b2 < 0x80 || b2 > 0xbf || b3 < 0x80 || b3 > 0xbf return 0, 0, .SOURCE_ILLEGAL;
        code := ((b0 & 7) << 18) | ((b1 & 0x3f) << 12) | ((b2 & 0x3f) << 6) | (b3 & 0x3f);
        if code < 0x10000 || code > 0x10ffff return 0, 0, .SOURCE_ILLEGAL;
        return code, 4, .CONVERSION_OK;
    }
    return 0, 0, .SOURCE_ILLEGAL;
}

utf8_next_character :: (text: *string) -> u32, Unicode_Result {
    if text == null return 0, .SOURCE_ILLEGAL;
    code, bytes, result := character_utf8_to_utf32(text.data, text.count);
    if result != .CONVERSION_OK return 0, result;
    text.data += bytes; text.count -= bytes;
    return code, result;
}

// Owns bytes allocated with context.allocator. Invalid scalar or OOM returns empty.
character_utf32_to_utf8 :: (codepoint: u32) -> string {
    bytes: [4]u8;
    out: string = .{4, bytes.data};
    n, status := character_utf32_to_utf8(codepoint, *out);
    if status != .CONVERSION_OK return "";
    return Basic.copy_string(out);
}

// Iterate decoded scalars and their byte offsets, stopping at an invalid sequence.
utf8_iter :: (text: *string, body: Code, flags: For_Flags) #expand {
    #assert !(flags & .POINTER);
    #if flags & .REVERSE {
        end := text.count;
        while end > 0 {
            start := end - 1;
            while start > 0 && end-start < 4 && (text.data[start] & 0xc0) == 0x80 start -= 1;
            cp, n, status := character_utf8_to_utf32(text.data + start, end-start);
            if status != .CONVERSION_OK || n != end-start break;
            end = start;
            `it_index := start;
            `it := cp;
            #insert body;
        }
    } else {
        offset := 0;
        while offset < text.count {
            cp, n, status := character_utf8_to_utf32(text.data + offset, text.count-offset);
            if status != .CONVERSION_OK break;
            `it_index := offset;
            `it := cp;
            offset += n;
            #insert body;
        }
    }
}

// Historical lead-byte width classification, not a UTF-8 validity check.
trailingBytesForUTF8 :: #run trailing_byte_counts();
#scope_file
trailing_byte_counts :: () -> [256]u8 {
    table: [256]u8;
    for i: 192..255 table[i] = ifx i < 224 then 1 else ifx i < 240 then 2 else ifx i < 248 then 3 else ifx i < 252 then 4 else 5;
    return table;
}
