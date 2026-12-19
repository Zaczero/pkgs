ico_png_type_is :: (
    data: string,
    offset: s64,
    a: u8,
    b: u8,
    c: u8,
    d: u8
) -> bool {
    return data.data[offset] == a && data.data[offset + 1] == b
        && data.data[offset + 2] == c && data.data[offset + 3] == d;
}

ico_png_type_is_ancillary :: (data: string, offset: s64) -> bool {
    return (data.data[offset] & 0x20) != 0;
}

ico_png_type_is_valid :: (data: string, offset: s64) -> bool {
    for i: 0..3 {
        c := data.data[offset + i];
        if !((c >= #char "A" && c <= #char "Z") || (c >= #char "a" && c <= #char "z")) {
            return false;
        }
    }
    // PNG reserves the lowercase bit in the third chunk-type byte.
    return (data.data[offset + 2] & 0x20) == 0;
}

ico_png_valid_depth :: (color: s32, depth: s32) -> bool {
    if color == 0 return depth == 1 || depth == 2 || depth == 4 || depth == 8 || depth == 16;
    if color == 2 return depth == 8 || depth == 16;
    if color == 3 return depth == 1 || depth == 2 || depth == 4 || depth == 8;
    if color == 4 return depth == 8 || depth == 16;
    if color == 6 return depth == 8 || depth == 16;
    return false;
}

ico_png_channels :: (color: s32) -> s32 {
    if color == 0 return 1;
    if color == 2 return 3;
    if color == 3 return 1;
    if color == 4 return 2;
    if color == 6 return 4;
    return 0;
}

// Directory bit depth is a hint. Accept its source-sample depth,
// expanded RGBA8 depth, or zero; PNG IHDR controls actual sample interpretation.
ico_png_directory_bits_compatible :: (info: Ico_Png_Info, bit_count: u16) -> bool {
    if bit_count == 0 || bit_count == 32 return true;
    if info.color_type == 3 return cast(s32) bit_count == info.depth;
    return cast(s32) bit_count == info.channels * info.depth;
}

ico_png_validate :: (
    data: string,
    state: *Ico_State
) -> Ico_Png_Info, bool {
    // static-PNG scope: validate framing and checksums, then decode
    // standard sample/Adam7 forms without applying color-management effects.
    info: Ico_Png_Info;
    signature: [8]u8 = .{137, 80, 78, 71, 13, 10, 26, 10};
    if data.count < 8 || !data.data return .{}, ico_fail(state, .MALFORMED);
    for i: 0..7 if data.data[i] != signature[i] return .{}, ico_fail(state, .UNSUPPORTED);

    have_ihdr := false;
    have_plte := false;
    have_trns := false;
    have_idat := false;
    idat_ended := false;
    have_iend := false;
    cursor: s64 = 8;
    while cursor < data.count {
        if data.count - cursor < 12 return .{}, ico_fail(state, .MALFORMED);
        raw_chunk_length := ico_be32(data, cursor);
        // PNG chunk lengths with the high bit set are invalid.
        if raw_chunk_length > cast(u32) S32_MAX {
            return .{}, ico_fail(state, .MALFORMED);
        }
        chunk_length := cast(s64) raw_chunk_length;
        type_offset := cursor + 4;
        chunk_data_offset := cursor + 8;
        if !ico_png_type_is_valid(data, type_offset) return .{}, ico_fail(state, .MALFORMED);
        if chunk_length > data.count - cursor - 12 return .{}, ico_fail(state, .MALFORMED);
        chunk_crc_offset := chunk_data_offset + chunk_length;
        checksum_view: string;
        checksum_view.data = data.data + type_offset;
        checksum_view.count = 4 + chunk_length;
        if crc32(checksum_view) != ico_be32(data, chunk_crc_offset) {
            return .{}, ico_fail(state, .PNG_CRC);
        }
        next_cursor := chunk_crc_offset + 4;

        if !have_ihdr {
            if cursor != 8 || !ico_png_type_is(data, type_offset,
                #char "I", #char "H", #char "D", #char "R") {
                return .{}, ico_fail(state, .MALFORMED);
            }
        }

        if ico_png_type_is(data, type_offset, #char "I", #char "H", #char "D", #char "R") {
            if have_ihdr || chunk_length != 13 return .{}, ico_fail(state, .MALFORMED);
            raw_width := ico_be32(data, chunk_data_offset);
            raw_height := ico_be32(data, chunk_data_offset + 4);
            if raw_width == 0 || raw_height == 0 return .{}, ico_fail(state, .MALFORMED);
            if raw_width > cast(u32) S32_MAX || raw_height > cast(u32) S32_MAX {
                return .{}, ico_fail(state, .OVERFLOW);
            }
            info.width = cast(s32) raw_width;
            info.height = cast(s32) raw_height;
            info.depth = cast(s32) data.data[chunk_data_offset + 8];
            info.color_type = cast(s32) data.data[chunk_data_offset + 9];
            info.channels = ico_png_channels(info.color_type);
            if !ico_png_valid_depth(info.color_type, info.depth) || info.channels == 0 {
                return .{}, ico_fail(state, .UNSUPPORTED);
            }
            if data.data[chunk_data_offset + 10] != 0
               || data.data[chunk_data_offset + 11] != 0 {
                return .{}, ico_fail(state, .UNSUPPORTED);
            }
            info.interlace = cast(s32) data.data[chunk_data_offset + 12];
            if info.interlace != 0 && info.interlace != 1 {
                return .{}, ico_fail(state, .UNSUPPORTED);
            }
            have_ihdr = true;
        } else if ico_png_type_is(data, type_offset, #char "P", #char "L", #char "T", #char "E") {
            if have_plte || have_trns || have_idat
               || info.color_type == 0 || info.color_type == 4 {
                return .{}, ico_fail(state, .MALFORMED);
            }
            if chunk_length < 3 || chunk_length > 768 || chunk_length % 3 != 0 {
                return .{}, ico_fail(state, .MALFORMED);
            }
            entries := chunk_length / 3;
            if info.color_type == 3 && entries > (cast(s64) 1 << info.depth) {
                return .{}, ico_fail(state, .MALFORMED);
            }
            info.palette_offset = chunk_data_offset;
            info.palette_length = chunk_length;
            have_plte = true;
        } else if ico_png_type_is(data, type_offset, #char "t", #char "R", #char "N", #char "S") {
            if have_trns || have_idat return .{}, ico_fail(state, .MALFORMED);
            if info.color_type == 0 && chunk_length != 2 return .{}, ico_fail(state, .MALFORMED);
            if info.color_type == 2 && chunk_length != 6 return .{}, ico_fail(state, .MALFORMED);
            if info.color_type == 3 {
                if !have_plte || chunk_length > info.palette_length / 3 {
                    return .{}, ico_fail(state, .MALFORMED);
                }
            }
            if info.color_type == 4 || info.color_type == 6 {
                return .{}, ico_fail(state, .MALFORMED);
            }
            info.transparency_offset = chunk_data_offset;
            info.transparency_length = chunk_length;
            have_trns = true;
        } else if ico_png_type_is(data, type_offset, #char "I", #char "D", #char "A", #char "T") {
            if idat_ended return .{}, ico_fail(state, .MALFORMED);
            if info.color_type == 3 && !have_plte return .{}, ico_fail(state, .MALFORMED);
            if !have_idat {
                info.idat_start = cursor;
                have_idat = true;
            }
            if chunk_length > S64_MAX - info.idat_length {
                return .{}, ico_fail(state, .OVERFLOW);
            }
            info.idat_length += chunk_length;
            info.idat_end = next_cursor;
        } else if ico_png_type_is(data, type_offset, #char "I", #char "E", #char "N", #char "D") {
            if !have_idat || chunk_length != 0 return .{}, ico_fail(state, .MALFORMED);
            have_iend = true;
            cursor = next_cursor;
            break;
        } else {
            if ico_png_type_is(data, type_offset, #char "a", #char "c", #char "T", #char "L")
               || ico_png_type_is(data, type_offset, #char "f", #char "c", #char "T", #char "L")
               || ico_png_type_is(data, type_offset, #char "f", #char "d", #char "A", #char "T") {
                return .{}, ico_fail(state, .UNSUPPORTED);
            }
            if !ico_png_type_is_ancillary(data, type_offset) {
                return .{}, ico_fail(state, .UNSUPPORTED);
            }
            if have_idat idat_ended = true;
        }
        if have_idat
           && !ico_png_type_is(data, type_offset, #char "I", #char "D", #char "A", #char "T") {
            idat_ended = true;
        }
        cursor = next_cursor;
    }
    if !have_ihdr || !have_idat || !have_iend || cursor != data.count {
        return .{}, ico_fail(state, .MALFORMED);
    }
    if info.color_type == 3 && !have_plte return .{}, ico_fail(state, .MALFORMED);
    if info.idat_length < 6 return .{}, ico_fail(state, .MALFORMED);
    // The inflater needs the trailer and any IDAT tail to report the stream endpoint.
    post_header_idat_length := info.idat_length - 2;
    if post_header_idat_length > S32_MAX {
        return .{}, ico_fail_inflater_limit(
            state, .DEFLATE_INPUT_LIMIT, cast(u64) post_header_idat_length
        );
    }

    // Retain the exact extent when it fits u64, the width used by Jai's reader.
    filtered_length: u64 = 0;
    pass_count: s32 = 1;
    if info.interlace == 1 pass_count = 7;
    for pass_index: 0..pass_count-1 {
        pass_width, pass_height, _, _, _, _ := ico_png_pass_geometry(
            info.width, info.height, info.interlace, pass_index
        );
        if pass_width == 0 || pass_height == 0 continue;
        row_bits := cast(u64) pass_width * cast(u64) info.channels * cast(u64) info.depth;
        row_bytes := (row_bits + 7) / 8;
        row_extent := row_bytes + 1;
        if cast(u64) pass_height > U64_MAX / row_extent {
            return .{}, ico_fail_inflater_limit(
                state, .DEFLATE_OUTPUT_LIMIT, U64_MAX, lower_bound = true
            );
        }
        pass_bytes := row_extent * cast(u64) pass_height;
        if pass_bytes > U64_MAX - filtered_length {
            return .{}, ico_fail_inflater_limit(
                state, .DEFLATE_OUTPUT_LIMIT, U64_MAX, lower_bound = true
            );
        }
        filtered_length += pass_bytes;
    }
    if filtered_length == 0 return .{}, ico_fail(state, .MALFORMED);
    if filtered_length > cast(u64) S32_MAX {
        return .{}, ico_fail_inflater_limit(state, .DEFLATE_OUTPUT_LIMIT, filtered_length);
    }
    info.filtered_length = cast(s64) filtered_length;
    return info, true;
}

ico_png_pass_geometry :: (
    width: s32,
    height: s32,
    interlace: s32,
    pass_index: s32
) -> s32, s32, s32, s32, s32, s32 {
    x_start: [7]s32 = .{0, 4, 0, 2, 0, 1, 0};
    y_start: [7]s32 = .{0, 0, 4, 0, 2, 0, 1};
    x_step: [7]s32 = .{8, 8, 4, 4, 2, 2, 1};
    y_step: [7]s32 = .{8, 8, 8, 4, 4, 2, 2};
    sx: s32 = 1;
    sy: s32 = 1;
    x0: s32 = 0;
    y0: s32 = 0;
    if interlace == 1 {
        sx = x_step[pass_index];
        sy = y_step[pass_index];
        x0 = x_start[pass_index];
        y0 = y_start[pass_index];
    }
    if width <= x0 || height <= y0 return 0, 0, x0, y0, sx, sy;
    pass_width := cast(s32) (
        (cast(s64) width - x0 + sx - 1) / sx
    );
    pass_height := cast(s32) (
        (cast(s64) height - y0 + sy - 1) / sy
    );
    return pass_width, pass_height, x0, y0, sx, sy;
}

ico_png_copy_idat :: (
    source: string,
    info: Ico_Png_Info,
    destination: *u8,
    state: *Ico_State
) -> bool {
    cursor := info.idat_start;
    written: s64 = 0;
    while cursor < info.idat_end {
        if source.count - cursor < 12 return ico_fail(state, .MALFORMED);
        chunk_length := cast(s64) ico_be32(source, cursor);
        type_offset := cursor + 4;
        chunk_data_offset := cursor + 8;
        next_cursor := chunk_data_offset + chunk_length + 4;
        if next_cursor > info.idat_end || next_cursor > source.count {
            return ico_fail(state, .MALFORMED);
        }
        if ico_png_type_is(source, type_offset, #char "I", #char "D", #char "A", #char "T") {
            memcpy(destination + written, source.data + chunk_data_offset, chunk_length);
            written += chunk_length;
        }
        cursor = next_cursor;
    }
    if cursor != info.idat_end || written != info.idat_length {
        return ico_fail(state, .MALFORMED);
    }
    return true;
}

ico_adler32 :: (data: *u8, count: s64) -> u32 {
    first: u32 = 1;
    second: u32 = 0;
    for i: 0..count-1 {
        first = (first + cast(u32) data[i]) % 65521;
        second = (second + first) % 65521;
    }
    return (second << 16) | first;
}

ico_png_decode :: (
    data: string,
    allow_resize: bool,
    state: *Ico_State,
    expected_width: s32 = -1,
    expected_height: s32 = -1,
    directory_bit_count: u16 = 0
) -> Ico_Prepared_Image, bool {
    info, valid := ico_png_validate(data, state);
    if !valid return .{}, false;
    if expected_width > 0
       && (info.width != expected_width || info.height != expected_height) {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    if directory_bit_count != 0 && !ico_png_directory_bits_compatible(info, directory_bit_count) {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }

    if cast(s64) info.width * info.height > MAX_DECODE_PIXELS
       || info.idat_length > MAX_PNG_STREAM_BYTES || info.filtered_length > MAX_PNG_STREAM_BYTES {
        ico_fail(state, .OVERFLOW);
        return .{}, false;
    }
    #if OS != .WASM || #exists(WASM_INFLATE_SUPPORTED) {
        return ico_png_inflate_pixels(data, info, allow_resize, state);
    } else {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
}

ico_png_inflate_pixels :: (data: string, info: Ico_Png_Info, allow_resize: bool,
                           state: *Ico_State) -> Ico_Prepared_Image, bool {
    prepared: Ico_Prepared_Image;
    compressed := cast(*u8) alloc(info.idat_length, state.allocator);
    if !compressed {
        ico_fail(state, .ALLOCATION);
        return .{}, false;
    }
    if !ico_png_copy_idat(data, info, compressed, state) {
        free(compressed, state.allocator);
        return .{}, false;
    }

    cmf := cast(u32) compressed[0];
    flg := cast(u32) compressed[1];
    if (cmf & 0x0f) != 8 || (cmf >> 4) > 7
       || ((cmf << 8) | flg) % 31 != 0 || (flg & 0x20) != 0 {
        free(compressed, state.allocator);
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }

    filtered := cast(*u8) alloc(info.filtered_length, state.allocator);
    if !filtered {
        free(compressed, state.allocator);
        ico_fail(state, .ALLOCATION);
        return .{}, false;
    }
    compressed_stream_length := info.idat_length - 2;
    // Accept unused IDAT bytes after the immediate zlib trailer, as
    // PNG 3 recommends. CINFO is validated but does not restrict distances
    // against its advertised window, matching default zlib inflate behavior.
    deflate_length: s32;
    decoded_length := stbi_zlib_decode_noheader_buffer_with_consumed(
        filtered,
        cast(s32) info.filtered_length,
        compressed + 2,
        cast(s32) compressed_stream_length,
        *deflate_length
    );
    if decoded_length < 0 {
        free(compressed, state.allocator);
        free(filtered, state.allocator);
        ico_fail(state, .PNG_DEFLATE);
        return .{}, false;
    }
    if deflate_length < 0 || cast(s64) deflate_length > compressed_stream_length - 4 {
        free(compressed, state.allocator);
        free(filtered, state.allocator);
        ico_fail(state, .PNG_ADLER);
        return .{}, false;
    }
    adler_offset := cast(s64) 2 + cast(s64) deflate_length;
    expected_adler := (cast(u32) compressed[adler_offset] << 24)
        | (cast(u32) compressed[adler_offset + 1] << 16)
        | (cast(u32) compressed[adler_offset + 2] << 8)
        | cast(u32) compressed[adler_offset + 3];
    free(compressed, state.allocator);
    if decoded_length != info.filtered_length {
        free(filtered, state.allocator);
        ico_fail(state, .PNG_INFLATE_EXTENT);
        return .{}, false;
    }
    actual_adler := ico_adler32(filtered, info.filtered_length);
    if actual_adler != expected_adler {
        free(filtered, state.allocator);
        ico_fail(state, .PNG_ADLER);
        return .{}, false;
    }

    if !ico_preparation_init(*prepared, info.width, info.height, allow_resize, state) {
        free(filtered, state.allocator);
        return .{}, false;
    }
    if !ico_png_unfilter_pixels(data, info, filtered, *prepared, state) {
        free(filtered, state.allocator);
        ico_preparation_free(*prepared, state.allocator);
        return .{}, false;
    }
    free(filtered, state.allocator);
    if !ico_preparation_finish(*prepared, state) {
        ico_preparation_free(*prepared, state.allocator);
        return .{}, false;
    }
    return prepared, true;
}

ico_png_unfilter_pixels :: (
    source: string,
    info: Ico_Png_Info,
    filtered: *u8,
    prepared: *Ico_Prepared_Image,
    state: *Ico_State
) -> bool {
    pass_count: s32 = 1;
    if info.interlace == 1 pass_count = 7;
    cursor: s64 = 0;
    for pass_index: 0..pass_count-1 {
        pass_width, pass_height, x_start, y_start, x_step, y_step :=
            ico_png_pass_geometry(info.width, info.height, info.interlace, pass_index);
        if pass_width == 0 || pass_height == 0 continue;
        row_bits := cast(s64) pass_width * info.channels * info.depth;
        row_bytes := (row_bits + 7) / 8;
        filter_bpp := (info.channels * info.depth + 7) / 8;
        if filter_bpp < 1 filter_bpp = 1;

        for row: 0..pass_height-1 {
            row_start := cursor;
            filter := filtered[row_start];
            row_data := filtered + row_start + 1;
            previous: *u8;
            if row > 0 previous = row_data - (row_bytes + 1);
            if filter > 4 return ico_fail(state, .PNG_FILTER);
            for byte_index: 0..row_bytes-1 {
                left: u32;
                above: u32;
                upper_left: u32;
                if byte_index >= filter_bpp left = cast(u32) row_data[byte_index - filter_bpp];
                if row > 0 {
                    above = cast(u32) previous[byte_index];
                    if byte_index >= filter_bpp {
                        upper_left = cast(u32) previous[byte_index - filter_bpp];
                    }
                }
                predictor: u32;
                if filter == 1 {
                    predictor = left;
                } else if filter == 2 {
                    predictor = above;
                } else if filter == 3 {
                    predictor = (left + above) / 2;
                } else if filter == 4 {
                    predictor = ico_png_paeth(left, above, upper_left);
                }
                row_data[byte_index] = cast(u8) ((cast(u32) row_data[byte_index] + predictor) & 0xff);
            }

            y := y_start + row * y_step;
            for pass_x: 0..pass_width-1 {
                x := x_start + pass_x * x_step;
                rgba, valid := ico_png_pixel(source, info, row_data, pass_x, state);
                if !valid return false;
                if !ico_preparation_add_pixel(prepared, x, y,
                    rgba[0], rgba[1], rgba[2], rgba[3], state) {
                    return false;
                }
            }
            cursor += row_bytes + 1;
        }
    }
    if cursor != info.filtered_length return ico_fail(state, .MALFORMED);
    return true;
}

ico_png_paeth :: (a: u32, b: u32, c: u32) -> u32 {
    p := cast(s32) a + cast(s32) b - cast(s32) c;
    pa := p - cast(s32) a;
    pb := p - cast(s32) b;
    pc := p - cast(s32) c;
    if pa < 0 pa = -pa;
    if pb < 0 pb = -pb;
    if pc < 0 pc = -pc;
    if pa <= pb && pa <= pc return a;
    if pb <= pc return b;
    return c;
}

ico_png_sample :: (row: *u8, depth: s32, sample_index: s64) -> u16 {
    if depth == 16 {
        offset := sample_index * 2;
        return (cast(u16) row[offset] << 8) | cast(u16) row[offset + 1];
    }
    if depth == 8 return cast(u16) row[sample_index];
    bit_offset := sample_index * depth;
    byte_index := bit_offset / 8;
    shift := 8 - depth - (bit_offset % 8);
    mask := (cast(u16) 1 << depth) - 1;
    return (cast(u16) (row[byte_index] >> shift)) & mask;
}

ico_png_to_u8 :: (sample: u16, depth: s32) -> u8 {
    if depth == 16 return cast(u8) (sample >> 8);
    if depth == 8 return cast(u8) sample;
    maximum := (cast(u32) 1 << depth) - 1;
    return cast(u8) (cast(u32) sample * 255 / maximum);
}

ico_png_pixel :: (
    source: string,
    info: Ico_Png_Info,
    row: *u8,
    pixel_index: s32,
    state: *Ico_State
) -> [4]u8, bool {
    rgba: [4]u8;
    color_offset := cast(s64) pixel_index * info.channels;
    maximum: u16 = 0xffff;
    if info.depth < 16 maximum = (cast(u16) 1 << info.depth) - 1;
    red_sample := ico_png_sample(row, info.depth, color_offset);
    green_sample: u16 = red_sample;
    blue_sample: u16 = red_sample;
    alpha_sample: u16 = maximum;

    if info.color_type == 2 || info.color_type == 6 {
        green_sample = ico_png_sample(row, info.depth, color_offset + 1);
        blue_sample = ico_png_sample(row, info.depth, color_offset + 2);
    }
    if info.color_type == 4 {
        alpha_sample = ico_png_sample(row, info.depth, color_offset + 1);
    } else if info.color_type == 6 {
        alpha_sample = ico_png_sample(row, info.depth, color_offset + 3);
    }

    if info.color_type == 3 {
        index := red_sample;
        if index >= info.palette_length / 3 {
            return .{0, 0, 0, 0}, ico_fail(state, .PNG_PALETTE_INDEX);
        }
        palette_offset := info.palette_offset + cast(s64) index * 3;
        rgba[0] = source.data[palette_offset];
        rgba[1] = source.data[palette_offset + 1];
        rgba[2] = source.data[palette_offset + 2];
        rgba[3] = 255;
        if cast(s64) index < info.transparency_length {
            rgba[3] = source.data[info.transparency_offset + index];
        }
        return rgba, true;
    }

    if info.transparency_length > 0 {
        if info.color_type == 0 {
            transparent := ico_be16(source, info.transparency_offset) & maximum;
            if red_sample == transparent alpha_sample = 0;
        } else if info.color_type == 2 {
            transparent_red := ico_be16(source, info.transparency_offset) & maximum;
            transparent_green := ico_be16(source, info.transparency_offset + 2) & maximum;
            transparent_blue := ico_be16(source, info.transparency_offset + 4) & maximum;
            if red_sample == transparent_red && green_sample == transparent_green
               && blue_sample == transparent_blue {
                alpha_sample = 0;
            }
        }
    }

    rgba[0] = ico_png_to_u8(red_sample, info.depth);
    rgba[1] = ico_png_to_u8(green_sample, info.depth);
    rgba[2] = ico_png_to_u8(blue_sample, info.depth);
    rgba[3] = ico_png_to_u8(alpha_sample, info.depth);
    return rgba, true;
}
