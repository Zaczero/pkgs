ico_decode_bitmap_source :: (
    data: string,
    state: *Ico_State
) -> Ico_Prepared_Image, bool {
    if !data.data || data.count <= 0 {
        ico_fail(state, .INVALID_INPUT);
        return .{}, false;
    }
    if data.count >= 8
       && data.data[0] == 137 && data.data[1] == 80
       && data.data[2] == 78 && data.data[3] == 71
       && data.data[4] == 13 && data.data[5] == 10
       && data.data[6] == 26 && data.data[7] == 10 {
        return ico_png_decode(data, true, state);
    }
    if data.count >= 2 && data.data[0] == #char "B" && data.data[1] == #char "M" {
        return ico_prepare_bmp_source(data, state);
    }
    ico_fail(state, .UNSUPPORTED);
    return .{}, false;
}

ico_encode_one :: (
    image: Ico_Image,
    requested_encoding: Ico_Encoding,
    state: *Ico_State
) -> string {
    images: []Ico_Image;
    images.data = *image;
    images.count = 1;
    return ico_encode_many(images, requested_encoding, state);
}

ico_encode_many :: (
    images: []Ico_Image,
    requested_encoding: Ico_Encoding,
    state: *Ico_State
) -> string {
    // Measure every payload and validate all frames before reserving
    // one final file buffer, so refusal publishes no partial result.
    result: string;
    if !ico_validate_encoding(requested_encoding, state) return result;
    if !images.data || images.count <= 0 || images.count > 65535 {
        ico_fail(state, .INVALID_INPUT);
        return result;
    }

    total_size: u64 = 6 + cast(u64) images.count * 16;
    for i: 0..images.count-1 {
        state.frame_index = i;
        image := images.data[i];
        encoding := ico_select_encoding(image, requested_encoding, state);
        if state.error != .NONE return result;
        payload_size := ico_frame_payload_size(image, encoding);
        if payload_size <= 0 || cast(u64) payload_size > cast(u64) U32_MAX {
            ico_fail(state, .OVERFLOW, i);
            return result;
        }
        if total_size > cast(u64) U32_MAX - cast(u64) payload_size {
            ico_fail(state, .OVERFLOW, i);
            return result;
        }
        total_size += cast(u64) payload_size;
    }

    state.frame_index = -1;
    result.data = cast(*u8) alloc(cast(s64) total_size, state.allocator);
    if !result.data {
        ico_fail(state, .ALLOCATION);
        return .{};
    }
    result.count = cast(s64) total_size;

    ico_put_u16le(result.data, 0);
    ico_put_u16le(result.data + 2, 1);
    ico_put_u16le(result.data + 4, cast(u16) images.count);
    directory_end := cast(s64) 6 + images.count * 16;
    payload_offset := directory_end;
    for i: 0..images.count-1 {
        state.frame_index = i;
        image := images.data[i];
        encoding := ico_select_encoding(image, requested_encoding, state);
        if state.error != .NONE {
            free(result.data, state.allocator);
            return .{};
        }
        payload_size := ico_frame_payload_size(image, encoding);
        entry := result.data + 6 + i * 16;
        entry[0] = ifx image.width == 256 then 0 else cast(u8) image.width;
        entry[1] = ifx image.height == 256 then 0 else cast(u8) image.height;
        entry[2] = 0;
        entry[3] = 0;
        ico_put_u16le(entry + 4, 1);
        ico_put_u16le(entry + 6, 32);
        ico_put_u32le(entry + 8, cast(u32) payload_size);
        ico_put_u32le(entry + 12, cast(u32) payload_offset);
        encoded := result.data + payload_offset;
        written_length: s64;
        if encoding == .DIB {
            written_length = ico_encode_dib_frame(encoded, image);
        } else {
            written_length = ico_encode_png_frame(encoded, image);
        }
        if written_length != payload_size {
            free(result.data, state.allocator);
            ico_fail(state, .OVERFLOW, i);
            return .{};
        }
        payload_offset += written_length;
    }
    if payload_offset != result.count {
        free(result.data, state.allocator);
        ico_fail(state, .OVERFLOW);
        return .{};
    }
    state.frame_index = -1;
    return result;
}

ico_validate_container_directory :: (
    data: string,
    state: *Ico_State
) -> s64, bool {
    if !data.data || data.count < 6 {
        ico_fail(state, .MALFORMED);
        return 0, false;
    }
    if ico_le16(data, 0) != 0 || ico_le16(data, 2) != 1 {
        ico_fail(state, .UNSUPPORTED);
        return 0, false;
    }
    frame_count := cast(s64) ico_le16(data, 4);
    if frame_count <= 0 {
        ico_fail(state, .MALFORMED);
        return 0, false;
    }
    directory_end := cast(s64) 6 + frame_count * 16;
    if directory_end > data.count {
        ico_fail(state, .MALFORMED);
        return 0, false;
    }
    total_pixels: s64;
    for i: 0..frame_count-1 {
        state.frame_index = i;
        source_entry := data.data + 6 + i * 16;
        width := cast(s64) source_entry[0];
        height := cast(s64) source_entry[1];
        if width == 0 width = 256;
        if height == 0 height = 256;
        total_pixels += width * height;
        if total_pixels > MAX_DECODE_PIXELS {
            ico_fail(state, .OVERFLOW, i);
            return 0, false;
        }
        if source_entry[3] != 0 {
            ico_fail(state, .MALFORMED, i);
            return 0, false;
        }
        payload_size := cast(u64) ico_le32(data, 6 + i * 16 + 8);
        payload_offset := cast(u64) ico_le32(data, 6 + i * 16 + 12);
        if payload_size == 0 || payload_offset < cast(u64) directory_end
           || payload_offset > cast(u64) data.count {
            ico_fail(state, .MALFORMED, i);
            return 0, false;
        }
        if payload_size > cast(u64) data.count - payload_offset {
            ico_fail(state, .MALFORMED, i);
            return 0, false;
        }
    }
    state.frame_index = -1;
    return frame_count, true;
}

ico_decode_container :: (
    data: string,
    state: *Ico_State
) -> []Ico_Image, bool {
    // Validate ranges, sort interval metadata once, then decode in
    // source order; exact aliases receive independent owned pixel buffers.
    empty_images: []Ico_Image;
    decoded_images: []Ico_Image;
    frame_count, directory_valid := ico_validate_container_directory(data, state);
    if !directory_valid return empty_images, false;

    intervals := cast(*Ico_Interval)
        alloc(frame_count * size_of(Ico_Interval), state.allocator);
    if !intervals {
        ico_fail(state, .ALLOCATION);
        return empty_images, false;
    }

    for i: 0..frame_count-1 {
        state.frame_index = i;
        payload_size := ico_le32(data, 6 + i * 16 + 8);
        payload_offset := ico_le32(data, 6 + i * 16 + 12);
        payload_start := cast(u64) payload_offset;
        payload_length := cast(u64) payload_size;
        intervals[i] = .{
            start = payload_start,
            end = payload_start + payload_length,
            original_index = i
        };
    }
    state.frame_index = -1;

    interval_view: []Ico_Interval;
    interval_view.data = intervals;
    interval_view.count = frame_count;
    intro_sort(interval_view, ico_compare_intervals);
    previous_unique: Ico_Interval;
    have_previous := false;
    for i: 0..frame_count-1 {
        current := intervals[i];
        if have_previous && current.start < previous_unique.end {
            if current.start != previous_unique.start || current.end != previous_unique.end {
                free(intervals, state.allocator);
                ico_fail(state, .ICO_OVERLAP, current.original_index);
                return empty_images, false;
            }
        } else {
            previous_unique = current;
            have_previous = true;
        }
    }

    free(intervals, state.allocator);
    decoded_images.data = cast(*Ico_Image) alloc(frame_count * size_of(Ico_Image), state.allocator);
    if !decoded_images.data {
        ico_fail(state, .ALLOCATION);
        return empty_images, false;
    }
    decoded_images.count = frame_count;
    for i: 0..frame_count-1 decoded_images.data[i] = .{};

    for i: 0..frame_count-1 {
        state.frame_index = i;
        source_entry := data.data + 6 + i * 16;
        width: s32 = cast(s32) source_entry[0];
        height: s32 = cast(s32) source_entry[1];
        if width == 0 width = 256;
        if height == 0 height = 256;
        planes := ico_le16(data, 6 + i * 16 + 4);
        bit_count := ico_le16(data, 6 + i * 16 + 6);
        payload_length := ico_le32(data, 6 + i * 16 + 8);
        payload_offset := ico_le32(data, 6 + i * 16 + 12);
        payload: string;
        payload.data = data.data + cast(s64) payload_offset;
        payload.count = cast(s64) payload_length;
        prepared: Ico_Prepared_Image;
        frame_ok := false;
        if payload.count >= 8
           && payload.data[0] == 137 && payload.data[1] == 80
           && payload.data[2] == 78 && payload.data[3] == 71
           && payload.data[4] == 13 && payload.data[5] == 10
           && payload.data[6] == 26 && payload.data[7] == 10 {
            if planes != 0 && planes != 1 {
                ico_fail(state, .MALFORMED, i);
            } else {
                prepared, frame_ok = ico_png_decode(payload, false, state,
                                                    width, height, bit_count);
            }
        } else if payload.count >= 4 {
            prepared, frame_ok = ico_decode_icon_dib(
                payload, width, height, planes, bit_count, state
            );
        } else {
            ico_fail(state, .MALFORMED, i);
        }

        if !frame_ok || state.error != .NONE {
            ico_preparation_free(*prepared, state.allocator);
            free_ico_images(*decoded_images, state.allocator);
            return empty_images, false;
        }
        decoded_images.data[i] = .{
            width = prepared.width,
            height = prepared.height,
            pixels = prepared.pixels
        };
        prepared.pixels = .{};
        ico_preparation_free(*prepared, state.allocator);
    }

    state.frame_index = -1;
    return decoded_images, true;
}

ico_encode_dib_frame :: (destination: *u8, image: Ico_Image) -> s64 {
    // DIB writer: 32-bit BI_RGB XOR rows plus a meaningful AND mask.
    payload_size := ico_frame_payload_size(image, .DIB);
    for i: 0..payload_size-1 destination[i] = 0;
    ico_put_u32le(destination, 40);
    ico_put_u32le(destination + 4, cast(u32) image.width);
    ico_put_u32le(destination + 8, cast(u32) image.height * 2);
    ico_put_u16le(destination + 12, 1);
    ico_put_u16le(destination + 14, 32);
    ico_put_u32le(destination + 16, 0);
    ico_put_u32le(destination + 20, 0);
    ico_put_u32le(destination + 24, 0);
    ico_put_u32le(destination + 28, 0);
    ico_put_u32le(destination + 32, 0);
    ico_put_u32le(destination + 36, 0);

    xor_start := cast(s64) 40;
    xor_stride := cast(s64) image.width * 4;
    mask_stride := ((cast(s64) image.width + 31) / 32) * 4;
    mask_start := xor_start + xor_stride * image.height;
    for row: 0..image.height-1 {
        source_y := image.height - 1 - row;
        source_row := cast(s64) source_y * image.width * 4;
        destination_row := xor_start + cast(s64) row * xor_stride;
        mask_row := mask_start + cast(s64) row * mask_stride;
        for x: 0..image.width-1 {
            source_offset := source_row + cast(s64) x * 4;
            output_offset := destination_row + cast(s64) x * 4;
            destination[output_offset] = image.pixels.data[source_offset + 2];
            destination[output_offset + 1] = image.pixels.data[source_offset + 1];
            destination[output_offset + 2] = image.pixels.data[source_offset];
            destination[output_offset + 3] = image.pixels.data[source_offset + 3];
            if image.pixels.data[source_offset + 3] == 0 {
                destination[mask_row + x / 8] |= cast(u8) 1 << (7 - (x % 8));
            }
        }
    }
    return payload_size;
}

ico_png_raw_byte :: (image: Ico_Image, raw_offset: s64) -> u8 {
    row_bytes := cast(s64) image.width * 4;
    row_stride := row_bytes + 1;
    within_row := raw_offset % row_stride;
    if within_row == 0 return 0;
    pixel_offset := (raw_offset / row_stride) * row_bytes + within_row - 1;
    return image.pixels.data[pixel_offset];
}

ico_encode_png_frame :: (destination: *u8, image: Ico_Image) -> s64 {
    ihdr_type: [4]u8 = .{73, 72, 68, 82};
    iend_type: [4]u8 = .{73, 69, 78, 68};
    signature: [8]u8 = .{137, 80, 78, 71, 13, 10, 26, 10};
    cursor: s64 = 0;
    for i: 0..7 {
        destination[cursor] = signature[i];
        cursor += 1;
    }

    ihdr: [13]u8;
    ico_put_u32be(ihdr.data, cast(u32) image.width);
    ico_put_u32be(ihdr.data + 4, cast(u32) image.height);
    ihdr[8] = 8;
    ihdr[9] = 6;
    ihdr[10] = 0;
    ihdr[11] = 0;
    ihdr[12] = 0;
    cursor = ico_png_write_chunk(destination, cursor, ihdr_type, ihdr.data, 13);

    raw_length := cast(s64) image.height * (1 + cast(s64) image.width * 4);
    zlib_length := cast(s64) (2 + raw_length + 5 * ((raw_length + 65534) / 65535) + 4);
    ico_put_u32be(destination + cursor, cast(u32) zlib_length);
    cursor += 4;
    destination[cursor] = 73;
    destination[cursor + 1] = 68;
    destination[cursor + 2] = 65;
    destination[cursor + 3] = 84;
    idat_type_offset := cursor;
    cursor += 4;
    destination[cursor] = 0x78;
    destination[cursor + 1] = 0x01;
    cursor += 2;

    first_adler: u32 = 1;
    second_adler: u32 = 0;
    raw_offset: s64 = 0;
    while raw_offset < raw_length {
        remaining := raw_length - raw_offset;
        block_length := remaining;
        if block_length > 65535 block_length = 65535;
        if block_length == remaining destination[cursor] = 1;
        else destination[cursor] = 0;
        ico_put_u16le(destination + cursor + 1, cast(u16) block_length);
        ico_put_u16le(destination + cursor + 3, ~cast(u16) block_length);
        cursor += 5;
        for i: 0..block_length-1 {
            byte := ico_png_raw_byte(image, raw_offset);
            destination[cursor] = byte;
            cursor += 1;
            raw_offset += 1;
            first_adler = (first_adler + cast(u32) byte) % 65521;
            second_adler = (second_adler + first_adler) % 65521;
        }
    }
    ico_put_u32be(destination + cursor, (second_adler << 16) | first_adler);
    cursor += 4;
    idat_length := cursor - idat_type_offset - 4;
    crc_view: string;
    crc_view.data = destination + idat_type_offset;
    crc_view.count = 4 + idat_length;
    ico_put_u32be(destination + cursor, crc32(crc_view));
    cursor += 4;

    cursor = ico_png_write_chunk(destination, cursor, iend_type, null, 0);
    return cursor;
}

ico_png_write_chunk :: (
    destination: *u8,
    offset: s64,
    chunk_type: [4]u8,
    chunk_data: *u8,
    data_length: s64
) -> s64 {
    ico_put_u32be(destination + offset, cast(u32) data_length);
    for i: 0..3 destination[offset + 4 + i] = chunk_type[i];
    if data_length > 0 memcpy(destination + offset + 8, chunk_data, data_length);
    crc_view: string;
    crc_view.data = destination + offset + 4;
    crc_view.count = 4 + data_length;
    ico_put_u32be(destination + offset + 8 + data_length, crc32(crc_view));
    return offset + 12 + data_length;
}
