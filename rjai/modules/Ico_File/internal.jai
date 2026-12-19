Ico_Error :: enum u8 {
    NONE;
    INVALID_INPUT;
    MALFORMED;
    UNSUPPORTED;
    OVERFLOW;
    ALLOCATION;
    IO;
    DEFLATE_INPUT_LIMIT;
    DEFLATE_OUTPUT_LIMIT;
    PNG_CRC;
    PNG_ADLER;
    PNG_FILTER;
    PNG_PALETTE_INDEX;
    PNG_DEFLATE;
    PNG_INFLATE_EXTENT;
    ICO_OVERLAP;
}

Ico_State :: struct {
    allocator: Allocator;
    error: Ico_Error;
    frame_index: s64 = -1;
    limit_extent: u64;
    limit_extent_is_lower_bound: bool;
}

Ico_Interval :: struct {
    start: u64;
    end: u64;
    original_index: s64;
}

Ico_Preparation_Accumulator :: struct {
    alpha: u64;
    red_premultiplied: u64;
    green_premultiplied: u64;
    blue_premultiplied: u64;
    red_hidden: u64;
    green_hidden: u64;
    blue_hidden: u64;
}

Ico_Prepared_Image :: struct {
    width: s32;
    height: s32;
    source_width: s32;
    source_height: s32;
    pixels: []u8;
    accumulators: *Ico_Preparation_Accumulator;
    resized: bool;
}

Ico_Png_Info :: struct {
    width: s32;
    height: s32;
    depth: s32;
    color_type: s32;
    channels: s32;
    interlace: s32;
    palette_offset: s64;
    palette_length: s64;
    transparency_offset: s64;
    transparency_length: s64;
    idat_start: s64;
    idat_end: s64;
    idat_length: s64;
    filtered_length: s64;
}

ico_fail :: (state: *Ico_State, error: Ico_Error, frame_index: s64 = -2) -> bool {
    if state.error == .NONE {
        state.error = error;
        if frame_index != -2 state.frame_index = frame_index;
    }
    return false;
}

ico_be16 :: (data: string, offset: s64) -> u16 {
    return (cast(u16) data.data[offset] << 8) | cast(u16) data.data[offset + 1];
}

ico_be32 :: (data: string, offset: s64) -> u32 {
    return (cast(u32) data.data[offset] << 24)
        | (cast(u32) data.data[offset + 1] << 16)
        | (cast(u32) data.data[offset + 2] << 8)
        | cast(u32) data.data[offset + 3];
}

ico_le16 :: (data: string, offset: s64) -> u16 {
    return cast(u16) data.data[offset] | (cast(u16) data.data[offset + 1] << 8);
}

ico_le32 :: (data: string, offset: s64) -> u32 {
    return cast(u32) data.data[offset]
        | (cast(u32) data.data[offset + 1] << 8)
        | (cast(u32) data.data[offset + 2] << 16)
        | (cast(u32) data.data[offset + 3] << 24);
}

ico_put_u16le :: (destination: *u8, value: u16) {
    destination[0] = cast(u8) (value & 0xff);
    destination[1] = cast(u8) (value >> 8);
}

ico_put_u32le :: (destination: *u8, value: u32) {
    destination[0] = cast(u8) (value & 0xff);
    destination[1] = cast(u8) ((value >> 8) & 0xff);
    destination[2] = cast(u8) ((value >> 16) & 0xff);
    destination[3] = cast(u8) (value >> 24);
}

ico_put_u32be :: (destination: *u8, value: u32) {
    destination[0] = cast(u8) (value >> 24);
    destination[1] = cast(u8) ((value >> 16) & 0xff);
    destination[2] = cast(u8) ((value >> 8) & 0xff);
    destination[3] = cast(u8) (value & 0xff);
}

ico_fail_inflater_limit :: (
    state: *Ico_State,
    error: Ico_Error,
    extent: u64,
    lower_bound: bool = false
) -> bool {
    if state.error == .NONE {
        state.error = error;
        state.limit_extent = extent;
        state.limit_extent_is_lower_bound = lower_bound;
    }
    return false;
}

ico_checked_rgba_size :: (width: s32, height: s32, size: *s64) -> bool {
    if width <= 0 || height <= 0 return false;
    bytes := cast(u64) width * cast(u64) height * 4;
    if bytes > cast(u64) S64_MAX return false;
    size.* = cast(s64) bytes;
    return true;
}

ico_validate_image :: (image: Ico_Image, state: *Ico_State) -> bool {
    size: s64;
    if !ico_checked_rgba_size(image.width, image.height, *size) {
        return ico_fail(state, .INVALID_INPUT);
    }
    if image.width > 256 || image.height > 256 return ico_fail(state, .INVALID_INPUT);
    if image.pixels.count != size || !image.pixels.data {
        return ico_fail(state, .INVALID_INPUT);
    }
    return true;
}

ico_validate_encoding :: (encoding: Ico_Encoding, state: *Ico_State) -> bool {
    if encoding != .AUTO && encoding != .DIB && encoding != .PNG {
        return ico_fail(state, .INVALID_INPUT);
    }
    return true;
}

ico_round_u8 :: (numerator: u64, denominator: u64) -> u8 {
    return cast(u8) ((numerator + denominator / 2) / denominator);
}

ico_preparation_dimensions :: (width: s32, height: s32) -> prepared_width: s32, prepared_height: s32 {
    major := width;
    if height > major major = height;
    if major <= 256 return width, height;
    prepared_width := cast(s32) ((cast(u64) width * 256 + cast(u64) major / 2) / cast(u64) major);
    prepared_height := cast(s32) ((cast(u64) height * 256 + cast(u64) major / 2) / cast(u64) major);
    if prepared_width < 1 prepared_width = 1;
    if prepared_height < 1 prepared_height = 1;
    return prepared_width, prepared_height;
}

// Exact area overlap in a shared integer coordinate system means a
// source cell touches at most two output cells per axis.
ico_preparation_init :: (
    prepared: *Ico_Prepared_Image,
    width: s32,
    height: s32,
    allow_resize: bool,
    state: *Ico_State
) -> bool {
    if width <= 0 || height <= 0 return ico_fail(state, .INVALID_INPUT);
    if cast(s64) width * height > MAX_DECODE_PIXELS return ico_fail(state, .OVERFLOW);
    target_width := width;
    target_height := height;
    if allow_resize target_width, target_height = ico_preparation_dimensions(width, height);
    if target_width > 256 || target_height > 256 return ico_fail(state, .INVALID_INPUT);

    output_size: s64;
    if !ico_checked_rgba_size(target_width, target_height, *output_size) {
        return ico_fail(state, .OVERFLOW);
    }
    if target_width != width || target_height != height {
        // A destination accumulator sums at most the source area. This keeps
        // its exact alpha, premultiplied-color, and rounding sums in u64.
        source_pixels := cast(u64) width * cast(u64) height;
        maximum_weighted_sample := cast(u64) 255 * cast(u64) 255 + cast(u64) 255;
        if source_pixels > U64_MAX / maximum_weighted_sample {
            return ico_fail(state, .OVERFLOW);
        }
    }
    prepared.* = .{
        width = target_width,
        height = target_height,
        source_width = width,
        source_height = height,
        resized = target_width != width || target_height != height
    };
    prepared.pixels.data = cast(*u8) alloc(output_size, state.allocator);
    if !prepared.pixels.data return ico_fail(state, .ALLOCATION);
    prepared.pixels.count = output_size;

    if prepared.resized {
        accumulator_count := cast(s64) target_width * target_height;
        if accumulator_count > S64_MAX / size_of(Ico_Preparation_Accumulator) {
            ico_preparation_free(prepared, state.allocator);
            return ico_fail(state, .OVERFLOW);
        }
        accumulator_bytes := accumulator_count * size_of(Ico_Preparation_Accumulator);
        prepared.accumulators = cast(*Ico_Preparation_Accumulator)
            alloc(accumulator_bytes, state.allocator);
        if !prepared.accumulators {
            ico_preparation_free(prepared, state.allocator);
            return ico_fail(state, .ALLOCATION);
        }
        for i: 0..accumulator_count-1 prepared.accumulators[i] = .{};
    }
    return true;
}

ico_preparation_free :: (prepared: *Ico_Prepared_Image, allocator: Allocator) {
    if !prepared return;
    if prepared.accumulators free(prepared.accumulators, allocator);
    if prepared.pixels.data free(prepared.pixels.data, allocator);
    prepared.* = .{};
}

ico_preparation_add_pixel :: (
    prepared: *Ico_Prepared_Image,
    x: s32,
    y: s32,
    red: u8,
    green: u8,
    blue: u8,
    alpha: u8,
    state: *Ico_State
) -> bool {
    if x < 0 || y < 0 || x >= prepared.source_width || y >= prepared.source_height {
        return ico_fail(state, .MALFORMED);
    }
    if !prepared.resized {
        offset := (cast(s64) y * prepared.width + x) * 4;
        prepared.pixels.data[offset] = red;
        prepared.pixels.data[offset + 1] = green;
        prepared.pixels.data[offset + 2] = blue;
        prepared.pixels.data[offset + 3] = alpha;
        return true;
    }

    left := cast(s64) x * prepared.width;
    right := cast(s64) (x + 1) * prepared.width;
    first_x := left / prepared.source_width;
    last_x := (right - 1) / prepared.source_width;
    top := cast(s64) y * prepared.height;
    bottom := cast(s64) (y + 1) * prepared.height;
    first_y := top / prepared.source_height;
    last_y := (bottom - 1) / prepared.source_height;

    for target_y: first_y..last_y {
        overlap_y := min(bottom, (target_y + 1) * prepared.source_height)
            - max(top, target_y * prepared.source_height);
        for target_x: first_x..last_x {
            overlap_x := min(right, (target_x + 1) * prepared.source_width)
                - max(left, target_x * prepared.source_width);
            weight := cast(u64) overlap_x * cast(u64) overlap_y;
            accumulator := *prepared.accumulators[target_y * prepared.width + target_x];
            accumulator.alpha += weight * cast(u64) alpha;
            accumulator.red_premultiplied += weight * cast(u64) alpha * cast(u64) red;
            accumulator.green_premultiplied += weight * cast(u64) alpha * cast(u64) green;
            accumulator.blue_premultiplied += weight * cast(u64) alpha * cast(u64) blue;
            if alpha == 0 {
                accumulator.red_hidden += weight * cast(u64) red;
                accumulator.green_hidden += weight * cast(u64) green;
                accumulator.blue_hidden += weight * cast(u64) blue;
            }
        }
    }
    return true;
}

ico_preparation_finish :: (prepared: *Ico_Prepared_Image, state: *Ico_State) -> bool {
    if !prepared.pixels.data return ico_fail(state, .ALLOCATION);
    if !prepared.resized return true;
    total_weight := cast(u64) prepared.source_width * cast(u64) prepared.source_height;
    for i: 0..cast(s64) prepared.width * prepared.height - 1 {
        accumulator := prepared.accumulators[i];
        offset := i * 4;
        if accumulator.alpha > 0 {
            prepared.pixels.data[offset] = ico_round_u8(accumulator.red_premultiplied, accumulator.alpha);
            prepared.pixels.data[offset + 1] = ico_round_u8(accumulator.green_premultiplied, accumulator.alpha);
            prepared.pixels.data[offset + 2] = ico_round_u8(accumulator.blue_premultiplied, accumulator.alpha);
            prepared.pixels.data[offset + 3] = ico_round_u8(accumulator.alpha, total_weight);
        } else {
            // Retain hidden RGB when a whole output footprint is transparent.
            prepared.pixels.data[offset] = ico_round_u8(accumulator.red_hidden, total_weight);
            prepared.pixels.data[offset + 1] = ico_round_u8(accumulator.green_hidden, total_weight);
            prepared.pixels.data[offset + 2] = ico_round_u8(accumulator.blue_hidden, total_weight);
            prepared.pixels.data[offset + 3] = 0;
        }
    }
    free(prepared.accumulators, state.allocator);
    prepared.accumulators = null;
    return true;
}

ico_pixel_is_ambiguous_dib :: (image: Ico_Image) -> bool {
    pixel_count := cast(s64) image.width * image.height;
    has_nonzero_alpha := false;
    has_colored_pixel := false;
    for i: 0..pixel_count-1 {
        offset := i * 4;
        if image.pixels.data[offset + 3] != 0 {
            has_nonzero_alpha = true;
        } else if image.pixels.data[offset] != 0
                  || image.pixels.data[offset + 1] != 0
                  || image.pixels.data[offset + 2] != 0 {
            has_colored_pixel = true;
        }
    }
    return !has_nonzero_alpha && has_colored_pixel;
}

ico_select_encoding :: (
    image: Ico_Image,
    requested: Ico_Encoding,
    state: *Ico_State
) -> Ico_Encoding {
    if !ico_validate_encoding(requested, state) return .AUTO;
    if !ico_validate_image(image, state) return .AUTO;
    ambiguous := ico_pixel_is_ambiguous_dib(image);
    // receiver-compatible choice: PNG carries colored pixels when
    // the legacy all-zero-alpha DIB rule cannot represent them unambiguously.
    if requested == .PNG return .PNG;
    if requested == .DIB {
        if ambiguous ico_fail(state, .UNSUPPORTED);
        return .DIB;
    }
    if image.width == 256 || image.height == 256 || ambiguous return .PNG;
    return .DIB;
}

ico_frame_payload_size :: (image: Ico_Image, encoding: Ico_Encoding) -> s64 {
    if encoding == .DIB {
        mask_stride := ((cast(s64) image.width + 31) / 32) * 4;
        xor_bytes := cast(s64) image.width * image.height * 4;
        mask_bytes := mask_stride * image.height;
        return 40 + xor_bytes + mask_bytes;
    }
    if encoding == .PNG {
        raw_length := cast(s64) image.height * (1 + cast(s64) image.width * 4);
        blocks := (raw_length + 65534) / 65535;
        zlib_length := 2 + raw_length + 5 * blocks + 4;
        return 57 + zlib_length;
    }
    return 0;
}

ico_compare_intervals :: (a: Ico_Interval, b: Ico_Interval) -> s64 {
    if a.start < b.start return -1;
    if a.start > b.start return 1;
    if a.end < b.end return -1;
    if a.end > b.end return 1;
    if a.original_index < b.original_index return -1;
    if a.original_index > b.original_index return 1;
    return 0;
}

ico_report_failure :: (state: *Ico_State, operation: string, filename: string) {
    detail := tprint("%", state.error);
    if state.error == .DEFLATE_INPUT_LIMIT {
        detail = tprint(
            "PNG post-header IDAT extent % bytes exceeds its signed 32-bit limit of % bytes",
            state.limit_extent, S32_MAX
        );
    } else if state.error == .DEFLATE_OUTPUT_LIMIT {
        if state.limit_extent_is_lower_bound {
            detail = tprint(
                "PNG filtered output extent is at least % bytes; its signed 32-bit limit is % bytes",
                state.limit_extent, S32_MAX
            );
        } else {
            detail = tprint(
                "PNG filtered output extent % bytes exceeds its signed 32-bit limit of % bytes",
                state.limit_extent, S32_MAX
            );
        }
    }
    if filename && state.frame_index >= 0 {
        log_error("Ico_File could not % '%' at frame %: %.",
                  operation, filename, state.frame_index, detail);
    } else if filename {
        log_error("Ico_File could not % '%': %.", operation, filename, detail);
    } else if state.frame_index >= 0 {
        log_error("Ico_File could not % at frame %: %.",
                  operation, state.frame_index, detail);
    } else {
        log_error("Ico_File could not %: %.", operation, detail);
    }
}
