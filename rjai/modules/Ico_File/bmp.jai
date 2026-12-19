Ico_Dib_Layout :: struct {
    width: s32;
    height: s32;
    top_down: bool;
    bit_count: s32;
    compression: u32;
    pixel_offset: s64;
    pixel_end: s64;
    palette_offset: s64;
    palette_count: s64;
    xor_stride: s64;
    and_offset: s64;
    and_stride: s64;
    has_and_mask: bool;
    has_alpha_mask: bool;
    red_mask: u32;
    green_mask: u32;
    blue_mask: u32;
    alpha_mask: u32;
}

ico_signed_le32 :: (data: string, offset: s64) -> s32 {
    bits := ico_le32(data, offset);
    if bits <= cast(u32) S32_MAX return cast(s32) bits;
    return -1 - cast(s32) (~bits);
}

ico_bitmap_row_stride :: (width: s32, bit_count: s32, stride: *s64) -> bool {
    if width <= 0 || bit_count <= 0 return false;
    bits := cast(u64) width * cast(u64) bit_count;
    if bits > cast(u64) S64_MAX - 31 return false;
    stride.* = cast(s64) (((bits + 31) & ~cast(u64) 31) / 8);
    return true;
}

ico_mask_valid :: (mask: u32, bit_count: s32) -> bool {
    if mask == 0 || bit_count <= 0 || bit_count > 32 return false;
    if bit_count < 32 && (cast(u64) mask >> bit_count) != 0 return false;
    shift := 0;
    while shift < bit_count && (mask & (cast(u32) 1 << shift)) == 0 {
        shift += 1;
    }
    normalized := cast(u64) (mask >> shift);
    return (normalized & (normalized + 1)) == 0;
}

ico_masks_valid :: (
    red: u32,
    green: u32,
    blue: u32,
    alpha: u32,
    bit_count: s32,
    require_alpha: bool
) -> bool {
    if !ico_mask_valid(red, bit_count)
       || !ico_mask_valid(green, bit_count)
       || !ico_mask_valid(blue, bit_count) {
        return false;
    }
    if (red & green) != 0 || (red & blue) != 0 || (green & blue) != 0 return false;
    if alpha != 0 {
        if !ico_mask_valid(alpha, bit_count) return false;
        if (alpha & (red | green | blue)) != 0 return false;
    } else if require_alpha {
        return false;
    }
    return true;
}

ico_mask_sample :: (value: u32, mask: u32) -> u8 {
    shift := 0;
    while (mask & (cast(u32) 1 << shift)) == 0 shift += 1;
    sample := cast(u64) ((value & mask) >> shift);
    maximum := cast(u64) (mask >> shift);
    // 8-bit canonicalization: round the normalized native component.
    return cast(u8) ((sample * 255 + maximum / 2) / maximum);
}

ico_prepare_bmp_source :: (
    data: string,
    state: *Ico_State
) -> Ico_Prepared_Image, bool {
    // source-BMP boundary: decode checked RGB rows and explicit
    // bitfields without an unchecked full-image STB allocation.
    prepared: Ico_Prepared_Image;
    if data.count < 54 || !data.data {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    if data.data[0] != #char "B" || data.data[1] != #char "M" {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }

    declared_size := cast(s64) ico_le32(data, 2);
    pixel_offset := cast(s64) ico_le32(data, 10);
    header_size := cast(s64) ico_le32(data, 14);
    if header_size != 40 && header_size != 52 && header_size != 56
       && header_size != 108 && header_size != 124 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
    if 14 + header_size > data.count || pixel_offset < 14 + header_size
       || pixel_offset > data.count {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    width := ico_signed_le32(data, 18);
    signed_height := ico_signed_le32(data, 22);
    if width <= 0 || signed_height == 0 || signed_height == S32_MIN {
        ico_fail(state, .INVALID_INPUT);
        return .{}, false;
    }
    height := signed_height;
    top_down := signed_height < 0;
    if top_down height = -signed_height;

    planes := ico_le16(data, 26);
    bit_count := cast(s32) ico_le16(data, 28);
    compression := ico_le32(data, 30);
    image_size := cast(s64) ico_le32(data, 34);
    colors_used := cast(s64) ico_le32(data, 46);
    if header_size >= 108 {
        color_space := ico_le32(data, 14 + 56);
        if color_space != 0x73524742 && color_space != 0x57696e20 {
            ico_fail(state, .UNSUPPORTED);
            return .{}, false;
        }
    }
    if header_size == 124
       && (ico_le32(data, 14 + 112) != 0 || ico_le32(data, 14 + 116) != 0) {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
    if planes != 1 {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    if bit_count != 1 && bit_count != 4 && bit_count != 8
       && bit_count != 16 && bit_count != 24 && bit_count != 32 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
    if compression != 0 && compression != 3 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
    if compression == 3 && bit_count != 16 && bit_count != 32 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }

    layout: Ico_Dib_Layout;
    layout.width = width;
    layout.height = height;
    layout.top_down = top_down;
    layout.bit_count = bit_count;
    layout.compression = compression;
    layout.pixel_offset = pixel_offset;
    layout.pixel_end = data.count;

    if compression == 0 && bit_count == 16 {
        layout.red_mask = 0x7c00;
        layout.green_mask = 0x03e0;
        layout.blue_mask = 0x001f;
    } else if compression == 3 {
        if header_size >= 52 {
            layout.red_mask = ico_le32(data, 54);
            layout.green_mask = ico_le32(data, 58);
            layout.blue_mask = ico_le32(data, 62);
            if header_size >= 56 {
                layout.alpha_mask = ico_le32(data, 66);
                layout.has_alpha_mask = layout.alpha_mask != 0;
            }
        } else {
            if pixel_offset < 66 {
                ico_fail(state, .MALFORMED);
                return .{}, false;
            }
            layout.red_mask = ico_le32(data, 54);
            layout.green_mask = ico_le32(data, 58);
            layout.blue_mask = ico_le32(data, 62);
        }
        if !ico_masks_valid(layout.red_mask, layout.green_mask, layout.blue_mask,
                            layout.alpha_mask, bit_count, false) {
            ico_fail(state, .MALFORMED);
            return .{}, false;
        }
    }

    layout.palette_offset = 14 + header_size;
    if header_size == 40 && compression == 3 layout.palette_offset += 12;
    if bit_count <= 8 {
        maximum_palette_count := cast(s64) 1 << bit_count;
        layout.palette_count = colors_used;
        if layout.palette_count == 0 layout.palette_count = maximum_palette_count;
        if layout.palette_count <= 0 || layout.palette_count > maximum_palette_count {
            ico_fail(state, .MALFORMED);
            return .{}, false;
        }
    } else {
        layout.palette_count = colors_used;
    }
    if layout.palette_count > 0 {
        palette_bytes := layout.palette_count * 4;
        if layout.palette_offset > pixel_offset
           || palette_bytes > pixel_offset - layout.palette_offset {
            ico_fail(state, .MALFORMED);
            return .{}, false;
        }
    }

    row_stride: s64;
    if !ico_bitmap_row_stride(width, bit_count, *row_stride) {
        ico_fail(state, .OVERFLOW);
        return .{}, false;
    }
    if row_stride > S64_MAX / cast(s64) height {
        ico_fail(state, .OVERFLOW);
        return .{}, false;
    }
    pixel_bytes := row_stride * cast(s64) height;
    if pixel_offset > data.count || pixel_bytes > data.count - pixel_offset {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    if image_size != 0 && (image_size < pixel_bytes || image_size > data.count - pixel_offset) {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    layout.xor_stride = row_stride;
    layout.pixel_end = pixel_offset + pixel_bytes;
    if declared_size != 0 && (declared_size > data.count || declared_size < layout.pixel_end) {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }

    if !ico_preparation_init(*prepared, width, height, true, state) return .{}, false;
    if !ico_decode_dib_pixels(data, layout, *prepared, false, state) {
        ico_preparation_free(*prepared, state.allocator);
        return .{}, false;
    }
    if !ico_preparation_finish(*prepared, state) {
        ico_preparation_free(*prepared, state.allocator);
        return .{}, false;
    }
    return prepared, true;
}

ico_decode_icon_dib :: (
    payload: string,
    expected_width: s32,
    expected_height: s32,
    directory_planes: u16,
    directory_bit_count: u16,
    state: *Ico_State
) -> Ico_Prepared_Image, bool {
    // ICO DIB reader subset follows documented 1/4/8/16/32-bit forms;
    // it does not extrapolate standalone BMP24 or extended headers.
    prepared: Ico_Prepared_Image;
    if payload.count < 40 || !payload.data {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    header_size := cast(s64) ico_le32(payload, 0);
    if header_size != 40 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
    width := ico_signed_le32(payload, 4);
    doubled_height := ico_signed_le32(payload, 8);
    if width != expected_width || doubled_height != expected_height * 2 {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    if ico_le16(payload, 12) != 1 {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    bit_count := cast(s32) ico_le16(payload, 14);
    if directory_planes != 0 && directory_planes != 1 {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    if directory_bit_count != 0 && cast(s32) directory_bit_count != bit_count {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    if bit_count != 1 && bit_count != 4 && bit_count != 8
       && bit_count != 16 && bit_count != 32 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
    compression := ico_le32(payload, 16);
    if compression != 0 && compression != 3 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }
    if compression == 3 && bit_count != 16 && bit_count != 32 {
        ico_fail(state, .UNSUPPORTED);
        return .{}, false;
    }

    layout: Ico_Dib_Layout;
    layout.width = width;
    layout.height = expected_height;
    layout.bit_count = bit_count;
    layout.compression = compression;
    layout.top_down = false;
    layout.has_and_mask = true;
    if compression == 0 && bit_count == 16 {
        layout.red_mask = 0x7c00;
        layout.green_mask = 0x03e0;
        layout.blue_mask = 0x001f;
    } else if compression == 3 {
        if payload.count < 52 {
            ico_fail(state, .MALFORMED);
            return .{}, false;
        }
        layout.red_mask = ico_le32(payload, 40);
        layout.green_mask = ico_le32(payload, 44);
        layout.blue_mask = ico_le32(payload, 48);
        if !ico_masks_valid(layout.red_mask, layout.green_mask, layout.blue_mask,
                            0, bit_count, false) {
            ico_fail(state, .MALFORMED);
            return .{}, false;
        }
    }

    layout.palette_offset = 40;
    if compression == 3 layout.palette_offset += 12;
    colors_used := cast(s64) ico_le32(payload, 32);
    if bit_count <= 8 {
        maximum_palette_count := cast(s64) 1 << bit_count;
        layout.palette_count = colors_used;
        if layout.palette_count == 0 layout.palette_count = maximum_palette_count;
        if layout.palette_count > maximum_palette_count {
            ico_fail(state, .MALFORMED);
            return .{}, false;
        }
    } else {
        layout.palette_count = colors_used;
    }
    palette_bytes: s64 = 0;
    if layout.palette_count > 0 {
        palette_bytes = layout.palette_count * 4;
    }
    if layout.palette_offset > payload.count
       || palette_bytes > payload.count - layout.palette_offset {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }

    if !ico_bitmap_row_stride(width, bit_count, *layout.xor_stride) {
        ico_fail(state, .OVERFLOW);
        return .{}, false;
    }
    if layout.xor_stride > S64_MAX / expected_height {
        ico_fail(state, .OVERFLOW);
        return .{}, false;
    }
    xor_bytes := layout.xor_stride * expected_height;
    layout.pixel_offset = layout.palette_offset + palette_bytes;
    layout.and_stride = ((cast(s64) width + 31) / 32) * 4;
    if layout.and_stride > S64_MAX / expected_height {
        ico_fail(state, .OVERFLOW);
        return .{}, false;
    }
    and_bytes := layout.and_stride * expected_height;
    if layout.pixel_offset > payload.count
       || xor_bytes > payload.count - layout.pixel_offset {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    layout.pixel_end = layout.pixel_offset + xor_bytes;
    layout.and_offset = layout.pixel_end;
    if and_bytes > payload.count - layout.pixel_end {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }
    declared_image_size := cast(s64) ico_le32(payload, 20);
    if declared_image_size != 0
       && (declared_image_size < xor_bytes
           || declared_image_size > payload.count - layout.pixel_offset) {
        ico_fail(state, .MALFORMED);
        return .{}, false;
    }

    if !ico_preparation_init(*prepared, width, expected_height, false, state) return .{}, false;
    if !ico_decode_dib_pixels(payload, layout, *prepared, true, state) {
        ico_preparation_free(*prepared, state.allocator);
        return .{}, false;
    }
    if !ico_preparation_finish(*prepared, state) {
        ico_preparation_free(*prepared, state.allocator);
        return .{}, false;
    }
    return prepared, true;
}

ico_decode_dib_pixels :: (
    data: string,
    layout: Ico_Dib_Layout,
    prepared: *Ico_Prepared_Image,
    is_ico: bool,
    state: *Ico_State
) -> bool {
    alpha_active := false;
    // Windows chooses legacy 0RGB versus per-pixel alpha from the whole 32-bit
    // BI_RGB plane, not independently for each pixel.
    if is_ico && layout.bit_count == 32 && layout.compression == 0 {
        for row: 0..layout.height-1 {
        row_offset := layout.pixel_offset + row * layout.xor_stride;
            for x: 0..layout.width-1 {
                if data.data[row_offset + cast(s64) x * 4 + 3] != 0 {
                    alpha_active = true;
                }
            }
        }
    }

    for y: 0..layout.height-1 {
        source_row := y;
        if !layout.top_down source_row = layout.height - 1 - y;
        row_offset := layout.pixel_offset + cast(s64) source_row * layout.xor_stride;
        mask_row_offset := layout.and_offset + cast(s64) source_row * layout.and_stride;
        for x: 0..layout.width-1 {
            red, green, blue, source_black, pixel_valid :=
                ico_dib_rgb_at(data, layout, row_offset, x);
            if !pixel_valid return ico_fail(state, .MALFORMED);
            alpha: u8 = 255;
            mask_opaque := true;
            if layout.has_and_mask {
                byte := data.data[mask_row_offset + x / 8];
                mask_opaque = (byte & (cast(u8) 1 << (7 - (x % 8)))) == 0;
            }

            if is_ico {
                if layout.bit_count == 32 && layout.compression == 0 && alpha_active {
                    alpha = data.data[row_offset + cast(s64) x * 4 + 3];
                } else if layout.has_and_mask {
                    // Legacy 1-bit AND/XOR inversion cannot become RGBA; refuse
                    // only the non-black XOR case rather than lose its effect.
                    if !mask_opaque {
                        if !source_black return ico_fail(state, .UNSUPPORTED);
                        alpha = 0;
                    }
                }
            } else if layout.has_alpha_mask {
                alpha = ico_mask_sample(ico_dib_pixel_value(data, layout, row_offset, x),
                                        layout.alpha_mask);
            }

            if !ico_preparation_add_pixel(prepared, x, y, red, green, blue, alpha, state) {
                return false;
            }
        }
    }
    return true;
}

ico_dib_pixel_value :: (data: string, layout: Ico_Dib_Layout, row_offset: s64, x: s32) -> u32 {
    if layout.bit_count == 16 return cast(u32) ico_le16(data, row_offset + cast(s64) x * 2);
    if layout.bit_count == 32 return ico_le32(data, row_offset + cast(s64) x * 4);
    return 0;
}

ico_dib_rgb_at :: (
    data: string,
    layout: Ico_Dib_Layout,
    row_offset: s64,
    x: s32
) -> u8, u8, u8, bool, bool {
    red: u8;
    green: u8;
    blue: u8;
    if layout.bit_count <= 8 {
        index: u32;
        if layout.bit_count == 1 {
            byte := data.data[row_offset + x / 8];
            index = cast(u32) ((byte >> (7 - (x % 8))) & 1);
        } else if layout.bit_count == 4 {
            byte := data.data[row_offset + x / 2];
            if (x & 1) == 0 index = cast(u32) (byte >> 4);
            else index = cast(u32) (byte & 0xf);
        } else {
            index = cast(u32) data.data[row_offset + x];
        }
        if index >= layout.palette_count return 0, 0, 0, false, false;
        palette_offset := layout.palette_offset + cast(s64) index * 4;
        blue = data.data[palette_offset];
        green = data.data[palette_offset + 1];
        red = data.data[palette_offset + 2];
        return red, green, blue, red == 0 && green == 0 && blue == 0, true;
    }
    if layout.bit_count == 16 {
        sample := cast(u32) ico_le16(data, row_offset + cast(s64) x * 2);
        if layout.compression == 0 {
            red_sample := (sample >> 10) & 0x1f;
            green_sample := (sample >> 5) & 0x1f;
            blue_sample := sample & 0x1f;
            // Expand RGB555 by nearest integer scaling to RGBA8.
            red = cast(u8) ((red_sample * 255 + 15) / 31);
            green = cast(u8) ((green_sample * 255 + 15) / 31);
            blue = cast(u8) ((blue_sample * 255 + 15) / 31);
            return red, green, blue, (sample & 0x7fff) == 0, true;
        }
        red = ico_mask_sample(sample, layout.red_mask);
        green = ico_mask_sample(sample, layout.green_mask);
        blue = ico_mask_sample(sample, layout.blue_mask);
        source_black := (sample & (layout.red_mask | layout.green_mask | layout.blue_mask)) == 0;
        return red, green, blue, source_black, true;
    }
    if layout.bit_count == 24 {
        offset := row_offset + cast(s64) x * 3;
        blue = data.data[offset];
        green = data.data[offset + 1];
        red = data.data[offset + 2];
        return red, green, blue, red == 0 && green == 0 && blue == 0, true;
    }

    value := ico_le32(data, row_offset + cast(s64) x * 4);
    if layout.compression == 0 {
        blue = cast(u8) (value & 0xff);
        green = cast(u8) ((value >> 8) & 0xff);
        red = cast(u8) ((value >> 16) & 0xff);
        return red, green, blue, (value & 0x00ffffff) == 0, true;
    }
    red = ico_mask_sample(value, layout.red_mask);
    green = ico_mask_sample(value, layout.green_mask);
    blue = ico_mask_sample(value, layout.blue_mask);
    source_black := (value & (layout.red_mask | layout.green_mask | layout.blue_mask)) == 0;
    return red, green, blue, source_black, true;
}
