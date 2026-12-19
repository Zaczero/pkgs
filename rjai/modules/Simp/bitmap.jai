// CPU-side pixels for texture upload, readback and image files.
#scope_file

Image :: #import "stb_image";
Encode :: #import "stb_image_write";
Strings :: #import "String";

#scope_export

// Stride is in bytes. A view borrows its pixels unless FREE_DATA_ON_DEINIT
// is set. Replace or deinit owned pixels with their original allocator active.
Bitmap :: struct {
    width, height: s32;
    mipmap_count: s32 = 1;
    data: []u8;
    stride: s32;
    flags: enum_flags u32 {
        FREE_DATA_ON_DEINIT :: 1;
        IS_SRGB :: 2;
    }
    format := Texture_Format.BGRA8;
}

// Allocate uninitialized storage for one level. Allocation and load preserve
// the sRGB flag on success and the entire previous bitmap on failure.
bitmap_alloc :: (using bitmap: *Bitmap, w: s32, h: s32, _format: Texture_Format) {
    if !replace_pixels(bitmap, w, h, _format)
        log_error("Cannot allocate bitmap %, % in format %.", w, h, _format);
}

deinit :: (bitmap: *Bitmap) {
    if !bitmap return;
    if bitmap.flags & .FREE_DATA_ON_DEINIT free(bitmap.data.data);
    bitmap.* = .{};
}

bitmap_load :: (bitmap: *Bitmap, filepath: string) -> bool {
    bytes, ok := read_entire_file(filepath, log_errors = false);
    if !ok {
        log_error("Unable to read bitmap file '%'.", filepath);
        return false;
    }
    defer free(bytes);
    return bitmap_load_from_memory(bitmap, cast([]u8) bytes);
}

// Decode as tightly packed 8-bit gray, gray/alpha, RGB or RGBA pixels.
bitmap_load_from_memory :: (bitmap: *Bitmap, memory: []u8) -> bool {
    if !bitmap return false;
    if !memory.data || memory.count <= 0 || memory.count > S32_MAX {
        log_error("Cannot decode bitmap data with byte count %.", memory.count);
        return false;
    }
    w, h, channels: s32;
    pixels := Image.stbi_load_from_memory(memory.data, xx memory.count, *w, *h, *channels, 0);
    if !pixels {
        log_error("Unable to decode bitmap data: %", to_string(Image.stbi_failure_reason()));
        return false;
    }
    defer Image.stbi_image_free(pixels);
    formats: [4]Texture_Format = .[.R8, .RG8, .RGB8, .RGBA8];
    if channels < 1 || channels > formats.count return false;
    // The decoder owns its buffer; Bitmap needs storage from context.allocator.
    if !replace_pixels(bitmap, w, h, formats[channels - 1]) {
        log_error("Cannot allocate % x % pixels for the decoded bitmap.", w, h);
        return false;
    }
    memcpy(bitmap.data.data, pixels, bitmap.data.count);
    return true;
}

// Write level zero as png, bmp, tga or jpg (quality 80). RGB8 and RGBA8
// pass through as supplied; save_alpha is retained for source compatibility.
bitmap_save :: (bitmap: *Bitmap, filepath: string, save_alpha := false) -> bool {
    if !bitmap return false;
    if bitmap.format != .RGB8 && bitmap.format != .RGBA8 {
        log_error("Cannot save bitmap format %.", bitmap.format);
        return false;
    }
    w := bitmap.width;
    h := bitmap.height;
    if w <= 0 || h <= 0 {
        log_error("Cannot save bitmap with dimensions %, %.", w, h);
        return false;
    }
    channels := cast(s32) get_image_bytes_per_texel(bitmap.format);
    row := cast(int) w * channels;
    if bitmap.stride < row {
        log_error("Bitmap stride % cannot represent format % and width %.", bitmap.stride, bitmap.format, w);
        return false;
    }
    extent := cast(int) (h - 1) * bitmap.stride + row;
    if !bitmap.data.data || extent > bitmap.data.count {
        log_error("Bitmap data has % bytes; % bytes are required.", bitmap.data.count, extent);
        return false;
    }
    if Strings.contains(filepath, cast(u8) 0) {
        log_error("Bitmap output path contains a null byte.");
        return false;
    }
    ext, found := Strings.path_extension(filepath);
    if !found {
        log_error("Bitmap output path '%' has no file extension.", filepath);
        return false;
    }
    // The encoder indexes pixels with signed 32-bit offsets. Account for
    // PNG filter bytes and BMP row alignment and header in that same range.
    fits: bool;
    if ext == {
        case "png";
            fits = (row + 1) * h <= S32_MAX;
        case "bmp";
            header := ifx channels == 4 then 122 else 54;
            fits = header + ((row + 3) / 4) * 4 * h <= S32_MAX;
        case "jpg"; #through;
        case "tga";
            fits = w <= 65535 && h <= 65535 && row * h <= S32_MAX;
        case;
            log_error("Bitmap extension '%' is not supported.", ext);
            return false;
    }
    if !fits {
        log_error("Cannot encode % x % pixels as %.", w, h, ext);
        return false;
    }

    pixels := bitmap.data.data;
    pitch := bitmap.stride;
    // Only PNG accepts a caller-defined row stride.
    if pitch != row && (ext != "png" || extent > S32_MAX) {
        pixels = cast(*u8) alloc(row * h);
        if !pixels {
            log_error("Cannot allocate % bytes for packed pixels.", row * h);
            return false;
        }
        for y: 0..cast(int) h - 1
            memcpy(pixels + y * row, bitmap.data.data + y * pitch, row);
        pitch = cast(s32) row;
    }
    defer if pixels != bitmap.data.data free(pixels);

    output: Image_Output;
    output.caller = context;
    defer free_buffers(*output.bytes);
    encoded: s32;
    if ext == {
        case "png"; encoded = Encode.stbi_write_png_to_func(emit_image, *output, w, h, channels, pixels, pitch);
        case "bmp"; encoded = Encode.stbi_write_bmp_to_func(emit_image, *output, w, h, channels, pixels);
        case "tga"; encoded = Encode.stbi_write_tga_to_func(emit_image, *output, w, h, channels, pixels);
        case "jpg"; encoded = Encode.stbi_write_jpg_to_func(emit_image, *output, w, h, channels, pixels, 80);
    }
    if !encoded || output.bytes.failed {
        log_error("Unable to encode bitmap for '%'.", filepath);
        return false;
    }
    return write_entire_file(filepath, *output.bytes, do_reset = false);
}

#scope_file

replace_pixels :: (bitmap: *Bitmap, w: s32, h: s32, format: Texture_Format) -> bool {
    count, pitch, valid := simp_image_layout(format, w, h);
    if !bitmap || !valid || pitch > S32_MAX return false;
    pixels := cast(*u8) alloc(count);
    if count && !pixels return false;
    srgb := bitmap.flags & .IS_SRGB;
    deinit(bitmap);
    bitmap.* = .{width = w, height = h, format = format, stride = xx pitch,
                 flags = srgb | .FREE_DATA_ON_DEINIT, data = .{count = count, data = pixels}};
    return true;
}

// Use File for native paths and to include final write/close failures in the result.
Image_Output :: struct {
    caller: #Context;
    bytes: String_Builder;
}

emit_image :: (user: *void, data: *void, size: s32) #c_call {
    output := cast(*Image_Output) user;
    if output.bytes.failed return;
    push_context output.caller {
        append(*output.bytes, cast(*u8) data, size);
    }
}
