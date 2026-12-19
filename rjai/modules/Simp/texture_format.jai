// Storage for a single mip level, without row padding.
#scope_export

Texture_Format :: enum u16 {
    Unknown :: 0;

    R8 :: 1;
    RG8 :: 2;
    RGB8 :: 3;
    RGBA8 :: 4;
    RGBX8 :: 5;
    BGRA8 :: 6;
    B5G6R5 :: 7;
    RGB10A2 :: 8;
    R16 :: 9;

    R16F :: 0x10;
    RG16F :: 0x11;
    RGBA16F :: 0x12;
    R32F :: 0x13;
    RG32F :: 0x14;
    RGBA32F :: 0x15;
    RG11B10F :: 0x16;
    RGB9E5F :: 0x17;
    R16I :: 0x18;
    RG16I :: 0x19;
    RGBA16I :: 0x1a;
    R32I :: 0x1b;
    RG32I :: 0x1c;
    RGBA32I :: 0x1d;

    BC1 :: 0x100;
    BC3 :: 0x101;
    BC4 :: 0x102;
    BC5 :: 0x103;
    BC6 :: 0x104;
    BC7 :: 0x105;
    ETC_RGB :: 0x106;
    ETC_RGBA :: 0x107;
    ETC_R :: 0x108;
    ETC_RG :: 0x109;
    ETC_RGB_A1 :: 0x10a;

    D16 :: 0x10b;
    D24S8 :: 0x10c;
    D32F :: 0x10d;
    D32FS8 :: 0x10e;
}

// Block formats don't have individually addressable texels.
get_image_bytes_per_texel :: (tf: Texture_Format) -> int {
    if tf == {
        case .R8; return 1;
        case .RG8; return 2;
        case .B5G6R5; return 2;
        case .R16; return 2;
        case .R16F; return 2;
        case .R16I; return 2;
        case .D16; return 2;
        case .RGB8; return 3;
        case .RGBA8; return 4;
        case .RGBX8; return 4;
        case .BGRA8; return 4;
        case .RGB10A2; return 4;
        case .RG16F; return 4;
        case .RG16I; return 4;
        case .R32F; return 4;
        case .R32I; return 4;
        case .RG11B10F; return 4;
        case .RGB9E5F; return 4;
        case .D24S8; return 4;
        case .D32F; return 4;
        case .RGBA16F; return 8;
        case .RGBA16I; return 8;
        case .RG32F; return 8;
        case .RG32I; return 8;
        case .D32FS8; return 8;
        case .RGBA32F; return 16;
        case .RGBA32I; return 16;
    }
    return 0;
}

// Compressed formats store 4x4 blocks. Other formats return zero.
get_image_bytes_per_block :: (tf: Texture_Format) -> int {
    if tf == {
        case .BC1; return 8;
        case .BC4; return 8;
        case .ETC_RGB; return 8;
        case .ETC_R; return 8;
        case .ETC_RGB_A1; return 8;
        case .BC3; return 16;
        case .BC5; return 16;
        case .BC6; return 16;
        case .BC7; return 16;
        case .ETC_RGBA; return 16;
        case .ETC_RG; return 16;
    }
    return 0;
}

// Both results are bytes. Stride spans a row of blocks for compressed images.
// Invalid inputs and unrepresentable layouts report an error and return 0, 0.
get_image_size :: (tf: Texture_Format, w: int, h: int) -> int, stride: int {
    bytes, pitch, ok := simp_image_layout(tf, w, h);
    if !ok log_error("Cannot compute image size for format %, width %, height %.", tf, w, h);
    return bytes, pitch;
}

#scope_module

simp_image_layout :: (tf: Texture_Format, w: int, h: int) -> bytes: int, pitch: int, ok: bool {
    if w < 0 || h < 0 return 0, 0, false;
    columns := w;
    rows := h;
    unit := get_image_bytes_per_texel(tf);
    if !unit {
        unit = get_image_bytes_per_block(tf);
        if !unit return 0, 0, false;
        // Round up without adding to a potentially maximal dimension.
        if w > 0 columns = 1 + (w - 1) / 4;
        if h > 0 rows = 1 + (h - 1) / 4;
    }
    if columns > S64_MAX / unit return 0, 0, false;
    pitch := unit * columns;
    if pitch && rows > S64_MAX / pitch return 0, 0, false;
    return pitch * rows, pitch, true;
}
