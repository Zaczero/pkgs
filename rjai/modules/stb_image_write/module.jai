#scope_export;

stbi_write_func :: #type (context: *void, data: *void, size: s32) #c_call;

stb_image_write :: #library "linux/stb_image_write";

stbi_write_tga_with_rle: s32 #elsewhere stb_image_write;
stbi_write_png_compression_level: s32 #elsewhere stb_image_write;
stbi_write_force_png_filter: s32 #elsewhere stb_image_write;

#if OS == .LINUX || OS == .MACOS || OS == .WINDOWS {
    stbi_write_png :: (filename: *u8, w: s32, h: s32, comp: s32, data: *void, stride_in_bytes: s32) -> s32 #foreign stb_image_write;
    stbi_write_bmp :: (filename: *u8, w: s32, h: s32, comp: s32, data: *void) -> s32 #foreign stb_image_write;
    stbi_write_tga :: (filename: *u8, w: s32, h: s32, comp: s32, data: *void) -> s32 #foreign stb_image_write;
    stbi_write_hdr :: (filename: *u8, w: s32, h: s32, comp: s32, data: *float32) -> s32 #foreign stb_image_write;
    stbi_write_jpg :: (filename: *u8, x: s32, y: s32, comp: s32, data: *void, quality: s32) -> s32 #foreign stb_image_write;
}

stbi_write_png_to_func :: (func: stbi_write_func, context: *void, w: s32, h: s32, comp: s32, data: *void, stride_in_bytes: s32) -> s32 #foreign stb_image_write;
stbi_write_bmp_to_func :: (func: stbi_write_func, context: *void, w: s32, h: s32, comp: s32, data: *void) -> s32 #foreign stb_image_write;
stbi_write_tga_to_func :: (func: stbi_write_func, context: *void, w: s32, h: s32, comp: s32, data: *void) -> s32 #foreign stb_image_write;
stbi_write_hdr_to_func :: (func: stbi_write_func, context: *void, w: s32, h: s32, comp: s32, data: *float32) -> s32 #foreign stb_image_write;
stbi_write_jpg_to_func :: (func: stbi_write_func, context: *void, x: s32, y: s32, comp: s32, data: *void, quality: s32) -> s32 #foreign stb_image_write;

stbi_flip_vertically_on_write :: (flip_boolean: s32) #foreign stb_image_write;
