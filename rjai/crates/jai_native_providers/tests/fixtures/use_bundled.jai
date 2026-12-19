#import "Basic";
Image :: #import "stb_image";
Resize :: #import "stb_image_resize";
Write :: #import "stb_image_write";
Face :: #import "freetype";

count_bmp_bytes :: (user: *void, bytes: *void, count: s32) #c_call {
    out := cast(*s32) user;
    out.* += count;
}

main :: () {
    pnm := "P6\n1 1\n255\nABC";
    width, height, channels: s32;
    rgb := Image.stbi_load_from_memory(pnm.data, cast(s32) pnm.count, *width, *height, *channels, 3);
    assert(rgb != null && width == 1 && height == 1 && channels == 3);
    defer Image.stbi_image_free(rgb);
    assert(rgb[0] == 65 && rgb[1] == 66 && rgb[2] == 67);
    scaled: [12] u8;
    assert(Resize.stbir_resize_uint8(rgb, 1, 1, 0, scaled.data, 2, 2, 0, 3) == 1);
    assert(scaled[0] == 65 && scaled[11] == 67);
    written: s32;
    assert(Write.stbi_write_bmp_to_func(count_bmp_bytes, *written, 2, 2, 3, scaled.data) == 1);
    assert(written == 70);

    library: Face.FT_Library;
    assert(Face.FT_Init_FreeType(*library) == 0 && library != null);
    assert(Face.FT_Done_FreeType(library) == 0);
    print("stb image/read/resize/write and FreeType passed\n");
}
