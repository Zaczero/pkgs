// The caller embeds FONT and TONE as counted byte strings; no file API in the guest.
Image :: #import "stb_image";
Write :: #import "stb_image_write";
Resize :: #import "stb_image_resize";
V :: #import "stb_vorbis";
FT :: #import "freetype";
Heap :: #import "Default_Allocator";
Sink :: struct { bytes:[4096]u8; count:s32; }
collect :: (opaque:*void, data:*void, n:s32) #c_call {
    out := cast(*Sink) opaque;
    if n < 0 || out.count+n > 4096 { out.count=4096; return; }
    for i:0..cast(s64)n-1 out.bytes[out.count+i]=(cast(*u8)data)[i];
    out.count += n;
}
images :: () -> s32 {
    sink: Sink;
    pixel: [3]u8 = .[12, 45, 93];
    if !Write.stbi_write_png_to_func(collect,*sink,1,1,3,pixel.data,3) return 1;
    w,h,c:s32;
    rgb:=Image.stbi_load_from_memory(sink.bytes.data,sink.count,*w,*h,*c,3);
    if !rgb return 2;
    defer Image.stbi_image_free(rgb);
    if w!=1 || h!=1 || c!=3 return 3;
    for i:0..2 if rgb[i]!=pixel[i] return 4;
    // Grow the Jai heap with a C-owned decoded buffer and callback data live.
    block := cast(*u8)Heap.allocator_proc(.ALLOCATE, 512*1024, 0, null,null);
    if !block return 30;
    defer Heap.allocator_proc(.FREE, 0, 512*1024, block,null);
    block[0]=91; block[512*1024-1]=37;
    scaled:[12]u8;
    if !Resize.stbir_resize_uint8(rgb,1,1,0,scaled.data,2,2,0,3) return 5;
    for i:0..11 if scaled[i]!=pixel[i%3] return 6;
    sink.count=0;
    radiance:[3]float32 = .[2.0, 0.5, 1.0];
    if !Write.stbi_write_hdr_to_func(collect,*sink,1,1,3,radiance.data) return 7;
    hdr:=Image.stbi_loadf_from_memory(sink.bytes.data,sink.count,*w,*h,*c,3);
    if !hdr return 8;
    defer Image.stbi_image_free(hdr);
    for i:0..2 if hdr[i]!=radiance[i] return 9;
    if block[0]!=91 || block[512*1024-1]!=37 return 31;
    return 0;
}
audio :: ()->s32 {
    error:s32;
    d:=V.stb_vorbis_open_memory(TONE.data,xx TONE.count,*error,null);
    if !d return 10;
    defer V.stb_vorbis_close(d);
    info:=V.stb_vorbis_get_info(d);
    if info.sample_rate!=8000 || info.channels!=1 || V.stb_vorbis_stream_length_in_samples(d)!=2000 return 11;
    pcm:[32]s16;
    if V.stb_vorbis_get_samples_short_interleaved(d,1,pcm.data,32)!=32 return 12;
    if pcm[4] < 3725 || pcm[4] > 3729 || pcm[12] < -3773 || pcm[12] > -3769 return 13;
    all:*s16; channels,rate:s32;
    if V.stb_vorbis_decode_memory(TONE.data,xx TONE.count,*channels,*rate,*all)!=2000 return 14;
    defer V.stb_vorbis_free_pcm(all);
    if !all || channels!=1 || rate!=8000 return 15;
    for i:0..31 if all[i]!=pcm[i] return 16;
    return 0;
}
font :: ()->s32 {
    lib:FT.FT_Library;
    if FT.FT_Init_FreeType(*lib)!=0 return 20;
    defer FT.FT_Done_FreeType(lib);
    face:FT.FT_Face;
    if FT.FT_New_Memory_Face(lib,FONT.data,FONT.count,0,*face)!=0 return 21;
    defer FT.FT_Done_Face(face);
    if FT.FT_Set_Pixel_Sizes(face,0,24)!=0 return 22;
    if FT.FT_Load_Char(face,65,0)!=0 || FT.FT_Render_Glyph(face.glyph,.NORMAL)!=0 return 23;
    b:=face.glyph.bitmap;
    if b.width < 10 || b.rows < 10 || !b.buffer return 24;
    ink:=0;
    for y:0..cast(s64)b.rows-1 { for x:0..cast(s64)b.width-1 ink += b.buffer[y*b.pitch+x]; }
    if ink < 1000 return 25;
    return 0;
}
#if OS == .WASM {
    pages :: (memory:s32)->u64 #no_context #intrinsic "llvm.wasm.memory.size.i64";
}
main :: ()->s32 {
    warmed:u64;
    for round:0..2 {
        a:=images(); if a return a;
        b:=audio(); if b return b;
        c:=font(); if c return c;
        #if OS == .WASM {
            if round==1 warmed=pages(0);
            if round==2 && pages(0)>warmed return 32;
        }
    }
    return 42;
}
