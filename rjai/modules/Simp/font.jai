// A face owns its FreeType state, font bytes, CPU atlas and latest prepared run.
// Measurement never needs a graphics context or replaces the prepared run.
#scope_file
FT :: #import "freetype";
HT :: #import "Hash_Table";
Unicode :: #import "Unicode";
#scope_export

Font_Glyph :: struct {
    index: u32;
    left, top, w, h: s32;
    atlas_x, atlas_y: s32;
    advance: int; // 26.6 fixed point
}
Font_Quad :: struct {
    glyph: Font_Glyph;
    x, top: float; // pixels, relative to a Y-up baseline
    byte_offset: int;
    p0, p1: Vector2; // opposite corners in target space, set by generate_quads_for_prepared_text
}
Dynamic_Font :: struct {
    id: int;
    character_height: s32; // Requested pixel size, not the distance between baselines.
    default_line_spacing, ascent, descent: s32;
    // Pixels below the visual center of a lowercase "m" to place a Y-up baseline.
    // Zero when the face cannot supply that glyph; not a line or atlas height.
    y_offset_for_centering: int;
    path, filename: string;
    owner: Allocator;
    library: FT.FT_Library;
    face: FT.FT_Face;
    bytes: string;
    atlas: Bitmap;
    texture: Texture;
    retire_texture: (t: *Texture);
    dirty: bool;
    next_x, next_y, shelf_height: s32;
    glyphs: [..]Font_Glyph;
    glyph_slots: HT.Table(u32, int); // Per face; slot numbers survive glyph-array growth.
    prepared: [..]Font_Quad;
    dirty_left, dirty_top, dirty_right, dirty_bottom: s32; // exclusive upper bounds
}

#scope_file
new_font :: (height: int) -> *Dynamic_Font {
    if height <= 0 || height > 65535 return null;
    f := New(Dynamic_Font);
    if !f return null;
    f.owner = context.allocator;
    f.glyphs.allocator = f.owner;
    f.glyph_slots.allocator = f.owner;
    f.prepared.allocator = f.owner;
    f.character_height = cast(s32) height;
    if FT.FT_Init_FreeType(*f.library) != 0 { free(f, f.owner); return null; }
    return f;
}
lowercase_centering_offset :: (face: FT.FT_Face) -> int {
    glyph_index := FT.FT_Get_Char_Index(face, #char "m");
    if !glyph_index || FT.FT_Load_Glyph(face, glyph_index, cast(s32)FT.FT_LOAD_NO_BITMAP) != 0 return 0;
    // Match font_glyph's hinted outlines without rendering into the atlas.
    pixels := face.glyph.metrics.horiBearingY / 64;
    return (pixels + 1) / 2;
}
finish_font :: (f: *Dynamic_Font, error: s32) -> *Dynamic_Font {
    if error != 0 || FT.FT_Set_Pixel_Sizes(f.face, 0, cast(u32) f.character_height) != 0 {
        release_font(f);
        return null;
    }
    metrics := f.face.size.metrics;
    f.ascent = cast(s32)(metrics.ascender / 64);
    f.descent = cast(s32)(-metrics.descender / 64);
    f.default_line_spacing = cast(s32)(metrics.height / 64);
    f.y_offset_for_centering = lowercase_centering_offset(f.face);
    f.id = cast(int) f;
    return f;
}

finish_memory_font :: (f: *Dynamic_Font) -> *Dynamic_Font {
    e := FT.FT_New_Memory_Face(f.library, f.bytes.data, cast(FT.FT_Long) f.bytes.count, 0, *f.face);
    return finish_font(f, e);
}

#scope_export
// Faces are initialized on demand; no process-wide FreeType state is required.
init_fonts :: () {}
get_font_at_size :: (memory: []u8, pixel_height: int) -> *Dynamic_Font {
    if memory.count <= 0 || !memory.data return null;
    #if OS == .WINDOWS {
        if memory.count > S32_MAX return null;
    }
    f := new_font(pixel_height);
    if !f return null;
    source: string = .{memory.count, memory.data};
    f.bytes = copy_string(source, f.owner);
    if !f.bytes.data { release_font(f); return null; }
    return finish_memory_font(f);
}
get_font_at_size :: (path: string, filename: string, pixel_height: int) -> *Dynamic_Font {
    if !filename.count return null;
    for path if !it return null;
    for filename if !it return null;
    f := new_font(pixel_height);
    if !f return null;
    f.path = copy_string(path, f.owner);
    f.filename = copy_string(filename, f.owner);
    if (path.count && !f.path.data) || !f.filename.data { release_font(f); return null; }
    slash := path.count > 0 && path.data[path.count - 1] != 47;
    #if OS == .WINDOWS {
        if slash && path.data[path.count - 1] == 92 slash = false;
    }
    n := path.count + filename.count + 1 + cast(int) slash;
    p := cast(*u8) alloc(n, f.owner);
    if !p { release_font(f); return null; }
    defer free(p, f.owner);
    if path.count memcpy(p, path.data, path.count);
    #if OS == .WINDOWS {
        if slash p[path.count] = 92;
    } else {
        if slash p[path.count] = 47;
    }
    memcpy(p + path.count + cast(int) slash, filename.data, filename.count);
    p[n - 1] = 0;
    #if OS == .WINDOWS {
        // FreeType's narrow file API depends on the process code page. File
        // opens the UTF-8 name natively; the face borrows bytes until release.
        full_path: string = .{n - 1, p};
        data, ok := read_entire_file(full_path, log_errors = false, allocator = f.owner);
        if !ok { release_font(f); return null; }
        f.bytes = data;
        if !data.count || data.count > S32_MAX { release_font(f); return null; }
        return finish_memory_font(f);
    } else {
        e := FT.FT_New_Face(f.library, cast(*FT.FT_String)p, 0, *f.face);
        return finish_font(f, e);
    }
}
load_font :: (path: string, filename: string, pixel_height: int) -> *Dynamic_Font {
    return get_font_at_size(path, filename, pixel_height);
}
release_font :: (font: *Dynamic_Font) {
    if !font return;
    if font.retire_texture font.retire_texture(*font.texture);
    if font.face FT.FT_Done_Face(font.face);
    FT.FT_Done_FreeType(font.library);
    free(font.atlas.data.data, font.owner);
    free(font.bytes.data, font.owner);
    free(font.path.data, font.owner);
    free(font.filename.data, font.owner);
    HT.deinit(*font.glyph_slots);
    free(font.glyphs.data, font.owner);
    free(font.prepared.data, font.owner);
    free(font, font.owner);
}

#scope_file
// Keep glyph coordinates in texels so growing the atlas cannot stale old UVs.
grow_atlas :: (f: *Dynamic_Font, need_w: int, need_h: int) -> bool {
    if need_w <= f.atlas.width && need_h <= f.atlas.height return true;
    w: int = 128; h: int = 128;
    while w < need_w || w < f.atlas.width w *= 2;
    while h < need_h || h < f.atlas.height h *= 2;
    // Widen subsequent shelves as well: a tall, single-column atlas would
    // reach GL_MAX_TEXTURE_SIZE while most of a square texture was still free.
    if h > w w = h;
    if w > S32_MAX || h > S32_MAX return false;
    n := w*h;
    pixels := cast(*u8) alloc(n, f.owner);
    if !pixels return false;
    memset(pixels, 0, n);
    for y: 0..cast(int) f.atlas.height-1 {
        memcpy(pixels + y*w, f.atlas.data.data + y*f.atlas.stride, f.atlas.stride);
    }
    free(f.atlas.data.data, f.owner);
    f.atlas.data.data = pixels;
    f.atlas.data.count = n;
    f.atlas.width = cast(s32)w; f.atlas.height = cast(s32)h;
    f.atlas.stride = cast(s32)w; f.atlas.format = .R8;
    return true;
}
font_glyph :: (f: *Dynamic_Font, index: u32) -> Font_Glyph, bool {
    found, cached := HT.table_find(*f.glyph_slots, index);
    if found return f.glyphs[cached], true;
    g: Font_Glyph;
    if FT.FT_Load_Glyph(f.face, index, cast(s32)(FT.FT_LOAD_RENDER | FT.FT_LOAD_NO_BITMAP)) != 0 return g, false;
    slot := f.face.glyph;
    b := slot.bitmap;
    g.index = index; g.advance = slot.advance.x;
    g.left = slot.bitmap_left; g.top = slot.bitmap_top;
    g.w = cast(s32)b.width; g.h = cast(s32)b.rows;
    if g.w && g.h {
        if b.pixel_mode != cast(u8)FT.FT_Pixel_Mode.GRAY return g, false;
        x := f.next_x; y := f.next_y; shelf := f.shelf_height;
        if x && x + g.w + 2 > f.atlas.width { x = 0; y += shelf; shelf = 0; }
        if !grow_atlas(f, cast(int)x + g.w + 2, cast(int)y + g.h + 2) return g, false;
        g.atlas_x = x+1; g.atlas_y = y+1;
        for row: 0..cast(int)g.h-1 {
            src := b.buffer + row*b.pitch;
            if b.pitch < 0 src -= (cast(int)g.h-1)*b.pitch;
            dst := f.atlas.data.data + (g.atlas_y + row)*f.atlas.stride + g.atlas_x;
            memcpy(dst, src, g.w);
        }
        if !f.dirty {
            f.dirty_left = g.atlas_x; f.dirty_top = g.atlas_y;
            f.dirty_right = g.atlas_x+g.w; f.dirty_bottom = g.atlas_y+g.h;
        } else {
            f.dirty_left = min(f.dirty_left, g.atlas_x);
            f.dirty_top = min(f.dirty_top, g.atlas_y);
            f.dirty_right = max(f.dirty_right, g.atlas_x+g.w);
            f.dirty_bottom = max(f.dirty_bottom, g.atlas_y+g.h);
        }
        f.next_x = x+g.w+2; f.next_y = y; f.shelf_height = max(shelf, g.h+2);
        f.dirty = true;
    }
    array_add(*f.glyphs, g);
    HT.table_add(*f.glyph_slots, index, f.glyphs.count - 1);
    return g, true;
}
layout_text :: (f: *Dynamic_Font, text: string, prepare: bool, cursor_width: int) -> int, int {
    if !f return 0, 0;
    if prepare f.prepared.count = 0;
    pos: int; pen: int; widest: int; baseline: int; cursor: int; previous: u32;
    while pos < text.count {
        cp, n, status := Unicode.character_utf8_to_utf32(text.data + pos, text.count-pos);
        if status != .CONVERSION_OK { cp = 0xfffd; n = 1; }
        if cp == 10 {
            widest = max(widest, pen); pen = 0; previous = 0; baseline -= f.default_line_spacing;
            if cursor_width >= 0 break;
        } else {
            index := FT.FT_Get_Char_Index(f.face, cast(FT.FT_ULong)cp);
            g, ok := font_glyph(f, index);
            if !ok { pos += n; previous = 0; continue; }
            if previous && index && (f.face.face_flags & FT.FT_FACE_FLAG_KERNING) {
                delta: FT.FT_Vector;
                if FT.FT_Get_Kerning(f.face, previous, index, 0, *delta) == 0 pen += delta.x;
            }
            if prepare && g.w && g.h {
                quad: Font_Quad;
                quad.glyph = g; quad.x = cast(float)pen/64 + cast(float)g.left;
                quad.top = cast(float)(baseline + g.top); quad.byte_offset = pos;
                array_add(*f.prepared, quad);
            }
            pen += g.advance; previous = index;
            if cursor_width >= 0 && pen/64 > cursor_width break;
        }
        pos += n; cursor = pos;
    }
    return (max(widest,pen)+32)/64, cursor;
}
#scope_export
prepare_text :: (font: *Dynamic_Font, text: string, effects: Font_Effects = 0) -> s64 {
    width, _ := layout_text(font, text, true, -1);
    return width;
}
measure_text :: (font: *Dynamic_Font, text: string) -> s64 {
    width, _ := layout_text(font, text, false, -1);
    return width;
}
get_text_width :: (font: *Dynamic_Font, text: string) -> s64 { return measure_text(font, text); }
get_cursor_pos_for_width :: (font: *Dynamic_Font, text: string, width: s64) -> s64 {
    _, byte := layout_text(font, text, false, max(0,width));
    return byte;
}

// The anchor is a baseline in the currently selected target's coordinate system.
generate_quads_for_prepared_text :: (font: *Dynamic_Font, x, y: float64, effects: Font_Effects = 0) {
    if !font return;
    sign: float = 1;
    if context.simp && context.simp.coordinates == .LEFT_HANDED sign = -1;
    for * font.prepared {
        left := cast(float)x + it.x;
        top := cast(float)y + sign * it.top;
        it.p0 = .{left, top};
        it.p1 = .{left + cast(float)it.glyph.w, top - sign * cast(float)it.glyph.h};
    }
}
#scope_file
emit_run :: (font: *Dynamic_Font, color: Vector4, highlights: []bool, highlight_color: Vector4) {
    if !font || !font.prepared.count return;
    state := simp_renderer_state();
    if !state || state.target_kind == .NONE return;
    resident := simp_find_public_texture_resource(*font.texture);
    if font.dirty || !resident || resident.domain != state.graphics_domain {
        if !simp_upload_bitmap(*font.texture, *font.atlas, font = font) return;
        font.retire_texture = texture_destroy;
        font.dirty = false;
    }
    if !state.blend_enabled set_shader_for_color(true);
    set_shader_for_images(*font.texture);
    if state.sampled_texture_key != font.texture.backend_key return;
    for font.prepared {
        g := it.glyph;
        x := it.p0.x; right := it.p1.x;
        y := it.p0.y; bottom := it.p1.y;
        u := cast(float)g.atlas_x/cast(float)font.atlas.width;
        v := cast(float)g.atlas_y/cast(float)font.atlas.height;
        u1 := cast(float)(g.atlas_x+g.w)/cast(float)font.atlas.width;
        v1 := cast(float)(g.atlas_y+g.h)/cast(float)font.atlas.height;
        ink := color;
        if it.byte_offset < highlights.count && highlights[it.byte_offset] ink = highlight_color;
        immediate_quad(Vector2.{x,y}, Vector2.{right,y}, Vector2.{right,bottom}, Vector2.{x,bottom}, ink,
            Vector2.{u,v}, Vector2.{u1,v}, Vector2.{u1,v1}, Vector2.{u,v1});
    }
}
#scope_export
draw_generated_quads :: (font: *Dynamic_Font, color: Vector4) {
    plain: []bool;
    emit_run(font, color, plain, color);
}
draw_prepared_text :: (font: *Dynamic_Font, x, y: s64, color := Vector4.{1,1,1,1}, effects: Font_Effects = 0) {
    generate_quads_for_prepared_text(font, cast(float64)x, cast(float64)y, effects);
    draw_generated_quads(font, color);
}
draw_text :: (font: *Dynamic_Font, text: string, x, y: float64, color: Vector4) {
    prepare_text(font, text);
    generate_quads_for_prepared_text(font, x, y);
    draw_generated_quads(font, color);
}
draw_text_with_highlights :: (font: *Dynamic_Font, x, y: s64, text: string, highlights: []bool,
    color := Vector4.{1,1,1,1}, highlight_color := Vector4.{1,1,0,1}) -> s64 {
    w := prepare_text(font, text);
    generate_quads_for_prepared_text(font, cast(float64)x, cast(float64)y);
    emit_run(font, color, highlights, highlight_color);
    return w;
}
draw_text_with_highlights :: (font: *Dynamic_Font, text: string, x, y: float64, color: Vector4, highlights: Any) {
    mask: []bool;
    if highlights.type == type_info([]bool) mask = (cast(*[]bool)highlights.value_pointer).*;
    prepare_text(font,text);
    generate_quads_for_prepared_text(font,x,y);
    emit_run(font,color,mask,Vector4.{1,1,0,1});
}
Code_Selection :: struct { start, end: int; } // half-open byte range in visible_lines joined by newlines
// Code uses fixed-width cells; tabs stop at column multiples, independently of glyph ink width.
draw_code :: (font: *Dynamic_Font, x, y: s64, char_x_advance, line_height: float, visible_lines: []Code_Line,
    selections: []Code_Selection = .[], tab_size: s64 = 4, start_col := 0, $is_colored := true) {
    if !font return;
    state := simp_renderer_state();
    if !state return;
    dy := ifx state.coordinates == .LEFT_HANDED then line_height else -line_height;
    base: int;
    for line, row: visible_lines {
        prepare_text(font,line.text);
        p: int; col: int; q: int;
        while p < line.text.count {
            cp, n, status := Unicode.character_utf8_to_utf32(line.text.data+p, line.text.count-p);
            if status != .CONVERSION_OK n = 1;
            if q < font.prepared.count && font.prepared[q].byte_offset == p {
                font.prepared[q].x = cast(float)(col-start_col)*char_x_advance + cast(float)font.prepared[q].glyph.left;
                q += 1;
            }
            if cp == 9 && tab_size > 0 col += tab_size-col%tab_size;
            else col += 1;
            p += n;
        }
        generate_quads_for_prepared_text(font,cast(float64)x,cast(float64)y+cast(float64)row*cast(float64)dy);
        ink := Vector4.{1,1,1,1};
        #if is_colored ink = line.color;
        mask: []bool;
        if selections.count {
            mask = NewArray(line.text.count, bool);
            for span: selections {
                for i: max(0,span.start-base)..min(line.text.count,span.end-base)-1 mask[i] = true;
            }
        }
        emit_run(font,ink,mask,Vector4.{1,1,0,1});
        if mask.data free(mask.data);
        base += line.text.count+1;
    }
}
