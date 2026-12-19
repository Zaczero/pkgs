#scope_export;

Pointer_Image :: enum u16 {
    NORMAL :: 0;
    PRESSABLE :: 1;
    LOCKED :: 2;
    DRAGGING_HORIZONTAL :: 3;
    DRAGGING_VERTICAL :: 4;
    DRAGGING_FREE :: 5;
    DRAGGING_NW_SE :: 6;
    DRAGGING_NE_SW :: 7;
}

Draw_Procs :: struct {
    texture_load_from_memory: (texture: *Texture, memory: []u8, srgb: bool, build_mipmaps: bool) -> bool;
    set_scissor: (x0: s32, y0: s32, x1: s32, y1: s32);
    clear_scissor: ();
    set_shader_for_color: (enable_blend := false);
    set_shader_for_images: (texture: *Texture);
    prepare_text: (font: *Font, text: string, effects: Font_Effects = 0) -> s64;
    draw_prepared_text: (font: *Font, x: s64, y: s64, text_color: Vector4, effects: Font_Effects = 0);
    get_mouse_pointer_position: (window: Window_Type, right_handed: bool) -> (x: int, y: int, success: bool);
    set_pointer_image: (image: Pointer_Image, widget: *Active_Widget);
    get_font_at_size: (memory: []u8, pixel_height: int) -> *Font;
    immediate_triangle: (
        p0: Vector3, p1: Vector3, p2: Vector3,
        c0 := Vector4.{1, 1, 1, 1},
        c1 := Vector4.{1, 1, 1, 1},
        c2 := Vector4.{1, 1, 1, 1},
        uv0 := Vector2.{},
        uv1 := Vector2.{},
        uv2 := Vector2.{},
        normal := Vector3.{z = 1}
    );
    immediate_quad: (
        p0: Vector2, p1: Vector2, p2: Vector2, p3: Vector2,
        color := Vector4.{1, 1, 1, 1},
        uv0 := Vector2.{0, 0},
        uv1 := Vector2.{1, 0},
        uv2 := Vector2.{1, 1},
        uv3 := Vector2.{0, 1}
    );
    immediate_flush: ();
}

draw_procs: Draw_Procs;
render_target_width: s32;
render_target_height: s32;
map_radiobox_full: *Texture;
map_radiobox_empty: *Texture;
map_checkbox_full: *Texture;
map_checkbox_empty: *Texture;
map_mode_circle: *Texture;
map_mode_rgb: *Texture;
map_mode_hsv: *Texture;
map_mode_numbers: *Texture;

#scope_module
#if Type_Indicator == void {
    hosted_draw_procs :: () -> Draw_Procs {
        p: Draw_Procs;
        p.texture_load_from_memory = Simp.texture_load_from_memory;
        p.set_scissor = hosted_scissor;
        p.clear_scissor = Simp.clear_scissor;
        p.set_shader_for_color = Simp.set_shader_for_color;
        p.set_shader_for_images = Simp.set_shader_for_images;
        p.prepare_text = Simp.prepare_text;
        p.draw_prepared_text = Simp.draw_prepared_text;
        p.get_mouse_pointer_position = hosted_mouse;
        p.set_pointer_image = hosted_pointer;
        p.get_font_at_size = hosted_font;
        p.immediate_triangle = Simp.immediate_triangle;
        p.immediate_quad = hosted_quad;
        p.immediate_flush = Simp.immediate_flush;
        return p;
    }
    hosted_scissor :: (x0,y0,x1,y1: s32) { Simp.set_scissor(x0,y0,x1,y1); }
    hosted_mouse :: (window: Window_Type, right_handed: bool) -> int,int,bool {
        return Hosted_Window.get_mouse_pointer_position(window,right_handed);
    }
    hosted_fonts: [..]*Font;
    hosted_font :: (memory: []u8, pixel_height: int) -> *Font {
        persistent := context;
        persistent.allocator = context.default_allocator;
        push_context persistent {
            f := Simp.get_font_at_size(memory, pixel_height);
            if f array_add(*hosted_fonts, f);
            return f;
        }
    }
    hosted_quad :: (a,b,c,d: Vector2, color: Vector4, uv0,uv1,uv2,uv3: Vector2) {
        Simp.immediate_quad(a,b,c,d,color,uv0,uv1,uv2,uv3);
    }
    hosted_pointer :: (image: Pointer_Image, widget: *Active_Widget) {
        if !current_window return;
        #if OS == .LINUX {
            display := Hosted_X11.x_global_display;
            if !display return;
            if image == .NORMAL { Hosted_X11.XUndefineCursor(display,current_window); return; }
            // Standard X cursor-font glyphs (X11/cursorfont.h).
            shape: u32 = 52; // fleur
            if image == .PRESSABLE shape = 60; // hand2
            if image == .LOCKED shape = 88; // X cursor-font pirate
            if image == .DRAGGING_HORIZONTAL shape = 108;
            if image == .DRAGGING_VERTICAL shape = 116;
            if image == .DRAGGING_NW_SE shape = 134;
            if image == .DRAGGING_NE_SW shape = 136;
            cursor := Hosted_X11.XCreateFontCursor(display,shape);
            if cursor {
                Hosted_X11.XDefineCursor(display,current_window,cursor);
                Hosted_X11.XFreeCursor(display,cursor);
            }
        } else {
            shape := Hosted_Native.Cursor_Shape.MOVE;
            if image == .NORMAL shape = .ARROW;
            if image == .PRESSABLE shape = .HAND;
            if image == .LOCKED shape = .FORBIDDEN;
            if image == .DRAGGING_HORIZONTAL shape = .HORIZONTAL;
            if image == .DRAGGING_VERTICAL shape = .VERTICAL;
            if image == .DRAGGING_NW_SE shape = .NW_SE;
            if image == .DRAGGING_NE_SW shape = .NE_SW;
            if !Hosted_Native.set_window_cursor(current_window, shape)
                log_error("Cannot set the window cursor to %.", shape);
        }
    }
}

#scope_module
button_has :: (state: Key_Current_State, bits: Key_Current_State) -> bool {
    return (cast(u32)state & cast(u32)bits) != 0;
}
ui_triangle :: (p0,p1,p2: Vector3, c0,c1,c2: Vector4) {
    draw_procs.immediate_triangle(p0,p1,p2,c0,c1,c2,Vector2.{},Vector2.{},Vector2.{},Vector3.{0,0,1});
}
ui_quad :: (p0,p1,p2,p3: Vector2, color := Vector4.{1,1,1,1}, uv0 := Vector2.{0,0}, uv1 := Vector2.{1,0}, uv2 := Vector2.{1,1}, uv3 := Vector2.{0,1}) {
    draw_procs.immediate_quad(p0,p1,p2,p3,color,uv0,uv1,uv2,uv3);
}
