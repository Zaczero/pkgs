#scope_module;

#if Type_Indicator == void {
    getrect_source_filename :: (loc := #caller_location) -> string { return loc.fully_pathed_filename; }
}

#scope_export;

VBase3 :: struct {
    x, y, z: float;
}

darken :: (color: $T/interface VBase3, t: float) -> T {
    amount := max(0.0, min(1.0, t));
    result := color;
    result.x *= 1 - amount;
    result.y *= 1 - amount;
    result.z *= 1 - amount;
    return result;
}

whiten :: (color: $T/interface VBase3, t: float) -> T {
    amount := max(0.0, min(1.0, t));
    result := color;
    result.x += (1 - result.x) * amount;
    result.y += (1 - result.y) * amount;
    result.z += (1 - result.z) * amount;
    return result;
}

brighten :: (color: $T/interface VBase3, value: float) -> T {
    result := color;
    result.x = max(0.0, min(1.0, result.x + value));
    result.y = max(0.0, min(1.0, result.y + value));
    result.z = max(0.0, min(1.0, result.z + value));
    return result;
}

text_size :: (font: *Font, text: string) -> (width: float, height: float) {
    if !font return 0, 0;
    width := cast(float) draw_procs.prepare_text(font, text, 0);
    height := cast(float) font.character_height;
    return width, height;
}

has_focus :: (rect: Rect) -> bool {
    return active_widget != null &&
        active_widget.window == current_window &&
        mouse_position_valid &&
        is_inside(mouse_x_float, mouse_y_float, rect) &&
        !events_occluded();
}

v2 :: xy;
v3 :: xyz;
v4 :: xyzw;

Default_Font_Info :: struct {
    pixel_height: int;
    font: *Font;
}

default_font_at_size: [..] Default_Font_Info;

#scope_module;

default_font_at_size_ready := false;

reset_default_font_cache :: () {
    if default_font_at_size_ready {
        array_reset_keeping_memory(*default_font_at_size);
    }
}

set_font_on_button :: (button: *Button_Theme, font: *Font, previous: *Font = null) {
    if !button return;
    if button.label_theme.font == previous button.label_theme.font = font;
}

set_overall_theme_font :: (theme: *Overall_Theme, font: *Font, previous: *Font = null) {
    if !theme return;
    if theme.font == previous theme.font = font;
    if theme.label_theme.font == previous theme.label_theme.font = font;
    set_font_on_button(*theme.button_theme, font, previous);
    set_font_on_button(*theme.checkbox_theme.button_theme, font, previous);
    set_font_on_button(*theme.dropdown_theme.theme_for_current_value, font, previous);
    set_font_on_button(*theme.dropdown_theme.theme_for_each_choice, font, previous);
    set_font_on_button(*theme.dropdown_theme.theme_for_current_choice, font, previous);
    set_font_on_button(*theme.scrollable_region_theme.scrollbar_nib_theme, font, previous);
    set_font_on_button(*theme.slidable_region_theme.divider_theme, font, previous);
    set_font_on_button(*theme.slider_theme.foreground, font, previous);
    set_font_on_button(*theme.slider_theme.background, font, previous);
    set_font_on_button(*theme.slider_theme.spinbox_theme, font, previous);
    set_font_on_button(*theme.slider_theme.text_input_theme.button_theme, font, previous);
    set_font_on_button(*theme.subwindow_theme.title_bar, font, previous);
    set_font_on_button(*theme.subwindow_theme.close_button, font, previous);
    set_font_on_button(*theme.text_input_theme.button_theme, font, previous);
    set_font_on_button(*theme.color_picker_theme.apply_and_revert_button_theme, font, previous);
    set_font_on_button(*theme.color_picker_theme.stash_button_theme, font, previous);
    set_font_on_button(*theme.color_picker_theme.mode_switch_button_theme, font, previous);
    if theme.color_picker_theme.type_ins_label_theme.font == previous {
        theme.color_picker_theme.type_ins_label_theme.font = font;
    }
    set_font_on_button(*theme.color_picker_theme.type_ins_input_theme.text_input_theme.button_theme, font, previous);
    set_font_on_button(*theme.color_animation_editor_theme.button_theme, font, previous);
    if theme.color_animation_editor_theme.label_theme.font == previous {
        theme.color_animation_editor_theme.label_theme.font = font;
    }
    set_font_on_button(*theme.color_animation_editor_theme.number_input_theme.text_input_theme.button_theme, font, previous);
    set_font_on_button(*theme.color_animation_editor_theme.dropdown_theme.theme_for_current_value, font, previous);
    set_font_on_button(*theme.color_animation_editor_theme.dropdown_theme.theme_for_each_choice, font, previous);
    set_font_on_button(*theme.color_animation_editor_theme.dropdown_theme.theme_for_current_choice, font, previous);
    set_font_on_button(*theme.color_animation_editor_theme.checkbox_theme.button_theme, font, previous);
}

#scope_export;

get_default_font_at_size :: (fsize: float) -> *Font {
    if fsize != fsize || fsize <= 0 || fsize == FLOAT32_INFINITY ||
       default_font_data.count == 0 ||
       draw_procs.get_font_at_size == null {
        return null;
    }

    pixel_height := max(1, cast(int) floor(fsize + .5));
    for default_font_at_size {
        if it.pixel_height == pixel_height return it.font;
    }

    bytes: []u8;
    bytes.data = cast(*u8) default_font_data.data;
    bytes.count = default_font_data.count;
    font := draw_procs.get_font_at_size(bytes, pixel_height);
    if font {
        if !default_font_at_size_ready {
            default_font_at_size.allocator = context.default_allocator;
            default_font_at_size_ready = true;
        }
        array_add(*default_font_at_size, .{pixel_height = pixel_height, font = font});
    }
    return font;
}

require_texture :: (data: string, loc := #caller_location) -> *Texture {
    // The returned texture record is allocated with context.default_allocator.
    if !data || !draw_procs.texture_load_from_memory return null;
    texture := New(Texture, allocator = context.default_allocator);
    if !texture return null;
    loaded := draw_procs.texture_load_from_memory(
        texture,
        .{data = cast(*u8) data.data, count = data.count},
        true,
        true,
    );
    if !loaded {
        free(texture, context.default_allocator);
        log_error(
            "GetRect backend could not load texture data requested at %:%",
            loc.fully_pathed_filename,
            loc.line_number,
        );
        return null;
    }
    return texture;
}

global_data :: (filename: string) -> (memory: string, success: bool) {
    // On success, memory is owned by context.default_allocator.
    #if Type_Indicator == void {
        return GetRect_File.read_entire_file(
            filename,
            log_errors = true,
            allocator = context.default_allocator,
        );
    } else {
        log_error("GetRect.global_data requires the hosted file provider.");
        return "", false;
    }
}

get_global_data :: () -> string, string, string, string, string, string, string, string, string {
    #if Type_Indicator == void {
        // order: eight empty icon slots, followed by licensed font bytes.
        // The widgets draw their icons directly through Draw_Procs.
        module_directory := String.path_strip_filename(getrect_source_filename());
        font_path := String.path_join(module_directory, "assets", "InterVariable.ttf");
        defer if font_path.data free(font_path.data);
        font_data, success := global_data(font_path);
        assert(success, "GetRect could not read its licensed Inter default font.");
        // Widgets draw the eight former bitmap icons with Draw_Procs
        // primitives; the resource tuple retains their empty ordered slots.
        return "", "", "", "", "", "", "", "", font_data;
    } else {
        return "", "", "", "", "", "", "", "", "";
    }
}

get_rect_get_global_data :: () -> string, string, string, string, string, string, string, string, string {
    return get_global_data();
}

fract :: inline (x: float) -> float {
    return x - floor(x);
}
