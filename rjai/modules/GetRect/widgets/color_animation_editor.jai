#scope_module;

Color_Animation_Editor_Owner :: struct {
    allocator: Allocator;
    theme: Color_Animation_Editor_Theme;
}

Color_Animation_Editor_Owner_Table :: Hash_Table.Table(
    *Color_Animation_Editor_State,
    *Color_Animation_Editor_Owner,
    color_animation_owner_hash,
    color_animation_owner_equal,
);

color_animation_editor_owners: Color_Animation_Editor_Owner_Table;
color_animation_editor_owners_ready := false;

color_animation_owner_hash :: (state: *Color_Animation_Editor_State) -> u32 {
    return Hash.get_hash(cast(u64) state);
}

color_animation_owner_equal :: (
    left: *Color_Animation_Editor_State,
    right: *Color_Animation_Editor_State
) -> bool {
    return left == right;
}

get_color_animation_editor_owner :: (
    state: *Color_Animation_Editor_State,
    create := true
) -> *Color_Animation_Editor_Owner {
    if !color_animation_editor_owners_ready {
        color_animation_editor_owners.allocator = widget_state_table.allocator;
        Hash_Table.init(*color_animation_editor_owners);
        color_animation_editor_owners_ready = true;
    }

    found, owner := Hash_Table.table_find(*color_animation_editor_owners, state);
    if found return owner;
    if !create return null;

    owner = New(Color_Animation_Editor_Owner, allocator = widget_state_table.allocator);
    if !owner return null;
    owner.allocator = widget_state_table.allocator;
    Hash_Table.table_add(*color_animation_editor_owners, state, owner);
    return owner;
}

release_color_animation_editor_owner :: (state: *Color_Animation_Editor_State) {
    if !color_animation_editor_owners_ready return;
    removed, owner := Hash_Table.table_remove(*color_animation_editor_owners, state);
    if removed free(owner, owner.allocator);
}

color_animation_state_identifier :: (state: *Color_Animation_Editor_State) -> s64 {
    return cast(s64) (
        cast(u64) state & 0x7fffffffffffffff
    );
}

color_picker_identifier :: (state: *Color_Animation_Editor_State, index: int) -> s64 {
    mixed := combine_hashes(cast(u64) state, cast(u64) index);
    return cast(s64) (mixed & 0x7fffffffffffffff);
}

signed_power :: (value: float, exponent: float) -> float {
    magnitude := cast(float) pow(cast(float64) abs(value), cast(float64) exponent);
    return ifx value < 0 then -magnitude else magnitude;
}

color_keyframe_rgb :: (frame: Color_Keyframe) -> Vector3 {
    return .{frame.color_rgb.x, frame.color_rgb.y, frame.color_rgb.z};
}

encode_srgb :: (linear: Vector3) -> Vector3 {
    return .{
        signed_power(linear.x, 1 / GAMMA),
        signed_power(linear.y, 1 / GAMMA),
        signed_power(linear.z, 1 / GAMMA),
    };
}

decode_srgb :: (srgb: Vector3) -> Vector3 {
    return .{
        signed_power(srgb.x, GAMMA),
        signed_power(srgb.y, GAMMA),
        signed_power(srgb.z, GAMMA),
    };
}

mix :: (a: float, b: float, t: float) -> float {
    return a + (b - a) * t;
}

mix :: (a: Vector3, b: Vector3, t: float) -> Vector3 {
    return .{mix(a.x, b.x, t), mix(a.y, b.y, t), mix(a.z, b.z, t)};
}

mix :: (a: Vector4, b: Vector4, t: float) -> Vector4 {
    return .{
        mix(a.x, b.x, t),
        mix(a.y, b.y, t),
        mix(a.z, b.z, t),
        mix(a.w, b.w, t),
    };
}

#scope_export;

get_desired_aspect_ratio :: (theme: *Color_Animation_Editor_Theme) -> float {
    // The keyframe strip needs a wide, low editor surface.
    return 2.2;
}

color_animation_editor :: (
    r: Rect,
    theme: *Color_Animation_Editor_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (state: *Color_Animation_Editor_State) {
    if !theme theme = *default_overall_theme.color_animation_editor_theme;
    state, created := find_or_create_state(
        Color_Animation_Editor_State,
        get_hash(loc, identifier),
    );
    if !state return null;
    defer stop_using_state(*state.widget);

    owner := get_color_animation_editor_owner(state);
    if !owner return null;
    owner.theme = theme.*;
    state.theme = *owner.theme;

    if created {
        state.widget.deactivate_proc = color_animation_editor_deactivate;
        state.color_keyframes.allocator = widget_state_table.allocator;
        state.color_samples.allocator = widget_state_table.allocator;
        state.dragging_keyframe_index = -1;
        state.color_picker_keyframe_index = -1;
        state.num_clipboard_samples = theme.default_num_clipboard_samples;
        state.time_view_period = theme.default_time_view_period;
        state.time_view_current_time = current_time;
        set_interpolation(state, theme.default_interpolation);
        for theme.default_keyframes {
            array_add(*state.color_keyframes, .{base = it});
        }
    }

    state.widget.window = current_window;
    rounded_rectangle(r, theme.background.shape, theme.background.color, theme.background.frame_color);

    controls, keyframe_area := cut_bottom(r, r.h * .30);
    keyframe_area = shrink(
        keyframe_area,
        max(keyframe_area.w, keyframe_area.h) * theme.horizontal_padding,
    );
    draw_color_gradient_bar(keyframe_area, theme, state, keyframe_area.h * .10);
    update_keyframes(keyframe_area, theme, state);

    draw_animation_controls(controls, theme, state, get_hash(loc, identifier), loc);
    return state;
}

#scope_module;

draw_animation_controls :: (
    r: Rect,
    theme: *Color_Animation_Editor_Theme,
    state: *Color_Animation_Editor_State,
    hash: u64,
    loc: Source_Code_Location
) {
    space := r;
    column: Rect;
    column_width := r.w / 7;

    if theme.draw_subwidgets_flags & .INTERPOLATION_CONTROLS {
        space, column = cut_left(space, column_width);
        dropdown(
            column,
            COLOR_SPACE_NAMES,
            *state.interpolation_color_space_s32,
            *theme.dropdown_theme,
            child_widget_identifier(hash, 1),
            loc = loc,
        );
        space, column = cut_left(space, column_width);
        dropdown(
            column,
            INTERPOLATION_GEOMETRY_NAMES,
            *state.interpolation_geometry_s32,
            *theme.dropdown_theme,
            child_widget_identifier(hash, 2),
            loc = loc,
        );
        space, column = cut_left(space, column_width);
        changed, _ := base_checkbox(
            column,
            "Wrap",
            state.interpolation_wrapping,
            *theme.checkbox_theme,
            child_widget_identifier(hash, 3),
            loc,
        );
        if changed state.interpolation_wrapping = !state.interpolation_wrapping;
    }

    if theme.draw_subwidgets_flags & .TIME_VIEW {
        space, column = cut_left(space, column_width);
        pressed, _, _ := button(
            column,
            "Time",
            *theme.button_theme,
            child_widget_identifier(hash, 4),
            loc,
        );
        if pressed open_time_view(theme, state, r);
    }

    if theme.draw_subwidgets_flags & .SAMPLING_CONTROLS {
        space, column = cut_left(space, column_width);
        changed := number_input(
            column,
            tprint("%", state.num_clipboard_samples),
            *state.num_clipboard_samples,
            1,
            S32_MAX,
            *theme.number_input_theme,
            child_widget_identifier(hash, 5),
            loc,
        );
        if changed state.num_clipboard_samples = max(1, state.num_clipboard_samples);
    }

    if theme.draw_subwidgets_flags & .COPY_TO_CLIPBOARD {
        space, column = cut_left(space, column_width);
        dropdown(
            column,
            OUTPUT_TYPE_NAMES,
            *state.output_type_s32,
            *theme.dropdown_theme,
            child_widget_identifier(hash, 6),
            loc = loc,
        );
        _, column = cut_left(space, column_width);
        pressed, _, _ := button(
            column,
            "Copy",
            *theme.button_theme,
            child_widget_identifier(hash, 7),
            loc,
        );
        if pressed copy_output_to_clipboard(state, cast(Output_Type) state.output_type_s32);
    }
}

#scope_export;

open_color_picker :: (
    theme: *Color_Animation_Editor_Theme,
    state: *Color_Animation_Editor_State,
    keyframe_index: int,
    bar_rect: Rect
) {
    if !theme || !state || keyframe_index < 0 ||
       keyframe_index >= state.color_keyframes.count {
        return;
    }

    state.color_picker_keyframe_index = keyframe_index;
    state.color_picker_editing_color_applied = color_keyframe_rgb(
        state.color_keyframes[keyframe_index].base,
    );
    state.color_picker_subwindow_info.title_text = "Color";
    state.color_picker_subwindow_info.draw = draw_callback_color_picker;
    state.color_picker_subwindow_info.user_data = cast(*void) state;
    if !state.color_picker_subwindow_rect_initialized {
        state.color_picker_subwindow_info.rect = subwindow_rect_from_content_rect(
            .{
                bar_rect.x + bar_rect.w * .35,
                bar_rect.y + bar_rect.h * .20,
                max(bar_rect.w * .30, bar_rect.h * 2),
                max(bar_rect.h * 2.5, bar_rect.w * .18),
            },
            *theme.color_picker_subwindow_theme,
        );
        state.color_picker_subwindow_rect_initialized = true;
    }
    state.color_picker_subwindow_info.open = true;
    add_subwindow(
        *state.color_picker_subwindow_info,
        *theme.color_picker_subwindow_theme,
        color_animation_state_identifier(state),
        z = 100,
    );
}

open_time_view :: (
    theme: *Color_Animation_Editor_Theme,
    state: *Color_Animation_Editor_State,
    bar_rect: Rect
) {
    if !theme || !state return;
    state.time_view_subwindow_info.title_text = "Animation time";
    state.time_view_subwindow_info.draw = draw_callback_time_view;
    state.time_view_subwindow_info.user_data = cast(*void) state;
    if !state.time_view_subwindow_rect_initialized {
        state.time_view_subwindow_info.rect = subwindow_rect_from_content_rect(
            .{
                bar_rect.x + bar_rect.w * .20,
                bar_rect.y + bar_rect.h * .15,
                bar_rect.w * .60,
                max(bar_rect.h * 2, 32),
            },
            *theme.time_view_subwindow_theme,
        );
        state.time_view_subwindow_rect_initialized = true;
    }
    state.time_view_subwindow_info.open = true;
    add_subwindow(
        *state.time_view_subwindow_info,
        *theme.time_view_subwindow_theme,
        color_animation_state_identifier(state),
        z = 101,
    );
}

update_keyframe_color_due_to_open_color_picker :: (state: *Color_Animation_Editor_State) {
    if !state || state.color_picker_keyframe_index < 0 ||
       state.color_picker_keyframe_index >= state.color_keyframes.count {
        return;
    }
    index := state.color_picker_keyframe_index;
    state.color_keyframes[index].color_rgb.x = state.color_picker_editing_color_applied.x;
    state.color_keyframes[index].color_rgb.y = state.color_picker_editing_color_applied.y;
    state.color_keyframes[index].color_rgb.z = state.color_picker_editing_color_applied.z;
}

draw_color_picker :: (theme: *Color_Animation_Editor_Theme, state: *Color_Animation_Editor_State) {
    if !theme || !state || !current_subwindow ||
       !state.color_picker_subwindow_info.open ||
       state.color_picker_keyframe_index < 0 ||
       state.color_picker_keyframe_index >= state.color_keyframes.count {
        return;
    }
    applied, _, picker_state := color_picker(
        current_subwindow.content_rect,
        *state.color_picker_editing_color_applied,
        *theme.color_picker_theme,
        color_picker_identifier(state, state.color_picker_keyframe_index),
    );
    state.last_color_picker_state = picker_state;
    update_keyframe_color_due_to_open_color_picker(state);
    if applied state.color_picker_editing_color_applied = picker_state.current_rgb_color;
}

draw_callback_color_picker :: (state: *Subwindow_State, r: Rect, data: *void) {
    editor_state := cast(*Color_Animation_Editor_State) data;
    if editor_state && editor_state.theme {
        draw_color_picker(editor_state.theme, editor_state);
    }
}

draw_time_view :: (theme: *Color_Animation_Editor_Theme, state: *Color_Animation_Editor_State) {
    if !theme || !state || !current_subwindow ||
       !state.time_view_subwindow_info.open {
        return;
    }
    content := current_subwindow.content_rect;
    play_row, controls := cut_top(content, content.h * .30);
    state.time_view_current_time += ifx state.time_view_playing then current_dt else 0;
    if state.time_view_period > 0 {
        state.time_view_current_time = fmod_cycling(
            cast(float) state.time_view_current_time,
            state.time_view_period,
        );
    }
    number_input(
        controls,
        tprint("%", state.time_view_current_time),
        *state.time_view_current_time,
        0.0,
        max(state.time_view_period, .001),
        *theme.number_input_theme,
        identifier = 302,
    );
    play_rect, label_rect := cut_left(play_row, play_row.w * .24);
    pressed, _, _ := button(
        play_rect,
        ifx state.time_view_playing then "Pause" else "Play",
        *theme.button_theme,
        301,
    );
    if pressed state.time_view_playing = !state.time_view_playing;
    label(label_rect, tprint("%", state.time_view_current_time), *theme.label_theme);
}

draw_callback_time_view :: (state: *Subwindow_State, r: Rect, data: *void) {
    editor_state := cast(*Color_Animation_Editor_State) data;
    if editor_state && editor_state.theme {
        draw_time_view(editor_state.theme, editor_state);
    }
}

find_index_of_t :: (sorted: [] *Augmented_Keyframe, t: float) -> (index: int) {
    return color_keyframe_interval(sorted, t);
}

#scope_module;

color_keyframe_interval :: (sorted: [] *$T/Color_Keyframe, t: float) -> int {
    if sorted.count < 2 return 0;
    index: int = 0;
    while index + 1 < sorted.count && sorted[index + 1].t <= t index += 1;
    return index;
}

#scope_export;

draw_color_gradient_bar :: (
    area: Rect,
    theme: *Color_Animation_Editor_Theme,
    state: *Color_Animation_Editor_State,
    top_margin: float
) {
    if !theme || !state || area.w <= 0 || area.h <= 0 return;
    rounded_rectangle(
        area,
        theme.background.shape,
        theme.background.color,
        theme.background.frame_color,
    );

    sample_count := max(2, cast(s64) ceil(cast(float64) area.w));
    while state.color_samples.count < sample_count {
        array_add(*state.color_samples, .{});
    }
    state.color_samples.count = sample_count;

    sorted := get_sorted_keyframes(state);
    generate_color_samples(sorted, get_interpolation(state), state.color_samples);
    sample_width := area.w / cast(float) sample_count;
    for state.color_samples {
        x := area.x + sample_width * cast(float) it_index;
        draw_rect(
            .{x, area.y + top_margin, sample_width + .5, area.h - top_margin},
            it,
        );
    }
    for sorted {
        it.pos_x = area.x + area.w * it.t;
    }
    for 0..state.color_keyframes.count - 1 {
        draw_color_keyframe(it, area, theme, state);
    }
}

get_sorted_keyframes :: (
    state: *Color_Animation_Editor_State,
    index_to_ignore := -1
) -> [] *Augmented_Keyframe {
    sorted: [..] *Augmented_Keyframe;
    sorted.allocator = temporary_allocator;
    if !state return sorted;

    for index: 0..state.color_keyframes.count - 1 {
        if index == index_to_ignore continue;
        item := *state.color_keyframes[index];
        array_add(*sorted, item);
        insertion := sorted.count - 1;
        while insertion > 0 && sorted[insertion - 1].t > item.t {
            sorted[insertion] = sorted[insertion - 1];
            insertion -= 1;
        }
        sorted[insertion] = item;
    }
    return sorted;
}

my_color_slider :: (
    rect: Rect,
    alpha: float,
    theme: *Color_Animation_Editor_Theme,
    state: *Color_Animation_Editor_State
) -> (changed: bool) {
    changed: bool;
    if !theme || !state || rect.w <= 0 return false;
    if is_inside(mouse_x_float, mouse_y_float, rect) &&
       button_has(mouse_button_left_state, .START) {
        state.dragging_in_strip = true;
        active_widget_add(*state.widget, true);
    }
    if state.dragging_in_strip && button_has(mouse_button_left_state, .DOWN) {
        next := max(0.0, min(1.0, (mouse_x_float - rect.x) / rect.w));
        changed = cast(float) state.time_view_current_time != next;
        state.time_view_current_time = cast(float64) next;
    }
    draw_rect(rect, .{.15, .15, .15, alpha});
    marker_x := rect.x + rect.w * cast(float) state.time_view_current_time;
    draw_rect(.{marker_x - rect.h * .03, rect.y, rect.h * .06, rect.h}, theme.keyframe_color_active);
    if button_has(mouse_button_left_state, .END) {
        state.dragging_in_strip = false;
        active_widget_remove(*state.widget);
    }
    return changed;
}

update_keyframes :: (
    rect: Rect,
    theme: *Color_Animation_Editor_Theme,
    state: *Color_Animation_Editor_State
) {
    if !theme || !state || rect.w <= 0 return;
    marker_width := max(rect.h * theme.keyframe_width_relative_to_bar_height_nondragging, 4);

    if button_has(mouse_button_left_state, .START) && is_inside(mouse_x_float, mouse_y_float, rect) {
        state.dragging_keyframe_index = -1;
        for index: 0..state.color_keyframes.count - 1 {
            frame := *state.color_keyframes[index];
            marker := get_rect(frame.pos_x - marker_width, rect.y, marker_width * 2, rect.h);
            if is_inside(mouse_x_float, mouse_y_float, marker) {
                state.dragging_keyframe_index = index;
                break;
            }
        }
        if state.dragging_keyframe_index < 0 {
            t := max(0.0, min(1.0, (mouse_x_float - rect.x) / rect.w));
            frame := Augmented_Keyframe.{base = .{t = t}};
            array_add(*state.color_keyframes, frame);
            state.dragging_keyframe_index = state.color_keyframes.count - 1;
            init_color_by_interpolation(state, state.dragging_keyframe_index);
        }
        state.dragging_in_strip = true;
        active_widget_add(*state.widget, true);
        some_widget_received_left_mouse_button = true;
    }

    if state.dragging_keyframe_index >= 0 &&
       state.dragging_keyframe_index < state.color_keyframes.count {
        keyframe := *state.color_keyframes[state.dragging_keyframe_index];
        if button_has(mouse_button_left_state, .DOWN) {
            keyframe.t = max(0.0, min(1.0, (mouse_x_float - rect.x) / rect.w));
            keyframe.pos_x = rect.x + rect.w * keyframe.t;
        }
        if button_has(mouse_button_left_state, .END) {
            state.dragging_keyframe_index = -1;
            state.dragging_in_strip = false;
            active_widget_remove(*state.widget);
        }
    }
    keyframe_index: s64 = 0;
    while keyframe_index < state.color_keyframes.count {
        keyframe := *state.color_keyframes[keyframe_index];
        keyframe.active_t = move_toward(
            keyframe.active_t,
            ifx keyframe.active then 1 else 0,
            current_dt * 8,
            current_dt * 8,
        );
        keyframe.dragging_t = move_toward(
            keyframe.dragging_t,
            ifx keyframe_index == state.dragging_keyframe_index then 1 else 0,
            current_dt * 8,
            current_dt * 8,
        );
        keyframe_index += 1;
    }
}

draw_color_keyframe :: (
    index: int,
    rect: Rect,
    theme: *Color_Animation_Editor_Theme,
    state: *Color_Animation_Editor_State
) {
    if !state || index < 0 || index >= state.color_keyframes.count return;
    frame := *state.color_keyframes[index];
    width := max(rect.h * theme.keyframe_width_relative_to_bar_height_nondragging, 4);
    scale := 1 + frame.dragging_t * (theme.keyframe_scale_when_dragging - 1);
    scale += frame.color_picking_t * (theme.keyframe_scale_when_color_picking - 1);
    visual := width * scale;
    frame.pos_x = rect.x + rect.w * frame.t;
    marker := get_rect(frame.pos_x - visual * .5, rect.y, visual, rect.h);
    color := ifx frame.active then theme.keyframe_color_active else theme.keyframe_color_inactive;
    color = lerp(color, theme.keyframe_color_picking, frame.color_picking_t);
    rounded_rectangle(marker, theme.background.shape, color, theme.keyframe_color_backing);
        if is_inside(mouse_x_float, mouse_y_float, marker) {
            frame.active = true;
        frame.color_picking_t = move_toward(
            frame.color_picking_t,
            ifx state.color_picker_keyframe_index == index then 1 else 0,
            current_dt * 8,
            current_dt * 8,
        );
            if button_has(mouse_button_right_state, .START) {
                open_color_picker(theme, state, index, rect);
            }
    } else {
        frame.active = false;
    }
}

copy_output_to_clipboard :: (state: *Color_Animation_Editor_State, output_type: Output_Type) {
    if !state return;
    builder: String_Builder;
    defer free_buffers(*builder);
    append(*builder, "Color_Keyframe.[\n");

    if output_type == .SOURCE_KEYFRAMES {
        for state.color_keyframes {
            append(
                *builder,
                tprint(
                    "    .{color_rgb = .{%, %, %, %}, t = %},\n",
                    it.color_rgb.x,
                    it.color_rgb.y,
                    it.color_rgb.z,
                    it.color_rgb.w,
                    it.t,
                ),
            );
        }
    } else {
        sorted := get_sorted_keyframes(state);
        samples: [..] Vector4;
        samples.allocator = temporary_allocator;
        count := max(1, state.num_clipboard_samples);
        for 0..count - 1 array_add(*samples, .{});
        generate_color_samples(sorted, get_interpolation(state), samples);
        for samples {
            append(*builder, tprint("    .{%, %, %, %},\n", it.x, it.y, it.z, it.w));
        }
    }
    append(*builder, "]");
    Clipboard.os_clipboard_set_text(builder_to_string(*builder));
}

init_color_by_interpolation :: (state: *Color_Animation_Editor_State, keyframe_index: int) {
    if !state || keyframe_index < 0 || keyframe_index >= state.color_keyframes.count return;
    keyframe := *state.color_keyframes[keyframe_index];
    sorted := get_sorted_keyframes(state, keyframe_index);
    if sorted.count == 0 {
        keyframe.color_rgb = .{1, 1, 1, 1};
        return;
    }

    interp := get_interpolation(state);
    temp_colors := make_temp_colors(sorted, interp.color_space);
    if sorted.count == 1 {
        keyframe.color_rgb = sorted[0].color_rgb;
        return;
    }
    i0 := find_index_of_t(sorted, keyframe.t);
    if i0 >= sorted.count - 1 {
        keyframe.color_rgb = sorted[sorted.count - 1].color_rgb;
        return;
    }
    left_t := sorted[i0].t;
    right_t := sorted[i0 + 1].t;
    amount := ifx right_t > left_t then (keyframe.t - left_t) / (right_t - left_t) else 0;
    keyframe.color_rgb = interpolate_one_sample(i0, amount, interp, sorted, temp_colors);
}

// RGB samples interpolate in gamma-linear channels, HSV uses the
// shortest hue arc, and OKLab operates on linear sRGB.
make_temp_colors :: (
    sorted: [] *$T/Color_Keyframe,
    space: type_of(Interpolation.color_space)
) -> [] Vector3 {
    colors: [..] Vector3;
    colors.allocator = temporary_allocator;
    for sorted {
        rgb := Vector3.{it.color_rgb.x, it.color_rgb.y, it.color_rgb.z};
        if space == .RGB {
            rgb = decode_srgb(rgb);
        } else if space == .HSV {
            rgb = rgb_to_hsv(rgb);
        } else {
            rgb = linear_srgb_to_oklab(decode_srgb(rgb));
        }
        array_add(*colors, rgb);
    }
    return colors;
}

generate_color_samples :: (
    sorted: [] *$T/Color_Keyframe,
    interp: Interpolation,
    output_samples: [] Vector4
) {
    if output_samples.count == 0 return;
    if sorted.count == 0 {
        for *sample: output_samples sample.* = .{};
        return;
    }
    if sorted.count == 1 {
        for *sample: output_samples sample.* = sorted[0].color_rgb;
        return;
    }

    temp_colors := make_temp_colors(sorted, interp.color_space);
    for *sample: output_samples {
        t := ifx interp.wrapping
            then cast(float) it_index / cast(float) output_samples.count
            else ifx output_samples.count > 1
                then cast(float) it_index / cast(float) (output_samples.count - 1)
                else 0;

        if !interp.wrapping && t <= sorted[0].t {
            sample.* = sorted[0].color_rgb;
            continue;
        }
        if !interp.wrapping && t >= sorted[sorted.count - 1].t {
            sample.* = sorted[sorted.count - 1].color_rgb;
            continue;
        }

        i0: s64;
        fraction: float;
        if interp.wrapping && (t < sorted[0].t || t >= sorted[sorted.count - 1].t) {
            i0 = sorted.count - 1;
            adjusted_t := ifx t < sorted[0].t then t + 1 else t;
            right_t := sorted[0].t + 1;
            left_t := sorted[i0].t;
            fraction = ifx right_t > left_t
                then (adjusted_t - left_t) / (right_t - left_t)
                else 0;
        } else {
            i0 = color_keyframe_interval(sorted, t);
            if i0 >= sorted.count - 1 {
                i0 = sorted.count - 2;
            }
            left_t := sorted[i0].t;
            right_t := sorted[i0 + 1].t;
            fraction = ifx right_t > left_t then (t - left_t) / (right_t - left_t) else 0;
        }
        sample.* = interpolate_one_sample(i0, fraction, interp, sorted, temp_colors);
    }
}

interpolate_one_sample :: inline (
    i0: int,
    t: float,
    interp: Interpolation,
    sorted: [] *$T/Color_Keyframe,
    temp_colors: [] Vector3
) -> (rgba: Vector4) {
    rgba: Vector4;
    if sorted.count == 0 return .{};
    if sorted.count == 1 return sorted[0].color_rgb;
    left_index := max(0, min(i0, sorted.count - 1));
    right_index := (left_index + 1) % sorted.count;
    left := temp_colors[left_index];
    right := temp_colors[right_index];
    amount := max(0.0, min(1.0, t));
    amount = ifx interp.geometry == .QUADRIC then easeInOutQuad(amount) else
        ifx interp.geometry == .HERMITE then hermite(0, 1, amount) else amount;

    if interp.color_space == .HSV {
        hue_delta := cast(float) fmod_cycling(right.x - left.x + 540, 360) - 180;
        color := hsv_to_rgb(Vector3.{
            cast(float) fmod_cycling(left.x + hue_delta * amount, 360),
            mix(left.y, right.y, amount),
            mix(left.z, right.z, amount),
        });
        rgba = .{
            color.x,
            color.y,
            color.z,
            mix(sorted[left_index].color_rgb.w, sorted[right_index].color_rgb.w, amount),
        };
    } else {
        color := mix(left, right, amount);
        if interp.color_space == .RGB {
            color = encode_srgb(color);
        } else {
            color = encode_srgb(oklab_to_linear_srgb(color));
        }
        rgba = .{
            color.x,
            color.y,
            color.z,
            mix(sorted[left_index].color_rgb.w, sorted[right_index].color_rgb.w, amount),
        };
    }
    return rgba;
}

get_interpolation :: (state: *Color_Animation_Editor_State) -> Interpolation {
    if !state return .{};
    return .{
        color_space = cast(type_of(Interpolation.color_space)) state.interpolation_color_space_s32,
        geometry = cast(type_of(Interpolation.geometry)) state.interpolation_geometry_s32,
        wrapping = state.interpolation_wrapping,
    };
}

pow :: inline (a: Vector3, power: float) -> Vector3 {
    return .{
        signed_power(a.x, power),
        signed_power(a.y, power),
        signed_power(a.z, power),
    };
}

hermite :: (a: float, b: float, t: float) -> float {
    smooth := t * t * (3 - 2 * t);
    return mix(a, b, smooth);
}

hermite :: (a: Vector3, b: Vector3, t: float) -> Vector3 {
    amount := t * t * (3 - 2 * t);
    return mix(a, b, amount);
}

easeInOutQuad :: inline (t: float) -> float {
    if t < .5 return 2 * t * t;
    return 1 - ((-2 * t + 2) * (-2 * t + 2)) * .5;
}

linear_srgb_to_oklab :: (c: Vector3) -> Vector3 {
    l := .4122214708 * c.x + .5363325363 * c.y + .0514459929 * c.z;
    m := .2119034982 * c.x + .6806995451 * c.y + .1073969566 * c.z;
    s := .0883024619 * c.x + .2817188376 * c.y + .6299787005 * c.z;
    l_root := signed_power(l, 1.0 / 3.0);
    m_root := signed_power(m, 1.0 / 3.0);
    s_root := signed_power(s, 1.0 / 3.0);
    return .{
        .2104542553 * l_root + .7936177850 * m_root - .0040720468 * s_root,
        1.9779984951 * l_root - 2.4285922050 * m_root + .4505937099 * s_root,
        .0259040371 * l_root + .7827717662 * m_root - .8086757660 * s_root,
    };
}

oklab_to_linear_srgb :: (c: Vector3) -> Vector3 {
    l_root := c.x + .3963377774 * c.y + .2158037573 * c.z;
    m_root := c.x - .1055613458 * c.y - .0638541728 * c.z;
    s_root := c.x - .0894841775 * c.y - 1.2914855480 * c.z;
    l := l_root * l_root * l_root;
    m := m_root * m_root * m_root;
    s := s_root * s_root * s_root;
    return .{
        4.0767416621 * l - 3.3077115913 * m + .2309699292 * s,
        -1.2684380046 * l + 2.6097574011 * m - .3413193965 * s,
        -.0041960863 * l - .7034186147 * m + 1.7076147010 * s,
    };
}

set_interpolation :: (using state: *Color_Animation_Editor_State, interp: Interpolation) {
    if !state return;
    interpolation_color_space_s32 = cast(s32) interp.color_space;
    interpolation_geometry_s32 = cast(s32) interp.geometry;
    interpolation_wrapping = interp.wrapping;
}

set_keyframes :: (state: *Color_Animation_Editor_State, frames: [] Color_Keyframe) {
    if !state return;
    array_reset_keeping_memory(*state.color_keyframes);
    for frames array_add(*state.color_keyframes, .{base = it});
}

get_keyframes :: (state: *Color_Animation_Editor_State) -> [] Color_Keyframe {
    // Return an independent temporary snapshot of the editor's keys.
    frames: [..] Color_Keyframe;
    frames.allocator = temporary_allocator;
    if !state return frames;
    for state.color_keyframes array_add(*frames, it.base);
    return frames;
}

#scope_module;

color_animation_editor_deactivate :: (widget: *Active_Widget) {
    if !widget return;
    state := cast(*Color_Animation_Editor_State) widget;
    state.dragging_in_strip = false;
    state.dragging_keyframe_index = -1;
    active_widget_remove(widget);
}

#scope_export;

COLOR_SPACE_NAMES :: string.["RGB", "HSV", "Oklab"];
INTERPOLATION_GEOMETRY_NAMES :: string.["Linear", "Quadric", "Hermite"];
OUTPUT_TYPE_NAMES :: string.["Resampled Array", "Source Keyframes"];
GAMMA :: 2.2;
