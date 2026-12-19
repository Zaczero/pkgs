#scope_export;

get_desired_aspect_ratio :: (theme: *Color_Picker_Theme) -> float {
    return .81;
}

color_picker :: (
    r: Rect,
    input_and_output_color_rgb: *Vector3,
    theme: *Color_Picker_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (applied: bool, still_dragging: bool, state: *Color_Picker_State) {
    still_dragging: bool;
    if !input_and_output_color_rgb return false, false, null;
    if !theme theme = *default_overall_theme.color_picker_theme;
    state, created := find_or_create_state(Color_Picker_State, get_hash(loc, identifier));
    assert(state != null, "could not allocate color-picker state.");
    defer stop_using_state(*state.widget);
    if created {
        state.widget.deactivate_proc = color_picker_deactivate;
        state.stashed_colors.allocator = widget_state_table.allocator;
        for theme.initial_stashed_colors array_add(*state.stashed_colors, it);
        set_original_and_current_color_rgb(state, input_and_output_color_rgb.*);
    } else if state.current_rgb_color != input_and_output_color_rgb.* &&
               !state.dragging_in_ring && !state.dragging_in_disc &&
               !state.dragging_in_hsv_rectangle {
        set_original_and_current_color_rgb(state, input_and_output_color_rgb.*);
    }

    actions, body := cut_bottom(r, r.h * .8);
    area := shrink(body, r.w * theme.horizontal_padding);
    area = shrink_y(area, r.w * theme.vertical_padding);
    mode_button_rect, mode_area := cut_left(area, r.h * .8);
    circle_area, rest := cut_top(mode_area, min(mode_area.h, mode_area.w));
    controls_area, stash_area := cut_bottom(rest, r.h * .65);

    center := Vector2.{circle_area.x + circle_area.w * .5, circle_area.y + circle_area.h * .5};
    outer_radius := circle_area.w * theme.outer_circle_diameter * .5;
    inner_radius := circle_area.w * theme.inner_circle_diameter * .5;
    panel_size := inner_radius * 1.3;
    panel_rect := get_rect(
        center.x - panel_size * .5,
        center.y - panel_size * .5,
        panel_size,
        panel_size,
    );
    panel_pressed := false;
    if state.color_pick_mode == .HSV_CIRCLE && mouse_position_valid {
        if state.hsv_picker_in_rectangle_mode {
            panel_pressed = is_inside(mouse_x_float, mouse_y_float, panel_rect);
        } else {
            dx := (mouse_x_float - center.x) / (panel_size * .5);
            dy := (mouse_y_float - center.y) / (panel_size * .5);
            panel_pressed = dx * dx + dy * dy <= 1;
        }
    }
    if mouse_position_valid && button_has(mouse_button_left_state, .START) &&
       is_inside(mouse_x_float, mouse_y_float, circle_area) && !panel_pressed {
        dx := mouse_x_float - center.x;
        dy := mouse_y_float - center.y;
        radius := cast(float) sqrt(cast(float64) (dx * dx + dy * dy));
        if radius >= inner_radius && radius <= outer_radius {
            state.dragging_in_ring = true;
            active_widget_add(*state.widget, true);
        }
    }
    if state.dragging_in_ring && button_has(mouse_button_left_state, .DOWN) {
        update_ring_point(state, center, inner_radius, outer_radius);
    }

    if state.color_pick_mode == .HSV_CIRCLE {
        draw_hsv_circle(circle_area, theme, state, circle_area.w * theme.inner_circle_diameter * .5, circle_area.w * theme.outer_circle_diameter * .5);
        if state.hsv_picker_in_rectangle_mode {
            color_rectangle(
                panel_rect,
                state.current_rgb_color,
                *state.current_hsv_color.y,
                *state.current_hsv_color.z,
                *state.dragging_in_hsv_rectangle,
                state.dragging_in_ring_t,
                1,
                theme,
                state,
            );
        } else {
            color_rectangle(
                panel_rect,
                state.current_rgb_color,
                *state.current_hsv_color.y,
                *state.current_hsv_color.z,
                *state.dragging_in_disc,
                state.dragging_in_disc_t,
                1,
                theme,
                state,
            );
        }
    } else if state.color_pick_mode == .HSV_SLIDERS {
        draw_hsv_sliders(controls_area, theme, state);
    } else if state.color_pick_mode == .RGB_SLIDERS {
        draw_rgb_sliders(controls_area, theme, state);
    } else {
        draw_type_ins(controls_area, theme, state);
    }

    draw_mode_switch_buttons(state, theme, get_hash(loc, identifier), loc, mode_button_rect);
    if state.stashed_colors.count {
        swatch_width := stash_area.w / cast(float) state.stashed_colors.count;
        for state.stashed_colors {
            swatch := get_rect(stash_area.x + swatch_width * it_index, stash_area.y, swatch_width, stash_area.h);
            color := Vector4.{it.x, it.y, it.z, 1};
            rounded_rectangle(swatch, theme.stashed_colors_shape, color, theme.background.frame_color);
            if is_inside(mouse_x_float, mouse_y_float, swatch) && button_has(mouse_button_left_state, .START) {
                set_current_color_rgb(state, theme, it);
            }
        }
    }

    apply_rect, revert_rect := cut_left(actions, actions.w * .5);
    applied, _, _ := button(apply_rect, theme.apply_string, *theme.apply_and_revert_button_theme, identifier, loc);
    reverted, _, _ := button(revert_rect, theme.revert_string, *theme.apply_and_revert_button_theme, identifier + 1, loc);
    if reverted set_current_color_rgb(state, theme, state.original_rgb_color);
    if applied {
        state.original_rgb_color = state.current_rgb_color;
        stash_color(state, state.current_rgb_color);
    }

    if button_has(mouse_button_left_state, .END) {
        state.dragging_in_ring = false;
        state.dragging_in_disc = false;
        state.dragging_in_h = false;
        state.dragging_in_h_zoom = false;
        state.dragging_in_s = false;
        state.dragging_in_l = false;
        state.dragging_in_r = false;
        state.dragging_in_g = false;
        state.dragging_in_b = false;
        state.dragging_in_hsv_rectangle = false;
    }

    input_and_output_color_rgb.* = state.current_rgb_color;
    still_dragging = state.dragging_in_ring || state.dragging_in_disc ||
        state.dragging_in_h || state.dragging_in_h_zoom ||
        state.dragging_in_s || state.dragging_in_l ||
        state.dragging_in_r || state.dragging_in_g ||
        state.dragging_in_b || state.dragging_in_hsv_rectangle;
    update_animation_values(state, current_dt);
    if still_dragging active_widget_add(*state.widget, true);
    if !still_dragging && active_widget == *state.widget active_widget_remove(*state.widget);

    return applied, still_dragging, state;
}

set_current_color_hsv :: (state: *Color_Picker_State, hsv: Vector3, update_zoom_hue := true) {
    if !state return;
    state.current_hsv_color = .{
        cast(float) fmod_cycling(hsv.x, 360.0),
        max(0.0, min(1.0, hsv.y)),
        max(0.0, min(1.0, hsv.z)),
    };
    state.current_rgb_color = hsv_to_rgb(state.current_hsv_color);
    radians := cast(float64) state.current_hsv_color.x * 3.141592653589793 / 180;
    state.ring_point = .{cast(float) cos(radians), cast(float) sin(radians)};
    if update_zoom_hue state.zoom_hue_center = state.current_hsv_color.x;
}

set_original_and_current_color_rgb :: (state: *Color_Picker_State, rgb: Vector3) {
    if !state return;
    state.original_rgb_color = rgb;
    set_current_color_rgb(state, null, rgb);
}

set_current_color_rgb :: (
    state: *Color_Picker_State,
    theme: *Color_Picker_Theme,
    rgb: Vector3,
    update_hsv := true,
    maintain_h := FLOAT32_INFINITY,
    update_disc_point := true
) {
    if !state return;
    state.current_rgb_color = .{max(0.0, min(1.0, rgb.x)), max(0.0, min(1.0, rgb.y)), max(0.0, min(1.0, rgb.z))};
    if update_hsv {
        h, s, v := rgb_to_hsv(
            state.current_rgb_color.x,
            state.current_rgb_color.y,
            state.current_rgb_color.z,
        );
        if maintain_h != FLOAT32_INFINITY h = maintain_h;
        state.current_hsv_color = .{h, s, v};
        radians := cast(float64) h * 3.141592653589793 / 180;
        state.ring_point = .{cast(float) cos(radians), cast(float) sin(radians)};
    }
    if update_disc_point && theme {
        state.disc_point = backsolve_disc_point_from_hsv(
            state,
            state.current_hsv_color.x,
            state.current_hsv_color.y,
            state.current_hsv_color.z,
        );
    }
}

backsolve_disc_point_from_rgb :: (state: *Color_Picker_State, rgb: Vector3) -> Vector2 {
    h, s, v := rgb_to_hsv(rgb.x, rgb.y, rgb.z);
    return backsolve_disc_point_from_hsv(state, h, s, v);
}

backsolve_disc_point_from_hsv_warp :: (h: float, s: float, v: float) -> Vector2 {
    // Invert the normalized saturation/value mapping used by the disc.
    return .{s * 2 - 1, v * 2 - 1};
}

backsolve_disc_point_from_hsv :: (state: *Color_Picker_State, h: float, s: float, v: float) -> Vector2 {
    point := backsolve_disc_point_from_hsv_warp(h, s, v);
    if state && !state.hsv_picker_in_rectangle_mode {
        distance := cast(float) sqrt(cast(float64) (
            point.x * point.x + point.y * point.y
        ));
        if distance > 1 {
            point.x /= distance;
            point.y /= distance;
        }
    }
    return point;
}

hsv_to_argb :: (hsv: Vector3) -> Vector4 {
    rgb := hsv_to_rgb(hsv);
    return .{rgb.x, rgb.y, rgb.z, 1};
}

color_slider :: (
    rect: Rect,
    index: Slider_Index,
    input_color: Vector3,
    value: *float,
    dragging: *bool,
    dragging_t: float,
    alpha: float,
    theme: *Color_Picker_Theme,
    state: *Color_Picker_State
) -> changed: bool {
    changed: bool;
    if !value || !dragging || !theme || !state return false;
    status := get_status_flags(rect, *state.widget);
    if status & .PRESSED {
        dragging.* = true;
        active_widget_add(*state.widget, true);
    }
    if dragging.* && button_has(mouse_button_left_state, .DOWN) && rect.w > 0 {
        amount := max(0.0, min(1.0, (mouse_x_float - rect.x) / rect.w));
        before := value.*;
        if index == .HUE || index == .HUE_ZOOMED {
            if index == .HUE_ZOOMED {
                value.* = state.zoom_hue_center +
                    (amount - .5) * theme.hue_range_in_zoomed_slider;
            } else {
                value.* = theme.slider_hue_min + amount * (theme.slider_hue_max - theme.slider_hue_min);
            }
            set_current_color_hsv(
                state,
                .{value.*, state.current_hsv_color.y, state.current_hsv_color.z},
                update_zoom_hue = index != .HUE_ZOOMED,
            );
        } else if index == .SATURATION {
            value.* = amount;
            set_current_color_hsv(state, .{state.current_hsv_color.x, amount, state.current_hsv_color.z});
        } else if index == .LIGHTNESS {
            value.* = amount;
            set_current_color_hsv(state, .{state.current_hsv_color.x, state.current_hsv_color.y, amount});
        } else {
            value.* = amount;
            rgb := input_color;
            if index == .RED rgb.x = amount;
            if index == .GREEN rgb.y = amount;
            if index == .BLUE rgb.z = amount;
            set_current_color_rgb(
                state,
                theme,
                rgb,
                maintain_h = state.current_hsv_color.x,
            );
        }
        changed = before != value.*;
    }

    color_slider_draw_gradient(rect, index, input_color, alpha, theme, state);
    marker_x := rect.x + rect.w * value.*;
    marker := get_rect(marker_x - rect.h * .04, rect.y, rect.h * .08, rect.h);
    marker_color := lerp(theme.background.frame_color, .{1, 1, 1, alpha}, dragging_t);
    rounded_rectangle(marker, theme.stashed_colors_shape, marker_color, marker_color);
    return changed;
}

#scope_module;

draw_color_disc :: (r: Rect, alpha: float, theme: *Color_Picker_Theme, state: *Color_Picker_State) {
    draw_procs.set_shader_for_color(false);
    center := Vector2.{r.x + r.w * .5, r.y + r.h * .5};
    radius := min(r.w, r.h) * .5;
    segment_count :: 48;
    hue := state.current_hsv_color.x;
    center_hsv := make_hsv(state, hue, .{0, 0, 0});
    center_rgb := hsv_to_rgb(center_hsv);
    center_color := Vector4.{center_rgb.x, center_rgb.y, center_rgb.z, alpha};
    for segment: 0..segment_count - 1 {
        angle0 := cast(float64) TAU * cast(float64) segment / segment_count;
        angle1 := cast(float64) TAU * cast(float64) (segment + 1) / segment_count;
        x0 := cast(float) cos(angle0);
        y0 := cast(float) sin(angle0);
        x1 := cast(float) cos(angle1);
        y1 := cast(float) sin(angle1);
        if GETRECT_LEFT_HANDED {
            y0 = -y0;
            y1 = -y1;
        }
        hsv0 := make_hsv(state, hue, .{x0, y0, 0});
        hsv1 := make_hsv(state, hue, .{x1, y1, 0});
        rgb0 := hsv_to_rgb(hsv0);
        rgb1 := hsv_to_rgb(hsv1);
        point0 := Vector2.{center.x + x0 * radius, center.y + y0 * radius};
        point1 := Vector2.{center.x + x1 * radius, center.y + y1 * radius};
        ui_triangle(
            .{center.x, center.y, 0},
            .{point0.x, point0.y, 0},
            .{point1.x, point1.y, 0},
            c0 = center_color,
            c1 = .{rgb0.x, rgb0.y, rgb0.z, alpha},
            c2 = .{rgb1.x, rgb1.y, rgb1.z, alpha},
        );
    }
    marker := get_rect(
        center.x + state.disc_point.x * radius - r.w * .02,
        center.y + state.disc_point.y * radius - r.h * .02,
        r.w * .04,
        r.h * .04,
    );
    draw_rect(marker, .{1, 1, 1, alpha});
}

#scope_export;

color_rectangle :: (
    r: Rect,
    input_color: Vector3,
    value_x: *float,
    value_y: *float,
    dragging: *bool,
    dragging_t: float,
    alpha: float,
    theme: *Color_Picker_Theme,
    state: *Color_Picker_State
) -> changed: bool {
    changed: bool;
    if !value_x || !value_y || !dragging || !theme || !state return false;
    if state.hsv_picker_in_rectangle_mode {
        if is_inside(mouse_x_float, mouse_y_float, r) && button_has(mouse_button_left_state, .START) {
            dragging.* = true;
            active_widget_add(*state.widget, true);
        }
        if dragging.* && button_has(mouse_button_left_state, .DOWN) && r.w > 0 && r.h > 0 {
            x := max(0.0, min(1.0, (mouse_x_float - r.x) / r.w));
            y := max(0.0, min(1.0, (mouse_y_float - r.y) / r.h));
            #if GETRECT_LEFT_HANDED {
                y = 1 - y;
            }
            changed = value_x.* != x || value_y.* != y;
            value_x.* = x;
            value_y.* = y;
            state.current_hsv_color = make_hsv(state, state.current_hsv_color.x, .{x * 2 - 1, y * 2 - 1, 0});
            state.disc_point = .{x * 2 - 1, y * 2 - 1};
            state.current_rgb_color = hsv_to_rgb(state.current_hsv_color);
        }
        draw_hsv_rectangle(r, alpha, theme, state);
    } else {
        center := Vector2.{r.x + r.w * .5, r.y + r.h * .5};
        radius := min(r.w, r.h) * .5;
        dx := (mouse_x_float - center.x) / max(radius, EPSILON);
        dy := (mouse_y_float - center.y) / max(radius, EPSILON);
        #if GETRECT_LEFT_HANDED {
            dy = -dy;
        }
        inside_disc := dx * dx + dy * dy <= 1;
        if inside_disc && button_has(mouse_button_left_state, .START) {
            dragging.* = true;
            active_widget_add(*state.widget, true);
        }
        if dragging.* && button_has(mouse_button_left_state, .DOWN) && radius > 0 {
            distance := cast(float) sqrt(cast(float64) (dx * dx + dy * dy));
            if distance > 1 {
                dx /= distance;
                dy /= distance;
            }
            hsv := make_hsv(state, state.current_hsv_color.x, .{dx, dy, 0});
            changed = value_x.* != hsv.y || value_y.* != hsv.z;
            value_x.* = hsv.y;
            value_y.* = hsv.z;
            state.current_hsv_color = hsv;
            state.disc_point = .{dx, dy};
            state.current_rgb_color = hsv_to_rgb(hsv);
        }
        draw_color_disc(r, alpha, theme, state);
    }
    return changed;
}

#scope_module;

draw_hsv_rectangle :: (r: Rect, alpha: float, theme: *Color_Picker_Theme, state: *Color_Picker_State) {
    draw_procs.set_shader_for_color(false);
    hue_color := hsv_to_rgb(Vector3.{state.current_hsv_color.x, 1, 1});
    bottom_left := Vector2.{r.x, r.y};
    bottom_right := Vector2.{r.x + r.w, r.y};
    top_right := Vector2.{r.x + r.w, r.y + r.h};
    top_left := Vector2.{r.x, r.y + r.h};
    black := Vector4.{0, 0, 0, alpha};
    white := Vector4.{1, 1, 1, alpha};
    saturated := Vector4.{hue_color.x, hue_color.y, hue_color.z, alpha};
    if GETRECT_LEFT_HANDED {
        top_left.y = r.y;
        top_right.y = r.y;
        bottom_left.y = r.y + r.h;
        bottom_right.y = r.y + r.h;
    }
    ui_triangle(
        .{bottom_left.x, bottom_left.y, 0},
        .{bottom_right.x, bottom_right.y, 0},
        .{top_right.x, top_right.y, 0},
        c0 = black,
        c1 = black,
        c2 = saturated,
    );
    ui_triangle(
        .{bottom_left.x, bottom_left.y, 0},
        .{top_right.x, top_right.y, 0},
        .{top_left.x, top_left.y, 0},
        c0 = black,
        c1 = saturated,
        c2 = white,
    );
    marker_y := state.current_hsv_color.z;
    #if GETRECT_LEFT_HANDED {
        marker_y = 1 - marker_y;
    }
    marker := get_rect(
        r.x + r.w * state.current_hsv_color.y - r.w * .02,
        r.y + r.h * marker_y - r.h * .02,
        r.w * .04,
        r.h * .04,
    );
    draw_rect(marker, .{1, 1, 1, alpha});
}

#scope_export;

toggle_rectangle_picker_mode :: (state: *Color_Picker_State) {
    if !state return;
    state.hsv_picker_in_rectangle_mode = !state.hsv_picker_in_rectangle_mode;
}

draw_hsv_sliders :: (area: Rect, theme: *Color_Picker_Theme, state: *Color_Picker_State) {
    row_height := area.h / 4;
    row, rest := cut_top(area, row_height);
    color_slider(row, .HUE, state.current_rgb_color, *state.current_hsv_color.x, *state.dragging_in_h, state.dragging_in_h_t, 1, theme, state);
    row, rest = cut_top(rest, row_height);
    color_slider(row, .HUE_ZOOMED, state.current_rgb_color, *state.current_hsv_color.x, *state.dragging_in_h_zoom, state.dragging_in_h_zoom_t, 1, theme, state);
    row, rest = cut_top(rest, row_height);
    color_slider(row, .SATURATION, state.current_rgb_color, *state.current_hsv_color.y, *state.dragging_in_s, state.dragging_in_s_t, 1, theme, state);
    row, _ = cut_top(rest, row_height);
    color_slider(row, .LIGHTNESS, state.current_rgb_color, *state.current_hsv_color.z, *state.dragging_in_l, state.dragging_in_l_t, 1, theme, state);
}

draw_rgb_sliders :: (area: Rect, theme: *Color_Picker_Theme, state: *Color_Picker_State) {
    row_height := area.h / 3;
    row, rest := cut_top(area, row_height);
    color_slider(row, .RED, state.current_rgb_color, *state.current_rgb_color.x, *state.dragging_in_r, state.dragging_in_r_t, 1, theme, state);
    row, rest = cut_top(rest, row_height);
    color_slider(row, .GREEN, state.current_rgb_color, *state.current_rgb_color.y, *state.dragging_in_g, state.dragging_in_g_t, 1, theme, state);
    row, _ = cut_top(rest, row_height);
    color_slider(row, .BLUE, state.current_rgb_color, *state.current_rgb_color.z, *state.dragging_in_b, state.dragging_in_b_t, 1, theme, state);
}

draw_type_ins :: (area: Rect, theme: *Color_Picker_Theme, state: *Color_Picker_State) {
    row_height := area.h / 3;
    row, rest := cut_top(area, row_height);
    for 0..2 {
        channel_index := cast(s32) it;
        channel_value := ifx channel_index == 0 then state.current_rgb_color.x else
            ifx channel_index == 1 then state.current_rgb_color.y else state.current_rgb_color.z;
        byte_value := cast(s32) to_u8(channel_value);
        label_rect, input_rect := cut_left(row, row.w * .28);
        channel_name := ifx channel_index == 0 then "R" else
            ifx channel_index == 1 then "G" else "B";
        label(label_rect, channel_name, *theme.type_ins_label_theme);
        changed := number_input(
            input_rect,
            tprint("%", byte_value),
            *byte_value,
            0,
            255,
            *theme.type_ins_input_theme,
            identifier = 20 + channel_index,
        );
        if changed {
            component := cast(float) byte_value / 255;
            if channel_index == 0 state.current_rgb_color.x = component;
            if channel_index == 1 state.current_rgb_color.y = component;
            if channel_index == 2 state.current_rgb_color.z = component;
            set_current_color_rgb(
                state,
                theme,
                state.current_rgb_color,
                maintain_h = state.current_hsv_color.x,
            );
        }
        if channel_index < 2 {
            row, rest = cut_top(rest, row_height);
        }
    }
}

toggle_circle_picker_mode :: (state: *Color_Picker_State) {
    if !state return;
    state.circle_picker_in_warped_mode = !state.circle_picker_in_warped_mode;
}

draw_hsv_circle :: (r: Rect, theme: *Color_Picker_Theme, state: *Color_Picker_State, circle_r0: float, circle_r1: float) {
    draw_procs.set_shader_for_color(false);
    center := Vector2.{r.x + r.w * .5, r.y + r.h * .5};
    segment_count :: 48;
    index: s32 = 0;
    while index < segment_count {
        a0 := cast(float64) TAU * cast(float64) index / segment_count;
        a1 := cast(float64) TAU * cast(float64) (index + 1) / segment_count;
        hue := cast(float) index * 360 / segment_count;
        color := hsv_to_rgb(Vector3.{hue, 1, 1});
        inner0 := Vector2.{center.x + cast(float) cos(a0) * circle_r0, center.y + cast(float) sin(a0) * circle_r0};
        outer0 := Vector2.{center.x + cast(float) cos(a0) * circle_r1, center.y + cast(float) sin(a0) * circle_r1};
        outer1 := Vector2.{center.x + cast(float) cos(a1) * circle_r1, center.y + cast(float) sin(a1) * circle_r1};
        inner1 := Vector2.{center.x + cast(float) cos(a1) * circle_r0, center.y + cast(float) sin(a1) * circle_r0};
        ui_quad(inner0, outer0, outer1, inner1, .{color.x, color.y, color.z, 1});
        index += 1;
    }
    marker_pos := Vector2.{
        center.x + state.ring_point.x * (circle_r0 + circle_r1) * .5,
        center.y + state.ring_point.y * (circle_r0 + circle_r1) * .5,
    };
    draw_2d_dragging_marker(marker_pos, r.w * .04, state.dragging_in_ring_t);
}

update_ring_point :: (state: *Color_Picker_State, center: Vector2, r0: float, r1: float) {
    if !state return;
    dx := mouse_x_float - center.x;
    dy := mouse_y_float - center.y;
    radius := cast(float) sqrt(cast(float64) (dx * dx + dy * dy));
    if radius < r0 || radius > r1 return;
    if radius > 0 state.ring_point = .{dx / radius, dy / radius};
    hue := cast(float) atan2(cast(float64) dy, cast(float64) dx) * 360 / TAU;
    if hue < 0 hue += 360;
    set_current_color_hsv(state, .{hue, state.current_hsv_color.y, state.current_hsv_color.z});
}

make_hsv :: (state: *Color_Picker_State, h: float, p: Vector3) -> Vector3 {
    if state && state.circle_picker_in_warped_mode {
        return make_hsv_warp_from_disc_point(h, p.x, p.y);
    }
    return make_hsv_warp_from_square_point(h, (p.x + 1) * .5, (p.y + 1) * .5);
}

update_disc_point :: (state: *Color_Picker_State, center: Vector2, radius: float) {
    if !state || radius <= 0 return;
    x := (mouse_x_float - center.x) / radius;
    y := (mouse_y_float - center.y) / radius;
    distance := cast(float) sqrt(cast(float64) (x * x + y * y));
    if distance > 1 {
        x /= distance;
        y /= distance;
    }
    state.disc_point = .{x, y};
    state.current_hsv_color = make_hsv(state, state.current_hsv_color.x, .{x, y, 0});
    state.current_rgb_color = hsv_to_rgb(state.current_hsv_color);
}

stash_color :: (using state: *Color_Picker_State, color: Vector3) {
    if !state return;
    array_add(*stashed_colors, color);
    if stashed_colors.count > MAX_STASHED_COLORS {
        array_ordered_remove_by_index(*stashed_colors, 0);
    }
}

update_animation_values :: (using state: *Color_Picker_State, dt: float) {
    if !state return;
    ring_t := ifx dragging_in_ring then 1.0 else 0.0;
    disc_t := ifx dragging_in_disc then 1.0 else 0.0;
    dragging_in_ring_t = move_toward(dragging_in_ring_t, ring_t, dt * 8, dt * 8);
    dragging_in_disc_t = move_toward(dragging_in_disc_t, disc_t, dt * 8, dt * 8);
}

draw_mode_switch_buttons :: (state: *Color_Picker_State, theme: *Color_Picker_Theme, hash: u64, loc: Source_Code_Location, area: Rect) {
    button_width := area.w / 4;
    modes := Color_Pick_Mode.[.HSV_CIRCLE, .HSV_SLIDERS, .RGB_SLIDERS, .TYPE_INS];
    names := string.["Circle", "HSV", "RGB", "RGB #"];
    mode_rect := area;
    for modes {
        mode_rect.w = button_width;
        mode_rect.x = area.x + button_width * it_index;
        selected := state.color_pick_mode == it;
        text := ifx selected then tprint("[%]", names[it_index]) else names[it_index];
        pressed, _, _ := button(
            mode_rect,
            text,
            *theme.mode_switch_button_theme,
            child_widget_identifier(hash, it_index),
            loc,
        );
        if pressed state.color_pick_mode = it;
    }
}

get_color_watch_colors :: (theme: *Color_Picker_Theme, rgb: Vector3) -> (rgba: Vector4, over: Vector4, pressed: Vector4, text: Vector4) {
    rgba: Vector4 = .{rgb.x, rgb.y, rgb.z, 1};
    // Hover and press retain the selected color while following the theme.
    over := lerp(rgba, theme.apply_and_revert_button_theme.surface_color_over, .2);
    pressed := lerp(rgba, theme.apply_and_revert_button_theme.surface_color_down, .2);
    luminance := .2126 * rgb.x + .7152 * rgb.y + .0722 * rgb.z;
    text := ifx luminance > .5 then Vector4.{0, 0, 0, 1} else Vector4.{1, 1, 1, 1};
    return rgba, over, pressed, text;
}

EPSILON :: .0001;

#scope_module;

color_slider_draw_gradient :: (
    rect: Rect,
    index: Slider_Index,
    input_color: Vector3,
    alpha: float,
    theme: *Color_Picker_Theme,
    state: *Color_Picker_State
) {
    segment_count :: 32;
    for segment: 0..segment_count - 1 {
        amount0 := cast(float) segment / segment_count;
        amount1 := cast(float) (segment + 1) / segment_count;
        color0 := input_color;
        color1 := input_color;
        if index == .HUE {
            color0 = hsv_to_rgb(Vector3.{theme.slider_hue_min + amount0 * (theme.slider_hue_max - theme.slider_hue_min), 1, 1});
            color1 = hsv_to_rgb(Vector3.{theme.slider_hue_min + amount1 * (theme.slider_hue_max - theme.slider_hue_min), 1, 1});
        } else if index == .HUE_ZOOMED {
            color0 = hsv_to_rgb(Vector3.{state.zoom_hue_center + (amount0 - .5) * theme.hue_range_in_zoomed_slider, 1, 1});
            color1 = hsv_to_rgb(Vector3.{state.zoom_hue_center + (amount1 - .5) * theme.hue_range_in_zoomed_slider, 1, 1});
        } else if index == .SATURATION {
            color0 = hsv_to_rgb(Vector3.{state.current_hsv_color.x, amount0, state.current_hsv_color.z});
            color1 = hsv_to_rgb(Vector3.{state.current_hsv_color.x, amount1, state.current_hsv_color.z});
        } else if index == .LIGHTNESS {
            color0 = hsv_to_rgb(Vector3.{state.current_hsv_color.x, state.current_hsv_color.y, amount0});
            color1 = hsv_to_rgb(Vector3.{state.current_hsv_color.x, state.current_hsv_color.y, amount1});
        } else if index == .RED {
            color0.x = amount0;
            color1.x = amount1;
        } else if index == .GREEN {
            color0.y = amount0;
            color1.y = amount1;
        } else if index == .BLUE {
            color0.z = amount0;
            color1.z = amount1;
        }
        x0 := rect.x + rect.w * amount0;
        x1 := rect.x + rect.w * amount1;
        draw_rect(
            .{x0, rect.y, x1 - x0, rect.h},
            .{
                (color0.x + color1.x) * .5,
                (color0.y + color1.y) * .5,
                (color0.z + color1.z) * .5,
                alpha
            },
        );
    }
    rounded_rectangle(rect, theme.background.shape, .{0, 0, 0, 0}, theme.background.frame_color);
}

#scope_export;

parse_hex :: (s: string) -> (u32, bool) {
    digits := s;
    if digits.count > 0 && digits[0] == #char "#" {
        digits.data += 1;
        digits.count -= 1;
    }
    if digits.count != 6 && digits.count != 8 return 0, false;
    value: u32 = 0;
    for digits {
        c := it;
        nibble: u32;
        if c >= #char "0" && c <= #char "9" {
            nibble = cast(u32) (c - #char "0");
        } else if c >= #char "a" && c <= #char "f" {
            nibble = cast(u32) (c - #char "a" + 10);
        } else if c >= #char "A" && c <= #char "F" {
            nibble = cast(u32) (c - #char "A" + 10);
        } else {
            return 0, false;
        }
        value = (value << 4) | nibble;
    }
    return value, true;
}

draw_2d_dragging_marker :: (pos: Vector2, w: float, dragging_t: float) {
    radius := w * (.5 + dragging_t * .25);
    color := Vector4.{1, 1, 1, .7 + dragging_t * .3};
    marker := get_rect(pos.x - radius, pos.y - radius, radius * 2, radius * 2);
    shape: Rectangle_Shape;
    shape.roundedness_type = .RELATIVE_TO_HEIGHT;
    shape.roundedness = 1;
    rounded_rectangle(marker, shape, color, .{0, 0, 0, 1}, 1);
}

draw_bordered_triangle :: (
    apex: Vector2,
    apex_height: float,
    base_halfwidth: float,
    triangle_border_width: float,
    dir: Vector2,
    color: Vector4,
    border_color: Vector4
) {
    direction_length := cast(float) sqrt(cast(float64) (dir.x * dir.x + dir.y * dir.y));
    if direction_length <= EPSILON return;
    direction := Vector2.{dir.x / direction_length, dir.y / direction_length};
    perpendicular := Vector2.{-direction.y, direction.x};
    base := Vector2.{apex.x - direction.x * apex_height, apex.y - direction.y * apex_height};
    left := Vector2.{base.x - perpendicular.x * base_halfwidth, base.y - perpendicular.y * base_halfwidth};
    right := Vector2.{base.x + perpendicular.x * base_halfwidth, base.y + perpendicular.y * base_halfwidth};
    draw_procs.set_shader_for_color(true);
    ui_triangle(
        .{apex.x, apex.y, 0},
        .{left.x, left.y, 0},
        .{right.x, right.y, 0},
        color,
        color,
        color,
    );
    draw_resize_line(apex, left, triangle_border_width, border_color);
    draw_resize_line(left, right, triangle_border_width, border_color);
    draw_resize_line(right, apex, triangle_border_width, border_color);
}

map :: (p: float, ss: float, se: float, ds: float, de: float) -> float {
    if abs(se - ss) <= EPSILON return ds;
    return ds + (p - ss) * (de - ds) / (se - ss);
}

shade :: (_pos: Vector2, dir: float) -> float {
    cosine := cast(float) cos(cast(float64) dir);
    sine := cast(float) sin(cast(float64) dir);
    return max(0.0, min(1.0, .5 + (_pos.x * cosine + _pos.y * sine) * .5));
}

make_hsv_warp_from_square_point :: (h: float, x: float, y: float) -> Vector3 {
    return .{h, max(0.0, min(1.0, x)), max(0.0, min(1.0, y))};
}

make_hsv_warp_from_disc_point :: (h: float, x: float, y: float) -> Vector3 {
    radius := min(1.0, cast(float) sqrt(cast(float64) (x * x + y * y)));
    return .{h, radius, max(0.0, min(1.0, (y + 1) * .5))};
}

image_quad_centered_at :: (pos: Vector2, w: float, h: float, color: Vector4) {
    p0 := Vector2.{pos.x - w * .5, pos.y - h * .5};
    p1 := Vector2.{pos.x + w * .5, pos.y - h * .5};
    p2 := Vector2.{pos.x + w * .5, pos.y + h * .5};
    p3 := Vector2.{pos.x - w * .5, pos.y + h * .5};
    ui_quad(p0, p1, p2, p3, color);
}

get_triangle_vertices :: (r: Rect, circle_r0: float) -> (Vector2, Vector2, Vector2) {
    // Inscribe an upright equilateral triangle in the hue circle.
    center_x := r.x + r.w * .5;
    center_y := r.y + r.h * .5;
    half_height := circle_r0 * .5;
    half_width := circle_r0 * .8660254037844386;
    #if GETRECT_LEFT_HANDED {
        return .{center_x, center_y - circle_r0},
            .{center_x + half_width, center_y + half_height},
            .{center_x - half_width, center_y + half_height};
    } else {
        return .{center_x, center_y + circle_r0},
            .{center_x + half_width, center_y - half_height},
            .{center_x - half_width, center_y - half_height};
    }
}

circle_stretch :: (x: float, y: float) -> Vector3 {
    // Preserve hue and radial saturation under the square-to-disc warp.
    return .{x, y, cast(float) sqrt(cast(float64) (x * x + y * y))};
}

get_inscribed_square_intersector_length :: (x: float, y: float) -> float {
    x = abs(x);
    y = abs(y);
    if x <= EPSILON && y <= EPSILON return 1;
    return 1 / max(x, y);
}

get_mickey_mouse_ears :: () -> (center_white: Vector2, center_saturated: Vector2, radius: float) {
    return .{0, 0}, .{.5, 0}, .5;
}

animate :: (f: *float, condition: bool, dt: float, up_rate: float, down_rate: float) {
    if !f return;
    f.* = move_toward(f.*, ifx condition then 1 else 0, dt * up_rate, dt * down_rate);
}

to_u8 :: (f: float) -> u8 {
    return cast(u8) floor(max(0.0, min(255.0, f * 255.0)) + .5);
}

color_picker_deactivate :: (widget: *Active_Widget) {
    state := cast(*Color_Picker_State) widget;
    state.dragging_in_ring = false;
    state.dragging_in_disc = false;
    state.dragging_in_h = false;
    state.dragging_in_h_zoom = false;
    state.dragging_in_s = false;
    state.dragging_in_l = false;
    state.dragging_in_r = false;
    state.dragging_in_g = false;
    state.dragging_in_b = false;
    state.dragging_in_hsv_rectangle = false;
    active_widget_remove(widget);
}
