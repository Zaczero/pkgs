#scope_export;

move_toward :: (a: float, b: float, amount_increasing: float, amount_decreasing := -1.0) -> float {
    if amount_decreasing < 0 amount_decreasing = amount_increasing;
    amount := ifx b >= a then amount_increasing else amount_decreasing;
    if b > a return min(b, a + amount);
    return max(b, a - amount);
}

move_toward :: (a_pointer: *float, target: float, dt: float, rate_up: float, rate_down: float = -1.0) {
    if !a_pointer return;
    if rate_down < 0 rate_down = rate_up;
    rate := ifx target >= a_pointer.* then rate_up else rate_down;
    a_pointer.* = move_toward(a_pointer.*, target, dt * rate, dt * rate);
}

get_float_parameter :: (
    r: Rect,
    type: Size_Computation,
    local: float,
    global: float,
    override: float = FLOAT32_INFINITY
) -> float {
    if override != FLOAT32_INFINITY return override;
    if type == .RELATIVE_TO_HEIGHT return local * r.h;
    if type == .RELATIVE_TO_WIDTH return local * r.w;
    if type == .ABSOLUTE_FROM_GLOBAL return global;
    return local;
}

get_roundedness_for_rect :: (
    r: Rect,
    type: Size_Computation,
    roundedness: float,
    global_value: float,
    limit := 0.5
) -> float {
    value := get_float_parameter(r, type, roundedness, global_value);
    return floor(max(0.0, min(value, min(r.w, r.h) * limit)) + .5);
}

#scope_file;

draw_solid_rect :: (r: Rect, color: Vector4) {
    if r.w <= 0 || r.h <= 0 return;
    p0, p1, p2, p3 := get_quad(r);
    ui_quad(p0, p1, p2, p3, color);
}

draw_rounded_corner :: (
    center: Vector2,
    radius: float,
    start_angle: float,
    corner_is_rounded: bool,
    color: Vector4,
    segments: s32
) {
    if radius <= 0 return;
    if !corner_is_rounded {
        draw_solid_rect(.{center.x - radius, center.y - radius, radius * 2, radius * 2}, color);
        return;
    }

    angle_span := PI * .5;
    steps := max(1, segments);
    for index: 0..steps - 1 {
        a0 := start_angle + angle_span * cast(float) index / cast(float) steps;
        a1 := start_angle + angle_span * cast(float) (index + 1) / cast(float) steps;
        p0 := Vector3.{center.x, center.y, 0};
        p1 := Vector3.{
            center.x + cast(float) cos(cast(float64) a0) * radius,
            center.y + cast(float) sin(cast(float64) a0) * radius,
            0
        };
        p2 := Vector3.{
            center.x + cast(float) cos(cast(float64) a1) * radius,
            center.y + cast(float) sin(cast(float64) a1) * radius,
            0
        };
        ui_triangle(p0, p1, p2, color, color, color);
    }
}

draw_solid_rounded_rect :: (r: Rect, radius: float, flags: Rectangle_Shape.Rounding_Flags, color: Vector4, segments: s32) {
    if radius <= 0 {
        draw_solid_rect(r, color);
        return;
    }

    draw_solid_rect(.{r.x + radius, r.y, r.w - 2 * radius, r.h}, color);
    draw_solid_rect(.{r.x, r.y + radius, radius, r.h - 2 * radius}, color);
    draw_solid_rect(.{r.x + r.w - radius, r.y + radius, radius, r.h - 2 * radius}, color);

    left_low_flag := ifx GETRECT_LEFT_HANDED
        then Rectangle_Shape.Rounding_Flags.NORTHWEST
        else Rectangle_Shape.Rounding_Flags.SOUTHWEST;
    right_low_flag := ifx GETRECT_LEFT_HANDED
        then Rectangle_Shape.Rounding_Flags.NORTHEAST
        else Rectangle_Shape.Rounding_Flags.SOUTHEAST;
    left_high_flag := ifx GETRECT_LEFT_HANDED
        then Rectangle_Shape.Rounding_Flags.SOUTHWEST
        else Rectangle_Shape.Rounding_Flags.NORTHWEST;
    right_high_flag := ifx GETRECT_LEFT_HANDED
        then Rectangle_Shape.Rounding_Flags.SOUTHEAST
        else Rectangle_Shape.Rounding_Flags.NORTHEAST;

    draw_rounded_corner(.{r.x + radius, r.y + radius}, radius, PI, (flags & left_low_flag) != 0, color, segments);
    draw_rounded_corner(.{r.x + r.w - radius, r.y + radius}, radius, PI * 1.5, (flags & right_low_flag) != 0, color, segments);
    draw_rounded_corner(.{r.x + r.w - radius, r.y + r.h - radius}, radius, 0, (flags & right_high_flag) != 0, color, segments);
    draw_rounded_corner(.{r.x + radius, r.y + r.h - radius}, radius, PI * .5, (flags & left_high_flag) != 0, color, segments);
}

#scope_export;

rounded_rectangle :: (
    r: Rect,
    shape: Rectangle_Shape,
    color: Vector4,
    frame_color: Vector4,
    frame_thickness_override := FLOAT32_INFINITY
) -> (frame_pixels: float, actual_roundedness: float) {
    frame_pixels, actual_roundedness: float;
    actual_roundedness = get_roundedness_for_rect(
        r,
        shape.roundedness_type,
        shape.roundedness,
        global_rounding_radius_in_pixels,
    );
    frame_pixels = get_float_parameter(
        r,
        shape.frame_thickness_type,
        shape.frame_thickness,
        global_frame_thickness_in_pixels,
        frame_thickness_override,
    );
    frame_pixels = max(0.0, min(frame_pixels, min(r.w, r.h) * .5));
    if frame_pixels > 0 && frame_pixels < 1 frame_pixels = 1;

    segments := max(1, cast(s32) ceil(
        actual_roundedness * PI * .5 /
        max(1.0, shape.pixels_per_edge_segment)
    ));
    draw_procs.set_shader_for_color(true);
    draw_solid_rounded_rect(r, actual_roundedness, shape.rounding_flags, frame_color, segments);
    if frame_pixels < min(r.w, r.h) * .5 {
        inner := shrink(r, frame_pixels);
        inner_radius := max(0.0, actual_roundedness - frame_pixels);
        draw_solid_rounded_rect(inner, inner_radius, shape.rounding_flags, color, segments);
    }
    return frame_pixels, actual_roundedness;
}

update_action_durations :: (state: *Button_State, theme: *Button_Theme, begin: bool, dt: float) -> (pressed_flash_factor: float) {
    pressed_flash_factor: float;
    if begin {
        state.action_duration = 0;
        state.action_duration_2 = 0;
    } else {
        if state.action_duration >= 0 state.action_duration += dt;
        if state.action_duration_2 >= 0 state.action_duration_2 += dt;
    }

    if theme.press_duration > 0 && state.action_duration >= 0 {
        pressed_flash_factor = max(0.0, 1.0 - state.action_duration / theme.press_duration);
        if pressed_flash_factor == 0 state.action_duration = -1;
    }
    if state.action_duration_2 < 0 return pressed_flash_factor;
    if theme.press_duration > 0 {
        state.pressed_factor = max(0.0, 1.0 - state.action_duration_2 / theme.press_duration);
        if state.pressed_factor == 0 state.action_duration_2 = -1;
    }
    return pressed_flash_factor;
}

update_production_value_button :: (
    r: Rect,
    changed: bool,
    state: *Button_State,
    status: Status_Flags,
    theme: *Button_Theme
) {
    state.rect = r;
    state.status = status;
    if changed update_action_durations(state, theme, true, 0);
    update_over_state(state, theme, status, current_dt);
}

update_over_state :: (state: *Button_State, theme: *Button_Theme, status: Status_Flags, dt: float) {
    if status & .OVER {
        state.over_duration += dt;
    } else {
        state.over_duration = 0;
    }
    update_action_durations(state, theme, false, dt);
    state.over_effect_t = move_toward(
        state.over_effect_t,
        ifx status & .OVER then 1 else 0,
        dt * theme.over_fade_in_speed,
        dt * theme.over_fade_out_speed,
    );
    state.down_effect_t = move_toward(
        state.down_effect_t,
        ifx status & .DOWN then 1 else 0,
        dt * theme.down_fade_in_speed,
        dt * theme.down_fade_out_speed,
    );
    state.over_factor = state.over_effect_t;
}

get_colors_and_thickness_for_button :: (
    theme: *Button_Theme,
    state: *Button_State
) -> (surface_color: Vector4, frame_color: Vector4, frame_thickness: float) {
    surface_color, frame_color: Vector4;
    frame_thickness: float;
    surface_color = lerp(theme.surface_color, theme.surface_color_over, state.over_effect_t);
    surface_color = lerp(surface_color, theme.surface_color_down, state.down_effect_t);
    surface_color = lerp(surface_color, theme.surface_color_flash, state.pressed_factor);
    frame_color = lerp(theme.frame_color, theme.frame_color_over, state.over_effect_t);
    frame_color = lerp(frame_color, theme.frame_color_down, state.down_effect_t);
    frame_color = lerp(frame_color, theme.frame_color_flash, state.pressed_factor);

    frame_thickness = theme.rectangle_shape.frame_thickness;
    if theme.enable_variable_frame_thickness {
        frame_thickness = lerp(
            frame_thickness,
            theme.frame_thickness_over,
            state.over_effect_t,
        );
        frame_thickness = lerp(frame_thickness, theme.frame_thickness_down, state.down_effect_t);
        frame_thickness = lerp(frame_thickness, theme.frame_thickness_flash, state.pressed_factor);
    }
    return surface_color, frame_color, frame_thickness;
}

core_draw_button_label :: (r: Rect, text: string, state: *Button_State, theme: *Button_Theme) {
    if !text || !theme.font return;
    label_rect := r;
    if state.down_effect_t != 0 {
        offset := theme.text_offset_down;
        pixels_per_em := cast(float) theme.font.character_height;
        label_rect.x += offset.x * pixels_per_em * state.down_effect_t;
        label_rect.y += offset.y * pixels_per_em * state.down_effect_t;
    }
    label(*label_rect, text, *theme.label_theme);
}

core_draw_button :: (
    r: Rect,
    text: string,
    state: *Button_State,
    status: Status_Flags,
    theme: *Button_Theme,
    texture: *Texture
) {
    if theme.draw_callback {
        theme.draw_callback(r, text, theme, texture, state);
        return;
    }

    surface_color, frame_color, frame_thickness := get_colors_and_thickness_for_button(theme, state);
    if !(theme.properties & .DO_NOT_DRAW) {
        frame_thickness_override := FLOAT32_INFINITY;
        if theme.enable_variable_frame_thickness {
            frame_thickness_override = get_float_parameter(
                r,
                theme.rectangle_shape.frame_thickness_type,
                frame_thickness,
                global_frame_thickness_in_pixels,
            );
        }
        frame_pixels, _ := rounded_rectangle(
            r,
            theme.rectangle_shape,
            surface_color,
            frame_color,
            frame_thickness_override,
        );
        state.frame_pixels = frame_pixels;
        if texture {
            draw_procs.set_shader_for_images(texture);
            p0, p1, p2, p3 := get_quad(r);
            ui_quad(p0, p1, p2, p3);
        } else {
            draw_procs.set_shader_for_color(true);
        }
        if text core_draw_button_label(r, text, state, theme);
    }
}

#scope_module;

button_proc :: (
    r: Rect,
    text: string,
    theme: *Button_Theme,
    state: *Button_State,
    owner_widget: *Active_Widget,
    texture: *Texture,
    disable_over: bool,
    disable_press: bool,
    draw := true
) -> (was_just_pressed: bool, was_just_released: bool) {
    was_just_pressed, was_just_released: bool;
    state.rect = r;
    status := get_status_flags(r, owner_widget);
    if disable_over status &= ~Status_Flags.OVER;
    if disable_press status &= ~Status_Flags.PRESSED;

    if status & .PRESSED {
        was_just_pressed = true;
        state.pressed = ifx theme.properties & .TOGGLE then !state.pressed else true;
        some_widget_received_left_mouse_button = true;
        active_widget_add(owner_widget, !(theme.properties & .TOGGLE));
        update_action_durations(state, theme, true, 0);
    }
    if active_widget == owner_widget && button_has(mouse_button_left_state, .END) {
        was_just_released = (status & .OVER) != 0;
        if !(theme.properties & .TOGGLE) state.pressed = false;
        active_widget_remove(owner_widget);
        update_action_durations(state, theme, true, 0);
    }

    state.status = status;
    update_over_state(state, theme, status, current_dt);
    if draw core_draw_button(r, text, state, status, theme, texture);
    return was_just_pressed, was_just_released;
}

button_state_deactivate :: (widget: *Active_Widget) {
    state := cast(*Button_State) widget;
    state.pressed = false;
    state.down_effect_t = 0;
}

#scope_export;

button :: (
    r: Rect,
    text: string,
    theme: *Button_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location,
    texture: *Texture = null,
    disable_over := false,
    disable_press := false
) -> (was_just_pressed: bool, state: *Button_State, was_just_released: bool) {
    if !theme theme = *default_overall_theme.button_theme;
    state, created := find_or_create_state(Button_State, get_hash(loc, identifier));
    if !state return false, null, false;
    defer stop_using_state(*state.widget);
    if created state.widget.deactivate_proc = button_state_deactivate;
    was_just_pressed, was_just_released := button_proc(
        r,
        text,
        theme,
        state,
        *state.widget,
        texture,
        disable_over,
        disable_press,
    );
    return was_just_pressed, state, was_just_released;
}
