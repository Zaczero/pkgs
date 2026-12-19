#scope_export;

slider :: (
    _r: Rect,
    value: *$T,
    min_value: T,
    max_value: T,
    spinbox_step: T,
    theme: *Slider_Theme,
    prefix := "",
    suffix := "",
    identifier: s64 = 0,
    loc := #caller_location
) -> bool {
    #assert (type_info(T).type == .INTEGER) || T == float || T == float64;
    if !value || !theme return false;

    state, created := find_or_create_state(Slider_State, get_hash(loc, identifier));
    assert(state != null, "could not allocate slider state.");
    defer stop_using_state(*state.widget);
    if created {
        state.widget.deactivate_proc = slider_deactivate;
        set_initial_value(state, value.*);
        state.value_type = type_info(T);
    }

    state.background.rect = _r;
    state.foreground.rect = _r;
    status := get_status_flags(_r, *state.widget);
    changed := false;

    if theme.text_editable && button_has(mouse_button_right_state, .START) &&
       is_inside(mouse_x_float, mouse_y_float, _r) {
        state.inputting_text = true;
        state.sliding = false;
    }
    if status & .PRESSED {
        state.sliding = true;
        state.sliding_is_relative = theme.sliding_is_relative || button_has(shift_key_state, .DOWN);
        state.sliding_t = 0;
        state.slowing_t = 0;
        set_initial_value(state, value.*);
        active_widget_add(*state.widget, true);
    }

    if state.sliding && button_has(mouse_button_left_state, .DOWN) {
        fraction := ifx _r.w > 0 then (mouse_x_float - _r.x) / _r.w else 0;
        fraction = max(0.0, min(1.0, fraction));
        next_value: T;
        if state.sliding_is_relative {
            delta := mouse_delta_x_float * theme.relative_slide_factor;
            if button_has(shift_key_state, .DOWN) {
                delta *= theme.relative_slide_factor_modified / max(.0001, theme.relative_slide_factor);
            }
            range := cast(float64) max_value - cast(float64) min_value;
            next_value = cast(T) (cast(float64) value.* + range * cast(float64) delta / max(1.0, cast(float64) _r.w));
        } else {
            next_value = slider_value_at_fraction(min_value, max_value, fraction);
        }
        set_and_maybe_clamp(
            next_value,
            value,
            min_value,
            max_value,
            true,
            true,
        );
        changed = value.* != get_initial_value(state, T);
        state.current_slide_setting = fraction;
        state.sliding_t = min(1.0, state.sliding_t + current_dt * 8);
    }

    if state.sliding && button_has(mouse_button_left_state, .END) {
        state.sliding = false;
        active_widget_remove(*state.widget);
    }

    if state.inputting_text {
        text_state := slider_text_state(state, get_hash(loc, identifier));
        display := slider_format_current_value(value.*, theme, state, prefix, suffix, .EDITING);
        input_action: Text_Input_Action;
        if !text_state.active input_action = .ACTIVATE;
        action, new_text := text_input_with_state(
            _r,
            display,
            *theme.text_input_theme,
            text_state,
            input_action,
            .{},
        );
        if action & (.TEXT_MODIFIED | .ENTERED) {
            if (type_info(T).type == .INTEGER) {
                success, parsed := theme.parse_text_int(new_text, theme, state);
                if success {
                    candidate := cast,no_check(T) parsed;
                    old_value := value.*;
                    set_and_maybe_clamp(
                        candidate,
                        value,
                        min_value,
                        max_value,
                        theme.clamp_text_input_low,
                        theme.clamp_text_input_high,
                    );
                    changed = old_value != value.*;
                }
            } else {
                success, parsed := theme.parse_text_float(new_text, theme, state);
                if success {
                    candidate := cast(T) parsed;
                    old_value := value.*;
                    set_and_maybe_clamp(
                        candidate,
                        value,
                        min_value,
                        max_value,
                        theme.clamp_text_input_low,
                        theme.clamp_text_input_high,
                    );
                    changed = old_value != value.*;
                }
            }
        }
        if action & (.ENTERED | .ESCAPED) state.inputting_text = false;
    }

    if theme.use_spinboxes {
        side := _r.h * theme.spinbox_button_width;
        left, rest := cut_right(_r, side * 2);
        up_rect, down_rect := cut_top(left, side);
        up, _, _ := button(up_rect, "+", *theme.spinbox_theme, identifier = identifier + 1, loc = loc);
        down, _, _ := button(down_rect, "-", *theme.spinbox_theme, identifier = identifier + 2, loc = loc);
        if up || down {
            delta := cast(float64) spinbox_step;
            next_value := slider_value_from_real(
                min_value,
                max_value,
                cast(float64) value.* + (ifx up then delta else -delta),
            );
            old_value := value.*;
            set_and_maybe_clamp(next_value, value, min_value, max_value, true, true);
            changed = changed || old_value != value.*;
        }
    }

    state.changed_this_frame = changed;
    state.background.status = status;
    state.foreground.status = status;
    if theme.draw_background {
        theme.draw_background(_r, theme, state);
    } else {
        slider_draw_background_default(_r, theme, state);
    }

    value_fraction := slider_value_fraction(value.*, min_value, max_value);
    state.current_slide_setting = value_fraction;
    foreground := _r;
    if theme.surface_style == .NUB {
        nub_width := get_float_parameter(
            _r,
            theme.nub_thickness_type,
            theme.nub_thickness,
            global_slider_nub_thickness_in_pixels,
        );
        foreground.x = _r.x + value_fraction * max(0.0, _r.w - nub_width);
        foreground.w = nub_width;
    } else {
        foreground.w = _r.w * value_fraction;
        if GETRECT_LEFT_HANDED {
            foreground.x = _r.x;
        }
    }

    if theme.draw_foreground {
        theme.draw_foreground(_r, foreground, theme, state);
    } else {
        slider_draw_foreground_default(_r, foreground, theme, state);
    }

    if !state.inputting_text {
        text := slider_format_current_value(value.*, theme, state, prefix, suffix, .DISPLAY);
        label(_r, text, *theme.foreground.label_theme);
    }
    return changed;
}

set_initial_value :: (state: *Slider_State, value: $T) {
    #if T == float {
        state.initial_value_float32 = value;
    } else #if T == float64 {
        state.initial_value_float64 = value;
    } else {
        state.initial_value_int = cast,no_check(int) value;
    }
}

get_initial_value :: (state: *Slider_State, $T: Type) -> T {
    #if T == float {
        return state.initial_value_float32;
    } else #if T == float64 {
        return state.initial_value_float64;
    } else {
        return cast,no_check(T) state.initial_value_int;
    }
}

set_and_maybe_clamp :: (
    new_value: $ValueType,
    pointer: *$T,
    min_value: T,
    max_value: T,
    clamp_low: bool,
    clamp_high: bool
) {
    if !pointer return;
    value := cast,no_check(T) new_value;
    if clamp_low && value < min_value value = min_value;
    if clamp_high && value > max_value value = max_value;
    pointer.* = value;
}

to_vec3 :: (v2: Vector2) -> Vector3 {
    return .{v2.x, v2.y, 0};
}

draw_arrow :: (state: *Button_State, p4: Vector3, p5: Vector3, p6: Vector3, theme: *Button_Theme) {
    color := theme.surface_color;
    if state.status & .OVER color = theme.surface_color_over;
    if state.status & .DOWN color = theme.surface_color_down;
    draw_procs.set_shader_for_color(false);
    ui_triangle(p4, p5, p6, color, color, color);
}

slider_draw_background_default :: (r: Rect, theme: *Slider_Theme, state: *Slider_State) {
    surface_color, frame_color, frame_thickness :=
        get_colors_and_thickness_for_button(*theme.background, *state.background);
    frame_thickness_override := FLOAT32_INFINITY;
    if theme.background.enable_variable_frame_thickness {
        frame_thickness_override = get_float_parameter(
            r,
            theme.background.rectangle_shape.frame_thickness_type,
            frame_thickness,
            global_frame_thickness_in_pixels,
        );
    }
    rounded_rectangle(
        r,
        theme.background.rectangle_shape,
        surface_color,
        frame_color,
        frame_thickness_override,
    );
}

slider_draw_foreground_default :: (
    r_background: Rect,
    r_foreground: Rect,
    theme: *Slider_Theme,
    state: *Slider_State
) {
    surface_color, frame_color, frame_thickness :=
        get_colors_and_thickness_for_button(*theme.foreground, *state.foreground);
    frame_thickness_override := FLOAT32_INFINITY;
    if theme.foreground.enable_variable_frame_thickness {
        frame_thickness_override = get_float_parameter(
            r_background,
            theme.foreground.rectangle_shape.frame_thickness_type,
            frame_thickness,
            global_frame_thickness_in_pixels,
        );
    }
    rounded_rectangle(
        r_foreground,
        theme.foreground.rectangle_shape,
        surface_color,
        frame_color,
        frame_thickness_override,
    );
}

slider_format_text_float_default :: (
    prefix: string,
    suffix: string,
    value: float64,
    theme: *Slider_Theme,
    state: *Slider_State,
    mode: Slider_Format_Text_Mode
) -> string {
    number := tprint("%", formatFloat(value, trailing_width = theme.decimals));
    if mode == .EDITING return number;
    return tprint("%1%2%3", prefix, number, suffix);
}

slider_format_text_int_default :: (
    prefix: string,
    suffix: string,
    value: s64,
    theme: *Slider_Theme,
    state: *Slider_State,
    mode: Slider_Format_Text_Mode
) -> string {
    number := tprint("%", value);
    if mode == .EDITING return number;
    return tprint("%1%2%3", prefix, number, suffix);
}

slider_parse_text_float_default :: (text: string, theme: *Slider_Theme, state: *Slider_State) -> (success: bool, value: float64) {
    value, success := String.string_to_float64_strict(text);
    return success, value;
}

slider_parse_text_int_default :: (text: string, theme: *Slider_Theme, state: *Slider_State) -> (success: bool, value: s64) {
    value, success, remainder := string_to_int(text, 10, s64);
    success = success && remainder.count == 0;
    return success, value;
}

#scope_module;

slider_format_current_value :: (value: $T, theme: *Slider_Theme, state: *Slider_State, prefix: string, suffix: string, mode: Slider_Format_Text_Mode) -> string {
    if (type_info(T).type == .INTEGER) {
        return theme.format_text_int(prefix, suffix, cast,no_check(s64) value, theme, state, mode);
    }
    return theme.format_text_float(prefix, suffix, cast(float64) value, theme, state, mode);
}

slider_value_at_fraction :: (minimum: $T, maximum: T, fraction: float) -> T {
    if fraction <= 0 return minimum;
    if fraction >= 1 return maximum;
    low := cast(float64) minimum;
    high := cast(float64) maximum;
    return slider_value_from_real(minimum, maximum, low + (high - low) * cast(float64) fraction);
}

slider_value_from_real :: (minimum: $T, maximum: T, value: float64) -> T {
    low := cast(float64) minimum;
    high := cast(float64) maximum;
    if value <= low return minimum;
    if value >= high return maximum;
    if (type_info(T).type == .INTEGER) value = floor(value + .5);
    return cast,no_check(T) value;
}

slider_value_fraction :: (value: $T, minimum: T, maximum: T) -> float {
    low := cast(float64) minimum;
    high := cast(float64) maximum;
    range := high - low;
    if range <= 0 return 0;
    return cast(float) max(0.0, min(1.0, (cast(float64) value - low) / range));
}

slider_deactivate :: (widget: *Active_Widget) {
    state := cast(*Slider_State) widget;
    state.sliding = false;
    state.inputting_text = false;
    active_widget_remove(widget);
}

slider_text_state :: (state: *Slider_State, slider_hash: u64) -> *Text_Input_State {
    hash := combine_hashes(slider_hash, 0x736c696465725f74);
    text_state, created := find_or_create_state(Text_Input_State, hash, start_using = false);
    assert(text_state != null, "could not allocate slider text-input state.");
    if !created return text_state;
    owner := text_input_owner(text_state);
    assert(owner != null, "could not allocate slider text-input ownership state.");
    if owner text_input_initialize_state(text_state, owner);
    text_state.widget.window = state.widget.window;
    return text_state;
}
