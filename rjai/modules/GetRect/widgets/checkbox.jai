#scope_export;

radio_button :: (
    r: Rect,
    text: string,
    current_value: *$Enum,
    button_value: Enum,
    theme: *Checkbox_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (changed: bool, checkbox_state: Checkbox_State) {
    selected := current_value.* == button_value;
    changed, checkbox_state := base_checkbox(r, text, selected, theme, identifier, loc);
    if changed current_value.* = button_value;
    return changed, checkbox_state;
}

radio_button :: (
    r: Rect,
    current_value: *$Enum,
    button_value: Enum,
    theme: *Checkbox_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (changed: bool, checkbox_state: Checkbox_State) {
    return radio_button(
        r,
        tprint("%", button_value),
        current_value,
        button_value,
        theme,
        identifier,
        loc,
    );
}

checkbox_flags :: (
    r: Rect,
    text: string,
    current_value: *$Enum,
    button_value: Enum,
    theme: *Checkbox_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (changed: bool, checkbox_state: Checkbox_State) {
    selected := (current_value.* & button_value) == button_value;
    changed, checkbox_state := base_checkbox(r, text, selected, theme, identifier, loc);
    if changed current_value.* ^= button_value;
    return changed, checkbox_state;
}

checkbox_flags :: (
    r: Rect,
    current_value: *$Enum,
    button_value: Enum,
    theme: *Checkbox_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (changed: bool, checkbox_state: Checkbox_State) {
    return checkbox_flags(
        r,
        tprint("%", button_value),
        current_value,
        button_value,
        theme,
        identifier,
        loc,
    );
}

base_checkbox :: (
    _r: Rect,
    text: string,
    selected: bool,
    theme: *Checkbox_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (changed: bool, checkbox_state: Checkbox_State) {
    changed: bool;
    checkbox_state: Checkbox_State;
    if !theme theme = *default_overall_theme.checkbox_theme;
    state, created := find_or_create_state(Checkbox_State, get_hash(loc, identifier));
    if !state return false, .{};
    defer stop_using_state(*state.widget);
    if created state.widget.deactivate_proc = checkbox_state_deactivate;

    side := min(_r.h, _r.w);
    checkbox_rect, text_rect := cut_left(_r, side, theme.alignment_pad_ems * side);
    was_just_pressed, _ := button_proc(
        checkbox_rect,
        "",
        *theme.button_theme,
        *state.base,
        *state.widget,
        null,
        false,
        false,
        false,
    );
    if was_just_pressed {
        changed = true;
        some_widget_received_left_mouse_button = true;
        update_action_durations(*state.base, *theme.button_theme, true, 0);
    }

    selected_target := ifx selected then 1.0 else 0.0;
    state.selected_t = move_toward(state.selected_t, selected_target, current_dt * 9, current_dt * 9);

    // Draw the check mark directly, without a bitmap.
    box_color := theme.surface_color;
    box_color = lerp(box_color, theme.surface_color_over, state.base.over_effect_t);
    box_color = lerp(box_color, theme.surface_color_down, state.base.down_effect_t);
    box_color = lerp(box_color, theme.button_color_selected, state.selected_t);
    draw_procs.set_shader_for_color(true);
    rounded_rectangle(
        checkbox_rect,
        theme.button_theme.rectangle_shape,
        box_color,
        theme.button_theme.frame_color,
    );

    if state.selected_t > 0 {
        margin := side * .24;
        stroke := max(1.0, side * .09);
        first_start := Vector2.{checkbox_rect.x + margin, checkbox_rect.y + side * .52};
        first_end := Vector2.{checkbox_rect.x + side * .43, checkbox_rect.y + margin};
        second_end := Vector2.{checkbox_rect.x + side - margin, checkbox_rect.y + side - margin};
        draw_check_stroke(first_start, first_end, stroke, theme.text_color_selected, GETRECT_LEFT_HANDED);
        draw_check_stroke(first_end, second_end, stroke, theme.text_color_selected, !GETRECT_LEFT_HANDED);
    }
    label(text_rect, text, *theme.button_theme.label_theme);

    state.base.rect = checkbox_rect;
    state.base.status = get_status_flags(checkbox_rect, *state.widget);
    checkbox_state = state.*;
    return changed, checkbox_state;
}

#scope_file;

draw_check_stroke :: (start: Vector2, end: Vector2, thickness: float, color: Vector4, reverse_winding: bool) {
    delta := Vector2.{end.x - start.x, end.y - start.y};
    length := cast(float) sqrt(cast(float64) (delta.x * delta.x + delta.y * delta.y));
    if length <= 0 return;
    nx := -delta.y / length * thickness * .5;
    ny := delta.x / length * thickness * .5;
    a := Vector2.{start.x + nx, start.y + ny};
    b := Vector2.{end.x + nx, end.y + ny};
    c := Vector2.{end.x - nx, end.y - ny};
    d := Vector2.{start.x - nx, start.y - ny};
    if reverse_winding {
        ui_quad(d, c, b, a, color);
    } else {
        ui_quad(a, b, c, d, color);
    }
}

checkbox_state_deactivate :: (widget: *Active_Widget) {
    state := cast(*Checkbox_State) widget;
    state.base.pressed = false;
    state.base.down_effect_t = 0;
}

#scope_export
checkbox :: (r: Rect, text: string, value: *bool, theme: *Checkbox_Theme = null,
    identifier: s64 = 0, loc := #caller_location) -> bool {
    if !value return false;
    changed, _ := base_checkbox(r, text, value.*, theme, identifier, loc);
    if changed value.* = !value.*;
    return changed;
}
