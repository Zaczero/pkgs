#scope_export;

slidable_region :: (
    r: Rect,
    theme: *Slidable_Region_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (
    state: *Slidable_Region_State,
    left_or_top_rect: Rect,
    right_or_bottom_rect: Rect,
    divider_rect: Rect
) {
    if !theme theme = *default_overall_theme.slidable_region_theme;
    hash := get_hash(loc, identifier);
    state, created := find_or_create_state(Slidable_Region_State, hash);
    assert(state != null, "could not allocate slidable-region state");
    if created {
        state.widget.deactivate_proc = slidable_region_deactivate;
        state.divider_t = -1;
    }

    state.theme = theme;
    left_or_top_rect, divider_rect, right_or_bottom_rect := compute_rects(
        r,
        state,
        get_float_parameter(
            r,
            theme.divider_thickness_type,
            theme.divider_thickness,
            global_divider_thickness_in_pixels,
        ),
    );
    state.left_or_top_rect = left_or_top_rect;
    state.right_or_bottom_rect = right_or_bottom_rect;
    state.divider_rect = divider_rect;

    first_color := theme.first_background.color;
    second_color := theme.second_background.color;
    rounded_rectangle(left_or_top_rect, theme.first_background.shape, first_color, theme.first_background.frame_color);
    rounded_rectangle(right_or_bottom_rect, theme.second_background.shape, second_color, theme.second_background.frame_color);
    push_scissor(left_or_top_rect);

    was_pressed, was_released := button_proc(
        divider_rect,
        "",
        *theme.divider_theme,
        *state.divider_state,
        *state.widget,
        null,
        false,
        false,
        false,
    );
    if was_pressed {
        state.dragging = true;
        active_widget_add(*state.widget, true);
    }
    if was_released || button_has(mouse_button_left_state, .END) state.dragging = false;
    if state.dragging && button_has(mouse_button_left_state, .DOWN) {
        slide_dimension := ifx theme.orientation == .HORIZONTAL then r.w else r.h;
        mouse_coordinate := ifx theme.orientation == .HORIZONTAL
            then mouse_x_float - r.x
            else ifx GETRECT_LEFT_HANDED
                then mouse_y_float - r.y
                else r.y + r.h - mouse_y_float;
        state.divider_t = ifx slide_dimension > 0
            then max(0.0, min(1.0, mouse_coordinate / slide_dimension))
            else 0;
        left_or_top_rect, divider_rect, right_or_bottom_rect = compute_rects(
            r,
            state,
            get_float_parameter(
                r,
                theme.divider_thickness_type,
                theme.divider_thickness,
                global_divider_thickness_in_pixels,
            ),
        );
        state.left_or_top_rect = left_or_top_rect;
        state.right_or_bottom_rect = right_or_bottom_rect;
        state.divider_rect = divider_rect;
    }

    return state, left_or_top_rect, right_or_bottom_rect, divider_rect;
}

switch_to_first_rect :: (state: *Slidable_Region_State) {
    if !state return;
    pop_scissor();
    push_scissor(state.left_or_top_rect);
}

switch_to_second_rect :: (state: *Slidable_Region_State) {
    if !state return;
    pop_scissor();
    push_scissor(state.right_or_bottom_rect);
}

switch_to_top_rect :: (state: *Slidable_Region_State) {
    switch_to_first_rect(state);
}

switch_to_bottom_rect :: (state: *Slidable_Region_State) {
    switch_to_second_rect(state);
}

switch_to_left_rect :: (state: *Slidable_Region_State) {
    switch_to_first_rect(state);
}

switch_to_right_rect :: (state: *Slidable_Region_State) {
    switch_to_second_rect(state);
}

finish :: (state: *Slidable_Region_State) {
    if !state return;
    pop_scissor();
    stop_using_state(*state.widget);
}

compute_rects :: (
    r: Rect,
    state: *Slidable_Region_State,
    divider_thickness_in_pixels: float
) -> (first: Rect, divider: Rect, second: Rect) {
    first, divider, second: Rect;
    theme := state.theme;
    if theme.orientation == .HORIZONTAL {
        thickness := min(r.w, max(0.0, divider_thickness_in_pixels));
        available := r.w - thickness;
        if state.divider_t < 0 {
            position := get_float_parameter(
                r,
                theme.initial_divider_position_type,
                theme.initial_divider_position,
                global_initial_divider_position_in_pixels,
            );
            state.divider_t = ifx available > 0 then max(0.0, min(1.0, position / available)) else 0;
        } else {
            state.divider_t = max(0.0, min(1.0, state.divider_t));
        }
        left, rest := cut_left(r, available * state.divider_t);
        divider_piece, right := cut_left(rest, thickness);
        divider = divider_piece;
        first = left;
        second = right;
    } else {
        thickness := min(r.h, max(0.0, divider_thickness_in_pixels));
        available := r.h - thickness;
        if state.divider_t < 0 {
            position := get_float_parameter(
                r,
                theme.initial_divider_position_type,
                theme.initial_divider_position,
                global_initial_divider_position_in_pixels,
            );
            state.divider_t = ifx available > 0 then max(0.0, min(1.0, position / available)) else 0;
        } else {
            state.divider_t = max(0.0, min(1.0, state.divider_t));
        }
        top, rest := cut_top(r, available * state.divider_t);
        first = top;
        divider, second = cut_top(rest, thickness);
    }
    return first, divider, second;
}

slidable_region_deactivate :: (widget: *Active_Widget) {
    state := cast(*Slidable_Region_State) widget;
    state.dragging = false;
    active_widget_remove(widget);
}
