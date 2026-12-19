#scope_module;

last_mouse_wheel_frame: u64;
last_mouse_wheel_window: Window_Type;

scrollable_inner_rect :: (r: Rect, theme: *Scrollable_Region_Theme) -> (inner: Rect, vertical_bar: Rect, horizontal_bar: Rect) {
    inner, vertical_bar, horizontal_bar: Rect;
    height := cast(float) render_target_height;
    horizontal_margin := theme.horizontal_margin_size * height;
    vertical_margin := theme.vertical_margin_size * height;
    if theme.margin_flags & .Horizontal {
        r.x += horizontal_margin;
        r.w -= horizontal_margin * 2;
    }
    if theme.margin_flags & .Vertical {
        r.y += vertical_margin;
        r.h -= vertical_margin * 2;
    }

    inner = r;
    vertical_bar = .{};
    horizontal_bar = .{};
    bar_width := theme.scrollbar_size * height;
    if theme.direction & .VERTICAL {
        vertical_bar, inner = cut_right(inner, bar_width);
    }
    if theme.direction & .HORIZONTAL {
        horizontal_bar, inner = cut_bottom(inner, bar_width);
    }
    return inner, vertical_bar, horizontal_bar;
}

scrollable_content_overflow :: (inner: Rect, max_x: float, min_y: float) -> (horizontal: float, vertical: float) {
    horizontal, vertical: float;
    horizontal = max(0.0, max_x - (inner.x + inner.w));
    #if GETRECT_LEFT_HANDED {
        vertical = max(0.0, min_y - (inner.y + inner.h));
    } else {
        vertical = max(0.0, inner.y - min_y);
    }
    return horizontal, vertical;
}

scrollable_draw_bar :: (
    bar: Rect,
    theme: *Scrollable_Region_Theme,
    state: *Scrollable_Region_State,
    fraction: float,
    vertical: bool,
    scroll_value: *float,
    overflow: float
) {
    if bar.w <= 0 || bar.h <= 0 return;
    rounded_rectangle(
        bar,
        theme.scrollbar_background.shape,
        theme.scrollbar_background.color,
        theme.scrollbar_background.frame_color,
    );

    nib := bar;
    minimum := theme.minimum_nib_size * theme.scrollbar_size * cast(float) render_target_height;
    track_length := ifx vertical then bar.h else bar.w;
    nib_length := max(minimum, track_length * fraction);
    nib_length = min(nib_length, track_length);
    travel := track_length - nib_length;
    slide := ifx overflow > 0 then scroll_value.* / overflow else 0;
    if vertical {
        nib.h = nib_length;
        #if GETRECT_LEFT_HANDED {
            nib.y = bar.y + travel * slide;
        } else {
            nib.y = bar.y + travel * (1 - slide);
        }
    } else {
        nib.w = nib_length;
        nib.x = bar.x + travel * slide;
    }

    state.nib_state.rect = nib;
    was_pressed, was_released := button_proc(
        nib,
        "",
        *theme.scrollbar_nib_theme,
        *state.nib_state,
        *state.widget,
        null,
        false,
        false,
        draw = false,
    );
    if was_pressed {
        state.dragging = true;
        active_widget_add(*state.widget, true);
    }
    if was_released || button_has(mouse_button_left_state, .END) state.dragging = false;
    if state.dragging && button_has(mouse_button_left_state, .DOWN) && travel > 0 {
        if vertical {
            #if GETRECT_LEFT_HANDED {
                scroll_value.* = ((mouse_y_float - bar.y - nib_length * .5) / travel) * overflow;
            } else {
                scroll_value.* = (1 - (mouse_y_float - bar.y - nib_length * .5) / travel) * overflow;
            }
        } else {
            scroll_value.* = ((mouse_x_float - bar.x - nib_length * .5) / travel) * overflow;
        }
        scroll_value.* = max(0.0, min(scroll_value.*, overflow));
    }

    core_draw_button(nib, "", *state.nib_state, state.nib_state.status, *theme.scrollbar_nib_theme, null);
}

#scope_export;

begin_scrollable_region :: (
    r: Rect,
    theme: *Scrollable_Region_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location
) -> (state: *Scrollable_Region_State, inside: Rect) {
    if !theme theme = *default_overall_theme.scrollable_region_theme;
    hash := get_hash(loc, identifier);
    state, created := find_or_create_state(Scrollable_Region_State, hash);
    assert(state != null, "could not allocate scrollable-region state");
    if created state.widget.deactivate_proc = scrollable_region_deactivate;
    state.theme = theme.*;
    state.outer_rect = r;
    inside, vertical_bar, horizontal_bar := scrollable_inner_rect(r, theme);
    state.inner_rect = inside;
    state.bar_rect = ifx vertical_bar.h > 0 then vertical_bar else horizontal_bar;

    rounded_rectangle(
        r,
        theme.region_background.shape,
        theme.region_background.color,
        theme.region_background.frame_color,
    );
    state.bar_rect = ifx vertical_bar.h > 0 then vertical_bar else horizontal_bar;
    push_scissor(inside);
    return state, inside;
}

end_scrollable_region :: (state: *Scrollable_Region_State, max_x: float, min_y: float, scroll_value: *float) {
    if !state return;
    defer stop_using_state(*state.widget);

    horizontal_overflow, vertical_overflow := scrollable_content_overflow(
        state.inner_rect,
        max_x,
        min_y,
    );
    pop_scissor();
    if !scroll_value return;

    overflow := ifx state.theme.direction & .VERTICAL
        then vertical_overflow
        else horizontal_overflow;
    if overflow <= 0 {
        scroll_value.* = 0;
    } else {
        if mouse_position_valid && is_inside(mouse_x_float, mouse_y_float, state.outer_rect) &&
           (current_window != last_mouse_wheel_window ||
            current_getrect_frame != last_mouse_wheel_frame) {
            delta := ifx state.theme.direction & .VERTICAL
                then Input.mouse_wheel_delta.vertical
                else Input.mouse_wheel_delta.horizontal;
            if delta {
                scroll_value.* -= cast(float) delta *
                    state.theme.mouse_wheel_increment * cast(float) render_target_height;
                last_mouse_wheel_frame = current_getrect_frame;
                last_mouse_wheel_window = current_window;
            }
        }
        scroll_value.* = max(0.0, min(scroll_value.*, overflow));
    }

    if state.theme.direction & .VERTICAL {
        scrollable_draw_bar(
            state.bar_rect,
            *state.theme,
            state,
            state.inner_rect.h / (state.inner_rect.h + vertical_overflow),
            true,
            scroll_value,
            vertical_overflow,
        );
    }
    if state.theme.direction & .HORIZONTAL {
        _, _, horizontal_bar := scrollable_inner_rect(state.outer_rect, *state.theme);
        scrollable_draw_bar(
            horizontal_bar,
            *state.theme,
            state,
            state.inner_rect.w / (state.inner_rect.w + horizontal_overflow),
            false,
            scroll_value,
            horizontal_overflow,
        );
    }
}

scrollable_region_deactivate :: (widget: *Active_Widget) {
    state := cast(*Scrollable_Region_State) widget;
    state.dragging = false;
    active_widget_remove(widget);
}
