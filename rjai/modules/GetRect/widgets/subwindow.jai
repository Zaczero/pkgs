#scope_export;

add_subwindow :: (
    info: *Subwindow_Info,
    theme: *Subwindow_Theme = null,
    identifier: s64 = 0,
    loc := #caller_location,
    z: s32 = 0
) -> (state: *Subwindow_State) {
    if !info return null;
    if !theme theme = *default_overall_theme.subwindow_theme;
    ensure_popup_storage();
    state, created := find_or_create_state(Subwindow_State, get_hash(loc, identifier), start_using = false);
    if !state return null;
    if created {
        state.info = info;
        state.hash = get_hash(loc, identifier);
        state.widget.deactivate_proc = subwindow_deactivate;
    }
    state.info = info;
    state.theme = theme.*;
    state.widget.window = current_window;
    state.wants_draw = info.open;

    found := false;
    for subwindows if it == state {
        found = true;
        break;
    }
    if !found array_add(*subwindows, state);
    register_subwindow_order(state, z);
    if info.wants_a_raise {
        info.wants_a_raise = false;
        raise(state);
    }
    return state;
}

draw_subwindow :: (state: *Subwindow_State) {
    if !state || !state.info || !state.info.open return;
    start_using_state(*state.widget);
    defer stop_using_state(*state.widget);
    info := state.info;
    state.widget.window = current_window;

    full_rect := info.rect;
    if state.render_target_width > 0 && state.render_target_height > 0 &&
       (state.render_target_width != render_target_width ||
        state.render_target_height != render_target_height) {
        full_rect = rescale(full_rect, state.render_target_width, state.render_target_height);
        info.rect = full_rect;
    }
    state.render_target_width = render_target_width;
    state.render_target_height = render_target_height;

    occluder_start(*state.widget, full_rect);
    title_bar_height := get_title_bar_height(*state.theme);
    title_rect, content_rect := cut_top(full_rect, title_bar_height);
    state.title_bar_rect = title_rect;
    state.content_rect = content_rect;

    rounded_rectangle(
        full_rect,
        state.theme.region_background.shape,
        state.theme.region_background.color,
        state.theme.region_background.frame_color,
    );

    if state.theme.subwindow_flags & .TITLE_BAR {
        close_width := title_bar_height * state.theme.close_button_width;
        title_text_rect, close_rect := cut_right(title_rect, close_width);
        title_status := get_status_flags(title_text_rect, *state.widget);
        state.base.rect = title_text_rect;
        state.base.status = title_status;
        update_over_state(*state.base, *state.theme.title_bar, title_status, current_dt);
        core_draw_button(title_text_rect, info.title_text, *state.base, title_status, *state.theme.title_bar, null);
        if title_status & .PRESSED {
            some_widget_received_left_mouse_button = true;
            state.dragging = .TITLE;
            state.dragging_start = .{mouse_x_float, mouse_y_float};
            state.dragging_last = state.dragging_start;
            state.dragging_offset = .{
                mouse_x_float - full_rect.x,
                ifx GETRECT_LEFT_HANDED
                    then mouse_y_float - full_rect.y
                    else full_rect.y + full_rect.h - mouse_y_float
            };
            active_widget_add(*state.widget, true);
        }

        if state.dragging == .TITLE && button_has(mouse_button_left_state, .DOWN) {
            update_dragging(state, *full_rect);
        }
        if state.dragging == .TITLE && button_has(mouse_button_left_state, .END) {
            state.dragging = 0;
            active_widget_remove(*state.widget);
        }

        if state.theme.subwindow_flags & .CLOSE_BUTTON {
            close_pressed, _, _ := button(close_rect, "x", *state.theme.close_button, identifier = child_widget_identifier(state.hash, 1));
            if close_pressed {
                info.open = false;
                active_widget_deactivate_all();
            }
        }
    } else {
        title_rect = .{};
        content_rect = full_rect;
    }

    if content_rect.h < 0 content_rect.h = 0;
    if content_rect.w < 0 content_rect.w = 0;

    current_subwindow = state;
    push_scissor(content_rect);
    if info.draw info.draw(state, content_rect, info.user_data);

    if state.draw_proc_adjusted_y {
        // y1 is the numerical high endpoint in both module policies.
        content_height := max(0.0, state.draw_proc_new_y1 - content_rect.y);
        full_rect.h += content_height - content_rect.h;
        info.rect.h = full_rect.h;
        state.content_rect.h = content_height;
        state.draw_proc_adjusted_y = false;
    }
    pop_scissor();
    current_subwindow = null;

    if state.theme.subwindow_flags & .VISIBLE_RESIZE_CORNER {
        resize_size := state.theme.resize_rect_size * cast(float) render_target_height;
        resize_rect := Rect.{
            full_rect.x + full_rect.w - resize_size,
            ifx GETRECT_LEFT_HANDED then full_rect.y + full_rect.h - resize_size else full_rect.y,
            resize_size,
            resize_size
        };
        corner_status := get_status_flags(resize_rect, *state.widget);
        if theme_can_resize_corner(*state.theme) && corner_status & .PRESSED {
            state.dragging_resize_control = .CORNER_SE;
            some_widget_received_left_mouse_button = true;
            start_resizing(state, full_rect);
        }
        if state.dragging == .RESIZE && button_has(mouse_button_left_state, .DOWN) {
            update_dragging(state, *full_rect);
        }
        if state.dragging == .RESIZE && button_has(mouse_button_left_state, .END) {
            state.dragging = 0;
            active_widget_remove(*state.widget);
        }
        if corner_status & .OVER {
            set_pointer_image(get_pointer_from_resize_control(.CORNER_SE), *state.widget);
        }
        draw_resize_corner(*state.theme, state, resize_rect);
    }

    update_resize_controls(state, full_rect);

    occluder_finish(*state.widget, full_rect);
}

subwindow_rect_from_content_rect :: (
    content_rect: Rect,
    theme: *Subwindow_Theme,
    override_render_target_height: s32 = 0
) -> Rect {
    if !theme return content_rect;
    height := ifx override_render_target_height > 0
        then cast(float) override_render_target_height
        else cast(float) render_target_height;
    title_height := get_title_bar_height(theme, cast(s32) height);
    result := content_rect;
    margin_x := theme.horizontal_margin_size * height;
    margin_y := theme.vertical_margin_size * height;
    result.x -= margin_x;
    result.y -= margin_y;
    result.w += margin_x * 2;
    result.h += margin_y * 2;
    result.h += title_height;
    if GETRECT_LEFT_HANDED {
        result.y -= title_height;
    }
    return result;
}

get_title_bar_height :: (theme: *Subwindow_Theme, override_render_target_height: s32 = 0) -> float {
    if !theme return 0;
    height := ifx override_render_target_height > 0
        then cast(float) override_render_target_height
        else cast(float) render_target_height;
    return theme.title_bar_size * height;
}

maybe_diagonalize :: (
    flag: Resize_Controls,
    x: float,
    w: float,
    margin: float,
    low: Resize_Controls,
    high: Resize_Controls,
    mouse: float
) -> Resize_Controls {
    if mouse <= x + margin return flag | low;
    if mouse >= x + w - margin return flag | high;
    return flag;
}

raise :: (state: *Subwindow_State) {
    if !state return;
    for index: 0..subwindows.count - 1 {
        if subwindows[index] == state {
            for move_index: index..subwindows.count - 2 {
                subwindows[move_index] = subwindows[move_index + 1];
            }
            subwindows.count -= 1;
            break;
        }
    }
    array_add(*subwindows, state);
    raise_subwindow_order(state);
    if state.info state.info.wants_a_raise = false;
}

update_dragging :: (state: *Subwindow_State, full: *Rect) {
    if !state || !state.info || !full || !state.dragging return;
    if state.dragging == .TITLE {
        full.x = mouse_x_float - state.dragging_offset.x;
        if GETRECT_LEFT_HANDED {
            full.y = mouse_y_float - state.dragging_offset.y;
        } else {
            full.y = mouse_y_float + state.dragging_offset.y - full.h;
        }
    } else {
        controls := state.dragging_resize_control;
        delta_x := mouse_x_float - state.dragging_last.x;
        delta_y := mouse_y_float - state.dragging_last.y;
        if controls & .EAST full.w += delta_x;
        if controls & .WEST {
            full.x += delta_x;
            full.w -= delta_x;
        }
        if GETRECT_LEFT_HANDED {
            if controls & .NORTH {
                full.y += delta_y;
                full.h -= delta_y;
            }
            if controls & .SOUTH full.h += delta_y;
        } else {
            if controls & .SOUTH {
                full.y += delta_y;
                full.h -= delta_y;
            }
            if controls & .NORTH full.h += delta_y;
        }
        if controls & .PROPORTIONAL && state.resizing_aspect > 0 {
            if abs(full.w - state.info.rect.w) >= abs(full.h - state.info.rect.h) {
                full.h = full.w / state.resizing_aspect;
            } else {
                full.w = full.h * state.resizing_aspect;
            }
        }
        minimum := state.theme.resize_minimum_size * cast(float) render_target_height;
        full.w = max(minimum.x, full.w);
        full.h = max(minimum.y, full.h);
        snap_margin := state.theme.resize_snap_margin * cast(float) render_target_height;
        if state.dragging_resize_control & .SNAP_EW && state.info.snap_to_size.x > 0 &&
           abs(full.w - state.info.snap_to_size.x) <= snap_margin {
            full.w = state.info.snap_to_size.x;
        }
        if state.dragging_resize_control & .SNAP_NS && state.info.snap_to_size.y > 0 &&
           abs(full.h - state.info.snap_to_size.y) <= snap_margin {
            full.h = state.info.snap_to_size.y;
        }
    }
    state.dragging_last = .{mouse_x_float, mouse_y_float};
    state.info.rect = full.*;
}

start_resizing :: (state: *Subwindow_State, f: Rect) {
    if !state return;
    state.dragging = .RESIZE;
    state.dragging_start = .{mouse_x_float, mouse_y_float};
    state.dragging_last = state.dragging_start;
    state.dragging_offset = .{f.x + f.w - mouse_x_float, f.y + f.h - mouse_y_float};
    if state.dragging_resize_control == 0 state.dragging_resize_control = .CORNER_SE;
    state.resizing_aspect = ifx f.h != 0 then f.w / f.h else 0;
    active_widget_add(*state.widget, true);
}

adjust_resize_control :: (theme: *Subwindow_Theme, state: *Subwindow_State, f: Resize_Controls) -> Resize_Controls {
    if !theme || !state return f;
    result := f & theme.resize_controls;
    if theme.resize_controls & .PROPORTIONAL result |= .PROPORTIONAL;
    return result;
}

get_pointer_from_resize_control :: (flags: Resize_Controls) -> Pointer_Image {
    if flags & .NORTH && flags & .EAST return .DRAGGING_NE_SW;
    if flags & .NORTH && flags & .WEST return .DRAGGING_NW_SE;
    if flags & .SOUTH && flags & .EAST return .DRAGGING_NW_SE;
    if flags & .SOUTH && flags & .WEST return .DRAGGING_NE_SW;
    if flags & .EAST || flags & .WEST return .DRAGGING_HORIZONTAL;
    if flags & .NORTH || flags & .SOUTH return .DRAGGING_VERTICAL;
    return .DRAGGING_FREE;
}

get_aspect :: (r: Rect) -> float {
    if r.h == 0 return 0;
    return r.w / r.h;
}

draw_resize_corner :: (theme: *Subwindow_Theme, state: *Subwindow_State, r: Rect) {
    if !theme || !state return;
    line := max(1.0, theme.resize_corner_line_thickness * min(r.w, r.h));
    color := theme.resize_corner_color;
    for index: 0..2 {
        offset := cast(float) index * line * 2;
        p0 := Vector2.{r.x + r.w - offset, ifx GETRECT_LEFT_HANDED then r.y else r.y + r.h};
        p1 := Vector2.{r.x + r.w, ifx GETRECT_LEFT_HANDED then r.y + offset else r.y + r.h - offset};
        draw_resize_line(p0, p1, line, color);
    }
}

#scope_module;

theme_can_resize_corner :: (theme: *Subwindow_Theme) -> bool {
    return theme != null && (theme.resize_controls & .CORNER_SE) != 0;
}

check_resize_control :: (
    rect: Rect,
    flag: Resize_Controls,
    owner: *Active_Widget,
    over: *Resize_Controls,
    pressed: *Resize_Controls
) {
    status := get_status_flags(rect, owner);
    if status & .OVER over.* |= flag;
    if status & .PRESSED pressed.* |= flag;
}

update_resize_controls :: (state: *Subwindow_State, full: Rect) {
    if !state || (state.theme.resize_controls & (.EAST | .NORTH | .WEST | .SOUTH)) == 0 return;
    if state.dragging != 0 return;

    height := cast(float) render_target_height;
    margin_x := min(state.theme.drag_corner_margin * height, full.w / 3);
    margin_y := min(state.theme.drag_corner_margin * height, full.h / 3);
    over: Resize_Controls;
    pressed: Resize_Controls;

    if state.theme.resize_controls & .EAST {
        rect := get_rect(
            full.x + full.w - state.theme.drag_intrusion_east * height,
            full.y,
            (state.theme.drag_intrusion_east + state.theme.drag_extrusion_east) * height,
            full.h,
        );
        flag := maybe_diagonalize(.EAST, full.y, full.h, margin_y, .SOUTH, .NORTH, mouse_y_float);
        check_resize_control(rect, flag & state.theme.resize_controls, *state.widget, *over, *pressed);
    }
    if state.theme.resize_controls & .WEST {
        rect := get_rect(
            full.x - state.theme.drag_extrusion_west * height,
            full.y,
            (state.theme.drag_intrusion_west + state.theme.drag_extrusion_west) * height,
            full.h,
        );
        flag := maybe_diagonalize(.WEST, full.y, full.h, margin_y, .SOUTH, .NORTH, mouse_y_float);
        check_resize_control(rect, flag & state.theme.resize_controls, *state.widget, *over, *pressed);
    }

    north_edge_y := ifx GETRECT_LEFT_HANDED then full.y else full.y + full.h;
    south_edge_y := ifx GETRECT_LEFT_HANDED then full.y + full.h else full.y;
    if state.theme.resize_controls & .NORTH {
        rect_y := ifx GETRECT_LEFT_HANDED
            then north_edge_y - state.theme.drag_extrusion_north * height
            else north_edge_y - state.theme.drag_intrusion_north * height;
        rect := get_rect(
            full.x,
            rect_y,
            full.w,
            (state.theme.drag_intrusion_north + state.theme.drag_extrusion_north) * height,
        );
        flag := maybe_diagonalize(.NORTH, full.x, full.w, margin_x, .WEST, .EAST, mouse_x_float);
        check_resize_control(rect, flag & state.theme.resize_controls, *state.widget, *over, *pressed);
    }
    if state.theme.resize_controls & .SOUTH {
        rect_y := ifx GETRECT_LEFT_HANDED
            then south_edge_y - state.theme.drag_intrusion_south * height
            else south_edge_y - state.theme.drag_extrusion_south * height;
        rect := get_rect(
            full.x,
            rect_y,
            full.w,
            (state.theme.drag_intrusion_south + state.theme.drag_extrusion_south) * height,
        );
        flag := maybe_diagonalize(.SOUTH, full.x, full.w, margin_x, .WEST, .EAST, mouse_x_float);
        check_resize_control(rect, flag & state.theme.resize_controls, *state.widget, *over, *pressed);
    }

    if over {
        set_pointer_image(get_pointer_from_resize_control(over), *state.widget);
    }
    if pressed {
        state.dragging_resize_control = adjust_resize_control(*state.theme, state, pressed);
        start_resizing(state, full);
        some_widget_received_left_mouse_button = true;
    }
}

draw_resize_line :: (start: Vector2, end: Vector2, thickness: float, color: Vector4) {
    dx := end.x - start.x;
    dy := end.y - start.y;
    length := cast(float) sqrt(cast(float64) (dx * dx + dy * dy));
    if length <= 0 return;
    nx := -dy / length * thickness * .5;
    ny := dx / length * thickness * .5;
    ui_quad(
        .{start.x + nx, start.y + ny},
        .{end.x + nx, end.y + ny},
        .{end.x - nx, end.y - ny},
        .{start.x - nx, start.y - ny},
        color,
    );
}

#scope_export;

draw_proc_adjust_y1 :: (state: *Subwindow_State, new_y1: float) {
    if !state return;
    state.draw_proc_adjusted_y = true;
    state.draw_proc_new_y1 = new_y1;
}

#scope_module;

subwindow_deactivate :: (widget: *Active_Widget) {
    state := cast(*Subwindow_State) widget;
    state.dragging = 0;
    active_widget_remove(widget);
}
