#scope_export;

dropdown :: (
    r: Rect,
    choices: [] string,
    current_value_pointer: *s32,
    theme: *Dropdown_Theme = null,
    identifier: s64 = 0,
    z: s32 = 100,
    loc := #caller_location
) -> (changed: bool, state_value: Dropdown_State) {
    changed: bool;
    assert(current_value_pointer != null, "dropdown requires a current-value pointer.");
    if !theme theme = *default_overall_theme.dropdown_theme;

    hash := get_hash(loc, identifier);
    state, created := find_or_create_state(Dropdown_Runtime_State, hash);
    if !state return false, .{};
    defer stop_using_state(*state.widget);
    state.widget.widget_type = Dropdown_State;
    if created {
        state.widget.deactivate_proc = dropdown_deactivate;
        state.widget.serial_events_proc = dropdown_serial_events;
    }

    copy_dropdown_choices(*state.value, choices);
    state.base_rect = r;
    state.theme = theme.*;
    state.loc = loc;
    state.z = z;
    state.current_value_pointer = current_value_pointer;

    current_value := current_value_pointer.*;
    // Popup selection runs after dropdown returns, so report its
    // value change on the next call.
    if created {
        state.previous_value = current_value;
    } else {
        changed = state.previous_value != current_value;
        state.previous_value = current_value;
    }
    current_text := "";
    if current_value >= 0 && current_value < state.choices.count {
        current_text = state.choices[current_value];
    }

    indicator_width := r.h * state.theme.dropdown_indicator_aspect_ratio;
    value_rect, indicator_rect := cut_right(r, indicator_width);
    pressed, current_state, released := button(
        value_rect,
        current_text,
        *state.theme.theme_for_current_value,
        identifier,
        loc,
    );
    state.current_value_state = current_state;
    state.status = current_state.status;

    draw_dropdown_indicator(
        indicator_rect,
        state.theme.theme_for_current_value,
        state.current_value_state,
        state.open_t,
    );

    if pressed {
        state.open = !state.open;
        if state.open {
            active_widget_add(*state.widget);
        } else {
            active_widget_remove(*state.widget);
        }
    }
    if released && state.open {
        state.open = false;
        active_widget_remove(*state.widget);
    }

    open_target := ifx state.open then 1.0 else 0.0;
    state.open_t = move_toward(
        state.open_t,
        open_target,
        current_dt * state.theme.arrow_flip_up_rate,
        current_dt * state.theme.arrow_flip_down_rate,
    );
    if state.open add_popup(draw_dropdown_popup, cast(*void) state, state.z);

    state_value := state.value;
    return changed, state_value;
}

copy_dropdown_choices :: (state: *Dropdown_State, choices: [] string) {
    same := state.choices.count == choices.count;
    if same {
        for index: 0..choices.count - 1 {
            if state.choices[index] != choices[index] {
                same = false;
                break;
            }
        }
    }
    if same return;

    if choices.count == 0 { state.choices = .{}; return; }
    if choices.count > S64_MAX / size_of(string) return;
    header_bytes := choices.count * size_of(string);
    needed := header_bytes;
    for choices {
        if it.count < 0 || it.count > S64_MAX-needed return;
        needed += it.count;
    }
    allocator := widget_state_table.allocator;
    if needed > state.choice_scratch.count {
        capacity := needed;
        if state.choice_scratch.count <= S64_MAX/2 capacity = max(capacity, 2*state.choice_scratch.count);
        // Scratch has no live contents. Do not copy its discarded labels or
        // disturb the published snapshot if the replacement allocation fails.
        data := cast(*u8) alloc(capacity, allocator);
        if !data return;
        free(state.choice_scratch.data, allocator);
        state.choice_scratch = .{capacity, data};
    }
    labels := cast(*string)state.choice_scratch.data;
    cursor := state.choice_scratch.data + header_bytes;
    for choices {
        if it.count == 0 { labels[it_index] = ""; continue; }
        labels[it_index] = .{it.count, cursor};
        memcpy(cursor, it.data, it.count);
        cursor += it.count;
    }
    previous := state.choice_storage;
    state.choice_storage = state.choice_scratch;
    state.choice_scratch = previous;
    state.choices = .{choices.count, labels};
}

dropdown_deactivate :: (widget: *Active_Widget) {
    state := cast(*Dropdown_Runtime_State) widget;
    state.open = false;
    state.open_t = 0;
    active_widget_remove(widget);
}

dropdown_serial_events :: (widget: *Active_Widget, events: [] Event) {
    state := cast(*Dropdown_Runtime_State) widget;
    if !state.open return;
    if !(button_has(mouse_button_left_state, .END)) return;
    if !is_inside(mouse_x_float, mouse_y_float, state.base_rect) {
        state.open = false;
        active_widget_remove(widget);
    }
}

draw_dropdown_popup :: (_state: *void) {
    state := cast(*Dropdown_Runtime_State) _state;
    if !state.open || !state.choices.count return;
    start_using_state(*state.widget);
    defer stop_using_state(*state.widget);

    height := state.base_rect.h;
    popup_rect := state.base_rect;
    if GETRECT_LEFT_HANDED {
        popup_rect.y += popup_rect.h;
    } else {
        popup_rect.y -= height * cast(float) state.choices.count;
    }
    popup_rect.h = height * cast(float) state.choices.count;
    region, inside := begin_scrollable_region(popup_rect);

    row := inside;
    row.h = height;
    #if GETRECT_LEFT_HANDED {
        row.y = inside.y;
    } else {
        row.y = inside.y + inside.h - height;
    }

    for state.choices {
        selected_theme := *state.theme.theme_for_each_choice;
        if cast(s32) it_index == state.current_value_pointer.* {
            selected_theme = *state.theme.theme_for_current_choice;
        }
        was_pressed, _, was_released := button(
            row,
            it,
            selected_theme,
            cast,no_check(s64) combine_hashes(state.hash, cast(u64) it_index),
            state.loc,
        );
        if was_pressed || was_released {
            state.current_value_pointer.* = cast(s32) it_index;
            state.open = false;
            active_widget_remove(*state.widget);
        }

        #if GETRECT_LEFT_HANDED {
            row.y += height;
        } else {
            row.y -= height;
        }
    }

    end_scrollable_region(region, inside.x + inside.w, row.y, null);
}

draw_dropdown_indicator :: (r: Rect, theme: Button_Theme, state: *Button_State, open_t: float) {
    _, frame_color, _ := get_colors_and_thickness_for_button(*theme, state);
    center := Vector3.{r.x + r.w * .5, r.y + r.h * .5, 0};
    width := min(r.w, r.h) * .22;
    direction := ifx GETRECT_LEFT_HANDED then 1.0 else -1.0;
    draw_procs.set_shader_for_color(false);
    ui_triangle(
        .{center.x - width, center.y + direction * width * open_t, 0},
        .{center.x + width, center.y + direction * width * open_t, 0},
        .{center.x, center.y - direction * width, 0},
        frame_color,
        frame_color,
        frame_color,
    );
}
