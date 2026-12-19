#scope_export;

number_input :: (
    _r: Rect,
    text: string,
    value: *$T,
    min_value: T,
    max_value: T,
    theme: *Number_Input_Theme,
    identifier: s64 = 0,
    loc := #caller_location,
    parse_proc: (string) -> (T, bool) = null
) -> bool {
    if !value || !theme return false;
    state, created := find_or_create_state(Number_Input_State, get_hash(loc, identifier));
    assert(state != null, "could not allocate number-input state.");
    defer stop_using_state(*state.widget);

    if created {
        state.widget.deactivate_proc = number_input_deactivate;
        state.widget.serial_events_proc = number_input_serial_events;
        state.widget.check_for_activation_proc = number_input_check_for_activation;
        state.text_input_state.widget.widget_type = Text_Input_State;
        state.text_input_state.widget.deactivate_proc = text_input_deactivate;
        state.text_input_state.widget.serial_events_proc = text_input_serial_events;
        state.text_input_state.widget.check_for_activation_proc = text_input_check_for_activation;
        owner := text_input_owner(*state.text_input_state);
        assert(owner != null, "could not allocate number-input text state.");
        text_input_initialize_state(*state.text_input_state, owner);
    }

    input_action: Text_Input_Action;
    if button_has(mouse_button_right_state, .START) &&
       is_inside(mouse_x_float, mouse_y_float, _r) {
        state.inputting_text = true;
        input_action |= .ACTIVATE;
    }
    if state.inputting_text {
        action, new_text := text_input_with_state(
            _r,
            text,
            *theme.text_input_theme,
            *state.text_input_state,
            input_action,
            .{},
        );
        changed := false;
        if action & (.TEXT_MODIFIED | .ENTERED) {
            success: bool;
            parsed: T;
            if parse_proc {
                parsed, success = parse_proc(new_text);
            } else {
                #if type_info(T).type == .INTEGER {
                    rest: string;
                    parsed, success, rest = string_to_int(new_text, 10, T);
                    success = success && rest.count == 0;
                } else {
                    parsed_value, ok := String.string_to_float64_strict(new_text);
                    success = ok;
                    if success parsed = cast(T) parsed_value;
                }
            }
            if success {
                next := number_input_clamp(parsed, min_value, max_value, theme.clamp_low, theme.clamp_high);
                changed = next != value.*;
                value.* = next;
            }
        }
        if action & (.ENTERED | .ESCAPED) {
            state.inputting_text = false;
            active_widget_remove(*state.widget);
        } else if state.text_input_state.active {
            state.inputting_text = true;
            active_widget_add(*state.widget, true);
        }
        return changed;
    }

    display := tprint("%", value.*);
    _, _ := text_input_with_state(
        _r,
        display,
        *theme.text_input_theme,
        *state.text_input_state,
        0,
        .{},
    );
    return false;
}

number_input_clamp :: (value: $T, minimum: T, maximum: T, clamp_low: bool, clamp_high: bool) -> T {
    result := value;
    if clamp_low && result < minimum result = minimum;
    if clamp_high && result > maximum result = maximum;
    return result;
}

number_input_serial_events :: (widget: *Active_Widget, events: [] Event) {
    state := cast(*Number_Input_State) widget;
    text_input_serial_events(*state.text_input_state.widget, events);
    if state.text_input_state.active {
        active_widget_add(widget, true);
    } else {
        active_widget_remove(widget);
    }
}

number_input_check_for_activation :: (widget: *Active_Widget, event: Event) -> bool {
    state := cast(*Number_Input_State) widget;
    activated := text_input_check_for_activation(*state.text_input_state.widget, event);
    if activated active_widget_add(widget, true);
    return activated;
}

number_input_deactivate :: (widget: *Active_Widget) {
    state := cast(*Number_Input_State) widget;
    text_input_deactivate(*state.text_input_state.widget);
    active_widget_remove(widget);
}
