#scope_file;

Frame_Event :: struct {
    event: Event;
    window: Window_Type;
    allocator: Allocator;
}
Window_Frame_State :: struct {
    frame: u64;
    last_time: float64 = FLOAT64_INFINITY;
    mouse_x: s32;
    mouse_y: s32;
    mouse_position_valid := false;
    active_widget: *Active_Widget;
    active_widget_is_grabbing := false;
}

Window_Frame_Table :: Hash_Table.Table(Window_Type, Window_Frame_State, window_frame_hash, window_frame_equal);
window_frame_table: Window_Frame_Table;
window_frame_table_ready := false;

frame_events: [..] Frame_Event;
frame_events_consumed: [..] Frame_Event;
scissor_stack: [..] Rect;
frame_storage_allocator: Allocator;
frame_storage_ready := false;
using_simp_adapter := false;
installed_default_font: *Font;

#scope_export;

Per_Window_State :: struct {
    window: Window_Type;
    mouse_x_float, mouse_y_float: float;
}

events_to_handle_this_frame: [..] Event;
events_to_handle_next_frame: [..] Event;

current_getrect_frame: u64;
current_time: float64;
current_dt: float;
last_current_time: float64 = FLOAT64_INFINITY;
current_window: Window_Type;

mouse_x: s32;
mouse_y: s32;
mouse_x_float: float;
mouse_y_float: float;
mouse_delta_x_float: float;
mouse_delta_y_float: float;
mouse_position_valid := false;
mouse_button_left_state: Key_Current_State;
mouse_button_right_state: Key_Current_State;
shift_key_state: Key_Current_State;

default_font_data: string;

#scope_module;

default_font_name: string;
default_font_name_allocator: Allocator;

#scope_export;

// `default_font` supplies font-file bytes; an empty value selects the installed
// Inter font when the hosted module is in use.
ui_init :: (default_font := "", procs: *Draw_Procs = null) {
    old_font_loader := draw_procs.get_font_at_size;
    if procs {
        draw_procs = procs.*;
        using_simp_adapter = false;
    } else {
        #if Type_Indicator == void {
            draw_procs = hosted_draw_procs();
            using_simp_adapter = true;
        } else {
            assert(false, "A custom GetRect Type_Indicator requires its Draw_Procs table.");
            return;
        }
    }
    assert(draw_procs.texture_load_from_memory != null, "GetRect Draw_Procs.texture_load_from_memory is required.");
    assert(draw_procs.set_scissor != null, "GetRect Draw_Procs.set_scissor is required.");
    assert(draw_procs.clear_scissor != null, "GetRect Draw_Procs.clear_scissor is required.");
    assert(draw_procs.set_shader_for_color != null, "GetRect Draw_Procs.set_shader_for_color is required.");
    assert(draw_procs.set_shader_for_images != null, "GetRect Draw_Procs.set_shader_for_images is required.");
    assert(draw_procs.prepare_text != null, "GetRect Draw_Procs.prepare_text is required.");
    assert(draw_procs.draw_prepared_text != null, "GetRect Draw_Procs.draw_prepared_text is required.");
    assert(draw_procs.get_mouse_pointer_position != null, "GetRect Draw_Procs.get_mouse_pointer_position is required.");
    assert(draw_procs.get_font_at_size != null, "GetRect Draw_Procs.get_font_at_size is required.");
    assert(draw_procs.immediate_triangle != null, "GetRect Draw_Procs.immediate_triangle is required.");
    assert(draw_procs.immediate_quad != null, "GetRect Draw_Procs.immediate_quad is required.");
    assert(draw_procs.immediate_flush != null, "GetRect Draw_Procs.immediate_flush is required.");

    ensure_frame_storage();
    ensure_active_widget_storage();
    ensure_occlusion_storage();
    ensure_popup_storage();

    font_source := default_font;
    loaded_bundled_font := false;
    #if Type_Indicator == void {
        if !font_source {
            _, _, _, _, _, _, _, _, font_source = get_global_data();
            loaded_bundled_font = true;
        }
    }

    font_changed := default_font_data != font_source || old_font_loader != draw_procs.get_font_at_size;
    if font_changed reset_default_font_cache();
    previous_name := default_font_name;
    previous_allocator := default_font_name_allocator;
    default_font_name_allocator = context.default_allocator;
    default_font_name = copy_string(font_source, default_font_name_allocator);
    if font_source.count && !default_font_name.data {
        assert(false, "GetRect could not retain its default font data.");
    }
    default_font_data = default_font_name;
    free(previous_name, previous_allocator);
    if loaded_bundled_font && font_source.data {
        free(font_source, context.default_allocator);
    }

    if !default_theme_initialized {
        set_default_theme(theme_proc_default());
    }
    theme := default_overall_theme;
    if !theme.font || (font_changed && theme.font == installed_default_font) {
        replacement := get_default_font_at_size(16);
        set_overall_theme_font(*theme, replacement, installed_default_font);
        installed_default_font = replacement;
    }
    if !theme.font && default_font_data.count {
        assert(false, "GetRect backend could not create a font from the supplied font data.");
    }
    set_default_theme(theme);
}

#scope_module;

ensure_frame_storage :: () {
    if frame_storage_ready return;
    // Event copies and scissor state survive until the next frame boundary.
    frame_storage_allocator = context.default_allocator;
    frame_events.allocator = frame_storage_allocator;
    frame_events_consumed.allocator = frame_storage_allocator;
    events_to_handle_this_frame.allocator = frame_storage_allocator;
    events_to_handle_next_frame.allocator = frame_storage_allocator;
    scissor_stack.allocator = frame_storage_allocator;
    window_frame_table.allocator = context.default_allocator;
    Hash_Table.init(*window_frame_table);
    window_frame_table_ready = true;
    frame_storage_ready = true;
}

window_frame_hash :: (window: Window_Type) -> u32 {
    return Hash.get_hash(window);
}

window_frame_equal :: (left: Window_Type, right: Window_Type) -> bool {
    return left == right;
}

get_window_frame_state :: (window: Window_Type) -> Window_Frame_State {
    found, state := Hash_Table.table_find(*window_frame_table, window);
    if found return state;
    state.last_time = FLOAT64_INFINITY;
    Hash_Table.table_add(*window_frame_table, window, state);
    return state;
}

remove_frame_event :: (index: s64) {
    for move_index: index..frame_events.count - 2 {
        frame_events[move_index] = frame_events[move_index + 1];
    }
    frame_events.count -= 1;
}

release_frame_event :: (frame_event: Frame_Event) {
    for frame_event.event.files free(it, frame_event.allocator);
    array_free(frame_event.event.files);
}

#scope_export;

getrect_handle_event :: (event: Event) {
    ensure_frame_storage();
    copied := event;
    copied.files = .{};
    copied.files.allocator = frame_storage_allocator;
    for event.files array_add(*copied.files, copy_string(it, frame_storage_allocator));
    array_add(*events_to_handle_next_frame, copied);
}

events_per_frame_update :: () {
    ensure_frame_storage();
    for events_to_handle_next_frame array_add(*events_to_handle_this_frame, it);
    array_reset_keeping_memory(*events_to_handle_next_frame);
}

#scope_module;

queue_events_for_window :: (window: Window_Type) {
    for events_to_handle_this_frame {
        destination := window;
        #if Type_Indicator == void {
            if it.window != Window_Type_Module.INVALID_WINDOW destination = it.window;
        }
        array_add(
            *frame_events,
            .{event = it, window = destination, allocator = frame_storage_allocator},
        );
    }
    array_reset_keeping_memory(*events_to_handle_this_frame);
}

#scope_export;

events_per_window_update :: (window: Window_Type) {
    events_per_frame_update();
    queue_events_for_window(window);
    ui_per_frame_update(
        window,
        render_target_width,
        render_target_height,
        current_time,
    );
}

ui_get_button_state :: (key: Key_Code) -> Key_Current_State {
    index := cast(u64) key;
    if index >= cast(u64) Input.input_button_states.count return .NONE;
    return Input.input_button_states[cast(s64) index];
}

ui_per_frame_update :: (
    window: Window_Type,
    _render_target_width: s32,
    _render_target_height: s32,
    _current_time: float64
) -> (background_occluded: bool, is_active: bool) {
    background_occluded, is_active: bool;
    assert(state_stack.count == 0);
    ensure_frame_storage();
    events_per_frame_update();
    queue_events_for_window(window);

    old_window_state := get_window_frame_state(current_window);
    old_window_state.active_widget = active_widget;
    old_window_state.active_widget_is_grabbing = active_widget_is_grabbing;
    Hash_Table.table_set(*window_frame_table, current_window, old_window_state);

    window_state := get_window_frame_state(window);
    current_window = window;
    #if Type_Indicator == void {
        if using_simp_adapter && window != Window_Type_Module.INVALID_WINDOW {
            #if GETRECT_LEFT_HANDED Simp.set_render_target(window, .LEFT_HANDED);
            else Simp.set_render_target(window, .RIGHT_HANDED);
        }
    }
    active_widget = window_state.active_widget;
    active_widget_is_grabbing = window_state.active_widget_is_grabbing;
    current_getrect_frame = window_state.frame + 1;

    active_widgets_per_frame_update();
    occlusion_per_frame_update();
    popups_per_frame_update();
    active_tooltip = .{};
    assert(scissor_stack.count == 0);
    some_widget_received_left_mouse_button = false;
    render_target_width = _render_target_width;
    render_target_height = _render_target_height;
    current_time = _current_time;
    last_current_time = window_state.last_time;
    if window_state.last_time == FLOAT64_INFINITY || _current_time < window_state.last_time {
        current_dt = 0;
    } else {
        current_dt = cast(float) (_current_time - window_state.last_time);
    }
    last_current_time = _current_time;

    mouse_button_left_state = ui_get_button_state(.MOUSE_BUTTON_LEFT);
    mouse_button_right_state = ui_get_button_state(.MOUSE_BUTTON_RIGHT);
    shift_key_state = ui_get_button_state(.SHIFT);

    if draw_procs.get_mouse_pointer_position {
        right_x, right_y, success := draw_procs.get_mouse_pointer_position(
            window,
            !GETRECT_LEFT_HANDED
        );
        mouse_position_valid = success;
        if success {
            if window_state.mouse_position_valid {
                mouse_delta_x_float = cast(float) right_x - cast(float) window_state.mouse_x;
                mouse_delta_y_float = cast(float) right_y - cast(float) window_state.mouse_y;
            } else {
                mouse_delta_x_float = 0;
                mouse_delta_y_float = 0;
            }
            mouse_x = cast(s32) right_x;
            mouse_y = cast(s32) right_y;
            mouse_x_float = cast(float) right_x;
            mouse_y_float = cast(float) right_y;
        }
    } else {
        mouse_position_valid = false;
        mouse_delta_x_float = 0;
        mouse_delta_y_float = 0;
    }

    occlusion_per_window_update(window);

    array_reset_keeping_memory(*events_to_handle_this_frame);
    event_index: s64 = 0;
    while event_index < frame_events.count {
        frame_event := frame_events[event_index];
        if frame_event.window != window {
            event_index += 1;
            continue;
        }
        array_add(*events_to_handle_this_frame, frame_event.event);
        array_add(*frame_events_consumed, frame_event);
        remove_frame_event(event_index);
    }

    dispatch_widget_events(events_to_handle_this_frame, window);
    for frame_event: frame_events_consumed release_frame_event(frame_event);
    array_reset_keeping_memory(*frame_events_consumed);

    background_occluded = occluder_under_the_cursor != null &&
        occluder_under_the_cursor.window == window;
    is_active = active_widget != null;

    array_reset_keeping_memory(*events_to_handle_this_frame);
    pointer_end_frame();

    window_state.frame = current_getrect_frame;
    window_state.last_time = _current_time;
    window_state.mouse_x = mouse_x;
    window_state.mouse_y = mouse_y;
    window_state.mouse_position_valid = mouse_position_valid;
    window_state.active_widget = active_widget;
    window_state.active_widget_is_grabbing = active_widget_is_grabbing;
    Hash_Table.table_set(*window_frame_table, window, window_state);

    return background_occluded, is_active;
}

switch_window :: (
    window: Window_Type,
    _render_target_width: s32,
    _render_target_height: s32
) -> (background_occluded: bool, is_active: bool) {
    return ui_per_frame_update(
        window,
        _render_target_width,
        _render_target_height,
        current_time,
    );
}

windows_per_frame_update :: () {
    if active_widget {
        active_widget.last_update_time = current_time;
        active_widget.cosmetic_dt = current_dt;
    }
}

set_scissor :: (r: Rect) {
    if !draw_procs.set_scissor return;
    x0 := cast(s32) floor(r.x + .5);
    x1 := cast(s32) floor(r.x + r.w + .5);
    y0 := cast(s32) floor(r.y + .5);
    y1 := cast(s32) floor(r.y + r.h + .5);

    // Rect coordinates are converted to the backend's pixel scissor
    // coordinates without changing the positive-extent representation.
    draw_procs.set_scissor(x0, y0, x1, y1);
}

push_scissor :: (_rect: Rect) {
    ensure_frame_storage();
    clipped := _rect;
    if scissor_stack.count {
        clipped = intersect(scissor_stack[scissor_stack.count - 1], _rect);
    }
    array_add(*scissor_stack, clipped);
    set_scissor(clipped);
}

pop_scissor :: () {
    if scissor_stack.count == 0 return;
    scissor_stack.count -= 1;
    if scissor_stack.count {
        set_scissor(scissor_stack[scissor_stack.count - 1]);
    } else if draw_procs.clear_scissor {
        draw_procs.clear_scissor();
    }
}

is_visible_in_scissor :: (x: float, y: float) -> bool {
    if scissor_stack.count == 0 return true;
    return is_inside(x, y, scissor_stack[scissor_stack.count - 1]);
}

is_visible_in_scissor :: (using rect: Rect) -> bool {
    if scissor_stack.count == 0 return true;
    return intersect(rect, scissor_stack[scissor_stack.count - 1]).w > 0 &&
        intersect(rect, scissor_stack[scissor_stack.count - 1]).h > 0;
}

get_status_flags :: (
    r: Rect,
    widget_if_querying_outside_of_render_time: *Active_Widget = null,
    ignore := Status_Flags_Ignore.NOTHING
) -> Status_Flags {
    status: Status_Flags;
    visible := is_visible_in_scissor(mouse_x_float, mouse_y_float);
    over := mouse_position_valid && visible && is_inside(mouse_x_float, mouse_y_float, r) &&
        !events_occluded();

    if over status |= .OVER;
    if active_widget && active_widget == widget_if_querying_outside_of_render_time {
        status |= .FOCUS;
    }
    if over && button_has(mouse_button_left_state, .DOWN) status |= .DOWN;
    if over && button_has(mouse_button_left_state, .START) && !(ignore & .LEFT_CLICK) {
        status |= .PRESSED;
    }
    return status;
}

#scope_export
// End the UI session between frames, before destroying its GL context. This
// invalidates returned widget states and hosted fonts. Supplied backends own
// the resources their callbacks return; GetRect never frees those handles.
ui_shutdown :: () {
    assert(!state_stack.count && !scissor_stack.count && !drawing_popups);
    for widget_state_keys {
        found, entry := Hash_Table.table_find(*widget_state_table, it);
        if found entry.release(entry.state, entry.allocator);
    }
    Hash_Table.deinit(*widget_state_table);
    Hash_Table.deinit(*text_input_owners);
    Hash_Table.deinit(*color_animation_editor_owners);
    Hash_Table.deinit(*window_frame_table);
    widget_state_table_ready = false;
    text_input_owners_ready = false;
    color_animation_editor_owners_ready = false;
    window_frame_table_ready = false;
    array_reset(*widget_state_keys);
    for frame_events release_frame_event(it);
    for events_to_handle_next_frame release_frame_event(.{event=it, allocator=frame_storage_allocator});
    for events_to_handle_this_frame release_frame_event(.{event=it, allocator=frame_storage_allocator});
    array_reset(*frame_events); array_reset(*frame_events_consumed);
    array_reset(*events_to_handle_next_frame); array_reset(*events_to_handle_this_frame);
    array_reset(*scissor_stack); frame_storage_ready = false;
    array_reset(*active_widgets); array_reset(*active_widgets_snapshot); array_reset(*state_stack);
    active_widget_storage_ready = false; active_widget = null; current_subwindow = null;
    active_widget_is_grabbing = false; active_tooltip = .{};
    array_reset(*occlusions_current_frame); array_reset(*occlusions_next_frame);
    array_reset(*occluders_being_drawn_stack);
    occluder_being_drawn = null; occluder_under_the_cursor = null; occlusion_storage_ready = false;
    array_reset(*popups); array_reset(*subwindows); array_reset(*subwindow_orders);
    array_reset(*subwindows_snapshot); popup_storage_ready = false;
    #if Type_Indicator == void {
        for hosted_fonts Simp.release_font(it);
        array_reset(*hosted_fonts);
    }
    array_reset(*default_font_at_size); default_font_at_size_ready = false;
    free(default_font_name, default_font_name_allocator);
    default_font_name = ""; default_font_data = ""; installed_default_font = null;
    default_theme_initialized = false; default_overall_theme = .{}; getrect_theme = .{};
    draw_procs = .{}; using_simp_adapter = false; mouse_position_valid = false;
    empty_window: Window_Type;
    current_window = empty_window; current_getrect_frame = 0;
}
