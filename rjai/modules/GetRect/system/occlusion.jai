#scope_export;

Occlusion_Record :: struct {
    serial: s32;
    rect: Rect;
    widget: *Active_Widget;
}

occlusions_current_frame: [..] Occlusion_Record;
occlusions_next_frame: [..] Occlusion_Record;
occluder_under_the_cursor: *Active_Widget;
occluder_being_drawn: *Active_Widget;
occluders_being_drawn_stack: [..] *Active_Widget;
occlusion_storage_ready := false;

#scope_module;

ensure_occlusion_storage :: () {
    if occlusion_storage_ready return;
    occlusions_current_frame.allocator = context.default_allocator;
    occlusions_next_frame.allocator = context.default_allocator;
    occluders_being_drawn_stack.allocator = context.default_allocator;
    occlusion_storage_ready = true;
}

#scope_export;

occlusion_per_frame_update :: () {
    ensure_occlusion_storage();
    index: s64 = 0;
    while index < occlusions_current_frame.count {
        if occlusions_current_frame[index].widget.window == current_window {
            occlusion_remove_at(*occlusions_current_frame, index);
        } else {
            index += 1;
        }
    }
    index = 0;
    while index < occlusions_next_frame.count {
        record := occlusions_next_frame[index];
        if record.widget && record.widget.window == current_window {
            array_add(*occlusions_current_frame, record);
            occlusion_remove_at(*occlusions_next_frame, index);
        } else {
            index += 1;
        }
    }
    array_reset_keeping_memory(*occluders_being_drawn_stack);
    occluder_being_drawn = null;
    occluder_under_the_cursor = null;
}

occlusion_per_window_update :: (window: Window_Type) {
    occluder_under_the_cursor = null;
    if !mouse_position_valid return;

    highest_serial: s32 = -1;
    for occlusions_current_frame {
        if it.widget == null || it.widget.window != window continue;
        if it.serial < highest_serial continue;
        if !is_inside(mouse_x_float, mouse_y_float, it.rect) continue;
        if !is_visible_in_scissor(mouse_x_float, mouse_y_float) continue;
        highest_serial = it.serial;
        occluder_under_the_cursor = it.widget;
    }
}

occluder_start :: (widget: *Active_Widget, rect: Rect) {
    ensure_occlusion_storage();
    if !widget return;
    array_add(*occluders_being_drawn_stack, widget);
    occluder_being_drawn = widget;

    serial := cast(s32) occlusions_next_frame.count;
    array_add(*occlusions_next_frame, .{serial = serial, rect = rect, widget = widget});
}

occluder_finish :: (widget: *Active_Widget, rect := Rect.{}) {
    if widget == null return;

    if rect.w > 0 && rect.h > 0 {
        for index: 0..occlusions_next_frame.count - 1 {
            record := *occlusions_next_frame[index];
            if record.widget == widget record.rect = rect;
        }
    }

    if occluders_being_drawn_stack.count > 0 &&
       occluders_being_drawn_stack[occluders_being_drawn_stack.count - 1] == widget {
        occluders_being_drawn_stack.count -= 1;
    }
    if occluders_being_drawn_stack.count > 0 {
        occluder_being_drawn = occluders_being_drawn_stack[occluders_being_drawn_stack.count - 1];
    } else {
        occluder_being_drawn = null;
    }
}

events_occluded :: (widget_if_querying_outside_of_render_time: *Active_Widget = null) -> bool {
    if occluder_under_the_cursor == null return false;
    if widget_if_querying_outside_of_render_time == null {
        return occluder_under_the_cursor != occluder_being_drawn;
    }
    return occluder_under_the_cursor != widget_if_querying_outside_of_render_time;
}

#scope_module;

remove_widget_occlusions :: (widget: *Active_Widget) {
    occlusion_remove_widget(*occlusions_current_frame, widget);
    occlusion_remove_widget(*occlusions_next_frame, widget);
    if occluder_under_the_cursor == widget occluder_under_the_cursor = null;
    if occluder_being_drawn == widget occluder_being_drawn = null;
}

occlusion_remove_widget :: (records: *[..] Occlusion_Record, widget: *Active_Widget) {
    index: s64 = 0;
    while index < records.count {
        if records.data[index].widget == widget {
            occlusion_remove_at(records, index);
        } else {
            index += 1;
        }
    }
}

occlusion_remove_at :: (records: *[..] Occlusion_Record, index: s64) {
    for move_index: index..records.count - 2 {
        records.data[move_index] = records.data[move_index + 1];
    }
    records.count -= 1;
}
