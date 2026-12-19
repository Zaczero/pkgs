#scope_export;

state_stack: [..] *Active_Widget;
active_widget: *Active_Widget;
active_widget_is_grabbing := false;
some_widget_received_left_mouse_button := false;
current_subwindow: *Subwindow_State;
gave_widget_location_error := false;
disable_the_duplicate_widget_error := false;

WIDGET_ERROR_MESSAGE :: #string DONE
Error: A widget was drawn more than once during a frame
from the same source location. Widgets use caller location and identifier
to preserve state, so give loop iterations distinct identifiers or forward
the wrapper's caller location.
DONE

#scope_module;

active_widgets: [..] *Active_Widget;
active_widgets_snapshot: [..] *Active_Widget;
active_widget_storage_ready := false;

ensure_active_widget_storage :: () {
    if active_widget_storage_ready return;
    // These arrays survive the frame and its temporary-storage reset.
    state_stack.allocator = context.default_allocator;
    active_widgets.allocator = context.default_allocator;
    active_widgets_snapshot.allocator = context.default_allocator;
    active_widget_storage_ready = true;
}
active_widget_contains :: (widget: *Active_Widget) -> bool #no_aoc {
    if !widget return false;
    for active_widgets {
        if it == widget return true;
    }
    return false;
}

active_widgets_ordered_remove :: (index: s64) {
    for move_index: index..active_widgets.count - 2 {
        active_widgets[move_index] = active_widgets[move_index + 1];
    }
    active_widgets.count -= 1;
}

#scope_export;

active_widget_remove :: (widget: *Active_Widget) {
    if !widget return;
    for index: 0..active_widgets.count - 1 {
        if active_widgets[index] == widget {
            for move_index: index..active_widgets.count - 2 {
                active_widgets[move_index] = active_widgets[move_index + 1];
            }
            active_widgets.count -= 1;
            break;
        }
    }
    if active_widget == widget {
        active_widget = null;
        active_widget_is_grabbing = false;
    }
}

active_widget_add :: (widget: *Active_Widget, is_grabbing := false) {
    if !widget return;
    if !active_widget_contains(widget) array_add(*active_widgets, widget);
    active_widget = widget;
    active_widget_is_grabbing = is_grabbing;
}

active_widget_deactivate_all :: (except: *Active_Widget = null) {
    index: s64 = 0;
    while index < active_widgets.count {
        widget := active_widgets[index];
        if widget.window != current_window {
            index += 1;
            continue;
        }
        if widget == except {
            index += 1;
            continue;
        }

        if widget.deactivate_proc widget.deactivate_proc(widget);
        if index < active_widgets.count && active_widgets[index] == widget {
            active_widgets_ordered_remove(index);
        }
    }

    if active_widget != except {
        active_widget = null;
        active_widget_is_grabbing = false;
    }
}

deactivate :: (widget: *Active_Widget) {
    if !widget return;
    if widget.deactivate_proc widget.deactivate_proc(widget);
    active_widget_remove(widget);
}

active_widgets_per_frame_update :: () {
    if current_getrect_frame > 0 && active_widget &&
       active_widget.last_getrect_frame < current_getrect_frame - 1 {
        deactivate(active_widget);
    }

    array_reset_keeping_memory(*active_widgets_snapshot);
    for active_widgets {
        if it.window == current_window array_add(*active_widgets_snapshot, it);
    }

    for active_widgets_snapshot {
        widget := it;
        if current_getrect_frame > 0 && widget.last_getrect_frame < current_getrect_frame - 1 {
            if widget.deactivate_proc widget.deactivate_proc(widget);
            active_widget_remove(widget);
        }
    }

    retire_old_widget_states();
}

is_grabbing :: () -> bool {
    return active_widget != null && active_widget_is_grabbing;
}

start_using_state :: (widget: *Active_Widget) {
    if !widget || widget.is_on_state_stack return;
    ensure_active_widget_storage();
    array_add(*state_stack, widget);
    widget.is_on_state_stack = true;
}

stop_using_state :: (widget: *Active_Widget) {
    if !widget || !widget.is_on_state_stack return;
    if state_stack.count > 0 && state_stack[state_stack.count - 1] == widget {
        state_stack.count -= 1;
        widget.is_on_state_stack = false;
        return;
    }

    for index: 0..state_stack.count - 1 {
        if state_stack[index] == widget {
            for move_index: index..state_stack.count - 2 {
                state_stack[move_index] = state_stack[move_index + 1];
            }
            state_stack.count -= 1;
            break;
        }
    }
    widget.is_on_state_stack = false;
}
