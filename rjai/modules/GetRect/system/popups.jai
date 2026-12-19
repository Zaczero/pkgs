#scope_export;

Popup_Info :: struct {
    proc: (*void) -> ();
    data: *void;
    z: s32;
    serial: s32;
}

#scope_file;

Subwindow_Order :: struct {
    state: *Subwindow_State;
    z: s32;
    serial: s64;
}

#scope_export;

popups: [..] Popup_Info;
subwindows: [..] *Subwindow_State;
drawing_popups := false;

#scope_module;

next_popup_serial: s32;
subwindow_orders: [..] Subwindow_Order;
subwindows_snapshot: [..] *Subwindow_State;
next_subwindow_serial: s64;
popup_storage_ready := false;

#scope_module;

ensure_popup_storage :: () {
    if popup_storage_ready return;
    popups.allocator = context.default_allocator;
    subwindows.allocator = context.default_allocator;
    subwindow_orders.allocator = context.default_allocator;
    subwindows_snapshot.allocator = context.default_allocator;
    popup_storage_ready = true;
}

#scope_export;

add_popup :: (proc: (*void) -> (), data: *void, z: s32) {
    ensure_popup_storage();
    array_add(*popups, .{proc = proc, data = data, z = z, serial = next_popup_serial});
    next_popup_serial += 1;
}

popups_per_frame_update :: () {
    ensure_popup_storage();
    array_reset_keeping_memory(*popups);
    next_popup_serial = 0;
    drawing_popups = false;
}

#scope_module;

register_subwindow_order :: (state: *Subwindow_State, z: s32) {
    ensure_popup_storage();
    for * order: subwindow_orders {
        if order.state == state {
            order.z = z;
            return;
        }
    }
    array_add(*subwindow_orders, .{state = state, z = z, serial = next_subwindow_serial});
    next_subwindow_serial += 1;
}

raise_subwindow_order :: (state: *Subwindow_State) {
    if !state return;
    for * order: subwindow_orders {
        if order.state == state {
            order.serial = next_subwindow_serial;
            next_subwindow_serial += 1;
            break;
        }
    }
}

#scope_export;

draw_popups :: () {
    drawing_popups = true;
    defer drawing_popups = false;

    array_reset_keeping_memory(*subwindows_snapshot);
    for subwindows {
        if it.widget.window == current_window array_add(*subwindows_snapshot, it);
    }
    for index: 1..subwindows_snapshot.count - 1 {
        state := subwindows_snapshot[index];
        state_order := subwindow_order_for(state);
        destination := index;
        while destination > 0 {
            previous := subwindows_snapshot[destination - 1];
            previous_order := subwindow_order_for(previous);
            if previous_order.z < state_order.z ||
               (previous_order.z == state_order.z && previous_order.serial < state_order.serial) break;
            subwindows_snapshot[destination] = previous;
            destination -= 1;
        }
        subwindows_snapshot[destination] = state;
    }
    for subwindows_snapshot draw_subwindow(it);

    // Stable insertion sort keeps equal-z popups in their declaration order.
    for index: 1..popups.count - 1 {
        item := popups[index];
        destination := index;
        while destination > 0 {
            previous := popups[destination - 1];
            if previous.z < item.z ||
               (previous.z == item.z && previous.serial < item.serial) break;
            popups[destination] = previous;
            destination -= 1;
        }
        popups[destination] = item;
    }

    for popups {
        if it.proc it.proc(it.data);
    }
}

#scope_module;

subwindow_order_for :: (state: *Subwindow_State) -> Subwindow_Order {
    for subwindow_orders {
        if it.state == state return it;
    }
    return .{state = state, z = 0, serial = 0};
}
