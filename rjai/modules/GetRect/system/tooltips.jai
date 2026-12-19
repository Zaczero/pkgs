#scope_export;

active_tooltip: Tooltip;

tooltip :: (text := "", pointer_data: *void = null, int_data := 0) {
    if !mouse_position_valid || events_occluded() return;
    active_tooltip = .{text = text, pointer_data = pointer_data, int_data = int_data};
}

get_active_tooltip :: () -> Tooltip {
    return active_tooltip;
}
