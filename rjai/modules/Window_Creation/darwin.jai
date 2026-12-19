#scope_file
N :: #import "Window_Creation/Native";
#scope_export
create_window :: (
    width: int,
    height: int,
    window_name: string,
    window_x: int = 0,
    window_y: int = 0,
    parent: Window_Type = INVALID_WINDOW,
    wanted_msaa: s32 = DEFAULT_MSAA,
) -> Window_Type {
    return N.create_window_native(
        width,
        height,
        window_name,
        window_x,
        window_y,
        parent,
        wanted_msaa,
    );
}
Saved_Window_Info :: struct { window: Window_Type; requested_fullscreen: bool; }

set_window_size :: (window: Window_Type, width, height: int) -> bool {
    return N.set_size_native(window, width, height);
}

set_window_title :: (window: Window_Type, title: string) -> bool {
    return N.set_title_native(window, title);
}

destroy_window :: (window: Window_Type) -> bool { return N.destroy_window_native(window); }
window_is_fullscreen :: (window: Window_Type) -> bool { return N.fullscreen_native(window); }

get_dimensions :: (window: Window_Type, right_handed: bool)
    -> x: s32, y: s32, width: s32, height: s32, success: bool {
    return N.dimensions_native(window, right_handed);
}

get_mouse_pointer_position :: (window: Window_Type, right_handed: bool)
    -> x: int, y: int, success: bool {
    return N.mouse_native(window, right_handed);
}

get_mouse_pointer_position :: (right_handed := false) -> x: int, y: int, success: bool {
    return N.mouse_native(N.cocoa_object(N.cocoa_application, "keyWindow"), right_handed);
}

// AppKit animates this transition asynchronously and restores the old frame.
toggle_fullscreen :: (window: Window_Type, desire_fullscreen: bool, saved: *Saved_Window_Info)
    -> success: bool, width: s32, height: s32 {
    _, _, w, h, valid := get_dimensions(window, false);
    if !valid return false, 0, 0;
    N.request_fullscreen_native(window, desire_fullscreen);
    if saved { saved.window = window; saved.requested_fullscreen = desire_fullscreen; }
    return true, w, h;
}
