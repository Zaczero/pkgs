#scope_file
X11 :: #import "X11";
Native :: #import "Window_Creation/Native";

#scope_module;

window_get_dimensions_native :: (
    display: *X11.Display,
    window: Window_Type,
    right_handed: bool,
) -> x: s32, y: s32, width: s32, height: s32, success: bool {
    if !display || window == 0 return 0, 0, 0, 0, false;

    attributes: X11.XWindowAttributes;
    if X11.XGetWindowAttributes(display, window, *attributes) == 0
        return 0, 0, 0, 0, false;

    y := ifx right_handed then attributes.y + attributes.height else attributes.y;
    return attributes.x, y, attributes.width, attributes.height, true;
}

window_get_mouse_pointer_position_native :: (
    display: *X11.Display,
    window: Window_Type,
    right_handed: bool,
) -> x: int, y: int, success: bool {
    if !display || window == 0 return 0, 0, false;

    root, child: X11.Window;
    root_x, root_y, window_x, window_y: s32;
    state: u32;
    if X11.XQueryPointer(
        display, window, *root, *child, *root_x, *root_y, *window_x, *window_y, *state,
    ) == 0 {
        return 0, 0, false;
    }

    if right_handed {
        attributes: X11.XWindowAttributes;
        if X11.XGetWindowAttributes(display, window, *attributes) == 0
            return 0, 0, false;
        window_y = attributes.height - window_y;
    }
    return cast(int) window_x, cast(int) window_y, true;
}

window_get_mouse_pointer_position_for_focus :: inline (right_handed := false)
    -> x: int, y: int, success: bool {
    display := X11.x_global_display;
    if !display return 0, 0, false;

    focus: X11.Window;
    revert: s32;
    X11.XGetInputFocus(display, *focus, *revert);
    if focus == X11.None return 0, 0, false;
    if focus == X11.PointerRoot
        focus = X11.DefaultRootWindow(display);
    return window_get_mouse_pointer_position_native(display, focus, right_handed);
}

#scope_export;

create_window :: (
    width: int,
    height: int,
    window_name: string,
    window_x: int = 0,
    window_y: int = 0,
    parent: Window_Type = INVALID_WINDOW,
    wanted_msaa: s32 = DEFAULT_MSAA,
) -> Window_Type {
    return Native.create_window_native(
        width,
        height,
        window_name,
        window_x,
        window_y,
        parent,
        wanted_msaa,
    );
}

// EWMH window managers own geometry restoration. This record identifies the
// last requested transition; observed size/state is queried independently.
Saved_Window_Info :: struct { window: Window_Type; requested_fullscreen: bool; }

set_window_size :: (window: Window_Type, width, height: int) -> bool {
    if !Native.find_window_attachment(window) || width <= 0 || width > 65535 ||
       height <= 0 || height > 65535 return false;
    return X11.XResizeWindow(X11.x_global_display, window, cast(u32) width, cast(u32) height) != 0;
}

set_window_title :: (window: Window_Type, title: string) -> bool {
    if !Native.find_window_attachment(window) return false;
    name := temp_c_string(title);
    X11.Xutf8SetWMProperties(X11.x_global_display, window, name, name, null, 0, null, null, null);
    return true;
}

destroy_window :: (window: Window_Type) -> bool {
    if !Native.find_window_attachment(window) return false;
    X11.XDestroyWindow(X11.x_global_display, window);
    Native.retire_destroyed_windows_native();
    return Native.find_window_attachment(window) == null;
}

// Read the WM's observed _NET_WM_STATE rather than mistaking a queued
// ClientMessage or a server round trip for acknowledgement from the WM.
window_is_fullscreen :: (window: Window_Type) -> bool {
    d := X11.x_global_display;
    if !d || !window || !X11.x_global_net_wm_state return false;
    offset: s64;
    while true {
        atom: X11.Atom;
        format: s32;
        count, after: u64;
        bytes: *u8;
        if X11.XGetWindowProperty(d, window, X11.x_global_net_wm_state, offset, 64, 0,
            X11.XA_ATOM, *atom, *format, *count, *after, *bytes) != X11.Success return false;
        defer if bytes X11.XFree(bytes);
        if atom != X11.XA_ATOM || format != 32 || !count return false;
        atoms := cast(*X11.Atom) bytes;
        for index: 0..cast(s64) count-1 if atoms[index] == X11.x_global_net_wm_state_fullscreen return true;
        if !after return false;
        offset += cast(s64) count;
    }
    return false;
}

get_dimensions :: (
    window: Window_Type,
    right_handed: bool,
) -> x: s32, y: s32, width: s32, height: s32, success: bool {
    return window_get_dimensions_native(X11.x_global_display, window, right_handed);
}

get_mouse_pointer_position :: (
    display: *X11.Display,
    window: Window_Type,
    right_handed: bool,
) -> x: int, y: int, success: bool {
    return window_get_mouse_pointer_position_native(display, window, right_handed);
}

get_mouse_pointer_position :: (
    window: Window_Type,
    right_handed: bool,
) -> x: int, y: int, success: bool {
    return window_get_mouse_pointer_position_native(X11.x_global_display, window, right_handed);
}

get_mouse_pointer_position :: inline (right_handed := false)
    -> x: int, y: int, success: bool {
    return window_get_mouse_pointer_position_for_focus(right_handed);
}

// Success means a request was sent. Dimensions are the current geometry; use
// window_is_fullscreen and resize events to observe the asynchronous result.
toggle_fullscreen :: (
    window: Window_Type,
    desire_fullscreen: bool,
    saved: *Saved_Window_Info,
) -> success: bool, width: s32, height: s32 {
    display := X11.x_global_display;
    if !display || window == X11.None
        return false, 0, 0;
    if !X11.x_global_net_wm_state || !X11.x_global_net_wm_state_fullscreen
        return false, 0, 0;

    event: X11.XEvent = .{};
    event.xclient.type = X11.ClientMessage;
    event.xclient.display = display;
    event.xclient.window = window;
    event.xclient.message_type = X11.x_global_net_wm_state;
    event.xclient.format = 32;
    event.xclient.data.l[0] = ifx desire_fullscreen then X11._NET_WM_STATE_ADD else X11._NET_WM_STATE_REMOVE;
    event.xclient.data.l[1] = cast(s64) X11.x_global_net_wm_state_fullscreen;
    event.xclient.data.l[3] = 1;
    if X11.XSendEvent(
        display,
        X11.DefaultRootWindow(display),
        X11.False,
        X11.SubstructureRedirectMask | X11.SubstructureNotifyMask,
        *event,
    ) == 0 {
        return false, 0, 0;
    }
    if saved { saved.window = window; saved.requested_fullscreen = desire_fullscreen; }

    root: X11.Window;
    x, y: s32;
    width, height, border, depth: u32;
    if X11.XGetGeometry(display, window, *root, *x, *y, *width, *height, *border, *depth) == 0
        return false, 0, 0;
    return true, cast(s32) width, cast(s32) height;
}
