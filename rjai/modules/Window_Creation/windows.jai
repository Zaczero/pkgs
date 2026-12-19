// Client dimensions and pointer coordinates use physical pixels. Restore
// the caller's DPI awareness even when the thread hosts other frameworks.
#scope_file
#import "Basic";
#import "Window_Type";
W :: #import "Windows";
U :: #import "Windows_Utf8";
N :: #import "Window_Creation/Native";

enter_dpi :: () -> W.DPI_AWARENESS_CONTEXT {
    return W.SetThreadDpiAwarenessContext(W.DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2);
}

#scope_export
create_window :: (width, height: int, window_name: string, window_x: int = 0, window_y: int = 0,
                  parent: Window_Type = INVALID_WINDOW, wanted_msaa: s32 = DEFAULT_MSAA) -> Window_Type {
    return N.create_window_native(width, height, window_name, window_x, window_y, parent, wanted_msaa);
}

set_window_size :: (window: Window_Type, width, height: int) -> bool {
    if !N.find_window_attachment(window) return false;
    dpi := enter_dpi();
    if !dpi return false;
    defer N.restore_window_dpi(dpi);
    return N.resize_client(window, width, height);
}

set_window_title :: (window: Window_Type, title: string) -> bool {
    if !N.find_window_attachment(window) return false;
    name, ok, _ := U.utf8_to_wide(title);
    if !ok return false;
    result := W.SetWindowTextW(window, name);
    error := W.GetLastError();
    free(name);
    W.SetLastError(error);
    return result != .FALSE;
}

destroy_window :: (window: Window_Type) -> bool {
    return N.find_window_attachment(window) && W.DestroyWindow(window) != .FALSE;
}

get_dimensions :: (window: Window_Type, right_handed: bool)
    -> x: s32, y: s32, width: s32, height: s32, success: bool {
    dpi := enter_dpi();
    if !dpi return 0, 0, 0, 0, false;
    defer N.restore_window_dpi(dpi);
    r: W.RECT;
    p: W.POINT;
    if !window || W.GetClientRect(window, *r) == .FALSE || !W.ClientToScreen(window, *p)
        return 0, 0, 0, 0, false;
    if right_handed p.y += r.bottom;
    return p.x, p.y, r.right, r.bottom, true;
}

get_mouse_pointer_position :: (window: Window_Type, right_handed: bool) -> x: int, y: int, success: bool {
    dpi := enter_dpi();
    if !dpi return 0, 0, false;
    defer N.restore_window_dpi(dpi);
    p: W.POINT;
    if !window || W.GetCursorPos(*p) == .FALSE || W.ScreenToClient(window, *p) == .FALSE return 0, 0, false;
    if right_handed {
        r: W.RECT;
        if W.GetClientRect(window, *r) == .FALSE return 0, 0, false;
        p.y = r.bottom - p.y;
    }
    return p.x, p.y, true;
}
get_mouse_pointer_position :: (right_handed := false) -> x: int, y: int, success: bool {
    return get_mouse_pointer_position(W.GetFocus(), right_handed);
}

Saved_Window_Info :: struct { window: Window_Type; requested_fullscreen: bool; }
window_is_fullscreen :: (window: Window_Type) -> bool {
    a := N.find_window_attachment(window);
    if !a || !a.normal_style return false;
    dpi := enter_dpi();
    if !dpi return false;
    defer N.restore_window_dpi(dpi);
    info: W.MONITORINFO;
    info.cbSize = size_of(W.MONITORINFO);
    r: W.RECT;
    if W.GetMonitorInfoW(W.MonitorFromWindow(window, W.MONITOR_DEFAULTTONEAREST), *info) == .FALSE ||
       W.GetWindowRect(window, *r) == .FALSE return false;
    m := info.rcMonitor;
    return r.left == m.left && r.top == m.top && r.right == m.right && r.bottom == m.bottom;
}

toggle_fullscreen :: (window: Window_Type, desire_fullscreen: bool, saved: *Saved_Window_Info)
    -> success: bool, width: s32, height: s32 {
    a := N.find_window_attachment(window);
    if !a return false, 0, 0;
    dpi := enter_dpi();
    if !dpi return false, 0, 0;
    defer N.restore_window_dpi(dpi);
    if desire_fullscreen || a.normal_style {
        style := W.GetWindowLongW(window, W.GWL_STYLE);
        if !style || (style & 0x40000000) != 0 return false, 0, 0;
        target := a.normal_rect;
        new_style := a.normal_style;
        if desire_fullscreen {
            info: W.MONITORINFO;
            info.cbSize = size_of(W.MONITORINFO);
            if W.GetMonitorInfoW(W.MonitorFromWindow(window, W.MONITOR_DEFAULTTONEAREST), *info) == .FALSE
                return false, 0, 0;
            target = info.rcMonitor;
            if !a.normal_style && W.GetWindowRect(window, *a.normal_rect) == .FALSE return false, 0, 0;
            new_style = style & ~cast(s32) W.WS_OVERLAPPEDWINDOW;
        }
        W.SetLastError(0);
        if !W.SetWindowLongW(window, W.GWL_STYLE, new_style) && W.GetLastError() != 0 return false, 0, 0;
        if W.SetWindowPos(window, null, target.left, target.top, target.right-target.left,
            target.bottom-target.top, W.SWP_NOZORDER | W.SWP_FRAMECHANGED | W.SWP_NOACTIVATE) == .FALSE {
            error := W.GetLastError();
            W.SetWindowLongW(window, W.GWL_STYLE, style);
            W.SetLastError(error);
            return false, 0, 0;
        }
        if !desire_fullscreen a.normal_style = 0;
        else if !a.normal_style a.normal_style = style;
    }
    if saved { saved.window = window; saved.requested_fullscreen = desire_fullscreen; }
    r: W.RECT;
    if W.GetClientRect(window, *r) == .FALSE return false, 0, 0;
    return true, r.right, r.bottom;
}
