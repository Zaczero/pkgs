// Window_Creation owns the WndProc. Translate copied messages here, including
// those dispatched synchronously between frames or during modal moves.
#scope_file
Utf :: #import "Windows_Utf8";
Paths :: #import "String";
W :: #import "Windows";
N :: #import "Window_Creation/Native";
Win :: #import "Window_Creation";
focus_serial, pointer_serial, text_serial: u64;
high_surrogate: u32;

key_from_vk :: (vk: u64, lp: s64) -> Key_Code {
    if (vk >= 48 && vk <= 57) || (vk >= 65 && vk <= 90) return cast(Key_Code) cast(u32) vk;
    if vk >= W.VK_F1 && vk <= 0x87 return cast(Key_Code) (cast(u32) Key_Code.F1 + cast(u32) (vk-W.VK_F1));
    if vk >= W.VK_NUMPAD0 && vk <= W.VK_NUMPAD9
        return cast(Key_Code) (cast(u32) Key_Code.NUMPAD_0 + cast(u32) (vk-W.VK_NUMPAD0));
    if vk == W.VK_RETURN && (lp & 0x1000000) != 0 return .NUMPAD_ENTER;
    if vk == {
        case W.VK_BACK; return .BACKSPACE;
        case W.VK_TAB; return .TAB;
        case W.VK_RETURN; return .ENTER;
        case W.VK_DELETE; return .DELETE;
        case W.VK_ESCAPE; return .ESCAPE;
        case W.VK_SPACE; return .SPACEBAR;
        case W.VK_UP; return .ARROW_UP;
        case W.VK_DOWN; return .ARROW_DOWN;
        case W.VK_LEFT; return .ARROW_LEFT;
        case W.VK_RIGHT; return .ARROW_RIGHT;
        case W.VK_PRIOR; return .PAGE_UP;
        case W.VK_NEXT; return .PAGE_DOWN;
        case W.VK_HOME; return .HOME;
        case W.VK_END; return .END;
        case W.VK_INSERT; return .INSERT;
        case W.VK_PAUSE; return .PAUSE;
        case W.VK_SCROLL; return .SCROLL_LOCK;
        case W.VK_SHIFT; return .SHIFT;
        case W.VK_LSHIFT; return .SHIFT;
        case W.VK_RSHIFT; return .SHIFT;
        case W.VK_CONTROL; return .CTRL;
        case W.VK_LCONTROL; return .CTRL;
        case W.VK_RCONTROL; return .CTRL;
        case W.VK_MENU; return .ALT;
        case W.VK_LMENU; return .ALT;
        case W.VK_RMENU; return .ALT;
        case W.VK_LWIN; return .CMD;
        case W.VK_RWIN; return .CMD;
        case W.VK_SNAPSHOT; return .PRINT_SCREEN;
        case W.VK_ADD; return .NUMPAD_ADD;
        case W.VK_SUBTRACT; return .NUMPAD_SUBTRACT;
        case W.VK_MULTIPLY; return .NUMPAD_MULTIPLY;
        case W.VK_DIVIDE; return .NUMPAD_DIVIDE;
        case W.VK_DECIMAL; return .NUMPAD_DECIMAL;
    }
    if vk >= 0xba && vk <= 0xe2 {
        ascii := W.MapVirtualKeyW(cast(u32) vk, 2); // MAPVK_VK_TO_CHAR
        if ascii >= 32 && ascii <= 126 return cast(Key_Code) ascii;
    }
    return .UNKNOWN;
}

release_buttons :: (window: Window_Type, first: int) {
    for i: first..cast(int) Key_Code.GAMEPAD_0_BEGIN-1 {
        if input_button_states[i] & .DOWN publish_button(window, cast(Key_Code) cast(u32) i, false);
    }
}

publish_windows_drop :: (raw: N.Window_Message) {
    defer N.release_dropped_files(raw.dropped_files);
    a := N.find_window_attachment(raw.window);
    if !a || a.creation_serial != raw.serial || !raw.dropped_files.count return;
    paths := NewArray(raw.dropped_files.count, string);
    if !paths.data return;
    defer {
        for paths if it.data free(it.data);
        free(paths.data);
    }
    for raw.dropped_files {
        path, ok := Utf.wide_to_utf8(it);
        if !ok return;
        paths[it_index] = path;
        if !Paths.is_absolute_path(path) return;
    }
    publish_file_drop(raw.window, paths);
}

publish_message :: (raw: N.Window_Message) {
    window := raw.window;
    msg := raw.message;
    if msg == W.WM_DROPFILES { publish_windows_drop(raw); return; }
    wp := raw.wp;
    lp := raw.lp;
    if msg == W.WM_DESTROY || msg == W.WM_KILLFOCUS {
        if raw.serial == pointer_serial { mouse_position_valid = false; pointer_serial = 0; }
        if raw.serial == text_serial high_surrogate = 0;
        if raw.serial == focus_serial {
            release_buttons(window, 1);
            focus_serial = 0;
            input_application_has_focus = false;
        }
        if msg == W.WM_DESTROY return;
    }
    a := N.find_window_attachment(window);
    if !a || a.creation_serial != raw.serial return;
    event: Event;
    event.window = window;
    mask := raw.modifiers;
    event.modifier_flags = .{shift_pressed = (mask & 1) != 0, ctrl_pressed = (mask & 2) != 0,
        alt_pressed = (mask & 4) != 0, cmd_meta_pressed = (mask & 8) != 0, packed = mask};
    x := cast(s32) cast,no_check(s16) (lp & 0xffff);
    y := cast(s32) cast,no_check(s16) ((lp >> 16) & 0xffff);
    if msg == {
        case W.WM_CLOSE; event.type = .QUIT;
        case W.WM_SETFOCUS;
            input_application_has_focus = true;
            focus_serial = raw.serial;
            event.type = .FOCUS;
            event.focused = true;
        case W.WM_KILLFOCUS; event.type = .FOCUS;
        case W.WM_CAPTURECHANGED;
            release_buttons(window, cast(int) Key_Code.MOUSE_BUTTON_LEFT);
            return;
        case W.WM_SIZE;
            event.type = .WINDOW;
            array_add(*window_resizes_this_frame, Window_Resize_Record.{window,
                cast(s32) (lp & 0xffff), cast(s32) ((lp >> 16) & 0xffff)});
        case W.WM_MOVE;
            event.type = .WINDOW;
            array_add(*window_moves_this_frame, Window_Move_Record.{window, x, y});
        case W.WM_MOUSEMOVE;
            event.type = .POINTER_MOTION;
            event.x = x; event.y = y;
            if mouse_position_valid && raw.serial == pointer_serial {
                mouse_delta_x += cast(int) x - mouse_x;
                mouse_delta_y += cast(int) y - mouse_y;
            }
            mouse_position_valid = true;
            pointer_serial = raw.serial;
            mouse_x = x; mouse_y = y;
        case W.WM_MOUSEWHEEL; #through;
        case W.WM_MOUSEHWHEEL;
            delta := cast(s32) cast,no_check(s16) ((wp >> 16) & 0xffff);
            event.typical_wheel_delta = W.WHEEL_DELTA;
            event.wheel_delta = delta;
            if msg == W.WM_MOUSEWHEEL {
                event.type = .MOUSE_V_WHEEL;
                mouse_wheel_delta.vertical += delta;
                mouse_delta_z += delta;
            } else {
                event.type = .MOUSE_H_WHEEL;
                mouse_wheel_delta.horizontal += delta;
            }
        case W.WM_CHAR; #through;
        case W.WM_UNICHAR;
            if wp > 0x10ffff return;
            cp := cast(u32) wp;
            if msg == W.WM_CHAR && cp >= 0xd800 && cp <= 0xdbff {
                high_surrogate = cp;
                text_serial = raw.serial;
                return;
            }
            if msg == W.WM_CHAR && cp >= 0xdc00 && cp <= 0xdfff && high_surrogate && text_serial == raw.serial
                cp = 0x10000 + ((high_surrogate - 0xd800) << 10) + (cp - 0xdc00);
            high_surrogate = 0;
            if cp < 32 || cp == 127 || (cp >= 0xd800 && cp <= 0xdfff) return;
            event.type = .TEXT_INPUT;
            event.utf32 = cp;
            event.text_input_count = cast(u16) (lp & 0xffff);
            if !event.text_input_count event.text_input_count = 1;
        case;
            key: Key_Code;
            if msg == {
                case W.WM_KEYDOWN; #through;
                case W.WM_KEYUP; #through;
                case W.WM_SYSKEYDOWN; #through;
                case W.WM_SYSKEYUP; key = key_from_vk(wp, lp);
                case W.WM_LBUTTONDOWN; #through;
                case W.WM_LBUTTONUP; key = .MOUSE_BUTTON_LEFT;
                case W.WM_MBUTTONDOWN; #through;
                case W.WM_MBUTTONUP; key = .MOUSE_BUTTON_MIDDLE;
                case W.WM_RBUTTONDOWN; #through;
                case W.WM_RBUTTONUP; key = .MOUSE_BUTTON_RIGHT;
                case W.WM_XBUTTONDOWN; #through;
                case W.WM_XBUTTONUP;
                    if ((wp >> 16) & 0xffff) == W.XBUTTON1 key = .MOUSE_BUTTON_X1;
                    else key = .MOUSE_BUTTON_X2;
                case; return;
            }
            down := msg == W.WM_KEYDOWN || msg == W.WM_SYSKEYDOWN || msg == W.WM_LBUTTONDOWN ||
                    msg == W.WM_MBUTTONDOWN || msg == W.WM_RBUTTONDOWN || msg == W.WM_XBUTTONDOWN;
            publish_button(window, key, down, event.modifier_flags);
            return;
    }
    array_add(*events_this_frame, event);
}

#scope_module
drain_windows_events :: () {
    raw: N.Window_Message;
    while N.next_window_message(*raw) publish_message(raw);
    msg: W.MSG;
    while W.PeekMessageW(*msg, null, 0, 0, W.PM_REMOVE) != 0 {
        if msg.message == W.WM_QUIT {
            array_add(*events_this_frame, Event.{type = .QUIT});
        } else {
            W.TranslateMessage(*msg);
            W.DispatchMessageW(*msg);
        }
        while N.next_window_message(*raw) publish_message(raw);
    }
    // PeekMessage can dispatch sent messages even when it returns false.
    while N.next_window_message(*raw) publish_message(raw);
    refresh_windows_focus();
}
refresh_windows_focus :: () {
    a := N.find_window_attachment(W.GetFocus());
    input_application_has_focus = a != null;
    if a focus_serial = a.creation_serial;
}
windows_pointer_position :: (window: Window_Type, right_handed: bool) -> int, int, bool {
    if !N.find_window_attachment(window) return 0, 0, false;
    return Win.get_mouse_pointer_position(window, right_handed);
}
